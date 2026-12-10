"""Export completed Consist runs as portable ``RealizationManifest`` and ``LocationIndex``."""

from __future__ import annotations

import stat
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any, Mapping, Optional, Sequence, Union

from consist.core.tracker_recovery import resolve_verified_local_path
from consist.digest import Digest, compute_digest
from consist.location import _NON_PORTABLE_DIGEST_PREFIXES, FileStat
from consist.manifest import (
    ByteLocationRecord,
    LocationIndex,
    LocationStatus,
    ManifestEntry,
    RealizationManifest,
    _format_utc_iso,
    manifest_entry_kind_for_digest,
    validate_role_name,
)

if TYPE_CHECKING:
    from consist.core.tracker import Tracker
    from consist.location import ArtifactLocationRow
    from consist.models.artifact import Artifact


def _regular_file_size(path: Path) -> Optional[int]:
    """Return byte size via a single ``stat()`` call if ``path`` is a regular file."""
    try:
        st = path.stat()
    except OSError:
        return None
    return st.st_size if stat.S_ISREG(st.st_mode) else None


def _resolve_existing_local_path(
    tracker: "Tracker",
    artifact: "Artifact",
    *,
    rows: Optional[Sequence["ArtifactLocationRow"]] = None,
) -> Optional[Path]:
    """Resolve an existing local filesystem path for ``artifact`` via ``LocationResolver``."""
    for candidate in tracker.location_resolver.iter_candidates(
        artifact,
        rows=rows,
        include_runtime_abs=True,
        include_current_uri=True,
    ):
        if candidate.canonical_path.exists():
            return candidate.canonical_path

    verified = resolve_verified_local_path(tracker, artifact)
    if verified is not None and verified.exists():
        return verified

    if artifact.uri:
        try:
            resolved = Path(tracker.resolve_uri(artifact.uri))
        except Exception:
            resolved = None
        if resolved is not None and resolved.exists():
            return resolved
    return None


def _portable_uri_and_site(
    path: Path,
    *,
    bundle_root_resolved: Optional[Path],
    current_site: str,
    resolve_path: bool = True,
) -> tuple[str, str]:
    """Convert a resolved local path to a bundle-relative POSIX path or site-scoped ``file://`` URI."""
    resolved = (
        path.resolve()
        if (resolve_path or bundle_root_resolved is not None or not path.is_absolute())
        else path
    )
    if bundle_root_resolved is not None:
        try:
            rel = resolved.relative_to(bundle_root_resolved)
            if rel.parts:
                return rel.as_posix(), "bundle"
        except ValueError:
            pass
    return resolved.as_uri(), current_site


def _local_path_record(
    path: Path,
    *,
    digest: str,
    status: LocationStatus,
    member: Optional[str],
    bundle_root_resolved: Optional[Path],
    current_site: str,
    size_bytes: Optional[int] = None,
    observed_at: Optional[str] = None,
    resolve_path: bool = True,
) -> ByteLocationRecord:
    loc_uri, loc_site = _portable_uri_and_site(
        path,
        bundle_root_resolved=bundle_root_resolved,
        current_site=current_site,
        resolve_path=resolve_path,
    )
    resolved_size = size_bytes if size_bytes is not None else _regular_file_size(path)
    return ByteLocationRecord(
        digest=digest,
        uri=loc_uri,
        site=loc_site,
        status=status,
        member=member or None,
        size_bytes=resolved_size,
        observed_at=observed_at,
    )


def _map_location_status(status: str) -> LocationStatus:
    if status == "active":
        return "active"
    if status in {"stale", "evicted"}:
        return "evicted"
    raise ValueError(f"Unsupported artifact_location status: {status!r}")


def export_run_manifest(
    tracker: "Tracker",
    run_id: str,
    *,
    role_map: Optional[Mapping[str, str]] = None,
    role_classes: Optional[Mapping[str, str]] = None,
    scenario: Optional[str] = None,
    schema_ref: Optional[str] = None,
    meta: Optional[Mapping[str, Any]] = None,
    current_site: str = "local",
    bundle_root: Optional[Union[str, Path]] = None,
    include_evicted: bool = False,
    rehash_non_portable: bool = True,
    manifest_out: Optional[Union[str, Path]] = None,
    locations_out: Optional[Union[str, Path]] = None,
) -> tuple[RealizationManifest, LocationIndex]:
    """Export a tracked run's outputs as a ``(RealizationManifest, LocationIndex)`` pair."""
    run = tracker.get_run(run_id)
    if run is None and tracker.current_consist is not None:
        if tracker.current_consist.run.id == run_id:
            run = tracker.current_consist.run
    if run is None:
        raise ValueError(f"Run {run_id!r} not found.")

    outputs = dict(tracker.get_run_outputs(run_id))
    if (
        not outputs
        and tracker.current_consist is not None
        and tracker.current_consist.run.id == run_id
    ):
        outputs = {a.key: a for a in tracker.current_consist.outputs}

    bundle_root_resolved = (
        Path(bundle_root).resolve() if bundle_root is not None else None
    )

    rows_by_artifact_id = (
        tracker.db.get_active_artifact_locations_bulk(
            list(outputs.values()),
            active_only=not include_evicted,
        )
        if tracker.db is not None and outputs
        else {}
    )

    entries: dict[str, ManifestEntry] = {}
    records: list[ByteLocationRecord] = []

    for key, artifact in sorted(outputs.items()):
        role = role_map.get(key, key) if role_map is not None else key
        validate_role_name(role)
        if role in entries:
            raise ValueError(
                f"Duplicate manifest role {role!r} produced by role_map for run {run_id!r}"
            )

        rows = rows_by_artifact_id.get(artifact.id, ())
        resolved_local_path: Optional[Path] = None

        raw_digest = str(artifact.digest) if artifact.digest is not None else None
        if raw_digest is None or raw_digest.startswith(_NON_PORTABLE_DIGEST_PREFIXES):
            if not rehash_non_portable:
                raise ValueError(
                    f"Artifact {key!r} has non-portable or missing digest {raw_digest!r}; "
                    "pass rehash_non_portable=True to compute a portable digest."
                )
            resolved_local_path = _resolve_existing_local_path(
                tracker, artifact, rows=rows
            )
            if resolved_local_path is None:
                raise ValueError(
                    f"Cannot re-hash artifact {key!r} (digest={raw_digest!r}): "
                    "no accessible local path found via LocationResolver."
                )
            computed = compute_digest(
                resolved_local_path,
                driver=artifact.driver,
                member=artifact.member,
                options={"hashing_strategy": "full"},
            )
            canonical_digest = str(computed)
            if canonical_digest.startswith(_NON_PORTABLE_DIGEST_PREFIXES):
                raise ValueError(
                    f"Re-hashing artifact {key!r} still produced a non-portable digest: "
                    f"{canonical_digest!r}"
                )
        else:
            canonical_digest = str(Digest.parse(raw_digest))

        kind = manifest_entry_kind_for_digest(canonical_digest, driver=artifact.driver)
        parameters: dict[str, Any] = {}
        if artifact.member is not None:
            parameters["member"] = artifact.member
        role_class = role_classes.get(role) if role_classes is not None else None

        entry = ManifestEntry(
            kind=kind,
            digest=canonical_digest,
            role_class=role_class,
            parameters=parameters,
        )
        entries[role] = entry

        artifact_records: list[ByteLocationRecord] = []
        for row in rows:
            mapped_status = _map_location_status(row.status)
            coord = tracker.location_resolver.resolve_primary_coordinate(row, artifact)
            observed_at = (
                _format_utc_iso(
                    datetime.fromtimestamp(
                        row.observed_at_ns / 1_000_000_000, tz=timezone.utc
                    )
                )
                if row.observed_at_ns > 0
                else None
            )
            member_val = row.member or artifact.member or None
            witness_size = (
                row.witness.size if isinstance(row.witness, FileStat) else None
            )
            if coord.is_resolved and coord.canonical_path is not None:
                artifact_records.append(
                    _local_path_record(
                        coord.canonical_path,
                        digest=entry.digest,
                        status=mapped_status,
                        member=member_val,
                        bundle_root_resolved=bundle_root_resolved,
                        current_site=current_site,
                        size_bytes=witness_size,
                        observed_at=observed_at,
                        resolve_path=False,
                    )
                )
            elif "://" in row.uri:
                scheme = row.uri.split("://", 1)[0]
                if scheme not in tracker.fs.mounts and scheme not in {
                    "workspace",
                    "inputs",
                    "outputs",
                }:
                    artifact_records.append(
                        ByteLocationRecord(
                            digest=entry.digest,
                            uri=row.uri,
                            site=current_site,
                            status=mapped_status,
                            member=member_val,
                            size_bytes=witness_size,
                            observed_at=observed_at,
                        )
                    )

        if not artifact_records:
            fallback_path = resolved_local_path or _resolve_existing_local_path(
                tracker, artifact, rows=rows
            )
            if fallback_path is not None:
                artifact_records.append(
                    _local_path_record(
                        fallback_path,
                        digest=entry.digest,
                        status="active",
                        member=artifact.member or None,
                        bundle_root_resolved=bundle_root_resolved,
                        current_site=current_site,
                    )
                )

        records.extend(artifact_records)

    manifest = RealizationManifest(
        entries=entries,
        scenario=scenario,
        schema_ref=schema_ref,
        meta=meta or {},
    )
    locations = LocationIndex.from_records(records)

    if manifest_out is not None:
        manifest.save(manifest_out)
    if locations_out is not None:
        locations.save(locations_out)

    return manifest, locations
