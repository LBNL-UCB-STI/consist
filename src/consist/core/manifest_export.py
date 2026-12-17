"""Export completed Consist runs as portable ``RealizationManifest`` and ``LocationIndex``."""

from __future__ import annotations

import json
import logging
import stat
from collections import deque
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any, Mapping, Optional, Sequence, Union

from consist.core.tracker_recovery import resolve_verified_local_path
from consist.digest import (
    compute_digest,
    is_non_portable_digest_scheme,
    is_portable_digest_scheme,
)
from consist.location import FileStat
from consist.object_drivers import is_store_artifact
from consist.manifest import (
    ByteLocationRecord,
    LocationIndex,
    LocationStatus,
    ManifestEntry,
    RealizationManifest,
    ReceiptSet,
    ValidationReceipt,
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
    container_identity: Optional[str] = None,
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
        container_identity=container_identity,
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
    keys: Optional[Sequence[str]] = None,
    artifacts: Optional[Mapping[str, "Artifact"]] = None,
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
    receipts_out: Optional[Union[str, Path]] = None,
) -> tuple[RealizationManifest, LocationIndex]:
    """Export a tracked run's outputs as a ``(RealizationManifest, LocationIndex)`` pair.

    Pass ``artifacts`` (mapping role or key names to :class:`Artifact` instances)
    to explicitly select specific step outputs—for example, when multiple steps in
    a scenario emit the same output key with different store ``member`` values.
    """
    run = tracker.get_run(run_id)
    if run is None and tracker.current_consist is not None:
        if tracker.current_consist.run.id == run_id:
            run = tracker.current_consist.run
    if run is None:
        raise ValueError(f"Run {run_id!r} not found.")

    if artifacts is not None:
        if not isinstance(artifacts, Mapping):
            raise ValueError("artifacts must be a mapping of role/key name to Artifact")
        from consist.models.artifact import Artifact

        outputs: dict[str, Artifact] = {}
        for k, art in artifacts.items():
            if not isinstance(k, str) or not k:
                raise ValueError(f"artifacts keys must be non-empty strings, got {k!r}")
            if not isinstance(art, Artifact):
                raise TypeError(
                    f"artifacts[{k!r}] must be an Artifact, got {type(art).__name__}"
                )
            outputs[k] = art
    else:
        outputs = dict(tracker.get_run_outputs(run_id))
        if (
            not outputs
            and tracker.current_consist is not None
            and tracker.current_consist.run.id == run_id
        ):
            outputs = {a.key: a for a in tracker.current_consist.outputs}

    if keys is not None:
        if isinstance(keys, (str, bytes)):
            raise ValueError("keys must be a sequence of artifact keys, not a string")
        missing_keys = [k for k in keys if k not in outputs]
        if missing_keys:
            raise ValueError(
                f"Unknown output key(s) for run {run_id!r}: {missing_keys}"
            )
        outputs = {k: outputs[k] for k in keys}
    elif artifacts is None:
        outputs = {
            k: a
            for k, a in outputs.items()
            if not (
                isinstance(a.meta, Mapping)
                and (
                    a.meta.get("output_set_member") is True
                    or a.meta.get("output_set_manifest") is True
                )
            )
        }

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
    role_artifacts: dict[str, "Artifact"] = {}
    records: list[ByteLocationRecord] = []
    tracked_receipts: list[ValidationReceipt] = []

    for key, artifact in sorted(outputs.items()):
        role = role_map.get(key, key) if role_map is not None else key
        validate_role_name(role)
        if role in entries:
            raise ValueError(
                f"Duplicate manifest role {role!r} produced by role_map for run {run_id!r}"
            )

        rows = rows_by_artifact_id.get(artifact.id, ())
        resolved_local_path: Optional[Path] = None
        art_meta = artifact.meta if isinstance(artifact.meta, Mapping) else {}

        raw_digest = str(artifact.digest) if artifact.digest is not None else None
        digest_trusted = artifact.digest is not None and (
            is_portable_digest_scheme(artifact.digest.scheme)
            or (
                not rehash_non_portable
                and not is_non_portable_digest_scheme(artifact.digest.scheme)
                and art_meta.get("content_identity") == str(artifact.digest)
            )
        )
        if not digest_trusted:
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
            rehash_options: dict[str, Any] = {"hashing_strategy": "full"}
            if is_store_artifact(artifact):
                rehash_options["storage_kind"] = "store"
            if isinstance(art_meta.get("output_set_member_paths"), Mapping):
                rehash_options["member_paths"] = dict(
                    art_meta["output_set_member_paths"]
                )
            computed = compute_digest(
                resolved_local_path,
                driver=artifact.driver,
                member=artifact.member,
                options=rehash_options,
            )
            canonical_digest = str(computed)
            if not is_portable_digest_scheme(computed.scheme):
                raise ValueError(
                    f"Re-hashing artifact {key!r} still produced a non-portable digest: "
                    f"{canonical_digest!r}"
                )
        else:
            canonical_digest = str(artifact.digest)

        kind = manifest_entry_kind_for_digest(canonical_digest, driver=artifact.driver)
        parameters: dict[str, Any] = {}
        if isinstance(art_meta.get("output_set_member_paths"), Mapping):
            parameters["member_paths"] = dict(art_meta["output_set_member_paths"])
        if isinstance(art_meta.get("columns"), (list, tuple)) and all(
            isinstance(col, str) for col in art_meta["columns"]
        ):
            parameters["columns"] = list(art_meta["columns"])
        if isinstance(art_meta.get("policy"), str):
            parameters["policy"] = art_meta["policy"]
        elif isinstance(
            art_meta.get("logical_profile"), str
        ) and canonical_digest.startswith("logical_matrices_"):
            parameters["policy"] = art_meta["logical_profile"]
        if isinstance(art_meta.get("matrix_name"), str):
            parameters["matrix_name"] = art_meta["matrix_name"]
        if artifact.member and kind != "table":
            parameters["member"] = artifact.member

        role_class = role_classes.get(role) if role_classes is not None else None

        entry = ManifestEntry(
            kind=kind,
            digest=canonical_digest,
            role_class=role_class,
            parameters=parameters,
        )
        entries[role] = entry
        role_artifacts[role] = artifact

        container_identity = (
            art_meta["container_identity"]
            if isinstance(art_meta.get("container_identity"), str)
            and art_meta["container_identity"]
            else None
        )

        artifact_records: list[ByteLocationRecord] = []
        for row in rows:
            mapped_status = _map_location_status(row.status)
            coord = tracker.location_resolver.resolve_primary_coordinate(row, artifact)
            row_container_identity = (
                container_identity
                if (row.artifact_id is None or row.artifact_id == artifact.id)
                else None
            )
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
                        container_identity=row_container_identity,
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
                    remote_site = (
                        scheme.lower() if scheme.lower() != "file" else current_site
                    )
                    artifact_records.append(
                        ByteLocationRecord(
                            digest=entry.digest,
                            uri=row.uri,
                            site=remote_site,
                            status=mapped_status,
                            container_identity=row_container_identity,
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
                        container_identity=container_identity,
                    )
                )

        records.extend(artifact_records)
        if receipts_out is not None:
            loc_checked = (
                artifact_records[0].uri if artifact_records else (artifact.uri or None)
            )
            tracked_receipts.append(
                ValidationReceipt(
                    role=role,
                    kind=entry.kind,
                    digest=entry.digest,
                    lineage="tracked",
                    ok=True,
                    verifier="consist.tracker",
                    location_checked=loc_checked,
                    details={"run_id": run_id},
                )
            )

    source_manifest_digests: list[str] = []

    def _collect_manifest_inputs(meta_obj: Any) -> None:
        if not isinstance(meta_obj, Mapping):
            return
        raw_inputs = meta_obj.get("manifest_inputs")
        if not isinstance(raw_inputs, Sequence) or isinstance(raw_inputs, (str, bytes)):
            return
        for item in raw_inputs:
            if not isinstance(item, Mapping):
                continue
            src = item.get("source_manifest_digest")
            if isinstance(src, str) and src and src not in source_manifest_digests:
                source_manifest_digests.append(src)

    _collect_manifest_inputs(run.meta)

    if tracker.db is not None:
        child_meta_rows = tracker.db.fetchall(
            "SELECT r.meta FROM run r WHERE r.parent_run_id = ?",
            [run_id],
        )
        for (raw_meta_json,) in child_meta_rows:
            if isinstance(raw_meta_json, str) and raw_meta_json:
                try:
                    parsed_meta = json.loads(raw_meta_json)
                except ValueError:
                    continue
                _collect_manifest_inputs(parsed_meta)
            elif isinstance(raw_meta_json, Mapping):
                _collect_manifest_inputs(raw_meta_json)

    if tracker.db is not None and role_artifacts:
        artifact_id_to_role = {str(art.id): r for r, art in role_artifacts.items()}
        link_rows = tracker.db.fetchall(
            "SELECT l.run_id, l.artifact_id, l.direction "
            "FROM run_artifact_link l "
            "JOIN run r ON r.id = l.run_id "
            "WHERE r.parent_run_id = ?",
            [run_id],
        )
        step_inputs_by_run: dict[str, set[str]] = {}
        step_outputs_by_run: dict[str, set[str]] = {}
        for child_run_id, artifact_id, direction in link_rows:
            rid = str(child_run_id)
            aid = str(artifact_id)
            if direction == "input":
                step_inputs_by_run.setdefault(rid, set()).add(aid)
            elif direction == "output":
                step_outputs_by_run.setdefault(rid, set()).add(aid)

        deps_by_aid: dict[str, set[str]] = {}
        for rid, out_aids in step_outputs_by_run.items():
            in_aids = step_inputs_by_run.get(rid)
            if not in_aids:
                continue
            for out_aid in out_aids:
                deps = in_aids - {out_aid}
                if deps:
                    deps_by_aid.setdefault(out_aid, set()).update(deps)

        # Link parent output_set artifacts to their member artifacts so lineage
        # traverses through filtered output_set_member rows.
        child_or_role_ids = list(set(deps_by_aid) | set(artifact_id_to_role))
        role_ids = list(artifact_id_to_role)
        parent_rows = tracker.db.fetchall(
            "SELECT id, parent_artifact_id FROM artifact "
            "WHERE parent_artifact_id IS NOT NULL "
            "AND ("
            "  id IN (SELECT CAST(UNNEST(?) AS UUID)) "
            "  OR parent_artifact_id IN (SELECT CAST(UNNEST(?) AS UUID))"
            ")",
            [child_or_role_ids, role_ids],
        )
        for child_aid, parent_aid in parent_rows:
            c_str = str(child_aid)
            p_str = str(parent_aid)
            if c_str != p_str and (
                c_str in deps_by_aid
                or p_str in artifact_id_to_role
                or c_str in artifact_id_to_role
            ):
                deps_by_aid.setdefault(p_str, set()).add(c_str)

        raw_derived: dict[str, set[str]] = {}
        for out_aid, out_role in artifact_id_to_role.items():
            visited: set[str] = {out_aid}
            queue: deque[str] = deque(deps_by_aid.get(out_aid, ()))
            while queue:
                cur = queue.popleft()
                if cur in visited:
                    continue
                visited.add(cur)
                dep_role = artifact_id_to_role.get(cur)
                if dep_role is not None:
                    if dep_role != out_role:
                        raw_derived.setdefault(out_role, set()).add(dep_role)
                    continue
                for nxt in deps_by_aid.get(cur, ()):
                    if nxt not in visited:
                        queue.append(nxt)

        # Break any cycles (e.g. from converged feedback loops) safely.
        accepted_deps: dict[str, set[str]] = {}

        def _reaches(start: str, target: str) -> bool:
            seen: set[str] = set()
            q: deque[str] = deque([start])
            while q:
                node = q.popleft()
                if node == target:
                    return True
                if node in seen:
                    continue
                seen.add(node)
                q.extend(accepted_deps.get(node, ()))
            return False

        for role_name in sorted(raw_derived):
            safe_deps: list[str] = []
            for dep in sorted(raw_derived[role_name]):
                if _reaches(dep, role_name):
                    logging.warning(
                        "[Consist Warning] Dropping cyclic derived_from edge %r <- %r "
                        "during export_run_manifest(%r).",
                        role_name,
                        dep,
                        run_id,
                    )
                    continue
                accepted_deps.setdefault(role_name, set()).add(dep)
                safe_deps.append(dep)
            if safe_deps:
                entries[role_name] = replace(
                    entries[role_name], derived_from=tuple(safe_deps)
                )

    export_meta: dict[str, Any] = dict(meta) if meta is not None else {}
    if source_manifest_digests:
        if (
            len(source_manifest_digests) == 1
            and "source_manifest_digest" not in export_meta
        ):
            export_meta["source_manifest_digest"] = source_manifest_digests[0]
        elif (
            len(source_manifest_digests) > 1
            and "source_manifest_digests" not in export_meta
        ):
            export_meta["source_manifest_digests"] = list(source_manifest_digests)

    manifest = RealizationManifest(
        entries=entries,
        scenario=scenario,
        schema_ref=schema_ref,
        meta=export_meta,
    )
    locations = LocationIndex.from_records(records)

    if manifest_out is not None:
        manifest.save(manifest_out)
    if locations_out is not None:
        locations.save(locations_out)
    if receipts_out is not None:
        ReceiptSet(
            manifest_digest=manifest.canonical_digest,
            receipts=tuple(tracked_receipts),
        ).save(receipts_out)

    return manifest, locations
