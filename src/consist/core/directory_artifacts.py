"""Identity and verification helpers for immutable directory artifacts."""

from __future__ import annotations

import logging
import os
import shutil
import tempfile
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from consist.core.fs import MaterializeCopyMode, copy_file_fast
from consist.digest import (
    _MANIFEST_VERSION,
    _SHAPEFILE_REQUIRED_SUFFIXES,
    _normalize_manifest_relative_path as _normalize_relative_path,
    _resolve_manifest_root,
    build_manifest_v1,
    build_shapefile_manifest_v1,
    bypass_digest_cache,
    canonical_json_sha256,
    is_shapefile_sidecar_filename,
)

if TYPE_CHECKING:
    from consist.models.artifact import Artifact


def build_directory_manifest(root: Path) -> dict[str, Any]:
    """Build a deterministic manifest for a regular-file directory tree."""
    return build_manifest_v1(root)


def build_shapefile_bundle_manifest(shapefile: Path) -> dict[str, Any]:
    """Build an immutable manifest for one Shapefile and all its sidecars."""
    return build_shapefile_manifest_v1(shapefile)


def validate_shapefile_bundle_root(
    root: Path,
    shapefile_name: str,
    manifest: Mapping[str, Any],
    *,
    require_clean_root: bool = False,
) -> None:
    """Raise unless a bundle root exactly matches a persisted Shapefile manifest."""
    normalized_manifest = validate_directory_manifest(manifest)
    raw_root = Path(root).expanduser()
    if (raw_root / shapefile_name).is_symlink():
        raise ValueError(
            f"shapefile bundle cannot contain a symlink: {raw_root / shapefile_name}"
        )
    root_path = raw_root.resolve()
    expected_entries = _validate_shapefile_bundle_manifest(
        shapefile_name,
        normalized_manifest,
    )
    if not root_path.is_dir():
        raise ValueError(f"shapefile bundle root must be a directory: {root_path}")
    with bypass_digest_cache():
        actual_entries = build_shapefile_manifest_v1(root_path / shapefile_name)[
            "entries"
        ]
    _validate_exact_file_entries(
        expected_entries, actual_entries, label="shapefile bundle"
    )
    if require_clean_root:
        expected_names = {entry["path"] for entry in expected_entries}
        with os.scandir(root_path) as scan:
            extra_names = sorted(
                entry.name for entry in scan if entry.name not in expected_names
            )
        if extra_names:
            raise ValueError(
                "shapefile bundle contains unexpected member(s): "
                + ", ".join(extra_names)
            )


def materialize_shapefile_bundle(
    source_root: Path,
    destination_root: Path,
    shapefile_name: str,
    manifest: Mapping[str, Any],
    *,
    preserve_existing: bool,
    copy_mode: MaterializeCopyMode = "auto",
    allow_hardlink: bool = False,
) -> bool:
    """Atomically copy a verified Shapefile bundle into a clean bundle root.

    Returns ``True`` when a staged bundle is published and ``False`` when an
    exact pre-existing bundle is retained.
    """
    normalized_manifest = validate_directory_manifest(manifest)
    raw_source_root = Path(source_root).expanduser()
    if (raw_source_root / shapefile_name).is_symlink():
        raise ValueError(
            f"shapefile bundle cannot contain a symlink: {raw_source_root / shapefile_name}"
        )
    source_root_path = raw_source_root.resolve()
    destination_root_path = Path(destination_root)
    if validate_shapefile_bundle_destination(
        destination_root_path,
        shapefile_name,
        normalized_manifest,
        preserve_existing=preserve_existing,
    ):
        return False
    validate_shapefile_bundle_root(
        source_root_path,
        shapefile_name,
        normalized_manifest,
    )

    destination_root_path.parent.mkdir(parents=True, exist_ok=True)
    staging_parent = Path(
        tempfile.mkdtemp(
            dir=str(destination_root_path.parent),
            prefix=f".consist-shapefile-{destination_root_path.name}-",
        )
    )
    staging = staging_parent / "payload"
    try:
        staging.mkdir()
        for entry in normalized_manifest["entries"]:
            copy_file_fast(
                source_root_path / entry["path"],
                staging / entry["path"],
                copy_mode=copy_mode,
                allow_hardlink=allow_hardlink,
                copy_fallback=shutil.copy2,
            )
        validate_shapefile_bundle_root(
            staging,
            shapefile_name,
            normalized_manifest,
            require_clean_root=True,
        )
        validate_shapefile_bundle_root(
            source_root_path,
            shapefile_name,
            normalized_manifest,
        )
        if destination_root_path.is_symlink():
            raise ValueError(
                "shapefile bundle destination cannot be a symlink: "
                f"{destination_root_path}"
            )
        if destination_root_path.exists():
            raise FileExistsError(
                f"shapefile bundle destination already exists: {destination_root_path}"
            )
        os.rename(staging, destination_root_path)
        return True
    finally:
        shutil.rmtree(staging_parent, ignore_errors=True)


def validate_shapefile_bundle_destination(
    destination_root: Path,
    shapefile_name: str,
    manifest: Mapping[str, Any],
    *,
    preserve_existing: bool,
) -> bool:
    """Validate a requested Shapefile bundle root before source bytes are needed."""
    destination_root_path = _resolve_manifest_root(
        destination_root, label="shapefile bundle destination"
    )
    if not destination_root_path.exists():
        return False
    if not destination_root_path.is_dir():
        raise ValueError(
            f"shapefile bundle destination type mismatch: {destination_root_path}"
        )
    if not preserve_existing:
        raise ValueError(
            "shapefile bundle hydration requires a clean destination when "
            "preserve_existing=False"
        )
    validate_shapefile_bundle_root(
        destination_root_path,
        shapefile_name,
        manifest,
        require_clean_root=True,
    )
    return True


def is_directory_artifact(artifact: Artifact) -> bool:
    """Return whether ``artifact`` carries immutable directory-artifact metadata."""
    meta = artifact.meta if isinstance(artifact.meta, Mapping) else {}
    return meta.get("directory_artifact") is True


def is_file_bundle_artifact(artifact: Artifact) -> bool:
    """Return whether ``artifact`` represents a multi-file sidecar bundle."""
    meta = artifact.meta if isinstance(artifact.meta, Mapping) else {}
    return (
        meta.get("file_bundle_artifact") is True
        or meta.get("file_bundle") == "shapefile"
    )


def file_bundle_entry_name(
    artifact: Artifact,
    *,
    fallback: str | None = None,
) -> str | None:
    """Return a validated single-segment bundle entry filename if present."""
    meta = artifact.meta if isinstance(artifact.meta, Mapping) else {}
    entry = meta.get("file_bundle_entry")
    if isinstance(entry, str) and entry and Path(entry).name == entry:
        return entry
    return fallback


def resolve_file_bundle_root(path: str | Path) -> Path:
    """Return the enclosing directory for a file-bundle source or target path."""
    candidate = Path(path)
    return candidate if candidate.is_dir() else candidate.parent


def resolve_artifact_entry_path(
    artifact: Artifact,
    target_path: str | Path,
) -> str:
    """Return the resolved runtime ``abs_path`` for ``artifact`` at ``target_path``.

    When a file-bundle artifact is materialized or archived into a bundle
    directory ``target_path``, returns the resolved path of the primary entry
    file inside that directory.
    """
    resolved = Path(target_path).resolve()
    if is_file_bundle_artifact(artifact) and resolved.is_dir():
        entry = file_bundle_entry_name(artifact)
        if entry is not None:
            return str((resolved / entry).resolve())
    return str(resolved)


def directory_allows_extra_files(artifact: Artifact) -> bool:
    """Return whether ``artifact`` allows extra unrecorded entries in its directory tree."""
    meta = artifact.meta if isinstance(artifact.meta, Mapping) else {}
    return meta.get("directory_allow_extra_files") is True


def validate_directory_tree(
    root: Path,
    manifest: Mapping[str, Any],
    *,
    allow_extra_files: bool = False,
) -> None:
    """Raise when ``root`` does not satisfy ``manifest``."""
    expected_entries = _validate_manifest(manifest)
    with bypass_digest_cache():
        actual = build_directory_manifest(root)
    actual_entries = actual["entries"]
    expected_by_path = {entry["path"]: entry for entry in expected_entries}
    actual_by_path = {entry["path"]: entry for entry in actual_entries}

    missing = sorted(set(expected_by_path) - set(actual_by_path))
    if missing:
        raise ValueError(
            "directory artifact is missing expected member(s): " + ", ".join(missing)
        )
    if not allow_extra_files:
        extra = sorted(set(actual_by_path) - set(expected_by_path))
        if extra:
            raise ValueError(
                "directory artifact contains unexpected member(s): " + ", ".join(extra)
            )
    for path in sorted(expected_by_path):
        expected = expected_by_path[path]
        actual_entry = actual_by_path[path]
        if expected["kind"] != actual_entry["kind"]:
            raise ValueError(f"directory artifact member type mismatch: {path}")
        if expected["kind"] == "file":
            if expected["sha256"] != actual_entry["sha256"]:
                raise ValueError(f"directory artifact file hash mismatch: {path}")
            if expected["size"] != actual_entry["size"]:
                raise ValueError(f"directory artifact file size mismatch: {path}")

    expected_identity = {"version": _MANIFEST_VERSION, "entries": expected_entries}
    if manifest["tree_hash"] != canonical_json_sha256(expected_identity):
        raise ValueError("directory artifact manifest tree hash is invalid")


def validate_directory_manifest(manifest: Mapping[str, Any]) -> dict[str, Any]:
    """Validate and normalize a persisted directory-artifact manifest."""
    entries = _validate_manifest(manifest)
    identity = {"version": _MANIFEST_VERSION, "entries": entries}
    if manifest.get("tree_hash") != canonical_json_sha256(identity):
        raise ValueError("directory artifact manifest tree hash is invalid")
    return {**identity, "tree_hash": manifest["tree_hash"]}


def get_validated_directory_manifest(artifact: Artifact) -> dict[str, Any] | None:
    """Return normalized directory manifest if ``artifact`` carries one."""
    meta = artifact.meta if isinstance(artifact.meta, Mapping) else {}
    raw_manifest = meta.get("directory_manifest")
    if raw_manifest is None:
        if meta.get("directory_artifact") is True:
            raise ValueError("directory artifact is missing a valid directory_manifest")
        return None
    if not isinstance(raw_manifest, Mapping):
        raise ValueError("directory artifact is missing a valid directory_manifest")
    normalized = validate_directory_manifest(raw_manifest)
    if artifact.digest is not None and (
        artifact.digest.scheme != "dir_manifest_v1:sha256"
        or artifact.digest.hex != normalized["tree_hash"]
    ):
        raise ValueError(
            "directory artifact digest does not match directory_manifest.tree_hash"
        )
    return normalized


def require_directory_artifact_manifest(artifact: Artifact) -> dict[str, Any]:
    """Return validated directory manifest for ``artifact`` or raise ``ValueError``."""
    meta = artifact.meta if isinstance(artifact.meta, Mapping) else {}
    manifest = meta.get("directory_manifest")
    if not isinstance(manifest, Mapping):
        raise ValueError(
            f"directory artifact {artifact.key!r} has no persisted manifest"
        )
    normalized = validate_directory_manifest(manifest)
    if (
        artifact.digest is None
        or artifact.digest.scheme != "dir_manifest_v1:sha256"
        or artifact.digest.hex != normalized["tree_hash"]
    ):
        raise ValueError(
            f"directory artifact {artifact.key!r} manifest does not match artifact identity"
        )
    return normalized


def require_shapefile_bundle_metadata(
    artifact: Artifact,
    *,
    fallback_uri_name: bool = False,
) -> tuple[str, dict[str, Any]]:
    """Return validated ``(entry_name, manifest)`` for a Shapefile bundle artifact."""
    meta = artifact.meta if isinstance(artifact.meta, Mapping) else {}
    fallback: str | None = None
    if fallback_uri_name:
        uri = artifact.uri or ""
        uri_path = uri.split("://", 1)[-1] if "://" in uri else uri
        fallback = Path(uri_path).name or None
    entry = file_bundle_entry_name(artifact, fallback=fallback)
    if entry is None:
        raise ValueError(
            f"shapefile bundle artifact {artifact.key!r} has no valid entry"
        )
    manifest = (
        meta.get("file_bundle_manifest") or meta.get("directory_manifest")
        if fallback_uri_name
        else meta.get("file_bundle_manifest")
    )
    if not isinstance(manifest, Mapping):
        raise ValueError(f"shapefile bundle artifact {artifact.key!r} has no manifest")
    normalized = validate_directory_manifest(manifest)
    if (
        artifact.digest is None
        or artifact.digest.scheme != "dir_manifest_v1:sha256"
        or artifact.digest.hex != normalized["tree_hash"]
    ):
        raise ValueError(
            f"shapefile bundle artifact {artifact.key!r} manifest does not match artifact identity"
        )
    return entry, normalized


def is_valid_directory_artifact_tree(path: Path, artifact: Artifact) -> bool | None:
    """Validate ``path`` against ``artifact``'s directory manifest, if present.

    Returns:
      - ``None`` if ``artifact`` does not use ``directory_manifest`` validation.
      - ``True`` if ``path`` exists and strictly satisfies ``validate_directory_tree``.
      - ``False`` if ``artifact`` is a manifest-backed directory artifact and ``path``
        is missing, corrupted, contains extra/missing entries or symlinks, or has an
        invalid manifest.
    """
    meta = artifact.meta if isinstance(artifact.meta, Mapping) else {}
    if meta.get("directory_artifact") is True and "directory_manifest" not in meta:
        return False
    try:
        manifest = get_validated_directory_manifest(artifact)
    except ValueError:
        return False
    if manifest is None:
        return None
    try:
        validate_directory_tree(
            Path(path),
            manifest,
            allow_extra_files=directory_allows_extra_files(artifact),
        )
    except (OSError, ValueError):
        return False
    return True


def is_valid_shapefile_bundle_source(path: Path, artifact: Artifact) -> bool | None:
    """Validate ``path`` against ``artifact``'s Shapefile bundle manifest, if present.

    Returns:
      - ``None`` if ``artifact`` is not a file-bundle artifact.
      - ``True`` if ``path`` resolves to a bundle root that satisfies
        ``validate_shapefile_bundle_root``.
      - ``False`` if ``artifact`` is a file-bundle artifact and ``path`` is
        missing, corrupted, contains missing/duplicate sidecars or symlinks,
        or has invalid bundle metadata.
    """
    if not is_file_bundle_artifact(artifact):
        return None
    try:
        entry, manifest = require_shapefile_bundle_metadata(
            artifact, fallback_uri_name=True
        )
        bundle_root = resolve_file_bundle_root(Path(path))
        validate_shapefile_bundle_root(
            bundle_root,
            entry,
            manifest,
            require_clean_root=False,
        )
    except (OSError, ValueError):
        return False
    return True


def _inspect_existing_directory_destination(
    destination_path: Path,
    normalized_manifest: Mapping[str, Any],
    *,
    allow_extra_files: bool,
) -> list[dict[str, Any]]:
    """Validate existing entries in ``destination_path`` and return missing manifest entries."""
    expected_entries = normalized_manifest["entries"]
    with bypass_digest_cache():
        actual = build_directory_manifest(destination_path)
    actual_entries = actual["entries"]
    expected_by_path = {entry["path"]: entry for entry in expected_entries}
    actual_by_path = {entry["path"]: entry for entry in actual_entries}

    if not allow_extra_files:
        extra = sorted(set(actual_by_path) - set(expected_by_path))
        if extra:
            raise ValueError(
                "directory artifact contains unexpected member(s): " + ", ".join(extra)
            )
    for path in sorted(actual_by_path):
        expected = expected_by_path.get(path)
        if expected is None:
            continue
        actual_entry = actual_by_path[path]
        if expected["kind"] != actual_entry["kind"]:
            raise ValueError(f"directory artifact member type mismatch: {path}")
        if expected["kind"] == "file":
            if expected["sha256"] != actual_entry["sha256"]:
                raise ValueError(f"directory artifact file hash mismatch: {path}")
            if expected["size"] != actual_entry["size"]:
                raise ValueError(f"directory artifact file size mismatch: {path}")

    return [entry for entry in expected_entries if entry["path"] not in actual_by_path]


def _mkdir_with_tracking(target_dir: Path, created_dirs: list[Path]) -> None:
    """Create missing directories along ``target_dir`` and record them in ``created_dirs``."""
    missing_parents: list[Path] = []
    current = target_dir
    while not current.exists():
        missing_parents.append(current)
        parent = current.parent
        if parent == current:
            break
        current = parent
    for directory in reversed(missing_parents):
        directory.mkdir()
        created_dirs.append(directory)


@dataclass(frozen=True)
class PublishedDirectoryTree:
    """Published directory tree state used for rollback on post-copy failures."""

    published: bool
    created_root: bool = False
    created_files: tuple[Path, ...] = ()
    created_directories: tuple[Path, ...] = ()


def rollback_published_directory_tree(
    destination: Path,
    published: PublishedDirectoryTree,
) -> None:
    """Rollback directory tree files and directories published before failure."""
    if not published.published:
        return
    if published.created_root:
        if destination.exists() and not destination.is_symlink():
            shutil.rmtree(destination)
        return
    for file_path in reversed(published.created_files):
        try:
            file_path.unlink(missing_ok=True)
        except OSError:
            pass
    for dir_path in sorted(
        published.created_directories,
        key=lambda path: len(path.parts),
        reverse=True,
    ):
        try:
            dir_path.rmdir()
        except OSError:
            pass


def materialize_directory_tree_with_rollback_info(
    source: Path,
    destination: Path,
    manifest: Mapping[str, Any],
    *,
    preserve_existing: bool,
    allow_extra_files: bool = False,
    copy_mode: MaterializeCopyMode = "auto",
    allow_hardlink: bool = False,
    validate: bool = True,
) -> PublishedDirectoryTree:
    """Copy a verified directory tree into an exact destination atomically.

    Returns a ``PublishedDirectoryTree`` describing whether bytes were published
    and which files/directories were newly created so callers can safely roll
    back without destroying pre-existing files.
    """
    normalized_manifest = validate_directory_manifest(manifest)
    source_path = _resolve_manifest_root(source, label="source")
    destination_path = _resolve_manifest_root(destination, label="destination")
    if destination_path.exists():
        if not destination_path.is_dir():
            raise ValueError(
                f"directory artifact destination type mismatch: {destination_path}"
            )
        if not preserve_existing:
            raise ValueError(
                "directory artifact hydration requires a clean destination when "
                "preserve_existing=False"
            )
        missing_entries = _inspect_existing_directory_destination(
            destination_path,
            normalized_manifest,
            allow_extra_files=allow_extra_files,
        )
        if not missing_entries:
            return PublishedDirectoryTree(published=False)

        if validate:
            validate_directory_tree(
                source_path,
                normalized_manifest,
                allow_extra_files=allow_extra_files,
            )
        created_files: list[Path] = []
        created_dirs: list[Path] = []
        try:
            for entry in missing_entries:
                target = destination_path / entry["path"]
                if entry["kind"] == "directory":
                    _mkdir_with_tracking(target, created_dirs)
                else:
                    _mkdir_with_tracking(target.parent, created_dirs)
                    copy_file_fast(
                        source_path / entry["path"],
                        target,
                        copy_mode=copy_mode,
                        allow_hardlink=allow_hardlink,
                        copy_fallback=shutil.copy2,
                    )
                    created_files.append(target)
                    logging.debug(
                        "[Consist] Staged directory entry %s (%d bytes)",
                        entry["path"],
                        entry.get("size", 0),
                    )
            if validate:
                validate_directory_tree(
                    source_path,
                    normalized_manifest,
                    allow_extra_files=allow_extra_files,
                )
                validate_directory_tree(
                    destination_path,
                    normalized_manifest,
                    allow_extra_files=allow_extra_files,
                )
            return PublishedDirectoryTree(
                published=True,
                created_root=False,
                created_files=tuple(created_files),
                created_directories=tuple(created_dirs),
            )
        except Exception:
            rollback_published_directory_tree(
                destination_path,
                PublishedDirectoryTree(
                    published=True,
                    created_root=False,
                    created_files=tuple(created_files),
                    created_directories=tuple(created_dirs),
                ),
            )
            raise

    if validate:
        validate_directory_tree(
            source_path,
            normalized_manifest,
            allow_extra_files=allow_extra_files,
        )

    destination_path.parent.mkdir(parents=True, exist_ok=True)
    staging_root = Path(
        tempfile.mkdtemp(
            dir=str(destination_path.parent),
            prefix=f".consist-directory-{destination_path.name}-",
        )
    )
    staging = staging_root / "payload"
    try:
        staging.mkdir()
        for entry in normalized_manifest["entries"]:
            target = staging / entry["path"]
            if entry["kind"] == "directory":
                target.mkdir()
            else:
                target.parent.mkdir(parents=True, exist_ok=True)
                copy_file_fast(
                    source_path / entry["path"],
                    target,
                    copy_mode=copy_mode,
                    allow_hardlink=allow_hardlink,
                    copy_fallback=shutil.copy2,
                )
        if validate:
            validate_directory_tree(
                source_path,
                normalized_manifest,
                allow_extra_files=allow_extra_files,
            )
            validate_directory_tree(staging, normalized_manifest)
        if destination_path.is_symlink():
            raise ValueError(
                f"directory artifact destination cannot be a symlink: {destination_path}"
            )
        if destination_path.exists():
            raise FileExistsError(
                f"directory artifact destination already exists: {destination_path}"
            )
        os.rename(staging, destination_path)
        return PublishedDirectoryTree(
            published=True,
            created_root=True,
        )
    finally:
        shutil.rmtree(staging_root, ignore_errors=True)


def materialize_directory_tree(
    source: Path,
    destination: Path,
    manifest: Mapping[str, Any],
    *,
    preserve_existing: bool,
    allow_extra_files: bool = False,
    copy_mode: MaterializeCopyMode = "auto",
    allow_hardlink: bool = False,
    validate: bool = True,
) -> bool:
    """Copy a verified directory tree into an exact destination atomically.

    Returns ``True`` when a new destination is published (or a partially
    populated destination is completed) and ``False`` when an existing,
    already-verified destination is preserved.
    """
    return materialize_directory_tree_with_rollback_info(
        source,
        destination,
        manifest,
        preserve_existing=preserve_existing,
        allow_extra_files=allow_extra_files,
        copy_mode=copy_mode,
        allow_hardlink=allow_hardlink,
        validate=validate,
    ).published


def validate_directory_destination(
    destination: Path,
    manifest: Mapping[str, Any],
    *,
    preserve_existing: bool,
    allow_extra_files: bool = False,
) -> bool:
    """Validate an exact directory destination before source bytes are needed.

    Returns ``True`` when an existing destination already contains all manifest
    entries with matching digests and may be retained without copying. Returns
    ``False`` when the destination does not yet exist or is only partially
    populated with valid manifest entries. Unsafe or conflicting destinations
    raise ``ValueError``.
    """
    normalized_manifest = validate_directory_manifest(manifest)
    destination_path = _resolve_manifest_root(destination, label="destination")
    if not destination_path.exists():
        return False
    if not destination_path.is_dir():
        raise ValueError(
            f"directory artifact destination type mismatch: {destination_path}"
        )
    if not preserve_existing:
        raise ValueError(
            "directory artifact hydration requires a clean destination when "
            "preserve_existing=False"
        )
    missing_entries = _inspect_existing_directory_destination(
        destination_path,
        normalized_manifest,
        allow_extra_files=allow_extra_files,
    )
    return not missing_entries


def _validate_shapefile_bundle_manifest(
    shapefile_name: str,
    manifest: Mapping[str, Any],
) -> list[dict[str, Any]]:
    """Return manifest entries after enforcing the flat Shapefile bundle shape."""
    if Path(shapefile_name).name != shapefile_name:
        raise ValueError(f"unsafe shapefile bundle entry name: {shapefile_name}")
    shapefile_path = Path(shapefile_name)
    if shapefile_path.suffix.lower() != ".shp":
        raise ValueError(f"shapefile bundle entry must end in .shp: {shapefile_name}")
    entries = _validate_manifest(manifest)
    required_counts = {suffix: 0 for suffix in _SHAPEFILE_REQUIRED_SUFFIXES}
    for entry in entries:
        path = entry["path"]
        if (
            entry["kind"] != "file"
            or "/" in path
            or not is_shapefile_sidecar_filename(path, shapefile_path.stem)
        ):
            raise ValueError("shapefile bundle manifest has invalid member layout")
        suffix = Path(path).suffix.lower()
        if suffix in required_counts:
            required_counts[suffix] += 1
    missing = sorted(suffix for suffix, count in required_counts.items() if count == 0)
    duplicates = sorted(
        suffix for suffix, count in required_counts.items() if count > 1
    )
    if missing or duplicates:
        detail = []
        if missing:
            detail.append("missing " + ", ".join(missing))
        if duplicates:
            detail.append("duplicate " + ", ".join(duplicates))
        raise ValueError("shapefile bundle manifest has " + "; ".join(detail))
    return entries


def _validate_exact_file_entries(
    expected_entries: Sequence[Mapping[str, Any]],
    actual_entries: Sequence[Mapping[str, Any]],
    *,
    label: str,
) -> None:
    """Raise unless two flat regular-file manifests contain the same bytes."""
    expected_by_path = {entry["path"]: entry for entry in expected_entries}
    actual_by_path = {entry["path"]: entry for entry in actual_entries}
    missing = sorted(set(expected_by_path) - set(actual_by_path))
    if missing:
        raise ValueError(
            f"{label} is missing expected member(s): " + ", ".join(missing)
        )
    extra = sorted(set(actual_by_path) - set(expected_by_path))
    if extra:
        raise ValueError(f"{label} contains unexpected member(s): " + ", ".join(extra))
    for path in sorted(expected_by_path):
        expected = expected_by_path[path]
        actual = actual_by_path[path]
        if expected["sha256"] != actual["sha256"]:
            raise ValueError(f"{label} file hash mismatch: {path}")
        if expected["size"] != actual["size"]:
            raise ValueError(f"{label} file size mismatch: {path}")


def _validate_manifest(manifest: Mapping[str, Any]) -> list[dict[str, Any]]:
    if manifest.get("version") != _MANIFEST_VERSION:
        raise ValueError("unsupported directory artifact manifest version")
    tree_hash = manifest.get("tree_hash")
    if not isinstance(tree_hash, str) or not tree_hash:
        raise ValueError("directory artifact manifest is missing tree_hash")
    raw_entries = manifest.get("entries")
    if not isinstance(raw_entries, Sequence) or isinstance(raw_entries, str):
        raise ValueError("directory artifact manifest entries must be a sequence")

    entries: list[dict[str, Any]] = []
    seen_paths: set[str] = set()
    for raw_entry in raw_entries:
        if not isinstance(raw_entry, Mapping):
            raise ValueError("directory artifact manifest entry must be a mapping")
        kind = raw_entry.get("kind")
        path = raw_entry.get("path")
        if kind not in {"directory", "file"} or not isinstance(path, str):
            raise ValueError("directory artifact manifest entry is invalid")
        normalized_path = _normalize_relative_path(path)
        if normalized_path in seen_paths:
            raise ValueError(
                f"directory artifact manifest has duplicate member: {normalized_path}"
            )
        seen_paths.add(normalized_path)
        entry: dict[str, Any] = {"kind": kind, "path": normalized_path}
        if kind == "file":
            sha256 = raw_entry.get("sha256")
            size = raw_entry.get("size")
            if not isinstance(sha256, str) or not sha256:
                raise ValueError(
                    f"directory artifact manifest file is missing sha256: {normalized_path}"
                )
            if not isinstance(size, int) or size < 0:
                raise ValueError(
                    f"directory artifact manifest file has invalid size: {normalized_path}"
                )
            entry.update(sha256=sha256, size=size)
        entries.append(entry)
    normalized_entries = sorted(
        entries, key=lambda entry: (entry["path"], entry["kind"])
    )
    entries_by_path = {entry["path"]: entry for entry in normalized_entries}
    for entry in normalized_entries:
        parent = Path(entry["path"]).parent
        while parent != Path("."):
            parent_entry = entries_by_path.get(parent.as_posix())
            if parent_entry is None:
                raise ValueError(
                    "directory artifact manifest is missing parent directory: "
                    f"{parent.as_posix()}"
                )
            if parent_entry["kind"] != "directory":
                raise ValueError(
                    "directory artifact manifest has conflicting parent/member paths: "
                    f"{parent.as_posix()} and {entry['path']}"
                )
            parent = parent.parent
    return normalized_entries
