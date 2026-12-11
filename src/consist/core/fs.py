import ctypes
import errno
import functools
import hashlib
import os
import shutil
import stat
import sys
import time
from collections.abc import Mapping, Sequence
from pathlib import Path, PurePosixPath
from typing import Any, Dict, Literal, Optional, Union, cast
from typing_extensions import Protocol, runtime_checkable

from consist.location import (
    ArtifactLocationRow,
    LocationSite,
    LocationStatus,
    TranslatedCoordinate,
    Witness,
    capture_witness,
    rejected_coordinate,
    unmounted_coordinate,
    workspace_mount_instance_id,
)
from consist.models.artifact import Artifact
from consist.models.run import Run
from consist.object_drivers import get_artifact_storage_capabilities

_REMOTE_URI_SCHEMES = frozenset(
    {
        "s3",
        "s3a",
        "s3n",
        "gs",
        "gcs",
        "abfs",
        "abfss",
        "az",
        "http",
        "https",
        "ftp",
        "ftps",
        "hdfs",
        "webhdfs",
    }
)
_LOCAL_URI_SCHEMES = frozenset({"file", "workspace", "runs"})


@runtime_checkable
class _RemoteUriTrackerContext(Protocol):
    @property
    def mounts(self) -> Mapping[str, Any]: ...

    @property
    def location_resolver(self) -> Any: ...


def is_remote_uri(
    uri: Optional[str],
    *,
    artifact: Any = None,
    tracker: Optional[_RemoteUriTrackerContext] = None,
) -> bool:
    """Return ``True`` when ``uri`` uses a known remote object-store/network scheme."""
    if not isinstance(uri, str) or "://" not in uri:
        return False
    scheme = uri.split("://", 1)[0].strip().lower()
    if not scheme or scheme in _LOCAL_URI_SCHEMES:
        return False
    if artifact is not None and isinstance(artifact.meta, Mapping):
        mount_scheme = artifact.meta.get("mount_scheme")
        if isinstance(mount_scheme, str) and mount_scheme.strip().lower() == scheme:
            return False
    if tracker is not None:
        if scheme in tracker.mounts:
            return False
        resolver = tracker.location_resolver
        if resolver is not None:
            try:
                if resolver.get_historical_mount_roots(scheme):
                    return False
            except Exception:
                pass
    return scheme in _REMOTE_URI_SCHEMES


def capture_artifact_witness(
    path: str | Path,
    artifact: Artifact,
    *,
    observed_at_ns: Optional[int] = None,
) -> Optional[Witness]:
    """Capture a ``FileStat`` or ``DirTreeStat`` witness matching ``artifact``'s layout."""
    if not get_artifact_storage_capabilities(artifact).uses_directory_layout_heuristics:
        return None
    meta = artifact.meta
    driver = artifact.driver
    path_obj = Path(path)
    is_dir = bool(
        meta.get("is_dir")
        or meta.get("directory_artifact") is True
        or meta.get("artifact_set") is True
        or driver in {"zarr", "directory", "artifact_set"}
        or path_obj.is_dir()
    )
    fb_manifest = meta.get("file_bundle_manifest")
    is_shp = bool(
        driver == "shapefile"
        or meta.get("file_bundle_artifact") is True
        or (
            isinstance(fb_manifest, Mapping)
            and fb_manifest.get("bundle_kind") == "shapefile"
        )
        or path_obj.suffix.lower() == ".shp"
    )
    entry_name: Optional[str] = None
    if is_shp:
        raw_entry = meta.get("file_bundle_entry") or (
            fb_manifest.get("entry") if isinstance(fb_manifest, Mapping) else None
        )
        if isinstance(raw_entry, str) and raw_entry:
            entry_name = raw_entry
        elif path_obj.is_file():
            entry_name = path_obj.name
        elif artifact.uri.lower().endswith(".shp"):
            entry_name = Path(artifact.uri.split("://", 1)[-1]).name
    return capture_witness(
        path,
        driver=driver,
        is_directory=is_dir,
        is_shapefile_bundle=is_shp,
        bundle_entry=entry_name,
        observed_at_ns=observed_at_ns,
    )


def build_verified_location_row(
    fs: "FileSystemManager",
    artifact: Artifact,
    *,
    local_path: str | Path | None = None,
    uri: str | None = None,
    archive_root: str | os.PathLike[str] | None = None,
    site: Optional[LocationSite] = None,
    status: LocationStatus = "active",
    capture_local_witness: bool = True,
    digest_verified: bool = False,
    observed_at_ns: Optional[int] = None,
) -> ArtifactLocationRow:
    """Construct a canonical ``ArtifactLocationRow`` (with optional stat witness)."""
    obs_ns = time.time_ns() if observed_at_ns is None else int(observed_at_ns)
    target_uri = uri if uri is not None else artifact.uri
    if archive_root is not None:
        m_name, m_inst, canonical_uri, target_path = fs.archive_coordinate_for_root(
            target_uri, archive_root
        )
        effective_site: LocationSite = site if site is not None else "archive"
        resolved_local: Optional[Path] = (
            Path(local_path) if local_path is not None else target_path
        )
    else:
        m_name, m_inst, canonical_uri = fs.location_coordinate_for_uri(target_uri)
        effective_site = (
            site
            if site is not None
            else ("workspace" if m_name in ("workspace", "runs") else "external")
        )
        resolved_local = Path(local_path) if local_path is not None else None

    witness: Optional[Witness] = None
    if (
        capture_local_witness
        and resolved_local is not None
        and not str(resolved_local).startswith("/__unmounted__/")
    ):
        witness = capture_artifact_witness(
            resolved_local, artifact, observed_at_ns=obs_ns
        )
        if witness is not None and digest_verified:
            witness = witness.with_digest_verified(True)

    return ArtifactLocationRow.create(
        digest=str(artifact.digest) if artifact.digest is not None else None,
        artifact_id=artifact.id,
        site=effective_site,
        mount_name=m_name,
        mount_instance_id=m_inst,
        uri=canonical_uri,
        member=artifact.member or "",
        status=status,
        witness=witness,
        observed_at_ns=obs_ns,
    )


def _canonical_containment_target(
    candidate: Path,
) -> Optional[tuple[Path, Path]]:
    """Best-effort canonical target of an absolute candidate path.

    The candidate does not need to exist: a missing tail is joined lexically
    onto the deepest strictly-resolved existing ancestor, so containment can
    be established for not-yet-materialized candidates. Returns
    ``(containment_target, leaf_preserving_canonical_path)`` or ``None`` when
    a trustworthy canonical target cannot be established (dangling symlink,
    symlink loop, unreadable component), which callers must treat as a
    fail-closed rejection.
    """
    probe = Path(os.path.abspath(candidate))
    tail: list[str] = []
    leaf_st: Optional[os.stat_result] = None
    while True:
        try:
            # lstat (not exists) succeeds on dangling symlinks so they fall
            # through to strict resolve and fail closed.
            st = os.lstat(probe)
        except FileNotFoundError:
            parent = probe.parent
            if parent == probe:
                base = probe
                break
            tail.append(probe.name)
            probe = parent
            continue
        except OSError:
            return None
        try:
            base = probe.resolve(strict=True)
        except (OSError, RuntimeError):
            return None
        leaf_st = st
        break

    if tail:
        joined = base.joinpath(*reversed(tail))
        return joined, joined

    if leaf_st is not None and stat.S_ISLNK(leaf_st.st_mode):
        leaf_canonical = Path(os.path.realpath(probe.parent)) / probe.name
        return base, leaf_canonical
    return base, base


def _checked_uri_relative_parts(rel: str) -> tuple[str, ...] | None:
    """Normalize a URI-relative path into joinable parts, rejecting traversal.

    Returns ``None`` when the value contains ``..`` components (including a
    terminal ``..``), before any join against a mount or workspace root.
    """
    parts = PurePosixPath(rel).parts if rel else ()
    if ".." in parts:
        return None
    return tuple(part for part in parts if part not in ("", "."))


class FileSystemManager:
    """
    Virtualizes file system paths for run portability and capture helpers.

    Responsibilities include run directory management, mount-aware URIs, and
    helpers for resolving historical artifact locations during hydration.
    """

    def __init__(
        self,
        run_dir: Optional[Union[str, Path]] = None,
        mounts: Optional[Dict[str, str]] = None,
        *,
        create_run_dir: bool = True,
    ):
        """
        Initialize run directory and optional mounts.

        Parameters
        ----------
        run_dir : Optional[Union[str, Path]], optional
            Directory where run logs and artifacts are stored. When ``None``,
            falls back to the current working directory without creating a
            directory on disk (used by Ephemeral Mode).
        mounts : Optional[Dict[str, str]], optional
            Mapping from scheme name (e.g., ``"inputs"``) to absolute path.
        create_run_dir : bool, default True
            Whether to create ``run_dir`` on disk during initialization.
        """
        self._has_explicit_run_dir = run_dir is not None
        # Force absolute resolve to prevent /var vs /private/var mismatches
        self.run_dir = (
            Path(run_dir).resolve() if run_dir is not None else Path.cwd().resolve()
        )
        if create_run_dir and self._has_explicit_run_dir:
            self.run_dir.mkdir(parents=True, exist_ok=True)
        self.mounts = mounts or {}
        self._ws_id_cache: Optional[tuple[Path, str]] = None
        self._mounts_key_cache: Optional[
            tuple[tuple[tuple[str, str], ...], tuple[tuple[str, str], ...]]
        ] = None
        self._root_info_cache: dict[str, tuple[Path, Path, str]] = {}
        self._root_info_cache_key: Optional[
            tuple[Path, tuple[tuple[str, str], ...]]
        ] = None

    def resolve_uri(self, uri: str) -> str:
        """
        Convert a Consist URI into an absolute file-system path.

        Parameters
        ----------
        uri : str
            Portable URI created via ``virtualize_path``.

        Returns
        -------
        str
            Absolute resolved path on the local filesystem.
            For mounted URIs, Consist rejects path traversal that escapes the mount root.
        """
        path_str = uri

        # 1. Check schemes (mounts)
        if "://" in uri:
            scheme, rel_path = uri.split("://", 1)
            if scheme in self.mounts:
                mount_root = Path(self.mounts[scheme]).resolve()
                resolved = (mount_root / rel_path).resolve()
                try:
                    resolved.relative_to(mount_root)
                except ValueError as exc:
                    raise ValueError(
                        f"Path traversal detected in URI {uri!r}. "
                        f"Resolved to {resolved}, outside mount {mount_root}."
                    ) from exc
                path_str = str(resolved)
            elif scheme == "workspace":
                workspace_root = self.run_dir.resolve()
                resolved = (workspace_root / rel_path).resolve()
                try:
                    resolved.relative_to(workspace_root)
                except ValueError as exc:
                    raise ValueError(
                        f"Path traversal detected in URI {uri!r}. "
                        f"Resolved to {resolved}, outside mount {workspace_root}."
                    ) from exc
                path_str = str(resolved)
            elif scheme == "file":
                path_str = rel_path

        # 2. Check relative run paths
        elif uri.startswith("./"):
            path_str = str(self.run_dir / uri[2:])

        # Ensure we always return absolute, resolved paths
        return str(Path(path_str).resolve())

    def virtualize_path(self, path: str) -> str:
        """
        Create a portable URI for the supplied path, honoring mounts and workspace.

        Parameters
        ----------
        path : str
            Absolute path to transform into a Consist URI.

        Returns
        -------
        str
            URI referencing the path via a mount scheme or relative workspace path.
        """
        path_obj = Path(path)

        # 1. Identify Candidates
        # Candidate A: The Logical Path (Absolute, but symlinks preserved)
        # This matches paths like 'PILATES/pilates/beam/skims.omx' -> 'inputs://...'
        candidates = [path_obj.absolute()]

        # Candidate B: The Physical Path (Symlinks followed)
        # This matches paths where Python code already resolved the symlink
        resolved_path = path_obj.resolve()
        if resolved_path != candidates[0]:
            candidates.append(resolved_path)

        # 2. Sort mounts by specificity (longest paths first)
        sorted_mounts = sorted(
            self.mounts.items(), key=lambda x: len(x[1]), reverse=True
        )

        # 3. Check Candidates against Mounts
        for candidate in candidates:
            # Convert to string for matching against string mounts
            candidate_abs = str(candidate)

            for name, root in sorted_mounts:
                root_path = Path(root).resolve()
                root_str = str(root_path)

                # Check if candidate is inside root
                # (Logic handles /data vs /database prefix issues)
                if candidate_abs.startswith(root_str):
                    if (
                        len(candidate_abs) == len(root_str)
                        or candidate_abs[len(root_str)] == os.sep
                    ):
                        rel_path = os.path.relpath(candidate_abs, root_str)
                        # Normalize slashes for portable URI
                        return f"{name}://{Path(rel_path).as_posix()}"

        # 4. Check Run Directory (Workspace)
        # We use the resolved path for workspace checks to ensure we aren't
        # accidentally aliasing the workspace itself.
        try:
            rel = resolved_path.relative_to(self.run_dir.resolve())
            return f"./{rel.as_posix()}"
        except ValueError:
            return str(resolved_path)

        # 5. Fallback to absolute
        return str(resolved_path)

    def scan_directory(
        self, directory: Union[str, Path], pattern: str = "*", recursive: bool = False
    ) -> Dict[Path, int]:
        """
        Collect modification timestamps for files in a directory.

        Parameters
        ----------
        directory : Union[str, Path]
            Directory to traverse.
        pattern : str, default "*"
            Glob pattern to match files.
        recursive : bool, default False
            Whether to scan subdirectories recursively.

        Returns
        -------
        Dict[Path, int]
            Mapping from file paths to their last modification time (ns).
        """
        dir_path = Path(directory).resolve()
        if not dir_path.exists():
            dir_path.mkdir(parents=True, exist_ok=True)

        files = {}
        iterator = dir_path.rglob(pattern) if recursive else dir_path.glob(pattern)

        for f in iterator:
            if f.is_file():
                files[f] = f.stat().st_mtime_ns
        return files

    def resolve_historical_path(
        self,
        uri: str,
        original_run_dir: Optional[str | Path],
        *,
        mounts_snapshot: Optional[Mapping[str, str]] = None,
        artifact_mount_root: Optional[str] = None,
    ) -> str:
        """
        Resolve an artifact URI relative to a historical run directory.

        Parameters
        ----------
        uri : str
            Portable URI recorded by a previous run.
        original_run_dir : Optional[str | Path]
            Absolute workspace path of the original run.
        mounts_snapshot : Optional[Mapping[str, str]], optional
            Historical mount table recorded in ``run.meta["mounts"]``.
        artifact_mount_root : Optional[str], optional
            Historical mount root recorded in ``artifact.meta["mount_root"]``.

        Returns
        -------
        str
            Absolute path where the artifact lived during the historical run.
        """
        if "://" in uri:
            scheme, rel_raw = uri.split("://", 1)
            if scheme != "file":
                rel_path = rel_raw.lstrip("/")
                if mounts_snapshot and isinstance(mounts_snapshot.get(scheme), str):
                    return str(Path(mounts_snapshot[scheme]) / rel_path)
                if artifact_mount_root:
                    return str(Path(artifact_mount_root) / rel_path)

        # Case 1: Workspace scheme (Ephemeral)
        # If the URI is virtualized to the workspace, its physical location
        # depends entirely on where that run happened unless "workspace" is
        # explicitly mounted in the current config.
        if (
            uri.startswith("workspace://")
            and original_run_dir
            and "workspace" not in self.mounts
        ):
            rel_path = uri.replace("workspace://", "").lstrip("/")
            return str(Path(original_run_dir) / rel_path)

        # Case 2: Relative path (Ephemeral)
        # If it was stored as relative ("./outputs/foo.csv"), it's relative to that run's root.
        if uri.startswith("./") and original_run_dir:
            return str(Path(original_run_dir) / uri[2:])

        # Case 3: Shared Mounts or Absolute Paths
        # If it's "inputs://data.csv" and "inputs" points to a shared /data drive
        # that is mounted in the current config, standard resolution works fine.
        return self.resolve_uri(uri)

    def resolve_historical_artifact_path(
        self,
        artifact: Artifact,
        run: Run,
    ) -> Path:
        """Resolve an artifact's historical path using metadata from ``run`` and ``artifact``."""
        run_meta = run.meta
        original_run_dir_raw = run_meta.get("_physical_run_dir")
        original_run_dir = (
            original_run_dir_raw
            if isinstance(original_run_dir_raw, str) and original_run_dir_raw
            else None
        )
        raw_mounts = run_meta.get("mounts")
        mounts_snapshot = (
            {
                str(k): str(v)
                for k, v in raw_mounts.items()
                if isinstance(k, str) and isinstance(v, str)
            }
            if isinstance(raw_mounts, Mapping)
            else None
        )
        raw_mount_root = artifact.meta.get("mount_root")
        artifact_mount_root = (
            raw_mount_root
            if isinstance(raw_mount_root, str) and raw_mount_root
            else None
        )
        return Path(
            self.resolve_historical_path(
                artifact.uri,
                original_run_dir,
                mounts_snapshot=mounts_snapshot,
                artifact_mount_root=artifact_mount_root,
            )
        )

    @staticmethod
    def normalize_recovery_roots(
        roots: str | os.PathLike[str] | Sequence[str | os.PathLike[str]] | None,
        *,
        resolve: bool = True,
    ) -> list[str]:
        """Normalize advisory recovery roots into a deduplicated ordered list.

        Parameters
        ----------
        roots : path-like, sequence of path-like, or None
            Roots to normalize. ``None`` produces an empty list.
        resolve : bool, default True
            Whether to resolve symlinks. Set ``False`` when a caller must
            inspect raw path components before following them.

        Returns
        -------
        list[str]
            Absolute normalized roots in first-occurrence order.

        Raises
        ------
        ValueError
            If ``roots`` or an entry is not path-like.
        """
        if roots is None:
            return []

        raw_roots: list[str | os.PathLike[str]] | Sequence[str | os.PathLike[str]]
        if isinstance(roots, (str, os.PathLike)):
            raw_roots = (cast(str | os.PathLike[str], roots),)
        elif isinstance(roots, Sequence):
            raw_roots = roots
        else:
            raise ValueError(
                "recovery_roots must be a path-like value or a sequence of path-like values."
            )

        normalized: list[str] = []
        seen: set[str] = set()
        for root in raw_roots:
            if not isinstance(root, (str, os.PathLike)):
                raise ValueError(
                    "recovery_roots entries must be strings or pathlib.Path values."
                )
            raw_str = os.fspath(root)
            if isinstance(root, str) and "://" in raw_str:
                scheme, rest = raw_str.split("://", 1)
                if scheme == "file":
                    normalized_root = (
                        Path(rest).resolve() if resolve else Path(rest).absolute()
                    )
                    root_string = str(normalized_root)
                else:
                    root_string = f"{scheme}://{rest.strip('/')}"
            else:
                normalized_root = (
                    Path(root).resolve() if resolve else Path(root).absolute()
                )
                root_string = str(normalized_root)
            if root_string not in seen:
                seen.add(root_string)
                normalized.append(root_string)
        return normalized

    @staticmethod
    def unprefixed_uri_relative_path(uri: str) -> Optional[Path]:
        """Extract a normalized relative path from an unprefixed or scheme URI."""
        if uri.startswith("./"):
            return FileSystemManager.normalize_remappable_relative_path(uri[2:])
        if "://" not in uri:
            return None
        scheme, rel_path = uri.split("://", 1)
        if scheme == "file":
            return None
        return FileSystemManager.normalize_remappable_relative_path(
            rel_path.lstrip("/")
        )

    @staticmethod
    def invert_relative_layout(target_path: Path, rel_path: Path) -> Optional[Path]:
        """Recover the root prefix by stripping a matching ``rel_path`` suffix."""
        rel_parts = rel_path.parts
        if not rel_parts:
            return None
        target_parts = target_path.parts
        if (
            len(target_parts) > len(rel_parts)
            and target_parts[-len(rel_parts) :] == rel_parts
        ):
            return target_path.parents[len(rel_parts) - 1]
        return None

    def nested_mount_prefix(
        self, mount_root: str | Path, workspace_root: str | Path
    ) -> Optional[Path]:
        """Return the relative subpath when ``mount_root`` is strictly inside ``workspace_root``."""
        try:
            _, mount_resolved, _ = self._resolve_root_info(mount_root)
            _, workspace_resolved, _ = self._resolve_root_info(workspace_root)
            rel = mount_resolved.relative_to(workspace_resolved)
            if rel != Path("."):
                return rel
        except (ValueError, RuntimeError, OSError):
            return None
        return None

    @staticmethod
    def normalize_remappable_relative_path(rel_path: str) -> Optional[Path]:
        """
        Validate and normalize a remappable URI-relative path.

        Returns ``None`` for absolute or path-traversing values because those do
        not have a safe, portable layout contract for rematerialization.
        """
        candidate = rel_path.strip()
        if not candidate:
            return None

        pure_path = PurePosixPath(candidate)
        if pure_path.is_absolute():
            return None
        if ".." in pure_path.parts:
            return None

        normalized_parts = [part for part in pure_path.parts if part not in {"", "."}]
        if not normalized_parts:
            return None
        return Path(*normalized_parts)

    def get_remappable_relative_path(
        self,
        uri: str,
        *,
        scheme_prefixes: Optional[Mapping[str, Union[str, Path]]] = None,
    ) -> Optional[Path]:
        """
        Derive a portable relative layout for a rematerializable artifact URI.
        """
        if uri.startswith("workspace://"):
            rel_candidate = uri.replace("workspace://", "", 1).lstrip("/")
            if scheme_prefixes is not None and "workspace" in scheme_prefixes:
                prefix = scheme_prefixes["workspace"]
                return self.normalize_remappable_relative_path(
                    str(Path(prefix) / rel_candidate)
                )
            return self.normalize_remappable_relative_path(rel_candidate)

        if uri.startswith("./"):
            return self.normalize_remappable_relative_path(uri[2:])

        if "://" not in uri:
            return None

        scheme, rel_path = uri.split("://", 1)
        if scheme == "file":
            return None

        if scheme == "workspace":
            rel_candidate = rel_path.lstrip("/")
            if scheme_prefixes is not None and "workspace" in scheme_prefixes:
                prefix = scheme_prefixes["workspace"]
                return self.normalize_remappable_relative_path(
                    str(Path(prefix) / rel_candidate)
                )
            return self.normalize_remappable_relative_path(rel_candidate)

        prefix: Optional[Union[str, Path]] = None
        if scheme_prefixes is not None and scheme in scheme_prefixes:
            prefix = scheme_prefixes[scheme]
        elif scheme in self.mounts and self.run_dir:
            rel = self.nested_mount_prefix(self.mounts[scheme], self.run_dir)
            if rel is not None:
                prefix = rel

        if prefix is not None:
            clean_rel = rel_path.lstrip("/")
            candidate = Path(prefix) / clean_rel
            return self.normalize_remappable_relative_path(str(candidate))

        if scheme_prefixes is not None:
            return None

        return self.normalize_remappable_relative_path(rel_path)

    def get_historical_root(
        self,
        uri: str,
        *,
        original_run_dir: Optional[str],
        mounts_snapshot: Optional[Mapping[str, str]] = None,
        artifact_mount_root: Optional[str] = None,
        resolve: bool = True,
    ) -> Optional[Path]:
        """Resolve the most specific recorded historical root for a URI.

        Parameters
        ----------
        uri : str
            Artifact container URI whose owning root is requested.
        original_run_dir : str | None
            Historical workspace root for ``workspace://`` and relative URIs.
        mounts_snapshot : mapping of str to str | None, optional
            Historical mount roots recorded by URI scheme.
        artifact_mount_root : str | None, optional
            Artifact-specific fallback mount root.
        resolve : bool, default True
            Whether to resolve symlinks in the returned root. Set ``False``
            when a caller needs to apply its own symlink policy.

        Returns
        -------
        Path | None
            Most specific applicable root, or ``None`` for unmappable URIs.
        """
        if uri.startswith("./"):
            if not original_run_dir:
                return None
            path = Path(original_run_dir)
            return path.resolve() if resolve else path.absolute()

        if "://" not in uri:
            return None

        scheme, _ = uri.split("://", 1)
        if scheme == "file":
            return None

        if mounts_snapshot and isinstance(mounts_snapshot.get(scheme), str):
            mount_path = Path(mounts_snapshot[scheme])
            if original_run_dir and scheme != "workspace":
                if self.nested_mount_prefix(mount_path, original_run_dir) is not None:
                    orig_dir_path = Path(original_run_dir)
                    return (
                        orig_dir_path.resolve() if resolve else orig_dir_path.absolute()
                    )
            return mount_path.resolve() if resolve else mount_path.absolute()

        if artifact_mount_root:
            mount_path = Path(artifact_mount_root)
            if original_run_dir and scheme != "workspace":
                if self.nested_mount_prefix(mount_path, original_run_dir) is not None:
                    orig_dir_path = Path(original_run_dir)
                    return (
                        orig_dir_path.resolve() if resolve else orig_dir_path.absolute()
                    )
            return mount_path.resolve() if resolve else mount_path.absolute()

        if scheme == "workspace" and original_run_dir:
            path = Path(original_run_dir)
            return path.resolve() if resolve else path.absolute()

        return None

    @property
    def workspace_instance_id(self) -> str:
        """Return deterministic 16-hex instance ID for ``self.run_dir``."""
        cached = self._ws_id_cache
        if cached is not None and cached[0] == self.run_dir:
            return cached[1]
        ws_id = workspace_mount_instance_id(self.run_dir)
        self._ws_id_cache = (self.run_dir, ws_id)
        return ws_id

    @property
    def sorted_mounts_key(self) -> tuple[tuple[str, str], ...]:
        """Return canonical sorted ``(name, realpath)`` tuple for memoization."""
        raw_snapshot = tuple((str(k), str(v)) for k, v in self.mounts.items())
        cached = self._mounts_key_cache
        if cached is not None and cached[0] == raw_snapshot:
            return cached[1]
        computed = tuple(
            sorted(
                (name, os.path.realpath(Path(root).expanduser()))
                for name, root in raw_snapshot
            )
        )
        self._mounts_key_cache = (raw_snapshot, computed)
        return computed

    def location_coordinate_for_uri(self, uri: str) -> tuple[str, str, str]:
        """Map an artifact URI to ``(mount_name, mount_instance_id, canonical_uri)``."""
        if "://" in uri:
            scheme, rel_raw = uri.split("://", 1)
            if scheme in ("workspace", "runs"):
                inst_id = (
                    workspace_mount_instance_id(self.mounts[scheme])
                    if scheme in self.mounts
                    else self.workspace_instance_id
                )
                return scheme, inst_id, f"{scheme}://{rel_raw.lstrip('/')}"
            if scheme in self.mounts:
                return scheme, "", f"{scheme}://{rel_raw.lstrip('/')}"
            if scheme == "file":
                return "abs", "", f"file://{rel_raw}"
            return scheme, "", f"{scheme}://{rel_raw.lstrip('/')}"

        if uri.startswith("./"):
            mount_name = "runs" if "workspace" in self.mounts else "workspace"
            return mount_name, self.workspace_instance_id, uri

        path_obj = Path(uri)
        if path_obj.is_absolute():
            return "abs", "", f"file://{path_obj}"
        mount_name = "runs" if "workspace" in self.mounts else "workspace"
        return mount_name, self.workspace_instance_id, f"./{uri.lstrip('/')}"

    def archive_coordinate_for_root(
        self,
        artifact_uri: str,
        root: str | os.PathLike[str],
        *,
        resolve: bool = True,
    ) -> tuple[str, str, str, Path]:
        """Map an archive/recovery root + artifact URI to ``(mount_name, '', uri, target_path)``."""
        rel = self.get_remappable_relative_path(artifact_uri) if artifact_uri else None
        raw_root_str = os.fspath(root)
        if "://" in raw_root_str:
            scheme, root_rel_raw = raw_root_str.split("://", 1)
            if scheme == "file":
                raw_root_str = root_rel_raw
            else:
                clean_root_rel = root_rel_raw.strip("/")
                rel_posix = rel.as_posix() if rel is not None else ""
                combined = "/".join(p for p in (clean_root_rel, rel_posix) if p)
                uri_str = f"{scheme}://{combined}"
                if scheme in self.mounts:
                    mount_base = (
                        Path(self.mounts[scheme]).resolve()
                        if resolve
                        else Path(self.mounts[scheme]).absolute()
                    )
                    target = (mount_base / combined) if combined else mount_base
                else:
                    target = Path(f"/__unmounted__/{scheme}/{combined}")
                return scheme, "", uri_str, target

        root_path = (
            Path(raw_root_str).resolve() if resolve else Path(raw_root_str).absolute()
        )
        target_path = (root_path / rel) if rel is not None else root_path
        target_str = str(target_path)

        sorted_mounts = sorted(
            (
                (name, Path(mount_root).resolve())
                for name, mount_root in self.mounts.items()
                if name not in ("workspace", "runs")
            ),
            key=lambda item: len(str(item[1])),
            reverse=True,
        )
        for name, mount_root in sorted_mounts:
            mount_str = str(mount_root)
            if target_str == mount_str:
                return name, "", f"{name}://", target_path
            if target_str.startswith(mount_str + os.sep):
                rel_in_mount = Path(os.path.relpath(target_str, mount_str)).as_posix()
                return name, "", f"{name}://{rel_in_mount}", target_path

        return "abs", "", f"file://{target_str}", target_path

    def _resolve_root_info(
        self, raw_root: str | os.PathLike[str]
    ) -> tuple[Path, Path, str]:
        cache_key = (self.run_dir, self.sorted_mounts_key)
        if self._root_info_cache_key != cache_key:
            self._root_info_cache.clear()
            self._root_info_cache_key = cache_key
        raw_str = os.fspath(raw_root)
        cached = self._root_info_cache.get(raw_str)
        if cached is not None:
            return cached
        expanded = Path(raw_root).expanduser()
        lexical_root = Path(os.path.abspath(expanded))
        canonical_root = Path(os.path.realpath(lexical_root))
        inst_id = hashlib.sha256(str(canonical_root).encode("utf-8")).hexdigest()[:16]
        info = (lexical_root, canonical_root, inst_id)
        self._root_info_cache[raw_str] = info
        return info

    def translate_location_coordinate(
        self,
        mount_name: str,
        mount_instance_id: str,
        uri: str,
        *,
        historical_run_dir: str | Path | None = None,
        verify_workspace_instance: bool = True,
    ) -> TranslatedCoordinate:
        """Checked translation of a location coordinate to a host path.

        Returns a :class:`TranslatedCoordinate` with:
        - ``status="resolved"`` and ``lexical_path``, ``mount_canonical_lexical_path``,
          and ``canonical_path`` populated when the coordinate is mounted and safe.
        - ``status="unmounted"`` and ``unmounted_uri`` when the scheme is unmounted
          or foreign.
        - ``status="rejected"`` and ``rejection_reason`` when unsafe (``..`` traversal,
          containment escape, dangling symlink, symlink loop, or permission failure).
        """
        if mount_name == "abs":
            stripped = uri[len("file://") :] if uri.startswith("file://") else uri
            if not stripped:
                return unmounted_coordinate(mount_name, uri)
            if ".." in PurePosixPath(stripped).parts:
                return rejected_coordinate(
                    mount_name,
                    uri,
                    f"location coordinate contains path traversal: {stripped!r}",
                )
            p = Path(stripped)
            containment = _canonical_containment_target(p)
            if containment is None:
                return rejected_coordinate(
                    mount_name,
                    uri,
                    f"location coordinate cannot be resolved safely: {p}",
                    lexical_path=p,
                    mount_canonical_lexical_path=p,
                )
            _, leaf_canonical_path = containment
            return TranslatedCoordinate(
                status="resolved",
                mount_name=mount_name,
                uri=uri,
                lexical_path=p,
                mount_canonical_lexical_path=p,
                canonical_path=leaf_canonical_path,
            )

        if mount_name in ("workspace", "runs"):
            if uri.startswith("workspace://"):
                rel = uri[len("workspace://") :].lstrip("/")
            elif uri.startswith("./"):
                rel = uri[2:]
            elif "://" in uri:
                rel = uri.split("://", 1)[1].lstrip("/")
            else:
                rel = uri

            root_info: Optional[tuple[Path, Path, str]] = None
            if historical_run_dir is not None:
                candidate_info = self._resolve_root_info(historical_run_dir)
                # Legacy rows may carry an empty mount_instance_id (pre-instance
                # ledger entries); they deliberately translate through any
                # historical root of the same scheme. Test-pinned by
                # test_historical_workspace_instance_verification; existence-only
                # cache hydrate sites rely on these same-scheme DB-indexed roots.
                if (
                    not verify_workspace_instance
                    or mount_instance_id == ""
                    or mount_instance_id == candidate_info[2]
                ):
                    root_info = candidate_info
                # else: leave root_info = None -> falls through to "unmounted".
            elif mount_name in self.mounts:
                candidate_info = self._resolve_root_info(self.mounts[mount_name])
                if mount_instance_id in ("", candidate_info[2]):
                    root_info = candidate_info
            else:
                candidate_info = self._resolve_root_info(self.run_dir)
                if mount_instance_id in ("", candidate_info[2]):
                    root_info = candidate_info

            if root_info is None:
                return unmounted_coordinate(mount_name, uri)
            lexical_root, canonical_root, _ = root_info
            return self._translate_under_root(
                mount_name,
                uri,
                lexical_root,
                canonical_root,
                rel,
            )

        if mount_name in self.mounts or historical_run_dir is not None:
            raw_mount_root = (
                historical_run_dir
                if historical_run_dir is not None
                else self.mounts[mount_name]
            )
            raw_root_str = str(raw_mount_root)
            if "://" in raw_root_str and not raw_root_str.startswith("file://"):
                return unmounted_coordinate(mount_name, uri)
            lexical_root, canonical_root, _ = self._resolve_root_info(raw_mount_root)
            rel = (
                uri.split("://", 1)[1].lstrip("/") if "://" in uri else uri.lstrip("./")
            )
            return self._translate_under_root(
                mount_name,
                uri,
                lexical_root,
                canonical_root,
                rel,
            )

        return unmounted_coordinate(mount_name, uri)

    def _translate_under_root(
        self,
        mount_name: str,
        uri: str,
        lexical_root: Path,
        canonical_root: Path,
        rel: str,
    ) -> TranslatedCoordinate:
        rel_parts = _checked_uri_relative_parts(rel)
        if rel_parts is None:
            return rejected_coordinate(
                mount_name,
                uri,
                f"location coordinate contains path traversal: {rel!r}",
            )
        return self._checked_translated_coordinate(
            mount_name,
            uri,
            lexical_root,
            canonical_root,
            rel_parts,
        )

    def _checked_translated_coordinate(
        self,
        mount_name: str,
        uri: str,
        lexical_root: Path,
        canonical_root: Path,
        rel_parts: tuple[str, ...],
    ) -> TranslatedCoordinate:
        lexical_path = lexical_root.joinpath(*rel_parts) if rel_parts else lexical_root
        mount_canonical_lexical_path = (
            canonical_root.joinpath(*rel_parts) if rel_parts else canonical_root
        )
        containment = _canonical_containment_target(mount_canonical_lexical_path)
        if containment is None:
            return rejected_coordinate(
                mount_name,
                uri,
                f"location coordinate resolves outside its root: {lexical_path}",
                lexical_path=lexical_path,
                mount_canonical_lexical_path=mount_canonical_lexical_path,
            )
        target, leaf_canonical_path = containment
        if not target.is_relative_to(canonical_root):
            return rejected_coordinate(
                mount_name,
                uri,
                f"location coordinate resolves outside its root: {lexical_path}",
                lexical_path=lexical_path,
                mount_canonical_lexical_path=mount_canonical_lexical_path,
            )
        canonical_path = leaf_canonical_path if rel_parts else canonical_root
        return TranslatedCoordinate(
            status="resolved",
            mount_name=mount_name,
            uri=uri,
            lexical_path=lexical_path,
            mount_canonical_lexical_path=mount_canonical_lexical_path,
            canonical_path=canonical_path,
        )

    def translate_raw_root(self, root: Path | str, rel: Path) -> TranslatedCoordinate:
        """Translate an arbitrary ``(root, rel)`` pair through the containment invariant.

        Single home of the fail-closed containment rules (unsafe relative
        parts, containment escape) shared by the location resolver's
        root-based candidate construction.
        """
        lexical_root, canonical_root, _ = self._resolve_root_info(root)
        return self._translate_under_root(
            "",
            str(lexical_root),
            lexical_root,
            canonical_root,
            rel.as_posix(),
        )

    def resolve_location_coordinate(
        self,
        mount_name: str,
        mount_instance_id: str,
        uri: str,
        *,
        historical_run_dir: str | Path | None = None,
    ) -> Optional[Path]:
        """Resolve ``(mount_name, mount_instance_id, uri)`` to a host ``Path`` or ``None``."""
        coord = self.translate_location_coordinate(
            mount_name,
            mount_instance_id,
            uri,
            historical_run_dir=historical_run_dir,
        )
        return coord.canonical_path if coord.is_resolved else None

    def resolve_location_row_path(
        self,
        row: ArtifactLocationRow,
        *,
        historical_run_dir: str | Path | None = None,
    ) -> Optional[Path]:
        """Resolve an ``ArtifactLocationRow`` to a host ``Path`` or ``None`` if unmounted/foreign."""
        return self.resolve_location_coordinate(
            row.mount_name,
            row.mount_instance_id,
            row.uri,
            historical_run_dir=historical_run_dir,
        )

    def extract_recovery_root_from_location_row(
        self,
        artifact_uri: str,
        row: ArtifactLocationRow,
        *,
        resolve: bool = True,
        historical_run_dir: str | Path | None = None,
    ) -> Optional[str]:
        """Reconstruct the normalized recovery root directory or URI from an archive/advisory row.

        Extraction runs against the checked **lexical** coordinate layout, so a
        symlink that changes an ancestor component's name cannot make the
        artifact-relative suffix disappear (the ``lexical_root /
        artifact_relative_path`` inversion reconstructs the translated lexical
        coordinate). The extracted root is canonicalized only when
        ``resolve=True``.

        Returns ``None`` when the coordinate is rejected as unsafe or when the
        artifact-relative suffix cannot be matched (unextractable rows must be
        retained as-is by writeback callers, never rewritten as
        ``old_coordinate / artifact_relative_path``). Unavailable translations
        of eligible named-mount coordinates fall back to the unresolved scheme
        URI prefix for URI-aware consumers. Pass ``historical_run_dir`` to
        translate through a historical run's mount root.
        """
        rel = self.get_remappable_relative_path(artifact_uri)
        coord = self.translate_location_coordinate(
            row.mount_name,
            row.mount_instance_id,
            row.uri,
            historical_run_dir=historical_run_dir,
        )
        if coord.is_rejected:
            return None
        if coord.is_unmounted:
            if "://" not in row.uri or row.mount_name in ("workspace", "runs", "abs"):
                return None
            scheme, uri_rel = row.uri.split("://", 1)
            clean_rel = uri_rel.strip("/")
            uri_parts = PurePosixPath(clean_rel).parts if clean_rel else ()
            if ".." in uri_parts:
                return None
            rel_parts = rel.parts if rel is not None else ()
            if not (
                rel_parts
                and len(uri_parts) >= len(rel_parts)
                and uri_parts[-len(rel_parts) :] == rel_parts
            ):
                return None
            prefix = "/".join(uri_parts[: -len(rel_parts)])
            return f"{scheme}://{prefix}"

        target = coord.lexical_path
        if target is None:
            return None
        if rel is not None and len(rel.parts) > 0:
            root = self.invert_relative_layout(target, rel)
            if root is not None:
                return str(root.resolve() if resolve else root)
            return None
        return str(target.resolve() if resolve else target)


MaterializeCopyMode = Literal["auto", "copy", "reflink", "hardlink"]
VALID_MATERIALIZE_COPY_MODES: frozenset[str] = frozenset(
    {"auto", "copy", "reflink", "hardlink"}
)


def normalize_materialize_copy_mode(raw: object) -> MaterializeCopyMode:
    """Normalize and validate a ``materialize_copy_mode`` option value."""
    normalized = str("auto" if raw is None else raw).lower()
    if normalized not in VALID_MATERIALIZE_COPY_MODES:
        raise ValueError(
            "materialize_copy_mode must be one of: "
            "'auto', 'copy', 'reflink', 'hardlink'"
        )
    return cast(MaterializeCopyMode, normalized)


_LINUX_FICLONE = 0x40049409
_FICLONE_UNSUPPORTED_ERRNOS = frozenset(
    {errno.EOPNOTSUPP, errno.ENOTTY, errno.ENOSYS, errno.EINVAL, errno.EXDEV}
)
_UNSUPPORTED_FICLONE_DEVS: set[tuple[int, int]] = set()
_ORIGINAL_SHUTIL_COPY2 = shutil.copy2


@functools.lru_cache(maxsize=1)
def _get_darwin_clonefile() -> Any:
    """Return cached libc ``clonefile`` function on macOS, or ``None``."""
    if sys.platform != "darwin":
        return None
    try:
        libc = ctypes.CDLL(None, use_errno=True)
        clonefile_fn = libc.clonefile
        clonefile_fn.argtypes = [ctypes.c_char_p, ctypes.c_char_p, ctypes.c_uint32]
        clonefile_fn.restype = ctypes.c_int
        return clonefile_fn
    except (AttributeError, OSError):
        return None


def _is_regular_non_symlink(source: Path) -> Optional[os.stat_result]:
    try:
        src_st = os.lstat(source)
    except OSError:
        return None
    if not stat.S_ISREG(src_st.st_mode):
        return None
    return src_st


def _try_reflink_file(source: Path, destination: Path) -> bool:
    """Attempt a copy-on-write reflink from ``source`` to ``destination``."""
    src_st = _is_regular_non_symlink(source)
    if src_st is None:
        return False

    if sys.platform == "darwin":
        clonefile_fn = _get_darwin_clonefile()
        if clonefile_fn is None:
            return False
        destination.unlink(missing_ok=True)
        rc = clonefile_fn(os.fsencode(source), os.fsencode(destination), 0)
        return rc == 0

    if sys.platform.startswith("linux"):
        import fcntl

        try:
            dst_parent_dev = os.stat(destination.parent).st_dev
        except OSError:
            return False
        dev_pair = (src_st.st_dev, dst_parent_dev)
        if dev_pair in _UNSUPPORTED_FICLONE_DEVS:
            return False

        destination.unlink(missing_ok=True)
        try:
            with open(source, "rb") as src_file, open(destination, "wb") as dst_file:
                fcntl.ioctl(dst_file.fileno(), _LINUX_FICLONE, src_file.fileno())
            shutil.copystat(source, destination)
            return True
        except OSError as exc:
            destination.unlink(missing_ok=True)
            if (
                exc.errno in _FICLONE_UNSUPPORTED_ERRNOS
                and len(_UNSUPPORTED_FICLONE_DEVS) < 256
            ):
                _UNSUPPORTED_FICLONE_DEVS.add(dev_pair)
            return False

    return False


def _try_hardlink_file(source: Path, destination: Path) -> bool:
    """Attempt a hardlink from ``source`` to ``destination``, unlinking any existing target."""
    if _is_regular_non_symlink(source) is None:
        return False
    # Try direct link first (0 extra stat/unlink syscalls on fresh destinations);
    # only unlink and retry on FileExistsError so we never mutate source via an
    # existing destination inode.
    try:
        os.link(source, destination)
        return True
    except FileExistsError:
        destination.unlink(missing_ok=True)
        try:
            os.link(source, destination)
            return True
        except OSError:
            return False
    except OSError:
        return False


def copy_file_fast(
    source: Union[str, os.PathLike[str]],
    destination: Union[str, os.PathLike[str]],
    *,
    copy_mode: MaterializeCopyMode = "auto",
    allow_hardlink: bool = False,
) -> None:
    """Copy ``source`` to ``destination`` using reflink/hardlink when enabled, else ``shutil.copy2``.

    Parameters
    ----------
    source : str | os.PathLike[str]
        Source file path.
    destination : str | os.PathLike[str]
        Destination file path. Any pre-existing destination file is unlinked
        before hardlinking/reflinking to avoid mutating ``source`` through a
        shared inode.
    copy_mode : {"auto", "copy", "reflink", "hardlink"}, default "auto"
        - ``"auto"``: try CoW reflink first, then hardlink if ``allow_hardlink=True``,
          falling back to ``shutil.copy2``.
        - ``"reflink"``: try CoW reflink, falling back to ``shutil.copy2``.
        - ``"hardlink"``: try ``os.link``, falling back to ``shutil.copy2`` on
          ``EXDEV`` / ``OSError``.
        - ``"copy"``: always use ``shutil.copy2``.
    allow_hardlink : bool, default False
        When ``copy_mode="auto"``, allow falling back from reflink to
        ``os.link`` before ``shutil.copy2``.
    """
    if copy_mode not in VALID_MATERIALIZE_COPY_MODES:
        raise ValueError(
            f"Unsupported materialize copy_mode {copy_mode!r}; "
            f"expected one of {sorted(VALID_MATERIALIZE_COPY_MODES)}."
        )
    src_path = Path(source)
    dst_path = Path(destination)

    if not dst_path.is_symlink() and os.path.abspath(src_path) == os.path.abspath(
        dst_path
    ):
        shutil.copy2(src_path, dst_path)
        return

    if copy_mode == "auto" and shutil.copy2 is not _ORIGINAL_SHUTIL_COPY2:
        shutil.copy2(src_path, dst_path)
        return

    if copy_mode in ("auto", "reflink") and _try_reflink_file(src_path, dst_path):
        return
    if (
        copy_mode == "hardlink" or (copy_mode == "auto" and allow_hardlink)
    ) and _try_hardlink_file(src_path, dst_path):
        return

    shutil.copy2(src_path, dst_path)
