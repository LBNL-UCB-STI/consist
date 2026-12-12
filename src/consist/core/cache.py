import logging
import shutil
import tempfile
import uuid
from collections.abc import Iterator, Mapping
from contextlib import ExitStack
from dataclasses import dataclass
from pathlib import Path
from typing import (
    TYPE_CHECKING,
    Any,
    Dict,
    Literal,
    Optional,
    Sequence,
    cast,
)
from typing_extensions import Protocol

from consist.core.directory_artifacts import (
    is_valid_directory_artifact_tree,
    resolve_artifact_entry_path,
)
from consist.core.error_messages import format_problem_cause_fix
from consist.core.fs import MaterializeCopyMode, normalize_materialize_copy_mode
from consist.core.output_sets import build_output_set_child_destinations
from consist.core.persistence import DatabaseManager
from consist.core.resolved_binding import (
    create_execution_snapshot,
    trusted_digest_from_artifact,
)
from consist.core.tracker_recovery import (
    verify_and_settle_candidate,
    verify_candidate_against_artifact,
)
from consist.digest import (
    compute_digest,
    get_digest_driver,
    is_portable_digest_scheme,
    verify_digest,
)
from consist.core.fs import is_remote_uri
from consist.models.artifact import Artifact
from consist.models.run import ConsistRecord, Run, RunArtifacts
from consist.object_drivers import get_artifact_storage_capabilities

if TYPE_CHECKING:
    from consist.core.location_resolver import LocationResolver, ResolvedCandidate
    from consist.core.tracker import Tracker


class CacheDb(Protocol):
    read_only: bool

    def link_artifacts_to_run_bulk(
        self,
        *,
        artifact_ids: Sequence[uuid.UUID],
        run_id: str,
        direction: Literal["input", "output"],
    ) -> Any: ...


class CacheFs(Protocol):
    def get_remappable_relative_path(
        self, uri: str, *, scheme_prefixes: Optional[Mapping[str, str | Path]] = None
    ) -> Path | None: ...


class CacheIdentity(Protocol):
    hashing_strategy: str

    def compute_file_checksum(self, file_path: str | Path) -> str: ...


class CacheMaterializationRootContext(Protocol):
    run_dir: Path
    mounts: Dict[str, str]
    allow_external_paths: bool


class CacheHydrationContext(Protocol):
    run_dir: Path
    allow_external_paths: bool
    current_consist: Optional[ConsistRecord]
    db: Optional[CacheDb]
    fs: CacheFs
    location_resolver: "LocationResolver"
    mounts: Dict[str, str]

    def resolve_uri(self, uri: str) -> str: ...

    def get_artifacts_for_run(self, run_id: str) -> RunArtifacts: ...

    def materialize_run_outputs(
        self,
        run_id: str,
        *,
        target_root: str | Path,
        source_root: str | Path | None = None,
        keys: Sequence[str] | None = None,
        preserve_existing: bool = True,
        on_missing: Literal["warn", "raise"] = "warn",
        db_fallback: Literal["never", "if_ingested"] = "if_ingested",
    ) -> Any: ...

    def hydrate_run_outputs_to_destinations(
        self,
        run_id: str,
        *,
        destinations_by_key: Mapping[str, str | Path],
        source_root: str | Path | None = None,
        preserve_existing: bool = True,
        on_missing: Literal["warn", "raise"] = "warn",
        db_fallback: Literal["never", "if_ingested"] = "if_ingested",
    ) -> Any: ...


class CacheValidationContext(Protocol):
    """
    Protocol describing the tracker surface required for cache validation.

    This keeps cache validation logic reusable across tracker-like objects.
    """

    current_consist: Optional[ConsistRecord]
    db: Optional[CacheDb]
    location_resolver: "LocationResolver"
    mounts: Dict[str, str]

    def resolve_uri(self, uri: str) -> str: ...

    def get_artifacts_for_run(self, run_id: str) -> RunArtifacts: ...


class CacheMaterializationContext(Protocol):
    """
    Protocol describing the tracker surface required for input materialization.

    This keeps input materialization logic reusable across tracker-like objects.
    """

    current_consist: Optional[ConsistRecord]
    db: Optional[CacheDb]
    fs: CacheFs
    identity: CacheIdentity
    location_resolver: "LocationResolver"
    run_dir: Path
    allow_external_paths: bool
    mounts: Dict[str, str]

    def resolve_uri(self, uri: str) -> str: ...


def _candidate_matches_cache_policy(
    db: Optional[CacheDb],
    artifact: Artifact,
    path: Path,
    *,
    cand: Optional["ResolvedCandidate"] = None,
    validate_content: bool = True,
    hashing_strategy: str = "full",
    reject_caller_supplied: bool = False,
) -> bool:
    """Return whether ``path`` satisfies the active cache validation policy."""
    if not validate_content:
        return True
    if (
        artifact.digest is not None
        and artifact.digest.scheme == "caller_supplied_v1:sha256"
    ):
        manifest_valid = is_valid_directory_artifact_tree(path, artifact)
        if manifest_valid is not None:
            return manifest_valid
        return not reject_caller_supplied
    db_mgr = db if isinstance(db, DatabaseManager) else None
    row = cand.row if cand is not None else None
    if hashing_strategy != "full" or not _has_verifiable_digest(artifact):
        from consist.core.materialize import get_output_set_member_paths

        meta = artifact.meta if isinstance(artifact.meta, Mapping) else {}
        if (
            meta.get("directory_artifact") is not True
            and meta.get("directory_manifest") is None
            and get_output_set_member_paths(artifact) is None
        ):
            return True
    is_valid, _ = verify_and_settle_candidate(
        db_mgr, path, artifact, row=row, verify_digest=False
    )
    return is_valid


@dataclass(frozen=True, slots=True)
class ActiveRunCacheOptions:
    """Hold cache and materialization controls active for one tracker run.

    These runtime-only options are stored on ``Tracker`` rather than in
    ``run.meta`` and reset automatically when the run ends. Artifact-level
    ``recovery_roots`` are consulted separately during cache-hit hydration and
    eager cache validation.

    Attributes
    ----------
    cache_mode : str
        Active cache lookup policy. Defaults to ``"reuse"``.
    cache_hydration : str
        Active cache-hit hydration policy. Defaults to ``"metadata"``.
    cache_hydration_failure : {"warn", "miss"}
        Lower-level requested-output hydration failure policy. Cache reuse
        performs strict requested-output candidate admission regardless of
        this value. ``"miss"`` is valid only with
        ``cache_hydration="outputs-requested"`` or ``"outputs-all"``.
    materialize_cached_output_paths : dict[str, pathlib.Path] | None
        Exact destination paths requested for individual cached output keys.
    materialize_cached_output_set_roots : dict[str, pathlib.Path] | None
        Destination roots requested for cached output sets.
    materialize_cached_outputs_dir : pathlib.Path | None
        Directory used as the default destination for materialized outputs.
    materialize_cached_outputs_source_root : pathlib.Path | None
        Per-run archive or mirror root used before artifact recovery roots.
    validate_cached_outputs : str
        Cached-output validation policy. Defaults to ``"lazy"``.
    validate_materialized_inputs : bool
        Whether to validate inputs after materialization. Defaults to ``False``.
    requested_input_paths : dict[str, pathlib.Path] | None
        Explicit destination paths for requested input materialization.
    requested_input_materialization : str | None
        Requested input-materialization selection policy.
    requested_input_materialization_mode : str | None
        Requested input-materialization transfer mode.
    requested_input_artifact_ids : dict[str, str] | None
        Optional binding-key-to-artifact mapping for requested input staging.
    requested_input_strict_snapshot : bool
        Whether requested input staging must create strict binding snapshots.
    requested_input_validate_content_hash : str
        Content-hash validation policy for materialized requested inputs.
    """

    cache_mode: str = "reuse"
    cache_hydration: str = "metadata"  # "metadata" | "inputs-missing" | "outputs-requested" | "outputs-all"
    cache_hydration_failure: Literal["warn", "miss"] = "warn"
    materialize_cached_output_paths: Optional[Dict[str, Path]] = None
    materialize_cached_output_set_roots: Optional[Dict[str, Path]] = None
    materialize_cached_outputs_dir: Optional[Path] = None
    materialize_cached_outputs_source_root: Optional[Path] = None
    validate_cached_outputs: str = "lazy"  # "eager" | "lazy"
    validate_materialized_inputs: bool = False
    materialize_copy_mode: MaterializeCopyMode = "auto"
    requested_input_paths: Optional[Dict[str, Path]] = None
    requested_input_materialization: Optional[str] = None
    requested_input_materialization_mode: Optional[str] = None
    requested_input_artifact_ids: Optional[Dict[str, str]] = None
    requested_input_strict_snapshot: bool = False
    requested_input_validate_content_hash: str = "if-present"


def _can_delegate_run_output_materialization(tracker: CacheHydrationContext) -> bool:
    return callable(tracker.materialize_run_outputs)


def _allowed_materialization_roots(
    tracker: CacheMaterializationRootContext,
    *,
    target_run: Run | None = None,
) -> tuple[Path, ...] | None:
    from consist.core.materialize import build_allowed_materialization_roots

    allow_external_paths = bool(tracker.allow_external_paths)
    if (
        target_run is not None
        and isinstance(target_run.meta, Mapping)
        and "allow_external_paths" in target_run.meta
    ):
        allow_external_paths = bool(target_run.meta["allow_external_paths"])

    return build_allowed_materialization_roots(
        run_dir=tracker.run_dir,
        mounts=tracker.mounts,
        allow_external_paths=allow_external_paths,
    )


def _warn_on_partial_materialization_result(result: Any, *, policy: str) -> None:
    missing = list(result.skipped_missing_source or [])
    failed = list(result.failed or [])
    if not missing and not failed:
        return

    summary = result.summary
    detail = str(summary) if summary else f"missing={len(missing)} failed={len(failed)}"
    logging.warning(
        "[Consist] Cached output materialization completed with partial results "
        "(policy=%s): %s",
        policy,
        detail,
    )


def _should_fallback_to_legacy_output_materialization(exc: Exception) -> bool:
    message = str(exc)
    partial_impl_markers = (
        "build_run_output_materialize_plan",
        "materialize_planned_outputs",
        "MaterializationResult",
    )
    return (
        isinstance(exc, AttributeError)
        and any(marker in message for marker in partial_impl_markers)
    ) or (
        isinstance(exc, RuntimeError)
        and "tracker has no database configured" in message
    )


def _materialize_cached_outputs_via_run_api(
    *,
    tracker: CacheHydrationContext,
    cached_run: Run,
    target_run: Run,
    active_options: ActiveRunCacheOptions,
    outputs_by_key: dict[str, Artifact],
) -> Optional[dict[str, str]]:
    store_output_keys = {
        k
        for k, v in outputs_by_key.items()
        if not get_artifact_storage_capabilities(v).supports_byte_copy_lifecycle
    }
    non_store_outputs = {
        k: v for k, v in outputs_by_key.items() if k not in store_output_keys
    }
    if active_options.cache_hydration == "outputs-requested":
        requested_paths = _requested_output_destinations(
            active_options=active_options,
            outputs_by_key=non_store_outputs,
            tracker=tracker,
        )
    else:
        requested_paths = dict(active_options.materialize_cached_output_paths or {})
        requested_paths.update(
            build_output_set_child_destinations(
                outputs=list(non_store_outputs.values()),
                output_set_roots=active_options.materialize_cached_output_set_roots
                or {},
            )
        )
    for store_key in store_output_keys:
        requested_paths.pop(store_key, None)
    requested_keys = list(requested_paths)
    hydrated_keys = set(non_store_outputs)
    missing_keys = sorted(set(requested_keys) - hydrated_keys)
    if missing_keys:
        logging.warning(
            "[Consist] Requested cached output materialization for missing keys: %s",
            missing_keys,
        )

    allowed_roots = _allowed_materialization_roots(tracker, target_run=target_run)

    from consist.core.materialize import (
        materialization_policy_scope,
        materialize_artifacts_from_sources,
    )

    is_eager = active_options.validate_cached_outputs == "eager"

    if active_options.cache_hydration == "outputs-all":
        if not active_options.materialize_cached_outputs_dir:
            raise ValueError(
                "cache_hydration='outputs-all' requires materialize_cached_outputs_dir"
            )
        with materialization_policy_scope(
            copy_mode=active_options.materialize_copy_mode,
            validate=is_eager,
            allow_external_paths=(allowed_roots is None),
        ):
            result = tracker.materialize_run_outputs(
                cached_run.id,
                target_root=Path(
                    active_options.materialize_cached_outputs_dir
                ).resolve(),
                source_root=active_options.materialize_cached_outputs_source_root,
                preserve_existing=True,
                on_missing="raise",
                db_fallback="if_ingested",
            )
        _warn_on_partial_materialization_result(result, policy="outputs-all")
        return dict(result.materialized or {})

    existing_keys = [key for key in requested_keys if key in hydrated_keys]
    if not existing_keys:
        return {}

    requested_destinations = {
        key: Path(requested_paths[key])
        for key in existing_keys
        if key in requested_paths
    }
    if not requested_destinations:
        return {}

    staging_parent = tracker.run_dir.resolve()
    with materialization_policy_scope(
        copy_mode=active_options.materialize_copy_mode,
        validate=is_eager,
        allow_hardlink=True,
        destinations_by_key=requested_destinations,
        allow_external_paths=(allowed_roots is None),
    ):
        result = tracker.materialize_run_outputs(
            cached_run.id,
            target_root=staging_parent,
            source_root=active_options.materialize_cached_outputs_source_root,
            keys=existing_keys,
            preserve_existing=False,
            on_missing="warn",
            db_fallback="if_ingested",
        )
    _warn_on_partial_materialization_result(result, policy="outputs-requested")

    direct_materialized: dict[str, str] = {}
    staged_items: list[tuple[Artifact, Path, Path]] = []
    for key, materialized_path in dict(result.materialized or {}).items():
        destination = requested_destinations.get(key)
        if destination is None:
            continue
        mat_path = Path(materialized_path)
        if mat_path.expanduser().absolute() == destination.expanduser().absolute():
            direct_materialized[key] = str(mat_path)
            continue
        artifact = outputs_by_key.get(key)
        if artifact is not None:
            staged_items.append((artifact, mat_path, destination))

    if staged_items:
        from consist.core.materialize import _cleanup_path

        direct_materialized.update(
            materialize_artifacts_from_sources(
                items=staged_items,
                allowed_base=allowed_roots,
                on_missing="warn",
                overwrite_existing=True,
                copy_mode=active_options.materialize_copy_mode,
                allow_hardlink=True,
            )
        )
        for _, mat_path, dest in staged_items:
            resolved_mat = mat_path.expanduser().absolute()
            if (
                resolved_mat != dest.expanduser().absolute()
                and resolved_mat.is_relative_to(staging_parent)
            ):
                _cleanup_path(mat_path)
    return direct_materialized


def _requested_output_destinations(
    *,
    active_options: ActiveRunCacheOptions,
    outputs_by_key: dict[str, Artifact],
    tracker: Optional[CacheHydrationContext] = None,
) -> dict[str, Path]:
    destinations = dict(active_options.materialize_cached_output_paths or {})
    destinations.update(
        build_output_set_child_destinations(
            outputs=list(outputs_by_key.values()),
            output_set_roots=active_options.materialize_cached_output_set_roots or {},
        )
    )
    if (
        active_options.validate_cached_outputs == "eager"
        or active_options.cache_hydration == "outputs-all"
    ):
        set_roots = active_options.materialize_cached_output_set_roots or {}
        for key, artifact in outputs_by_key.items():
            if key in destinations or key in set_roots:
                continue
            if artifact.driver == "artifact_set":
                continue
            if isinstance(artifact.meta, Mapping) and (
                artifact.meta.get("output_set_manifest") is True
                or artifact.meta.get("output_set_member") is True
                or (artifact.meta.get("is_ingested") is True and not artifact.uri)
            ):
                continue
            if not get_artifact_storage_capabilities(
                artifact
            ).supports_byte_copy_lifecycle:
                destinations.pop(key, None)
                continue
            resolved_dest: Optional[Path] = None
            if tracker is not None and artifact.uri:
                try:
                    uri_resolved = tracker.resolve_uri(artifact.uri)
                    if uri_resolved:
                        resolved_dest = Path(uri_resolved)
                except Exception:
                    resolved_dest = None
            if resolved_dest is None and artifact.abs_path:
                resolved_dest = Path(artifact.abs_path)
            if resolved_dest is not None:
                destinations[key] = resolved_dest
    for key, artifact in outputs_by_key.items():
        if not get_artifact_storage_capabilities(artifact).supports_byte_copy_lifecycle:
            destinations.pop(key, None)
    return destinations


def _remove_candidate_destination(destination: Path) -> None:
    if not destination.exists() or destination.is_symlink():
        return
    if destination.is_dir():
        shutil.rmtree(destination)
    else:
        destination.unlink()


def _artifact_identity(path: Path) -> str:
    from consist.core.materialize import _compute_path_checksum

    return _compute_path_checksum(path)


def _strict_requested_output_hydration(
    *,
    tracker: CacheHydrationContext,
    cached_run: Run,
    target_run: Run,
    active_options: ActiveRunCacheOptions,
    outputs_by_key: dict[str, Artifact],
) -> Optional[dict[str, str]]:
    """Materialize every requested output before admitting a cache hit."""
    requested_paths = _requested_output_destinations(
        active_options=active_options,
        outputs_by_key=outputs_by_key,
        tracker=tracker,
    )
    requested_keys = list(requested_paths)
    missing_keys = sorted(set(requested_keys) - set(outputs_by_key))
    if missing_keys:
        logging.warning(
            "[Consist] Rejecting cached output hydration; missing requested keys: %s",
            missing_keys,
        )
        return None

    allowed_roots = _allowed_materialization_roots(tracker, target_run=target_run)
    from consist.core.materialize import (
        _ensure_destination_not_symlink,
        _plan_run_output_hydration_with_unmapped_fallback,
        materialization_policy_scope,
        materialize_artifacts_from_sources,
        validate_allowed_materialization_destination,
    )

    plan_root = tracker.run_dir.resolve() / ".consist-plan"
    try:
        preflight = _plan_run_output_hydration_with_unmapped_fallback(
            cast("Tracker", tracker),
            cached_run,
            target_root=plan_root,
            destinations_by_key=(
                requested_paths
                if active_options.cache_hydration == "outputs-requested"
                else None
            ),
            source_root=active_options.materialize_cached_outputs_source_root,
            keys=requested_keys,
            preserve_existing=False,
            db_fallback="if_ingested",
            allow_external_paths=(allowed_roots is None),
        )
    except Exception as exc:
        logging.debug(
            "[Consist][cache] candidate %s rejected before materialization: "
            "preflight failure (%s)",
            cached_run.id,
            exc,
        )
        return None

    planned_keys = {key for planned_item in preflight.plan for key in planned_item.keys}
    if planned_keys != set(requested_keys):
        missing_source_keys = sorted(
            key
            for key, output in preflight.preflight_results.items()
            if output.status == "missing_source"
        )
        if missing_source_keys:
            logging.debug(
                "[Consist][cache] candidate %s rejected before materialization: "
                "missing recovery source (keys=%s)",
                cached_run.id,
                missing_source_keys,
            )
        else:
            rejected_keys = sorted(set(requested_keys) - planned_keys)
            logging.debug(
                "[Consist][cache] candidate %s rejected before materialization: "
                "preflight failure (keys=%s)",
                cached_run.id,
                rejected_keys,
            )
        return None

    already_in_place: dict[str, str] = {}
    planned_item_by_key: dict[str, Any] = {}
    for planned_item in preflight.plan:
        for key in planned_item.keys:
            planned_item_by_key[key] = planned_item
        if planned_item.source_path is None:
            continue
        try:
            resolved_source = planned_item.source_path.resolve()
        except OSError:
            continue
        if active_options.cache_hydration == "outputs-requested":
            for key in planned_item.keys:
                dest_raw = requested_paths.get(key)
                if dest_raw is None:
                    continue
                dest = Path(dest_raw)
                try:
                    if dest.exists() and dest.resolve() == resolved_source:
                        already_in_place[key] = str(dest.resolve())
                except OSError:
                    continue

    keys_to_promote = [key for key in requested_keys if key not in already_in_place]
    if not keys_to_promote:
        return already_in_place

    is_eager = active_options.validate_cached_outputs == "eager"
    copy_mode = active_options.materialize_copy_mode

    candidate_created: list[Path] = []
    candidate_backed_up: list[tuple[Path, Path]] = []
    backed_up_destinations: set[Path] = set()
    backup_root: Optional[Path] = None
    accepted = False
    try:
        promote_keys: list[str] = []
        promote_destinations: dict[str, Path] = {}
        for idx, key in enumerate(keys_to_promote):
            destination = Path(requested_paths[key])
            output_artifact = outputs_by_key[key]
            planned_item = planned_item_by_key[key]
            source_path = (
                Path(planned_item.source_path)
                if planned_item.source_path is not None
                else None
            )
            _ensure_destination_not_symlink(destination)
            if destination.exists():
                if is_eager and source_path is not None:
                    try:
                        manifest_valid = is_valid_directory_artifact_tree(
                            destination, output_artifact
                        )
                        if manifest_valid is True or (
                            manifest_valid is None
                            and _artifact_identity(destination)
                            == _artifact_identity(source_path)
                        ):
                            continue
                    except OSError as exc:
                        logging.warning(
                            "[Consist] Rejecting cached output hydration while "
                            "validating destination %s: %s",
                            destination,
                            exc,
                        )
                        return None
                resolved_destination = destination.resolve()
                validate_allowed_materialization_destination(
                    resolved_destination, allowed_roots
                )
                if (
                    source_path is not None
                    and source_path.is_dir() != destination.is_dir()
                ):
                    raise ValueError(
                        f"Destination type mismatch for {resolved_destination}; "
                        "refusing to overwrite."
                    )
                if backup_root is None:
                    staging_parent = tracker.run_dir.resolve()
                    staging_parent.mkdir(parents=True, exist_ok=True)
                    backup_root = Path(
                        tempfile.mkdtemp(
                            prefix="consist-cache-backup-",
                            dir=str(staging_parent),
                        )
                    )
                backup_path = backup_root / f"{idx}_{destination.name}"
                shutil.move(str(destination), str(backup_path))
                candidate_backed_up.append((destination, backup_path))
                backed_up_destinations.add(destination)
            elif destination not in backed_up_destinations:
                candidate_created.append(destination)

            promote_keys.append(key)
            promote_destinations[key] = destination

        if promote_keys:
            promote_keys_set = set(promote_keys)
            from consist.core import materialize as materialize_module

            promote_via_patched_helper = (
                materialize_module.materialize_artifacts_from_sources
                is not materialize_module._ORIGINAL_MATERIALIZE_ARTIFACTS_FROM_SOURCES
            )
            staging_parent = tracker.run_dir.resolve()
            with ExitStack() as stack:
                if promote_via_patched_helper:
                    staging_parent.mkdir(parents=True, exist_ok=True)
                    target_root_for_hydration = Path(
                        stack.enter_context(
                            tempfile.TemporaryDirectory(
                                prefix="consist-cache-hit-",
                                dir=str(staging_parent),
                            )
                        )
                    )
                else:
                    target_root_for_hydration = staging_parent

                with materialization_policy_scope(
                    copy_mode=copy_mode,
                    validate=is_eager,
                    allow_hardlink=True,
                    destinations_by_key=(
                        None if promote_via_patched_helper else promote_destinations
                    ),
                    allow_external_paths=(allowed_roots is None),
                ):
                    hydrated = tracker.materialize_run_outputs(
                        cached_run.id,
                        target_root=target_root_for_hydration,
                        source_root=active_options.materialize_cached_outputs_source_root,
                        keys=promote_keys,
                        preserve_existing=False,
                        on_missing="warn",
                        db_fallback="if_ingested",
                    )
                hydrated_paths = {
                    key: Path(path)
                    for key, path in dict(hydrated.materialized or {}).items()
                }
                if (
                    set(hydrated_paths) != promote_keys_set
                    or bool(hydrated.failed)
                    or bool(hydrated.skipped_missing_source)
                ):
                    logging.debug(
                        "[Consist][cache] candidate %s rejected after materialization: "
                        "copy/validation failure",
                        cached_run.id,
                    )
                    _warn_on_partial_materialization_result(
                        hydrated, policy="outputs-requested"
                    )
                    return None

                fallback_items: list[tuple[Artifact, Path, Path]] = []
                for key in promote_keys:
                    dest = promote_destinations[key]
                    mat_path = hydrated_paths[key]
                    if mat_path.expanduser().absolute() != dest.expanduser().absolute():
                        fallback_items.append((outputs_by_key[key], mat_path, dest))
                if fallback_items:
                    promoted = materialize_artifacts_from_sources(
                        items=fallback_items,
                        allowed_base=allowed_roots,
                        on_missing="warn",
                        overwrite_existing=True,
                        copy_mode=copy_mode,
                        allow_hardlink=True,
                    )
                    if not promote_via_patched_helper:
                        for _, mat_path, dest in fallback_items:
                            resolved_mat = mat_path.expanduser().absolute()
                            if (
                                resolved_mat != dest.expanduser().absolute()
                                and resolved_mat.is_relative_to(staging_parent)
                            ):
                                materialize_module._cleanup_path(mat_path)
                    if set(promoted) != {
                        artifact.key for artifact, _, _ in fallback_items
                    }:
                        logging.debug(
                            "[Consist][cache] candidate %s rejected after materialization: "
                            "copy/validation failure",
                            cached_run.id,
                        )
                        return None

        for key in promote_keys:
            destination = requested_paths[key]
            output_artifact = outputs_by_key[key]
            source_path = (
                Path(planned_item_by_key[key].source_path)
                if planned_item_by_key[key].source_path is not None
                else None
            )
            dest_path = Path(destination)
            if is_eager:
                manifest_valid = is_valid_directory_artifact_tree(
                    dest_path, output_artifact
                )
                invalid_dest = (
                    not dest_path.exists()
                    or manifest_valid is False
                    or (
                        manifest_valid is None
                        and source_path is not None
                        and _artifact_identity(dest_path)
                        != _artifact_identity(source_path)
                    )
                )
            else:
                invalid_dest = not dest_path.exists() or (
                    source_path is not None
                    and dest_path.is_dir() != source_path.is_dir()
                )
            if invalid_dest:
                logging.debug(
                    "[Consist][cache] candidate %s rejected after materialization: "
                    "copy/validation failure",
                    cached_run.id,
                )
                return None
        accepted = True
        return {
            key: str(Path(destination).resolve())
            for key, destination in requested_paths.items()
        }
    except (OSError, RuntimeError, ValueError) as exc:
        logging.debug(
            "[Consist][cache] candidate %s rejected after materialization: "
            "copy/validation failure (%s)",
            cached_run.id,
            exc,
        )
        logging.warning(
            "[Consist] Rejecting cached output hydration after promotion failure: %s",
            exc,
        )
        return None
    finally:
        if not accepted:
            for destination in candidate_created:
                try:
                    _remove_candidate_destination(destination)
                except OSError as exc:
                    logging.warning(
                        "[Consist] Failed to remove rejected cached destination %s: %s",
                        destination,
                        exc,
                    )
            for destination, backup_path in reversed(candidate_backed_up):
                try:
                    _remove_candidate_destination(destination)
                    if backup_path.exists():
                        destination.parent.mkdir(parents=True, exist_ok=True)
                        shutil.move(str(backup_path), str(destination))
                except OSError as exc:
                    logging.warning(
                        "[Consist] Failed to restore backed-up destination %s: %s",
                        destination,
                        exc,
                    )
        if backup_root is not None:
            shutil.rmtree(backup_root, ignore_errors=True)


def parse_materialize_cached_outputs_kwargs(
    kwargs: Dict[str, Any],
) -> tuple[
    str,
    Literal["warn", "miss"],
    Optional[Dict[str, Path]],
    Optional[Dict[str, Path]],
    Optional[Path],
    Optional[Path],
    str,
    bool,
    MaterializeCopyMode,
]:
    """
    Parse and validate cached-output materialization options from run kwargs.

    This keeps `Tracker.begin_run(...)` focused on orchestration by moving the
    parsing/validation of these cache-related knobs into `core.cache`.
    """
    retired_keys = [
        "materialize_cached_outputs",
        "materialize_cached_inputs",
        "resolve_cached_output_paths",
    ]
    used_retired = [key for key in retired_keys if key in kwargs]
    if used_retired:
        raise ValueError(
            "Retired cache options used: "
            + ", ".join(sorted(used_retired))
            + ". Use cache_hydration instead."
        )

    cache_hydration = str(kwargs.pop("cache_hydration", "metadata")).lower()
    cache_hydration_failure = str(kwargs.pop("cache_hydration_failure", "warn")).lower()
    materialize_cached_output_paths_raw = kwargs.pop(
        "materialize_cached_output_paths", None
    )
    materialize_cached_output_set_roots_raw = kwargs.pop(
        "materialize_cached_output_set_roots", None
    )
    materialize_cached_outputs_dir_raw = kwargs.pop(
        "materialize_cached_outputs_dir", None
    )
    materialize_cached_outputs_source_root_raw = kwargs.pop(
        "materialize_cached_outputs_source_root", None
    )
    validate_cached_outputs = str(kwargs.pop("validate_cached_outputs", "lazy")).lower()
    validate_materialized_inputs_raw = kwargs.pop("validate_materialized_inputs", False)
    validate_materialized_inputs = (
        False
        if validate_materialized_inputs_raw is None
        else validate_materialized_inputs_raw
    )
    typed_materialize_copy_mode = normalize_materialize_copy_mode(
        kwargs.pop("materialize_copy_mode", "auto")
    )

    if cache_hydration not in {
        "metadata",
        "inputs-missing",
        "outputs-requested",
        "outputs-all",
    }:
        raise ValueError(
            "cache_hydration must be one of: "
            "'metadata', 'inputs-missing', 'outputs-requested', 'outputs-all'"
        )

    if cache_hydration_failure not in {"warn", "miss"}:
        raise ValueError("cache_hydration_failure must be one of: 'warn', 'miss'")
    if cache_hydration_failure == "miss" and cache_hydration not in {
        "outputs-requested",
        "outputs-all",
    }:
        raise ValueError(
            "cache_hydration_failure='miss' requires "
            "cache_hydration='outputs-requested' or 'outputs-all'"
        )

    if validate_cached_outputs not in {"eager", "lazy"}:
        raise ValueError("validate_cached_outputs must be one of: 'eager', 'lazy'")
    if not isinstance(validate_materialized_inputs, bool):
        raise ValueError("validate_materialized_inputs must be a boolean")
    if validate_materialized_inputs and cache_hydration != "inputs-missing":
        raise ValueError(
            "validate_materialized_inputs=True requires "
            "cache_hydration='inputs-missing'"
        )

    if cache_hydration == "outputs-requested":
        if (
            materialize_cached_output_paths_raw is None
            and materialize_cached_output_set_roots_raw is None
        ):
            if validate_cached_outputs == "eager":
                materialize_cached_output_paths_raw = {}
            else:
                raise ValueError(
                    "cache_hydration='outputs-requested' requires materialize_cached_output_paths"
                )
        if materialize_cached_outputs_dir_raw is not None:
            raise ValueError(
                "cache_hydration='outputs-requested' does not use materialize_cached_outputs_dir"
            )
    elif cache_hydration == "outputs-all":
        if (
            materialize_cached_outputs_dir_raw is None
            and cache_hydration_failure != "miss"
        ):
            raise ValueError(
                "cache_hydration='outputs-all' requires materialize_cached_outputs_dir"
            )
        if materialize_cached_output_paths_raw is not None:
            raise ValueError(
                "cache_hydration='outputs-all' does not use materialize_cached_output_paths"
            )
    else:
        if (
            materialize_cached_output_paths_raw is not None
            or materialize_cached_output_set_roots_raw is not None
            or materialize_cached_outputs_dir_raw is not None
            or materialize_cached_outputs_source_root_raw is not None
        ):
            raise ValueError(
                "cache_hydration does not accept materialize_cached_output_paths or "
                "materialize_cached_outputs_dir or "
                "materialize_cached_outputs_source_root in metadata/inputs-missing "
                "modes."
            )

    materialize_cached_output_paths: Optional[Dict[str, Path]] = None
    if materialize_cached_output_paths_raw is not None:
        materialize_cached_output_paths = {
            str(k): Path(v)
            for k, v in dict(materialize_cached_output_paths_raw).items()
        }

    materialize_cached_output_set_roots: Optional[Dict[str, Path]] = None
    if materialize_cached_output_set_roots_raw is not None:
        materialize_cached_output_set_roots = {
            str(k): Path(v)
            for k, v in dict(materialize_cached_output_set_roots_raw).items()
        }

    materialize_cached_outputs_dir: Optional[Path] = (
        Path(materialize_cached_outputs_dir_raw)
        if materialize_cached_outputs_dir_raw is not None
        else None
    )
    materialize_cached_outputs_source_root: Optional[Path] = (
        Path(materialize_cached_outputs_source_root_raw)
        if materialize_cached_outputs_source_root_raw is not None
        else None
    )

    return (
        cache_hydration,
        cache_hydration_failure,
        materialize_cached_output_paths,
        materialize_cached_output_set_roots,
        materialize_cached_outputs_dir,
        materialize_cached_outputs_source_root,
        validate_cached_outputs,
        validate_materialized_inputs,
        typed_materialize_copy_mode,
    )


def hydrate_cache_hit_outputs(
    *,
    tracker: CacheHydrationContext,
    run: Run,
    cached_run: Run,
    options: Optional[ActiveRunCacheOptions] = None,
    link_outputs: bool = True,
) -> Optional[RunArtifacts]:
    """
    Hydrate cached outputs into the active run and optionally materialize bytes to disk.

    Notes
    -----
    - Hydration means: populate `tracker.current_consist.cached_run` and
      `tracker.current_consist.outputs` with Artifact objects from `cached_run`.
    - Materialization means: make the files exist on disk at requested destinations,
      using DB recovery where possible (see `consist.core.materialize`).
    """
    record = tracker.current_consist
    if record is None:
        raise RuntimeError("Cannot hydrate cache hit: no active run.")

    target_run = record.run
    cached_items = tracker.get_artifacts_for_run(cached_run.id)
    active_options = options or ActiveRunCacheOptions()
    strict_materialized: Optional[dict[str, str]] = None
    if (
        active_options.cache_hydration in {"outputs-requested", "outputs-all"}
        and active_options.cache_hydration_failure == "miss"
    ):
        strict_materialized = _strict_requested_output_hydration(
            tracker=tracker,
            cached_run=cached_run,
            target_run=target_run,
            active_options=active_options,
            outputs_by_key=dict(cached_items.outputs),
        )
        if strict_materialized is None:
            logging.info(
                "[Consist] Cache candidate %s rejected by strict requested-output admission.",
                cached_run.id,
            )
            return None

    record.cached_run = cached_run

    scenario_hint = (
        f", scenario='{cached_run.parent_run_id}'" if cached_run.parent_run_id else ""
    )
    logging.info(
        "✅ [Consist] Cache HIT for step '%s': matched cached run '%s'%s "
        "(signature=config+inputs+code, inputs=%d, outputs=%d).",
        run.id,
        cached_run.id,
        scenario_hint,
        len(cached_items.inputs),
        len(cached_items.outputs),
    )

    for key, art in list(cached_items.outputs.items()):
        cloned = art.with_resolver(tracker)
        cached_items.outputs[key] = cloned
        record.outputs.append(cloned)

    # Ensure the new (cached) run has DB links to its hydrated outputs.
    if link_outputs:
        db = tracker.db
        if db is not None:
            try:
                db.link_artifacts_to_run_bulk(
                    artifact_ids=[a.id for a in record.outputs],
                    run_id=run.id,
                    direction="output",
                )
            except Exception as e:
                logging.warning(
                    "[Consist] Failed to link cached outputs to run id=%s: %s",
                    run.id,
                    e,
                )

    # Optional physical materialization of cached outputs (copy-bytes-on-disk).
    # Core Consist defaults to "never" (artifact hydration only). Integrations and
    # advanced workflows can opt in when callers expect host paths to exist.
    try:
        if strict_materialized is not None:
            target_run.meta["materialized_outputs"] = strict_materialized
        elif active_options.cache_hydration in {"outputs-requested", "outputs-all"}:
            materialized: dict[str, str] = {}
            should_use_legacy = not _can_delegate_run_output_materialization(tracker)
            if not should_use_legacy:
                try:
                    materialized = (
                        _materialize_cached_outputs_via_run_api(
                            tracker=tracker,
                            cached_run=cached_run,
                            target_run=target_run,
                            active_options=active_options,
                            outputs_by_key={
                                artifact.key: artifact for artifact in record.outputs
                            },
                        )
                        or {}
                    )
                except Exception as exc:
                    if not _should_fallback_to_legacy_output_materialization(exc):
                        raise
                    if (
                        active_options.materialize_cached_outputs_source_root
                        is not None
                    ):
                        raise RuntimeError(
                            "cache-hydration source-root override requires the "
                            "run-scoped output materialization path."
                        ) from exc
                    should_use_legacy = True

            if (
                should_use_legacy
                and active_options.materialize_cached_outputs_source_root is not None
            ):
                raise RuntimeError(
                    "cache-hydration source-root override requires the run-scoped "
                    "output materialization path."
                )

            if should_use_legacy:
                from consist.core.materialize import (
                    build_materialize_items_for_keys,
                    materialize_artifacts_from_sources,
                )

                resolver = tracker.location_resolver
                resolver.prefetch(record.outputs, runs=[cached_run])

                def _find_existing_source(
                    art: Artifact, *, relative_path: Optional[Path] = None
                ) -> Optional[Path]:
                    """First iterated candidate whose canonical path exists."""
                    for cand in resolver.iter_candidates(
                        art,
                        relative_path=relative_path,
                        source_root=active_options.materialize_cached_outputs_source_root,
                        historical_run=cached_run,
                    ):
                        if cand.canonical_path.exists():
                            return cand.canonical_path
                    return None

                items: list[tuple[Artifact, Path, Path]] = []
                on_missing = "warn"

                if active_options.cache_hydration == "outputs-requested":
                    destinations = _requested_output_destinations(
                        active_options=active_options,
                        outputs_by_key={
                            artifact.key: artifact for artifact in record.outputs
                        },
                        tracker=tracker,
                    )
                    requested_items = build_materialize_items_for_keys(
                        record.outputs,
                        destinations_by_key=destinations,
                    )
                    unresolved_requested: list[tuple[str, str]] = []
                    for art, dest in requested_items:
                        if not get_artifact_storage_capabilities(
                            art
                        ).supports_byte_copy_lifecycle:
                            continue
                        source = _find_existing_source(art)
                        if source is not None:
                            items.append((art, source, Path(dest)))
                        else:
                            unresolved_requested.append(
                                (
                                    art.key,
                                    f"[Consist] Cannot materialize cached input {art.key!r}: source path missing.",
                                )
                            )
                    requested_keys = set(destinations.keys())
                    hydrated_keys = {a.key for a in record.outputs}
                    missing_keys = requested_keys - hydrated_keys
                    if missing_keys:
                        logging.warning(
                            "[Consist] Requested cached output materialization for missing keys: %s",
                            sorted(missing_keys),
                        )
                    for _, message in unresolved_requested:
                        logging.warning(message)
                else:  # outputs-all
                    on_missing = "raise"
                    if not active_options.materialize_cached_outputs_dir:
                        raise ValueError(
                            "cache_hydration='outputs-all' requires materialize_cached_outputs_dir"
                        )
                    out_dir = Path(
                        active_options.materialize_cached_outputs_dir
                    ).resolve()
                    for art in record.outputs:
                        if not get_artifact_storage_capabilities(
                            art
                        ).supports_byte_copy_lifecycle:
                            continue
                        relative_path = tracker.fs.get_remappable_relative_path(art.uri)
                        source = _find_existing_source(art, relative_path=relative_path)
                        if source is None or relative_path is None:
                            raise FileNotFoundError(
                                "[Consist] Cannot materialize cached input "
                                f"{art.key!r}: source path missing."
                            )
                        items.append((art, source, out_dir / relative_path))

                allowed_base = _allowed_materialization_roots(
                    tracker, target_run=target_run
                )
                materialized = materialize_artifacts_from_sources(
                    items=items,
                    allowed_base=allowed_base,
                    on_missing=on_missing,
                    overwrite_existing=(
                        active_options.cache_hydration == "outputs-requested"
                    ),
                )

            if materialized:
                target_run.meta["materialized_outputs"] = materialized

        def _update_hydrated_abs_path(
            predicate_key: Optional[str],
            resolve_fn,
        ) -> None:
            for idx, output_artifact in enumerate(record.outputs):
                if predicate_key is not None and output_artifact.key != predicate_key:
                    continue
                new_abs = resolve_fn(output_artifact)
                if new_abs is not None:
                    record.outputs[idx] = output_artifact.with_abs_path(new_abs)
            for out_key, output_artifact in list(cached_items.outputs.items()):
                if predicate_key is not None and out_key != predicate_key:
                    continue
                new_abs = resolve_fn(output_artifact)
                if new_abs is not None:
                    cached_items.outputs[out_key] = output_artifact.with_abs_path(
                        new_abs
                    )

        materialized_outputs = target_run.meta.get("materialized_outputs")
        if isinstance(materialized_outputs, Mapping):
            for m_key, hydrated_path in materialized_outputs.items():
                if isinstance(hydrated_path, str) and hydrated_path:
                    _update_hydrated_abs_path(
                        str(m_key),
                        lambda art, p=hydrated_path: resolve_artifact_entry_path(
                            art, p
                        ),
                    )

        if (
            active_options.cache_hydration == "outputs-all"
            and active_options.materialize_cached_outputs_dir is not None
            and strict_materialized is None
        ):
            resolver_for_all = tracker.location_resolver
            out_dir = Path(active_options.materialize_cached_outputs_dir).resolve()

            def _resolve_outputs_all_abs(output_artifact: Artifact) -> Optional[str]:
                if (
                    output_artifact.abs_path is not None
                    or get_artifact_storage_capabilities(
                        output_artifact
                    ).is_store_layout
                ):
                    return None
                try:
                    rel_path = resolver_for_all.remappable_relative_path(
                        output_artifact
                    )
                except Exception:
                    rel_path = None
                if rel_path is not None and (out_dir / rel_path).exists():
                    return resolve_artifact_entry_path(
                        output_artifact, out_dir / rel_path
                    )
                return None

            _update_hydrated_abs_path(None, _resolve_outputs_all_abs)
        elif active_options.cache_hydration in {"outputs-requested", "outputs-all"}:
            requested_dests = _requested_output_destinations(
                active_options=active_options,
                outputs_by_key=dict(cached_items.outputs),
                tracker=tracker,
            )

            def _resolve_requested_abs(output_artifact: Artifact) -> Optional[str]:
                if output_artifact.abs_path is not None:
                    return None
                req_dest = requested_dests.get(output_artifact.key)
                if req_dest is not None and Path(req_dest).exists():
                    return resolve_artifact_entry_path(output_artifact, req_dest)
                return None

            _update_hydrated_abs_path(None, _resolve_requested_abs)
            for set_key, set_root in (
                active_options.materialize_cached_output_set_roots or {}
            ).items():
                if not Path(set_root).exists():
                    continue
                resolved_set_root = str(Path(set_root).resolve())
                _update_hydrated_abs_path(
                    set_key,
                    lambda art, root_str=resolved_set_root: (
                        root_str if art.abs_path is None else None
                    ),
                )
    except Exception as e:
        if active_options.materialize_cached_outputs_source_root is not None:
            raise
        if active_options.cache_hydration == "outputs-all":
            raise
        logging.warning(
            "[Consist] Failed to materialize cached outputs (policy=%s): %s",
            active_options.cache_hydration,
            e,
        )

    target_run.meta["cache_hit"] = True
    target_run.meta["cache_source"] = cached_run.id
    target_run.meta["declared_outputs"] = list(cached_items.outputs.keys())

    return cached_items


def validate_cached_run_outputs(
    *,
    tracker: CacheValidationContext,
    run: Run,
    options: Optional[ActiveRunCacheOptions],
) -> bool:
    """
    Validate that cached outputs for a run still exist on disk (or are ingested).

    Parameters
    ----------
    tracker : CacheValidationContext
        Tracker-like context that provides DB access, mounts, and URI resolution.
    run : Run
        Cached run whose outputs should be validated.
    options : Optional[ActiveRunCacheOptions]
        Active cache options controlling validation policy.

    Returns
    -------
    bool
        True if all required outputs are present or validation is disabled.
    """
    if tracker.db is None:
        return True

    policy = "eager"
    if options:
        policy = str(options.validate_cached_outputs or "eager").lower()

    run_artifacts = tracker.get_artifacts_for_run(run.id)
    outputs = list(run_artifacts.outputs.values())
    if policy != "eager":
        outputs = [
            art
            for art in outputs
            if get_artifact_storage_capabilities(art).always_validate_on_cache_hit
        ]
        if not outputs:
            return True
    resolver = tracker.location_resolver
    resolver.prefetch(outputs, runs=[run])

    for art in outputs:
        resolved_path = tracker.resolve_uri(art.uri)
        meta = art.meta if isinstance(art.meta, Mapping) else {}
        if get_artifact_storage_capabilities(art).is_store_layout:
            if is_remote_uri(art.uri, artifact=art, tracker=tracker):
                continue
            if art.digest is None or get_digest_driver(art.digest.scheme) is None:
                logging.warning(
                    "⚠️ Cache Validation Failed. Missing digest or digest driver for store artifact %s (digest=%s)",
                    art.uri,
                    art.digest,
                )
                return False
            verify_content = policy == "eager"
            found_store = False
            for cand in resolver.iter_candidates(art, include_current_uri=True):
                if verify_candidate_against_artifact(
                    cand.canonical_path, art, verify_digest_content=verify_content
                ):
                    found_store = True
                    break
            if not found_store:
                logging.warning(
                    "⚠️ Cache Validation Failed. Store validation failed for %s\nResolved path: %s",
                    art.uri,
                    resolved_path,
                )
                return False
            continue
        is_dir_manifest = (
            meta.get("directory_artifact") is True
            or meta.get("directory_manifest") is not None
        )
        if not is_dir_manifest and Path(resolved_path).exists():
            continue
        if meta.get("is_ingested", False):
            continue

        found_recovery = False
        for cand in resolver.iter_candidates(art, include_current_uri=True):
            cand_path = cand.mount_canonical_lexical_path
            if cand_path.exists() and _candidate_matches_cache_policy(
                tracker.db,
                art,
                cand_path,
                cand=cand,
                hashing_strategy="none",
            ):
                found_recovery = True
                break
        if found_recovery:
            continue

        from consist.tools.mount_diagnostics import (
            build_mount_resolution_hint,
            format_missing_artifact_mount_help,
        )

        hint = build_mount_resolution_hint(
            art.uri, artifact_meta=art.meta, mounts=tracker.mounts
        )
        help_text = (
            "\n" + format_missing_artifact_mount_help(hint, resolved_path=resolved_path)
            if hint
            else f"\nResolved path: {resolved_path}"
        )
        logging.warning(
            "⚠️ Cache Validation Failed. Missing: %s%s",
            art.uri,
            help_text,
        )
        return False
    return True


def _has_verifiable_digest(artifact: Artifact) -> bool:
    digest = artifact.digest
    if digest is None:
        return False
    if not is_portable_digest_scheme(digest.scheme):
        return False
    if digest.scheme == "output_set_v1:sha256":
        from consist.core.materialize import get_output_set_member_paths

        return get_output_set_member_paths(artifact) is not None
    return True


def _verify_artifact_path_digest(artifact: Artifact, path: Path) -> bool:
    manifest_valid = is_valid_directory_artifact_tree(path, artifact)
    if manifest_valid is not None:
        return manifest_valid
    digest = artifact.digest
    if digest is None or get_digest_driver(digest.scheme) is None:
        return False
    from consist.core.materialize import _artifact_digest_options

    try:
        return verify_digest(
            path,
            digest,
            driver=artifact.driver,
            member=artifact.member,
            options=_artifact_digest_options(artifact),
        )
    except (ValueError, OSError):
        return False


def materialize_missing_inputs(
    *, tracker: CacheMaterializationContext, options: Optional[ActiveRunCacheOptions]
) -> None:
    """
    Copy cached-input artifacts into the current run_dir when needed.
    """
    active_options = options or ActiveRunCacheOptions()
    if active_options.cache_hydration != "inputs-missing":
        return
    if not tracker.current_consist:
        return
    db = tracker.db
    if db is None:
        return

    def _should_preserve_existing_input(artifact: Artifact, path: Path) -> bool:
        manifest_valid = is_valid_directory_artifact_tree(path, artifact)
        if manifest_valid is not None:
            return manifest_valid
        if not _has_verifiable_digest(artifact):
            return True
        if (
            artifact.digest is not None
            and artifact.digest.scheme == "caller_supplied_v1:sha256"
        ):
            return True
        if tracker.identity.hashing_strategy != "full":
            return True
        try:
            return _verify_artifact_path_digest(artifact, path)
        except FileNotFoundError:
            return False
        except (OSError, ValueError) as exc:
            logging.debug(
                "[Consist] Could not validate existing input %s at %s: %s",
                artifact.key,
                path,
                exc,
            )
            return True

    items: list[tuple[Artifact, Path, Path]] = []
    db_items: list[tuple[Artifact, Path, bool]] = []

    resolver = tracker.location_resolver
    resolver.prefetch(
        list(tracker.current_consist.inputs),
        runs=[tracker.current_consist.run],
    )

    from consist.core.materialize import get_staging_target

    for artifact in tracker.current_consist.inputs:
        if (
            not artifact.run_id
            or not get_artifact_storage_capabilities(
                artifact
            ).supports_byte_copy_lifecycle
        ):
            continue

        target = get_staging_target(artifact)
        destination = Path(tracker.resolve_uri(artifact.uri))
        if target.is_present(destination):
            if not active_options.validate_materialized_inputs:
                continue
            if _should_preserve_existing_input(artifact, destination):
                continue

        dest_resolved = destination.resolve()
        source: Path | None = None
        for cand in resolver.iter_candidates(artifact):
            if cand.canonical_path.resolve() == dest_resolved:
                continue
            val_path = cand.mount_canonical_lexical_path
            if target.is_present(val_path) and _candidate_matches_cache_policy(
                tracker.db,
                artifact,
                val_path,
                cand=cand,
                validate_content=active_options.validate_materialized_inputs,
                hashing_strategy=tracker.identity.hashing_strategy,
                reject_caller_supplied=False,
            ):
                source = cand.canonical_path
                break
        if source is not None:
            items.append((artifact, source, destination))
            continue

        if artifact.meta.get("is_ingested", False):
            if destination.exists() and destination.is_dir():
                logging.warning(
                    "[Consist] Cannot materialize ingested input %r over "
                    "directory destination %s.",
                    artifact.key,
                    destination,
                )
                continue
            db_items.append((artifact, destination, destination.exists()))

    materialized: dict[str, str] = {}

    if items:
        from consist.core.materialize import materialize_artifacts_from_sources

        allowed_base = _allowed_materialization_roots(
            tracker, target_run=tracker.current_consist.run
        )
        materialized.update(
            materialize_artifacts_from_sources(
                items,
                allowed_base=allowed_base,
                on_missing="warn",
                overwrite_existing=active_options.validate_materialized_inputs,
            )
        )
        for artifact, _, destination in items:
            tracker.current_consist.replace_artifact(
                artifact.with_abs_path(str(destination))
            )

    if db_items:
        from consist.core.materialize import materialize_ingested_artifact_from_db

        for artifact, destination, overwrite in db_items:
            materialized_path = materialize_ingested_artifact_from_db(
                artifact=artifact,
                tracker=cast("Tracker", tracker),
                destination=destination,
                overwrite=overwrite,
            )
            materialized[artifact.key] = materialized_path
            tracker.current_consist.replace_artifact(
                artifact.with_abs_path(materialized_path)
            )

    if materialized:
        tracker.current_consist.run.meta["materialized_inputs"] = materialized


def materialize_requested_inputs(
    *,
    tracker: CacheMaterializationContext,
    options: Optional[ActiveRunCacheOptions],
) -> dict[str, str]:
    """
    Stage explicitly requested input paths for the active run.
    """
    active_options = options or ActiveRunCacheOptions()
    if active_options.requested_input_materialization != "requested":
        return {}
    if not tracker.current_consist:
        return {}

    requested_mode = active_options.requested_input_materialization_mode or "copy"
    requested_paths = active_options.requested_input_paths or {}
    requested_artifact_ids = active_options.requested_input_artifact_ids or {}
    if not requested_paths:
        return {}

    run = tracker.current_consist.run
    inputs_by_key: dict[str, list[Artifact]] = {}
    for artifact in tracker.current_consist.inputs:
        inputs_by_key.setdefault(artifact.key, []).append(artifact)

    allowed_base = _allowed_materialization_roots(tracker, target_run=run)
    staged: dict[str, str] = {}

    resolver = tracker.location_resolver
    resolver.prefetch(list(tracker.current_consist.inputs), runs=[run])
    validate_requested_source = not (
        active_options.requested_input_validate_content_hash == "never"
        and not active_options.requested_input_strict_snapshot
    )

    def _content_signature(path: Path) -> Optional[str]:
        if path.is_dir():
            return str(compute_digest(path, driver="directory"))
        if path.is_file():
            return str(compute_digest(path, driver="binary"))
        return None

    def _artifact_hash_matches_path(artifact: Artifact, path: Path) -> bool:
        if not _has_verifiable_digest(artifact):
            return False
        return _verify_artifact_path_digest(artifact, path)

    def _paths_match(source: Path, destination: Path) -> bool:
        if source.resolve() == destination.resolve():
            return True
        source_sig = _content_signature(source)
        destination_sig = _content_signature(destination)
        return source_sig is not None and source_sig == destination_sig

    def _remove_existing(path: Path) -> None:
        if path.is_dir() and not path.is_symlink():
            shutil.rmtree(path)
        else:
            path.unlink()

    def _resolve_source(
        artifact: Artifact, *, skip_path: Optional[Path] = None
    ) -> Optional[Path]:
        from consist.core.materialize import get_staging_target

        target = get_staging_target(artifact)
        fallback_source: Optional[Path] = None

        def _iter_probes() -> Iterator[
            tuple[Path, Path, Optional["ResolvedCandidate"]]
        ]:
            resolved_uri = tracker.resolve_uri(artifact.uri) if artifact.uri else ""
            if resolved_uri:
                p = Path(resolved_uri)
                yield p, p, None
            if artifact.abs_path:
                p = Path(artifact.abs_path)
                yield p, p, None
            for cand in resolver.iter_candidates(artifact):
                yield cand.mount_canonical_lexical_path, cand.canonical_path, cand

        for val_path, return_path, cand in _iter_probes():
            if skip_path is not None and val_path.resolve() == skip_path:
                continue
            if target.is_present(val_path):
                if _candidate_matches_cache_policy(
                    tracker.db,
                    artifact,
                    val_path,
                    cand=cand,
                    validate_content=validate_requested_source,
                    hashing_strategy=tracker.identity.hashing_strategy,
                    reject_caller_supplied=True,
                ):
                    return return_path
                if fallback_source is None:
                    fallback_source = return_path

        if (
            isinstance(artifact.meta, Mapping)
            and artifact.meta.get("is_ingested", False)
            and not active_options.requested_input_strict_snapshot
        ):
            return None

        return fallback_source

    staged_by_destination: dict[Path, uuid.UUID] = {}

    def _mark_staged(key: str, path: Path, artifact: Artifact) -> None:
        resolved_str = str(path)
        updated = artifact.with_abs_path(resolved_str)
        if tracker.current_consist is not None:
            tracker.current_consist.replace_artifact(updated)
        staged[key] = resolved_str
        if updated.id is not None:
            staged_by_destination[path] = updated.id

    for key, destination in requested_paths.items():
        is_strict_snapshot = active_options.requested_input_strict_snapshot
        requested_artifact_id = requested_artifact_ids.get(key)
        if requested_artifact_id is not None:
            matches = list(
                {
                    str(artifact.id): artifact
                    for artifact in tracker.current_consist.inputs
                    if str(artifact.id) == requested_artifact_id
                }.values()
            )
        else:
            matches = inputs_by_key.get(key, [])
        if not matches:
            raise ValueError(
                format_problem_cause_fix(
                    problem=(
                        f"Requested input materialization key {key!r} was not "
                        "present in the resolved run inputs."
                    ),
                    cause=(
                        "Requested staging destinations must correspond to a "
                        "resolved input artifact key."
                    ),
                    fix=(
                        "Choose keys from the resolved inputs mapping, or remove "
                        "the entry from execution_options.input_paths."
                    ),
                )
            )
        if len(matches) > 1:
            raise ValueError(
                format_problem_cause_fix(
                    problem=(
                        f"Requested input materialization key {key!r} is ambiguous."
                    ),
                    cause="Multiple resolved input artifacts share the same key.",
                    fix=(
                        "Use unique input keys for the run, or stage a different key."
                    ),
                )
            )

        artifact = matches[0]

        from consist.core.materialize import (
            _ensure_destination_not_symlink,
            get_staging_target,
            materialize_artifacts_from_sources,
            materialize_ingested_artifact_from_db,
            validate_allowed_materialization_destination,
        )

        _ensure_destination_not_symlink(Path(destination))
        destination_path = Path(destination).resolve()

        validate_allowed_materialization_destination(destination_path, allowed_base)
        destination_path.parent.mkdir(parents=True, exist_ok=True)

        if (
            artifact.id is not None
            and staged_by_destination.get(destination_path) == artifact.id
        ):
            _mark_staged(key, destination_path, artifact)
            continue

        target = get_staging_target(artifact)
        is_output_set = target.is_output_set
        has_digest = _has_verifiable_digest(artifact)
        dest_digest_failed = False

        if destination_path.exists():
            if is_strict_snapshot:
                raise ValueError("Resolved binding snapshot destination must be fresh.")
            if is_output_set and destination_path.is_dir():
                if target.is_present(destination_path):
                    if _artifact_hash_matches_path(artifact, destination_path):
                        _mark_staged(key, destination_path, artifact)
                        continue
                    dest_digest_failed = True

        source_path = _resolve_source(
            artifact, skip_path=destination_path if dest_digest_failed else None
        )
        if destination_path.exists():
            is_shared_output_set_dir = is_output_set and destination_path.is_dir()
            same_as_source = source_path is not None and (
                source_path.resolve() == destination_path
                if is_shared_output_set_dir
                else _paths_match(source_path, destination_path)
            )
            if not is_shared_output_set_dir and source_path is None and has_digest:
                if _artifact_hash_matches_path(artifact, destination_path):
                    _mark_staged(key, destination_path, artifact)
                    continue
            if same_as_source or (
                is_shared_output_set_dir and dest_digest_failed and source_path is None
            ):
                if (
                    active_options.requested_input_validate_content_hash == "if-present"
                    and has_digest
                    and (
                        dest_digest_failed
                        or not _artifact_hash_matches_path(artifact, destination_path)
                    )
                ):
                    raise ValueError(
                        format_problem_cause_fix(
                            problem=f"Hash mismatch for existing input {key!r}.",
                            cause=(
                                "The existing input bytes do not match the artifact hash."
                            ),
                            fix=(
                                "Verify the existing input or disable hash validation for "
                                "this staging request."
                            ),
                        )
                    )
                if same_as_source:
                    _mark_staged(key, destination_path, artifact)
                    continue

            if not same_as_source and requested_mode != "copy":
                raise ValueError(
                    format_problem_cause_fix(
                        problem=(
                            "requested_input_materialization_mode must be 'copy'."
                        ),
                        cause="Only copy-based requested input staging is supported.",
                        fix=(
                            "Use execution_options=ExecutionOptions("
                            "input_materialization_mode='copy')."
                        ),
                    )
                )
            if not is_shared_output_set_dir and (
                source_path is not None or artifact.meta.get("is_ingested", False)
            ):
                _remove_existing(destination_path)

        if source_path is None:
            if is_strict_snapshot:
                raise FileNotFoundError(
                    f"[Consist] Cannot stage strict input {artifact.key!r}: source path missing."
                )
            if artifact.meta.get("is_ingested", False):
                staged_path = Path(
                    materialize_ingested_artifact_from_db(
                        artifact=artifact,
                        tracker=cast("Tracker", tracker),
                        destination=destination_path,
                        overwrite=False,
                    )
                ).resolve()
                if (
                    active_options.requested_input_validate_content_hash == "if-present"
                    and has_digest
                    and not _artifact_hash_matches_path(artifact, staged_path)
                ):
                    raise ValueError(
                        format_problem_cause_fix(
                            problem=(
                                f"Hash mismatch after staging ingested input {key!r}."
                            ),
                            cause=(
                                "The reconstructed bytes do not match the artifact hash."
                            ),
                            fix=(
                                "Verify the source data in DuckDB or disable hash "
                                "validation for this staging request."
                            ),
                        )
                    )
                _mark_staged(key, staged_path, artifact)
                continue
            raise FileNotFoundError(
                f"[Consist] Cannot stage input {artifact.key!r}: source path missing."
            )

        if source_path.resolve() == destination_path:
            _mark_staged(key, destination_path, artifact)
            continue

        if is_strict_snapshot:
            meta = artifact.meta if isinstance(artifact.meta, Mapping) else {}
            directory_manifest = meta.get("directory_manifest")
            create_execution_snapshot(
                source=source_path,
                destination=destination_path,
                identity=trusted_digest_from_artifact(artifact),
                directory_manifest=(
                    directory_manifest
                    if isinstance(directory_manifest, Mapping)
                    else None
                ),
                output_set_member_paths=target.member_paths,
                allowed_base=allowed_base,
            )
            _mark_staged(key, destination_path, artifact)
            continue

        materialize_artifacts_from_sources(
            items=[(artifact, source_path, destination_path)],
            allowed_base=allowed_base,
            on_missing="raise",
            overwrite_existing=is_output_set,
        )

        if (
            active_options.requested_input_validate_content_hash == "if-present"
            and has_digest
            and not _artifact_hash_matches_path(artifact, destination_path)
        ):
            raise ValueError(
                format_problem_cause_fix(
                    problem=f"Hash mismatch after staging input {key!r}.",
                    cause="The staged file bytes do not match the artifact hash.",
                    fix=(
                        "Verify the source artifact or disable hash validation for "
                        "this staging request."
                    ),
                )
            )

        _mark_staged(key, destination_path, artifact)

    if staged and logging.getLogger().isEnabledFor(logging.INFO):
        from consist.core.materialize import (
            emit_directory_rollup_summary,
            record_directory_rollup,
        )

        directory_rollups: dict[str, tuple[int, int]] = {}
        for key, staged_path_str in staged.items():
            matches = inputs_by_key.get(key, [])
            art = matches[0] if matches else None
            if art is not None:
                record_directory_rollup(
                    directory_rollups,
                    art,
                    Path(staged_path_str),
                    fallback_key=key,
                    allow_dir_stat_probe=False,
                )

        emit_directory_rollup_summary(
            "Staged directory inputs", directory_rollups, step_id=run.id
        )

    return staged
