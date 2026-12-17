import json
import re
from collections.abc import Mapping as MappingABC
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import replace
from datetime import date, datetime
import logging
import os
import shutil
import tempfile
from types import MappingProxyType
import uuid
import warnings
import weakref
from pathlib import Path
from typing import (
    Any,
    Callable,
    ContextManager,
    Dict,
    Hashable,
    Iterable,
    Iterator,
    List,
    Literal,
    Mapping,
    Optional,
    Sequence,
    TYPE_CHECKING,
    Tuple,
    Type,
    TypeVar,
    Union,
    cast,
)

import pandas as pd
from pydantic import BaseModel

from consist.core.artifact_schemas import ArtifactSchemaManager
from consist.core.artifact_facets import ArtifactFacetManager
from consist.core.artifacts import ArtifactManager
from consist.core.cache import (
    ActiveRunCacheOptions,
)
from consist.core.run_resolution import (
    InputBindingRole,
    ManifestInputBinding,
    is_xarray_dataset as _is_xarray_dataset,
    preview_run_artifact_dir as _preview_run_artifact_dir,
    resolve_input_reference_configured as _resolve_input_reference_configured,
    resolve_input_refs as _resolve_input_refs,
    resolve_output_path as _resolve_output_path,
    write_xarray_dataset as _write_xarray_dataset,
)
from consist.core.resolved_binding import (
    _StrictBindingInvocationContext,
    _validate_strict_binding_invocation_context,
)
from consist.core.location_resolver import LocationResolver
from consist.core.tracker_artifact_logging import ArtifactLoggingCoordinator
from consist.core.tracker_artifact_queries import TrackerArtifactQueryService
from consist.core.tracker_lifecycle import RunLifecycleCoordinator
from consist.core.tracker_history import TrackerHistoryService
from consist.core.tracker_orchestration import RunTraceCoordinator, RunTraceHelpers
from consist.core.tracker_recovery import TrackerRecoveryService
from consist.core.tracker_archive import TrackerArchiveService
from consist.core.tracker_config import TrackerConfig
from consist.core.tracker_config_plans import TrackerConfigPlanService
from consist.core.config_canonicalization import (
    ConfigAdapter,
    ConfigAdapterOptions,
    CanonicalConfig,
    CanonicalizationResult,
    ConfigContribution,
    ConfigPlan,
    SupportsRunWithConfigOverrides,
)
from consist.core.config_facets import ConfigFacetManager
from consist.core.decorators import define_step as define_step_decorator
from consist.core.container_policy import (
    ChildRecoveryPolicy,
    ContainerRecoveryUnit,
)
from consist.core.error_messages import format_problem_cause_fix
from consist.core.events import EventManager
from consist.core.fs import FileSystemManager, MaterializeCopyMode
from consist.core.identity import IdentityManager
from consist.core.gtfs import (
    GTFS_BUNDLE_SOURCE_KEY,
    GtfsCanonicalizationResult,
    canonicalize_gtfs_bundle,
)
from consist.digest import Digest, normalize_json
from consist.core.indexing import IndexBySpec
from consist.core.persistence import (
    ArtifactSchemaSelection,
    DatabaseManager,
    ProvenanceWriter,
    SchemaProfileSource,
)
from consist.core.views import ViewFactory
from consist.core.ingestion import ingest_artifact
from consist.core.lineage import LineageService
from consist.core.materialize import (
    ArchivedRunOutputFilesReport,
    ArtifactRecoveryCopyRegistration,
    MaterializedArtifact,
    RunOutputRecoveryCopiesRegistration,
    hydrate_run_outputs as hydrate_run_outputs_core,  # noqa: F401
    hydrate_run_outputs_to_destinations as hydrate_run_outputs_to_destinations_core,  # noqa: F401
)
from consist.core.matrix import MatrixViewFactory
from consist.core.netcdf_views import NetCdfMetadataView
from consist.core.openmatrix_views import OpenMatrixMetadataView
from consist.core.spatial_views import SpatialMetadataView
from consist.core.queries import RunQueryService
from consist.core.settings import ConsistSettings
from consist.core.stores import HotDataStore, MetadataStore
from consist.core.workflow import OutputCapture, ScenarioContext
from consist.models.gtfs import GTFS_SCHEMAS
from consist.models.artifact import (
    Artifact,
    ArchivedOutputs,
)
from consist.models.artifact_schema import ArtifactSchema, ArtifactSchemaField
from consist.models.run import (
    ConsistRecord,
    CouplerSnapshotPhase,
    Run,
    RunArtifacts,
    RunBindingInvocation,
    RunResult,
)
from consist.types import (
    BuiltinSchemaLiteral,
    ArtifactRef,
    CacheOptions,
    CodeIdentityMode,
    ExecutionOptions,
    FacetLike,
    H5ChildSelectionMode,
    H5ChildSpec,
    HashInputs,
    IdentityInputs,
    OutputPolicyOptions,
    OutputPathRef,
    OutputSet,
    ParameterizedSQL,
    RunCompletionArchivePolicy,
    RunInputRef,
)

if TYPE_CHECKING:
    from consist.core.tracker_recovery import ArtifactPathResolution
    from consist.core.storage_summary import StorageGroupBy, StorageSummary
    from consist.core.command_exec import CommandExecutionResult, SubcommandResult
    from consist.core.coupler import Coupler
    from consist.core.materialize import (
        HydratedRunOutputsResult,
        MaterializedArtifact,
        MaterializationResult,
        StagedInput,
        StagedInputsResult,
    )
    from consist.core.step_context import StepContext
    from consist.runset import RunSet
    from ibis.backends.duckdb import Backend as IbisDuckDBBackend
    from ibis.expr.types import Table as IbisTable

from consist.errors import DeprecatedViewsError

AccessMode = Literal["standard", "analysis", "read_only"]
_QueryModelT = TypeVar("_QueryModelT")
_SAFE_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_RAW_STRICT_BINDING_CONTROL_KEYS = frozenset(
    {
        "_consist_strict_binding_json",
        "_strict_binding_context",
        "requested_input_strict_snapshot",
        "strict_binding_identity",
        "strict_binding_json",
    }
)


def _reject_raw_strict_binding_controls(kwargs: Mapping[str, Any]) -> None:
    """Keep strict cache controls unavailable on public lifecycle entrypoints."""
    controls = set(kwargs).intersection(_RAW_STRICT_BINDING_CONTROL_KEYS)
    identity_overrides = kwargs.get("_consist_identity_config_overrides")
    if isinstance(identity_overrides, MappingABC) and (
        "__consist_resolved_binding__" in identity_overrides
    ):
        controls.add("_consist_identity_config_overrides")
    if controls:
        raise ValueError(
            "raw strict binding controls are not supported on public Tracker APIs: "
            + ", ".join(sorted(controls))
        )


def _is_safe_identifier(identifier: str) -> bool:
    return bool(_SAFE_IDENTIFIER_RE.fullmatch(identifier))


def _quote_ident(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def _env_bool(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


class Tracker:
    """
    The central orchestrator for Consist, managing the lifecycle of a Run and its associated Artifacts.

    The Tracker is responsible for:

    1.  Initiating and managing the state of individual "Runs" (e.g., model executions, data processing steps).

    2.  Logging "Artifacts" (input files, output data, etc.) and their relationships to runs.

    3.  Implementing a **dual-write mechanism**, logging provenance to both
        human-readable JSON files (`consist.json`) and a DuckDB-backed store.
        In this refactor phase, one configured ``db_path`` still points to a
        single local DuckDB file used by both internal stores:
        ``metadata_store`` (runs/artifacts/lineage metadata) and
        ``hot_data_store`` (`global_tables.*` ingest/load surfaces).

    4.  Providing **path virtualization** to make runs portable across different environments,
        as described in the "Path Resolution & Mounts" architectural section.

    5.  Facilitating **smart caching** based on a Merkle DAG strategy, enabling "run forking" and "hydration"
        of previously computed results.
    """

    _active_coupler: Optional["Coupler"] = None
    _couplers: Optional[weakref.WeakSet["Coupler"]] = None
    _artifact_abs_path_overrides: Optional[
        Dict[uuid.UUID, Tuple[Optional[str], Optional[str]]]
    ] = None

    def _compat_attr(self, name: str) -> Any:
        """Read optional compatibility state from partially initialized trackers."""
        try:
            return object.__getattribute__(self, name)
        except AttributeError:
            return None

    def _record_artifact_abs_path_override(
        self, artifact: Artifact, abs_path: Optional[str]
    ) -> None:
        overrides = self._compat_attr("_artifact_abs_path_overrides")
        if overrides is None:
            overrides = {}
            self._artifact_abs_path_overrides = overrides
        overrides[artifact.id] = (artifact._abs_path, abs_path)

    def artifact_abs_path_override(
        self, artifact: Artifact
    ) -> Optional[Tuple[Optional[str], Optional[str]]]:
        overrides = self._compat_attr("_artifact_abs_path_overrides")
        if not overrides:
            return None
        return overrides.get(artifact.id)

    def resolve_artifact_path(
        self,
        artifact: Artifact,
        *,
        allow_recovery_roots: bool = True,
        verify_digest: bool = False,
        ignore_runtime_abs_path: bool = False,
        now_ns: Optional[int] = None,
    ) -> Optional[Path]:
        """Return an existing local artifact path, including recovery locations."""
        return self.inspect_artifact_path(
            artifact,
            allow_recovery_roots=allow_recovery_roots,
            verify_digest=verify_digest,
            ignore_runtime_abs_path=ignore_runtime_abs_path,
            now_ns=now_ns,
        ).path

    def _resolve_artifact_path_for_access(self, artifact: Artifact) -> Path:
        """Preserve Artifact.path's legacy nominal-path and settlement behavior."""
        from consist.core.tracker_recovery import (
            resolve_verified_local_path_with_diagnostics,
        )

        resolved, mismatch = resolve_verified_local_path_with_diagnostics(
            self, artifact
        )
        if resolved is not None:
            return resolved
        if mismatch:
            raise FileNotFoundError(
                f"Artifact {artifact.key!r} failed witness/digest verification "
                "and has no verified recovery location."
            )
        if artifact._abs_path:
            return Path(artifact._abs_path)
        return Path(self.resolve_uri(artifact.uri))

    def inspect_artifact_path(
        self,
        artifact: Artifact,
        *,
        allow_recovery_roots: bool = True,
        verify_digest: bool = False,
        ignore_runtime_abs_path: bool = False,
        now_ns: Optional[int] = None,
    ) -> "ArtifactPathResolution":
        """Inspect local candidates without changing the location ledger."""
        from consist.core.tracker_recovery import inspect_artifact_path_detailed

        return inspect_artifact_path_detailed(
            self,
            artifact,
            allow_recovery_roots=allow_recovery_roots,
            verify_digest=verify_digest,
            ignore_runtime_abs_path=ignore_runtime_abs_path,
            now_ns=now_ns,
        )

    def resolve_artifact_paths(
        self,
        artifacts: Sequence[Artifact],
        *,
        allow_recovery_roots: bool = True,
        verify_digest: bool = False,
        ignore_runtime_abs_path: bool = False,
    ) -> dict[uuid.UUID, "ArtifactPathResolution"]:
        """Inspect multiple artifacts using a bulk location lookup."""
        from consist.core.tracker_recovery import (
            _InspectionBatch,
            inspect_artifact_path_detailed,
        )

        resolver = self.location_resolver
        resolver.prefetch(artifacts)
        batch = (
            _InspectionBatch(resolver, self.db.sync_location_epoch_caches(), {}, {})
            if self.db is not None
            else None
        )
        return {
            artifact.id: inspect_artifact_path_detailed(
                self,
                artifact,
                allow_recovery_roots=allow_recovery_roots,
                verify_digest=verify_digest,
                ignore_runtime_abs_path=ignore_runtime_abs_path,
                _batch=batch,
            )
            for artifact in artifacts
        }

    def storage_summary(
        self,
        *,
        parent_id: str | None = None,
        run_ids: Sequence[str] | None = None,
        year: int | None = None,
        model: str | None = None,
        group_by: Sequence["StorageGroupBy"] = ("model", "driver"),
        include_inputs: bool = False,
        expand_output_sets: bool = False,
    ) -> "StorageSummary":
        """Summarize recorded storage sizes without traversing the filesystem."""
        from consist.core.storage_summary import storage_summary

        return storage_summary(
            self,
            parent_id=parent_id,
            run_ids=run_ids,
            year=year,
            model=model,
            group_by=group_by,
            include_inputs=include_inputs,
            expand_output_sets=expand_output_sets,
        )

    def ensure_local_artifact_path(
        self,
        artifact: Artifact,
        *,
        target_root: Optional[Path | str] = None,
        source_root: Optional[Path | str] = None,
        mutable: bool = False,
        on_missing: Literal["warn", "raise"] = "warn",
    ) -> Optional[Path]:
        from consist.core.tracker_recovery import ensure_local_artifact_path_core

        return ensure_local_artifact_path_core(
            self,
            artifact,
            target_root=target_root,
            source_root=source_root,
            mutable=mutable,
            on_missing=on_missing,
        )

    def load_artifact_df(self, artifact: Artifact, **kwargs: Any) -> Any:
        from consist.api import load_df

        return load_df(artifact, tracker=self, **kwargs)

    @property
    def location_resolver(self) -> LocationResolver:
        """Return the epoch-synchronized ``LocationResolver`` bound to this tracker."""
        resolver = self._location_resolver
        if resolver is None or resolver.fs is not self.fs or resolver.db is not self.db:
            resolver = LocationResolver(
                self.fs,
                db=self.db,
                get_run=self.get_run,
                get_active_run_id=(
                    lambda: (
                        self.current_consist.run.id
                        if self.current_consist is not None
                        else None
                    )
                ),
            )
            self._location_resolver = resolver
        resolver.sync_epoch()
        return resolver

    def artifact_accessibility(self, artifact: Artifact) -> str:
        acc = artifact.accessibility(tracker=self)
        return "accessible" if acc.accessible else "missing"

    def inspect_artifact_locations(
        self, artifact: Artifact
    ) -> list[tuple[str, Path, bool]]:
        from consist.core.tracker_recovery import (
            resolve_verified_local_path,
            verify_candidate_against_artifact,
        )

        try:
            primary_path = Path(self.resolve_uri(artifact.uri))
        except (OSError, RuntimeError, ValueError, TypeError):
            primary_path = Path(artifact.uri)

        verified_local = resolve_verified_local_path(
            self, artifact, allow_recovery_roots=False
        )
        primary_valid = verified_local is not None or (
            primary_path.exists()
            and verify_candidate_against_artifact(primary_path, artifact)
        )
        locations: list[tuple[str, Path, bool]] = [
            ("primary", primary_path, primary_valid)
        ]

        rel = self.fs.get_remappable_relative_path(artifact.uri)
        if rel is None:
            return locations
        roots = self.fs.normalize_recovery_roots(self.artifact_recovery_roots(artifact))
        for index, root in enumerate(roots, start=1):
            if "://" in root and not root.startswith("file://"):
                continue
            coord = self.fs.translate_raw_root(root, rel)
            if not coord.is_resolved or coord.canonical_path is None:
                lexical = coord.lexical_path or (Path(root) / rel)
                locations.append((f"recovery_root #{index}", lexical, False))
                continue
            candidate = coord.canonical_path
            is_valid = candidate.exists() and verify_candidate_against_artifact(
                candidate, artifact
            )
            locations.append((f"recovery_root #{index}", candidate, is_valid))
        return locations

    def artifact_recovery_roots(
        self, artifact: Artifact, *, resolve: bool = True
    ) -> list[str]:
        if artifact.id is None:
            return []
        db = self.db
        if db is None:
            return []
        rows = db.get_artifact_recovery_locations(artifact.id)
        roots: list[str] = []
        resolver = self.location_resolver
        for row in rows:
            extracted = resolver.extract_recovery_root(
                artifact.uri, row, resolve=resolve
            )
            if extracted is not None and extracted not in roots:
                roots.append(extracted)
        return roots

    def _replace_live_coupler_artifact(self, updated: Artifact) -> None:
        """Replace matching in-memory ``Artifact`` handles across active/tracked ``Coupler``s."""
        active = self._compat_attr("_active_coupler")
        raw_couplers = self._compat_attr("_couplers")
        couplers = list(raw_couplers) if raw_couplers is not None else []
        if active is not None and not any(c is active for c in couplers):
            couplers = [active, *couplers]
        if not couplers:
            return
        bound = updated.with_resolver(self)
        for coupler in couplers:
            for coupler_key, art in list(coupler.items()):
                if isinstance(art, Artifact) and art.id == updated.id:
                    coupler._artifacts[coupler_key] = bound

    @classmethod
    def from_config(cls, config: TrackerConfig) -> "Tracker":
        """
        Construct a tracker from a ``TrackerConfig`` object.
        """
        if not isinstance(config, TrackerConfig):
            raise TypeError("config must be a TrackerConfig instance.")
        return cls(**config.to_init_kwargs())

    def __init__(
        self,
        run_dir: Optional[Union[str, os.PathLike[str]]] = None,
        db_path: Optional[str | os.PathLike[str]] = None,
        mounts: Optional[Dict[str, str]] = None,
        archive_mounts: Optional[Mapping[str, str | os.PathLike[str]]] = None,
        project_root: str = ".",
        hashing_strategy: str = "full",
        cache_epoch: int = 1,
        schemas: Optional[List[Type[BaseModel]]] = None,
        builtin_schemas: Optional[Iterable[BuiltinSchemaLiteral]] = None,
        access_mode: AccessMode = "standard",
        read_only: bool = False,
        run_subdir_fn: Optional[Callable[[Run], str]] = None,
        allow_external_paths: Optional[bool] = None,
        openlineage_enabled: bool = False,
        openlineage_namespace: Optional[str] = None,
        db_skip_schema_init: bool = False,
        local_snapshot: bool | Path | str = False,
    ):
        """
        Orchestrate provenance tracking and intelligent caching for simulation workflows.

        The Tracker serves as the primary entry point for managing the lifecycle of
        scientific runs. It implements a dual-write persistence strategy, recording
        fine-grained lineage to both a portable JSON snapshot and an analytical
        DuckDB database.

        Through path virtualization and Merkle-based identity hashing, the Tracker
        enables computational reproducibility and ensures that redundant simulation
        steps can be safely bypassed via cache hydration.

        Parameters
        ----------
        run_dir : Path
            The root directory for all workflow outputs. Consist will manage
            run-specific subdirectories and JSON provenance logs under this path.
        db_path : Optional[str | os.PathLike[str]], default None
            Filesystem path to the backing DuckDB file. In this refactor phase,
            this single path configures both metadata persistence and hot-data
            ingestion/query storage in single-store mode.
        mounts : Optional[Dict[str, str]], default None
            A mapping of URI schemes (e.g., 'inputs://') to absolute filesystem roots.
            This facilitates environment-independent path resolution and portability.
        archive_mounts : Optional[Mapping[str, str | os.PathLike[str]]], default None
            A mapping of URI schemes to archive-relative or absolute roots used by
            CLI inspection after a run has moved. Relative values are interpreted
            relative to the inspection ``--run-dir``.
        project_root : str, default "."
            The root directory used for Git-based code versioning and relative
            path resolution during identity hashing.
        hashing_strategy : str, default "full"
            The method used to compute artifact identity. 'full' performs a
            complete SHA256 content hash, while 'fast' leverages filesystem metadata.
        cache_epoch : int, default 1
            Global cache version for this tracker. Increment to invalidate all
            previously cached runs without modifying code or config.
        schemas : Optional[List[Type[SQLModel]]], default None
            SQLModel definitions to be automatically registered as hybrid views
            within the DuckDB instance for immediate querying. These schemas are
            also registered by class name for runtime lookup via
            ``get_registered_schema(...)``.
        builtin_schemas : Optional[Iterable[BuiltinSchemaLiteral]], default None
            Named built-in schema packs to register automatically. Use this for
            Consist-provided bundles such as ``"gtfs"``.
        access_mode : AccessMode, default "standard"
            Policy for database interactions. 'standard' allows full writes;
            'analysis' permits ingestion but prevents new run recording;
            'read_only' prohibits all modifications.
        run_subdir_fn : Optional[Callable[[Run], str]], default None
            Custom logic to determine the relative subdirectory for run artifacts.
            Accepts a Run instance and returns a string path.
        allow_external_paths : Optional[bool], default None
            If True, permits artifacts to be logged or materialized outside the
            configured `run_dir`.
        openlineage_enabled : bool, default False
            If True, emits OpenLineage-compliant events to a local JSONL log
            for integration with external metadata catalogs.
        openlineage_namespace : Optional[str], default None
            The namespace identifier for OpenLineage datasets and jobs.
        """
        is_ro = bool(read_only or access_mode == "read_only")
        configured_db_path = os.fspath(db_path) if db_path is not None else None
        self.is_ephemeral: bool = configured_db_path is None and run_dir is None
        effective_run_dir: Optional[Union[str, Path]] = (
            Path(os.fspath(run_dir))
            if run_dir is not None
            else (Path.cwd() if configured_db_path is not None else None)
        )
        self.fs = FileSystemManager(
            effective_run_dir,
            mounts,
            create_run_dir=(not is_ro and not self.is_ephemeral),
        )

        self.mounts = self.fs.mounts
        self.archive_mounts = {
            scheme: os.fspath(root)
            for scheme, root in (archive_mounts or {}).items()
            if scheme and os.fspath(root)
        }
        self.run_dir = self.fs.run_dir
        self.openlineage_enabled = openlineage_enabled
        self.openlineage_namespace = openlineage_namespace

        self.read_only = is_ro
        self.access_mode: AccessMode = "read_only" if self.read_only else access_mode
        self._run_subdir_fn = run_subdir_fn
        self._cache_epoch = cache_epoch
        if allow_external_paths is None:
            allow_external_paths = _env_bool("CONSIST_ALLOW_EXTERNAL_PATHS", False)
        self.allow_external_paths = bool(allow_external_paths)

        self._original_db_path: str | None = configured_db_path
        if isinstance(local_snapshot, str) and not local_snapshot.strip():
            raise ValueError("local_snapshot cannot be an empty string.")
        self.local_snapshot: bool | Path | str = local_snapshot
        self._snapshot_temp_dir: Optional[Path] = None
        self._snapshot_finalizer: Optional[weakref.finalize] = None
        self.snapshot_db_path: Optional[Path] = None

        self.builtin_schemas = list(builtin_schemas or ())
        builtin_schema_names = set(self.builtin_schemas)
        unknown_builtin_schemas = builtin_schema_names.difference({"gtfs"})
        if unknown_builtin_schemas:
            unknown_list = ", ".join(sorted(unknown_builtin_schemas))
            raise ValueError(f"Unknown builtin_schemas: {unknown_list}")

        snapshot_enabled = local_snapshot is not False and local_snapshot is not None
        if (
            (snapshot_enabled or self.access_mode == "read_only")
            and configured_db_path
            and configured_db_path != ":memory:"
            and not Path(configured_db_path).exists()
        ):
            raise FileNotFoundError(
                f"Database file does not exist: {configured_db_path}"
            )

        effective_db_path = configured_db_path
        if snapshot_enabled and configured_db_path and configured_db_path != ":memory:":
            src_db = Path(configured_db_path)
            if local_snapshot is True or local_snapshot == "auto":
                scratch_base = (
                    os.environ.get("SLURM_TMPDIR")
                    or os.environ.get("TMPDIR")
                    or tempfile.gettempdir()
                )
                Path(scratch_base).mkdir(parents=True, exist_ok=True)
                temp_dir = Path(
                    tempfile.mkdtemp(prefix="consist_db_snapshot_", dir=scratch_base)
                )
                self._snapshot_temp_dir = temp_dir
                self._snapshot_finalizer = weakref.finalize(
                    self, shutil.rmtree, temp_dir, ignore_errors=True
                )
                dest_db = temp_dir / src_db.name
            else:
                target = Path(local_snapshot)
                if target.is_dir() or not target.suffix:
                    target.mkdir(parents=True, exist_ok=True)
                    dest_db = target / src_db.name
                else:
                    target.parent.mkdir(parents=True, exist_ok=True)
                    dest_db = target
            try:
                if src_db.exists():
                    shutil.copy2(src_db, dest_db)
                    src_wal = Path(f"{src_db}.wal")
                    if src_wal.exists():
                        shutil.copy2(src_wal, Path(f"{dest_db}.wal"))
            except Exception:
                if self._snapshot_finalizer is not None:
                    self._snapshot_finalizer.detach()
                    self._snapshot_finalizer = None
                if self._snapshot_temp_dir is not None:
                    shutil.rmtree(self._snapshot_temp_dir, ignore_errors=True)
                    self._snapshot_temp_dir = None
                raise
            self.snapshot_db_path = dest_db
            effective_db_path = os.fspath(dest_db)

        self.metadata_store: MetadataStore | None = None
        self.hot_data_store: HotDataStore | None = None
        self._compat_db: DatabaseManager | None = None
        self._compat_db_path: str | None = effective_db_path

        effective_hashing_strategy = "fast" if self.is_ephemeral else hashing_strategy
        self.identity = IdentityManager(
            project_root=project_root, hashing_strategy=effective_hashing_strategy
        )
        self._strict_binding_context: ContextVar[
            _StrictBindingInvocationContext | None
        ] = ContextVar("consist_strict_binding_context", default=None)
        self._input_binding_roles: ContextVar[list[InputBindingRole] | None] = (
            ContextVar("consist_input_binding_roles", default=None)
        )
        self._manifest_input_bindings: ContextVar[list[ManifestInputBinding] | None] = (
            ContextVar("consist_manifest_input_bindings", default=None)
        )
        self.settings = ConsistSettings.from_env()
        self._dlt_lock_retries = self.settings.dlt_lock_retries
        self._dlt_lock_base_sleep_seconds = self.settings.dlt_lock_base_sleep_seconds
        self._dlt_lock_max_sleep_seconds = self.settings.dlt_lock_max_sleep_seconds
        self._db_lock_retries = self.settings.db_lock_retries
        self._db_lock_base_sleep_seconds = self.settings.db_lock_base_sleep_seconds
        self._db_lock_max_sleep_seconds = self.settings.db_lock_max_sleep_seconds
        self.db_skip_schema_init = db_skip_schema_init

        if effective_db_path:
            try:
                metadata_db = DatabaseManager(
                    effective_db_path,
                    read_only=self.read_only,
                    skip_schema_init=db_skip_schema_init,
                    lock_retries=self._db_lock_retries,
                    lock_base_sleep_seconds=self._db_lock_base_sleep_seconds,
                    lock_max_sleep_seconds=self._db_lock_max_sleep_seconds,
                )
                self.metadata_store = MetadataStore(db=metadata_db)
                self.hot_data_store = HotDataStore(
                    db_path=effective_db_path,
                    metadata_store=self.metadata_store,
                )
            except Exception:
                if self._snapshot_finalizer is not None:
                    self._snapshot_finalizer.detach()
                    self._snapshot_finalizer = None
                if self._snapshot_temp_dir is not None:
                    shutil.rmtree(self._snapshot_temp_dir, ignore_errors=True)
                    self._snapshot_temp_dir = None
                raise

        self.persistence = ProvenanceWriter(self)

        metadata_db = self.metadata_store.db if self.metadata_store else None
        if metadata_db is not None:
            self.identity.bind_stat_digest_store(metadata_db)
        self.artifacts = ArtifactManager(self)
        self.config_facets = ConfigFacetManager(db=metadata_db)
        self.artifact_facets = ArtifactFacetManager(db=metadata_db)
        self.artifact_schemas = ArtifactSchemaManager(self)
        self.queries = RunQueryService(self)
        self.lineage = LineageService(self)
        self._run_lifecycle = RunLifecycleCoordinator(self)
        self._artifact_logging = ArtifactLoggingCoordinator(self)
        self._run_trace = RunTraceCoordinator(
            self,
            helpers=RunTraceHelpers(
                resolve_input_refs=_resolve_input_refs,
                preview_run_artifact_dir=_preview_run_artifact_dir,
                resolve_output_path=_resolve_output_path,
                is_xarray_dataset=_is_xarray_dataset,
                write_xarray_dataset=_write_xarray_dataset,
            ),
        )
        self._artifact_queries = TrackerArtifactQueryService(self)
        self._history_service = TrackerHistoryService(self)
        self._recovery_service = TrackerRecoveryService(self)
        self._archive_service = TrackerArchiveService(self)
        self._config_plan_service = TrackerConfigPlanService(self)

        # Store registered schemas by class name for cross-session lookup.
        # When ingest() is called in a different Python session, it can look up
        # a schema by the artifact's schema_name (e.g., "MyDataSchema") if the
        # tracker was initialized with schemas=[MyDataSchema, ...].
        self._registered_schemas: Dict[str, Type[BaseModel]] = {}
        registered_schemas: list[Type[BaseModel]] = []
        seen_schema_names: set[str] = set()

        builtin_registered_schemas: list[Type[BaseModel]] = []
        if "gtfs" in builtin_schema_names:
            builtin_registered_schemas.extend(GTFS_SCHEMAS)

        for schema in builtin_registered_schemas + list(schemas or []):
            schema_name = schema.__name__
            if schema_name in seen_schema_names:
                continue
            seen_schema_names.add(schema_name)
            registered_schemas.append(schema)
            self._registered_schemas[schema_name] = schema
        if (
            registered_schemas
            and not self.metadata_store
            and (schemas or builtin_schema_names)
        ):
            logging.warning(
                "[Consist] Schemas provided but no database configured. Views will not be created."
            )

        # In-Memory State (The Source of Truth)
        self.current_consist: Optional[ConsistRecord] = None
        self._active_coupler: Optional["Coupler"] = None
        self._couplers: weakref.WeakSet["Coupler"] = weakref.WeakSet()
        self._artifact_abs_path_overrides: Dict[
            uuid.UUID, Tuple[Optional[str], Optional[str]]
        ] = {}

        # Introspection State (Last completed run)
        self._last_consist: Optional[ConsistRecord] = None

        # Active run tracking (for imperative begin_run/end_run pattern)
        self._active_run_cache_options: ActiveRunCacheOptions = ActiveRunCacheOptions()

        # In-process cache index to avoid DB timing/lock flakiness for immediate re-runs.
        # Keyed by (config_hash, input_hash, git_hash) to match cache lookup semantics.
        self._local_cache_index: Dict[Tuple[str, str, str], Run] = {}
        self._local_cache_max_entries: int = 1024
        self._run_signature_cache: Dict[str, str] = {}
        self._run_signature_cache_max_entries: int = 4096
        self._run_artifacts_cache: Dict[str, RunArtifacts] = {}
        self._run_artifacts_cache_max_entries: int = 1024

        self._runs_by_id: Dict[str, Run] = {}
        self._location_resolver: LocationResolver | None = None
        self._artifact_facet_parsers: list[
            tuple[str, Callable[[str], Optional[FacetLike]]]
        ] = []
        openlineage_emitter = None
        if openlineage_enabled:
            from consist.core.openlineage import OpenLineageEmitter, OpenLineageOptions

            project_root_path = Path(project_root) if project_root else Path.cwd()
            namespace = openlineage_namespace or project_root_path.resolve().name
            schema_resolver: (
                Callable[
                    [Artifact],
                    Optional[tuple[ArtifactSchema, List[ArtifactSchemaField]]],
                ]
                | None
            ) = None
            db = metadata_db
            if db is not None:

                def _schema_resolver(
                    artifact: Artifact,
                    *,
                    _db: DatabaseManager = db,
                ) -> Optional[tuple[ArtifactSchema, List[ArtifactSchemaField]]]:
                    return _db.get_artifact_schema_for_artifact(artifact_id=artifact.id)

                schema_resolver = _schema_resolver

            openlineage_emitter = OpenLineageEmitter(
                OpenLineageOptions(
                    enabled=True,
                    namespace=namespace,
                    path=self.fs.run_dir / "openlineage.jsonl",
                ),
                schema_resolver=schema_resolver,
                run_lookup=self._run_lookup,
                run_facet_resolver=self._openlineage_run_facet,
            )

        self.events = EventManager()
        self._run_signature_cache: Dict[str, str] = {}
        if openlineage_emitter:
            from consist.core.lifecycle import LifecycleEmitter

            self._lifecycle = LifecycleEmitter(
                openlineage=openlineage_emitter,
                input_resolver=self._openlineage_inputs,
            )
            self.on_run_start(self._lifecycle.emit_start)
            self.on_run_complete(self._lifecycle.emit_complete)
            self.on_run_failed(self._lifecycle.emit_failed)
        else:
            self._lifecycle = None

    @property
    def db(self) -> DatabaseManager | None:
        """
        Compatibility accessor for the metadata ``DatabaseManager``.

        New code should prefer ``tracker.metadata_store``.
        """
        metadata_store = self._compat_attr("metadata_store")
        if metadata_store is not None:
            return metadata_store.db
        return self._compat_attr("_compat_db")

    @db.setter
    def db(self, value: DatabaseManager | None) -> None:
        metadata_store = self._compat_attr("metadata_store")
        if metadata_store is not None:
            if value is metadata_store.db:
                return
            raise AttributeError(
                "tracker.db is a compatibility accessor in single-store mode and "
                "cannot be reassigned independently of metadata_store."
            )
        self._compat_db = value
        try:
            self._run_signature_cache.clear()
        except AttributeError:
            pass

    @property
    def db_path(self) -> str | None:
        """
        Compatibility accessor for the configured backing DuckDB path.

        New code should prefer ``tracker.hot_data_store.db_path`` or
        ``tracker.metadata_store.db_path``.
        """
        hot_store = self._compat_attr("hot_data_store")
        if hot_store is not None:
            return hot_store.db_path
        metadata_store = self._compat_attr("metadata_store")
        if metadata_store is not None:
            return metadata_store.db_path
        return self._compat_attr("_compat_db_path")

    @db_path.setter
    def db_path(self, value: str | os.PathLike[str] | None) -> None:
        normalized = os.fspath(value) if value is not None else None
        hot_store = self._compat_attr("hot_data_store")
        metadata_store = self._compat_attr("metadata_store")

        active_path = None
        if hot_store is not None:
            active_path = hot_store.db_path
        elif metadata_store is not None:
            active_path = metadata_store.db_path

        if active_path is not None:
            if normalized == active_path:
                return
            raise AttributeError(
                "tracker.db_path is a compatibility accessor in single-store mode "
                "and cannot be reassigned independently of the stores."
            )
        self._compat_db_path = normalized

    def query_df(
        self,
        sql: str | ParameterizedSQL,
        params: Optional[Sequence[Any] | Mapping[str, Any]] = None,
    ) -> pd.DataFrame:
        """Execute a validated read-only SQL query and return a DataFrame."""
        db = self.db
        if db is None:
            raise RuntimeError("Database connection required.")
        return db.query_df(sql, params)

    def query_rows(
        self,
        sql: str | ParameterizedSQL,
        params: Optional[Sequence[Any] | Mapping[str, Any]] = None,
        *,
        model: Optional[Type[_QueryModelT]] = None,
    ) -> List[Any]:
        """Execute a validated read-only SQL query and return rows or validated models."""
        db = self.db
        if db is None:
            raise RuntimeError("Database connection required.")
        return db.query_rows(sql, params, model=model)

    def config_run_query(
        self,
        table: Type[BaseModel] | str,
        *,
        link_table: Type[BaseModel] | str,
        table_name: Optional[str] = None,
        columns: Optional[Iterable[Any]] = None,
        where: Optional[Any] = None,
        join_on: Optional[Iterable[str]] = None,
    ):
        """Build a parameterized DuckDB SQL query joining a config cache table to its run-link table."""
        return self.queries.config_run_query(
            table,
            link_table=link_table,
            table_name=table_name,
            columns=columns,
            where=where,
            join_on=join_on,
        )

    def config_run_rows(
        self,
        table: Type[BaseModel] | str,
        *,
        link_table: Type[BaseModel] | str,
        table_name: Optional[str] = None,
        columns: Optional[Iterable[Any]] = None,
        where: Optional[Any] = None,
        join_on: Optional[Iterable[str]] = None,
    ) -> list[Any]:
        """Execute a config-to-run join query on the tracker database and return hydrated rows."""
        return self.queries.config_run_rows(
            table,
            link_table=link_table,
            table_name=table_name,
            columns=columns,
            where=where,
            join_on=join_on,
        )

    def pivot_facets(
        self,
        *,
        namespace: Optional[str] = None,
        keys: Iterable[str],
        value_column: str = "value_num",
        value_columns: Optional[Mapping[str, str]] = None,
        label_prefix: str = "",
        label_map: Optional[Mapping[str, str]] = None,
        run_id_label: str = "run_id",
    ):
        """Build a parameterized DuckDB SQL query pivoting ``main.run_config_kv`` keys into columns."""
        return self.queries.pivot_facets(
            namespace=namespace,
            keys=keys,
            value_column=value_column,
            value_columns=value_columns,
            label_prefix=label_prefix,
            label_map=label_map,
            run_id_label=run_id_label,
        )

    @property
    def registered_schemas(self) -> Mapping[str, Type[BaseModel]]:
        """
        Return the Pydantic/SQLModel row schemas registered on this tracker.
        """
        return cast(
            Mapping[str, Type[BaseModel]], MappingProxyType(self._registered_schemas)
        )

    def to_config(self) -> TrackerConfig:
        """
        Reconstruct a TrackerConfig dynamically from this tracker instance.
        """
        builtin_schema_set = set(GTFS_SCHEMAS)
        user_schemas = [
            schema
            for schema in self._registered_schemas.values()
            if schema not in builtin_schema_set
        ]

        return TrackerConfig(
            run_dir=self.run_dir,
            db_path=(
                self._original_db_path
                if self._compat_attr("local_snapshot")
                else self._compat_db_path
            ),
            mounts=self.mounts,
            archive_mounts=self.archive_mounts,
            project_root=str(self.identity.project_root),
            hashing_strategy=self.identity.hashing_strategy,
            cache_epoch=self._cache_epoch,
            schemas=user_schemas if user_schemas else None,
            builtin_schemas=list(self.builtin_schemas or []),
            access_mode=self.access_mode,
            read_only=bool(self._compat_attr("read_only")),
            run_subdir_fn=self._run_subdir_fn,
            allow_external_paths=self.allow_external_paths,
            openlineage_enabled=self.openlineage_enabled,
            openlineage_namespace=self.openlineage_namespace,
            db_skip_schema_init=self.db_skip_schema_init,
            local_snapshot=self._compat_attr("local_snapshot") or False,
        )

    def close(self) -> None:
        """
        Close database connections and clean up any temporary local snapshot directory.
        """
        from consist.integrations.ibis import close_tracker_ibis_connection

        close_tracker_ibis_connection(self)
        hot_store = self._compat_attr("hot_data_store")
        if hot_store is not None:
            hot_store.close()
        metadata_store = self._compat_attr("metadata_store")
        if metadata_store is not None:
            metadata_store.close()
        compat_db = self._compat_attr("_compat_db")
        if compat_db is not None:
            compat_db.close()
        snapshot_finalizer = self._compat_attr("_snapshot_finalizer")
        if snapshot_finalizer is not None:
            snapshot_finalizer.detach()
            self._snapshot_finalizer = None
        snapshot_temp_dir = self._compat_attr("_snapshot_temp_dir")
        if snapshot_temp_dir is not None:
            shutil.rmtree(snapshot_temp_dir, ignore_errors=True)
            self._snapshot_temp_dir = None

    def __enter__(self) -> "Tracker":
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.close()

    def get_registered_schema(
        self,
        schema_name: str,
        default: Optional[Type[BaseModel]] = None,
    ) -> Optional[Type[BaseModel]]:
        """
        Resolve a registered Pydantic/SQLModel row schema by its class name.
        """
        if not isinstance(schema_name, str):
            raise TypeError("schema_name must be a string.")
        normalized_schema_name = schema_name.strip()
        if not normalized_schema_name:
            raise ValueError("schema_name must be a non-empty string.")
        return self._registered_schemas.get(normalized_schema_name, default)

    @staticmethod
    def _default_run_subdir(run: Run) -> str:
        """
        Default run subdirectory pattern.

        Uses `<parent_run_id>/<model>/<run_id>` when available, otherwise
        `<model>/<run_id>`.
        """
        if run.parent_run_id:
            return f"{run.parent_run_id}/{run.model_name}/{run.id}"
        return f"{run.model_name}/{run.id}"

    def set_run_subdir_fn(self, fn: Optional[Callable[[Run], str]]) -> None:
        """
        Set a callable that returns the per-run artifact subdirectory name.

        Parameters
        ----------
        fn : Optional[Callable[[Run], str]]
            Callable that accepts a ``Run`` and returns a relative directory name.
            Set to ``None`` to disable the custom resolver.
        """
        self._run_subdir_fn = fn

    def run_artifact_dir(self, run: Optional[Run] = None) -> Path:
        """
        Resolve the run-specific artifact directory for the active run.

        Parameters
        ----------
        run : Optional[Run], optional
            Run to resolve the directory for. Defaults to the current run if active.

        Returns
        -------
        Path
            Directory under ``run_dir`` where run artifacts should be written by default.
            Absolute artifact_dir values outside ``run_dir`` are only allowed when
            allow_external_paths is enabled.
        """
        target_run = run
        if target_run is None and self.current_consist:
            target_run = self.current_consist.run
        if target_run is None:
            return self.run_dir / "outputs"

        workspace_dir = self.run_dir.resolve()
        base_dir = (self.run_dir / "outputs").resolve()
        artifact_dir = (
            target_run.meta.get("artifact_dir")
            if isinstance(target_run.meta, Mapping)
            else None
        )
        if isinstance(artifact_dir, Path):
            artifact_dir = str(artifact_dir)
        if isinstance(artifact_dir, str) and artifact_dir:
            artifact_path = Path(artifact_dir)
            if artifact_path.is_absolute():
                resolved = artifact_path.resolve()
                if not self._allow_external_paths_for_run(target_run):
                    try:
                        resolved.relative_to(workspace_dir)
                    except ValueError as exc:
                        raise ValueError(
                            f"artifact_dir must remain within {workspace_dir}; got {resolved}. "
                            "Set allow_external_paths=True or CONSIST_ALLOW_EXTERNAL_PATHS=1 to override."
                        ) from exc
                return resolved
            resolved = (base_dir / artifact_path).resolve()
            try:
                resolved.relative_to(base_dir)
            except ValueError as exc:
                raise ValueError(
                    f"artifact_dir {artifact_dir!r} escapes base directory {base_dir}. "
                    "Set allow_external_paths=True or CONSIST_ALLOW_EXTERNAL_PATHS=1 to override."
                ) from exc
            return resolved

        subdir = (
            self._run_subdir_fn(target_run)
            if self._run_subdir_fn is not None
            else self._default_run_subdir(target_run)
        )

        if subdir:
            subdir = subdir.strip().lstrip("/\\")
        if not subdir:
            subdir = target_run.id

        subdir_path = Path(subdir)
        if subdir_path.is_absolute():
            raise ValueError(
                "run_subdir must be a relative path; got an absolute path."
            )

        resolved = (base_dir / subdir_path).resolve()
        try:
            resolved.relative_to(base_dir)
        except ValueError as exc:
            raise ValueError(
                f"run_subdir must resolve under {base_dir}; got {resolved}"
            ) from exc
        return resolved

    @staticmethod
    def _safe_run_id(run_id: str) -> str:
        return "".join(
            c if (c.isalnum() or c in ("-", "_", ".")) else "_" for c in run_id
        )

    def _resolve_run_snapshot_path(self, run_id: str, run: Optional[Run]) -> Path:
        run_dir = self.fs.run_dir
        if run and run.meta:
            physical_run_dir = run.meta.get("_physical_run_dir")
            if physical_run_dir:
                run_dir = Path(physical_run_dir)
        safe_run_id = self._safe_run_id(run_id)
        return run_dir / "consist_runs" / f"{safe_run_id}.json"

    def export_manifest(
        self,
        run_id: str,
        *,
        keys: Optional[Sequence[str]] = None,
        artifacts: Optional[Mapping[str, Artifact]] = None,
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
    ) -> tuple[Any, Any]:
        """Export a run's outputs as a portable ``(RealizationManifest, LocationIndex)``."""
        from consist.core.manifest_export import export_run_manifest

        return export_run_manifest(
            self,
            run_id,
            keys=keys,
            artifacts=artifacts,
            role_map=role_map,
            role_classes=role_classes,
            scenario=scenario,
            schema_ref=schema_ref,
            meta=meta,
            current_site=current_site,
            bundle_root=bundle_root,
            include_evicted=include_evicted,
            rehash_non_portable=rehash_non_portable,
            manifest_out=manifest_out,
            locations_out=locations_out,
            receipts_out=receipts_out,
        )

    def export_schema_sqlmodel(
        self,
        *,
        schema_id: Optional[str] = None,
        artifact_id: Optional[Union[str, uuid.UUID]] = None,
        out_path: Optional[Path] = None,
        table_name: Optional[str] = None,
        class_name: Optional[str] = None,
        abstract: bool = True,
        include_system_cols: bool = False,
        include_stats_comments: bool = True,
        prefer_source: Optional[SchemaProfileSource] = None,
    ) -> str:
        """
        Export a captured artifact schema as a SQLModel stub for manual editing.

        Exactly one of ``schema_id`` or ``artifact_id`` must be provided. The
        generated Python source is returned and can optionally be written to
        ``out_path``.

        Parameters
        ----------
        schema_id : Optional[str], optional
            Schema identifier to export (from the schema registry). If provided,
            prefer_source is ignored and this specific schema is used.
        artifact_id : Optional[Union[str, uuid.UUID]], optional
            Artifact ID to export the associated schema. When used, the schema
            selection respects the prefer_source parameter.
        out_path : Optional[Path], optional
            If provided, write the stub to this path and return its contents.
        table_name : Optional[str], optional
            Override the SQL table name in the generated class.
        class_name : Optional[str], optional
            Override the Python class name in the generated class.
        abstract : bool, default True
            Whether to mark the generated class as abstract.
        include_system_cols : bool, default False
            Whether to include Consist system columns in the stub.
        include_stats_comments : bool, default True
            Whether to include column-level stats as comments.
        prefer_source : {"file", "duckdb", "user_provided"}, optional
            Preference hint for when user_provided schema does not exist. This is
            useful when an artifact has both a file profile (pandas dtypes) and a
            duckdb profile (post-ingestion types). Ignored if schema_id is provided
            directly.

            IMPORTANT: User-provided schemas (manually curated with FK constraints,
            indexes, etc.) are ALWAYS preferred if they exist. This parameter does
            not override user_provided schemas.

            - "file": Prefer the original file schema (CSV/Parquet with pandas dtypes)
            - "duckdb": Prefer the post-ingestion schema from the DuckDB table
            - "user_provided": Prefer manually curated schema observations explicitly
            - None (default): Prefer file, as it preserves richer type information
              (e.g., pandas category)

        Returns
        -------
        str
            The rendered SQLModel stub source.

        Raises
        ------
        ValueError
            If the tracker has no database configured or if the selector is invalid.
        KeyError
            If no schema is found for the provided selector.

        Examples
        --------
        Export file schema (original raw file dtypes):

        ```python
        tracker.export_schema_sqlmodel(artifact_id=art.id)
        ```

        Export ingested table schema (after dlt normalization):

        ```python
        tracker.export_schema_sqlmodel(artifact_id=art.id, prefer_source="duckdb")
        ```

        Export a specific schema directly by ID:

        ```python
        tracker.export_schema_sqlmodel(schema_id="abc123xyz")
        ```
        """
        if not self.db:
            raise ValueError("Schema export requires a configured database (db_path).")
        if (schema_id is None) == (artifact_id is None):
            raise ValueError("Provide exactly one of schema_id or artifact_id.")

        backfill_ordinals = self.access_mode != "read_only"

        if artifact_id is not None:
            # When fetching by artifact, pass through the source preference.
            # This allows users to choose between file and duckdb profiles.
            artifact_uuid = (
                uuid.UUID(artifact_id) if isinstance(artifact_id, str) else artifact_id
            )
            fetched = self.db.get_artifact_schema_for_artifact(
                artifact_id=artifact_uuid,
                backfill_ordinals=backfill_ordinals,
                prefer_source=prefer_source,
            )
        else:
            # When fetching by schema_id directly, we ignore prefer_source
            # (the user has already specified which schema they want).
            assert schema_id is not None
            fetched = self.db.get_artifact_schema(
                schema_id=schema_id, backfill_ordinals=backfill_ordinals
            )

        if fetched is None:
            raise KeyError("Schema not found for the provided selector.")
        schema, fields = fetched

        from consist.core.schema_export import render_sqlmodel_stub

        code = render_sqlmodel_stub(
            schema=schema,
            fields=fields,
            db=self.db,
            table_name=table_name,
            class_name=class_name,
            abstract=abstract,
            include_system_cols=include_system_cols,
            include_stats_comments=include_stats_comments,
        )

        if out_path is not None:
            out_path.parent.mkdir(parents=True, exist_ok=True)
            out_path.write_text(code, encoding="utf-8")

        return code

    def _cache_run_signature(self, run_id: str, signature: Optional[str]) -> None:
        if not signature:
            return
        cache = self._compat_attr("_run_signature_cache")
        if not isinstance(cache, dict):
            return
        if len(cache) >= 4096 and run_id not in cache:
            cache.pop(next(iter(cache)))
        cache[run_id] = signature

    def _resolve_run_signature(self, run_id: str) -> Optional[str]:
        """
        Internal helper to look up a run's signature (Merkle identity) via the database.
        Used by IdentityManager to stabilize input hashes against ephemeral Run IDs.
        """
        if self.current_consist and self.current_consist.run.id == run_id:
            return self.current_consist.run.signature
        cache = self._compat_attr("_run_signature_cache")
        if isinstance(cache, dict) and run_id in cache:
            return cache[run_id]
        if self.db:
            fetched = self.db.get_run_signatures([run_id])
            sig = fetched.get(run_id)
            if sig is not None:
                self._cache_run_signature(run_id, sig)
                return sig
        return None

    def _prefetch_run_signatures(self, inputs: Iterable[Artifact]) -> None:
        """
        Warm the run-signature cache for input artifacts in bulk to reduce DB chatter.
        """
        if not self.db:
            return
        cache = self._compat_attr("_run_signature_cache")
        if not isinstance(cache, dict):
            self._run_signature_cache = {}
            cache = self._run_signature_cache
        active_id = (
            self.current_consist.run.id if self.current_consist is not None else None
        )
        missing_ids: list[str] = []
        seen: set[str] = set()
        for art in inputs:
            if not isinstance(art, Artifact):
                continue
            rid = art.run_id
            if not rid or rid == active_id or rid in cache or rid in seen:
                continue
            seen.add(rid)
            missing_ids.append(rid)
        if not missing_ids:
            return
        fetched = self.db.get_run_signatures(missing_ids)
        for rid, sig in fetched.items():
            if sig is not None:
                self._cache_run_signature(rid, sig)

    def _coerce_facet_mapping(self, obj: Any, label: str) -> Dict[str, Any]:
        if obj is None:
            raise ValueError(f"facet_from requires a {label} to extract from.")
        if isinstance(obj, BaseModel):
            return obj.model_dump(mode="json")
        if isinstance(obj, Mapping):
            return dict(obj)
        raise ValueError(f"Tracker {label} must be a mapping or Pydantic model.")

    def _resolve_input_reference(
        self,
        ref: RunInputRef,
        key: Optional[str] = None,
        *,
        type_label: str = "inputs",
        missing_path_error: str = format_problem_cause_fix(
            problem="Input path does not exist: {path!s}",
            cause="The provided input path is missing or not accessible.",
            fix=(
                "Pass an existing file/directory path or a valid Artifact/RunResult "
                "reference."
            ),
        ),
        missing_string_error: Optional[str] = None,
        string_ref_resolver: Optional[Callable[[str], Optional[ArtifactRef]]] = None,
    ) -> ArtifactRef:
        return _resolve_input_reference_configured(
            self,
            ref,
            key,
            type_label=type_label,
            missing_path_error=missing_path_error,
            missing_string_error=missing_string_error,
            string_ref_resolver=string_ref_resolver,
        )

    def register_artifact_facet_parser(
        self, prefix: str, parser_fn: Callable[[str], Optional[FacetLike]]
    ) -> None:
        """
        Register a key-prefix parser for deriving artifact facets.

        Parsers are evaluated in descending prefix-length order when
        ``log_artifact(..., facet=None)`` is used.
        """
        if not isinstance(prefix, str) or not prefix:
            raise ValueError("prefix must be a non-empty string.")
        self._artifact_facet_parsers = [
            (p, fn) for p, fn in self._artifact_facet_parsers if p != prefix
        ]
        self._artifact_facet_parsers.append((prefix, parser_fn))
        self._artifact_facet_parsers.sort(key=lambda row: len(row[0]), reverse=True)

    def set_artifact_recovery_roots(
        self,
        artifact: Artifact,
        roots: str | os.PathLike[str] | Sequence[str | os.PathLike[str]],
        *,
        append: bool = False,
        site: str = "advisory",
        verified_roots: Sequence[str | os.PathLike[str]] | None = None,
    ) -> Artifact:
        return self._archive_service.set_artifact_recovery_roots(
            artifact,
            roots,
            append=append,
            site=site,
            verified_roots=verified_roots,
        )

    def archive_artifact(
        self,
        artifact: Artifact,
        archive_root: str | os.PathLike[str],
        *,
        mode: Literal["copy", "move"] = "copy",
        append: bool = True,
        prepend_source_mount_root: bool = True,
    ) -> Path:
        return self._archive_service.archive_artifact(
            artifact,
            archive_root,
            mode=mode,
            append=append,
            prepend_source_mount_root=prepend_source_mount_root,
        )

    def register_artifact_recovery_copy(
        self,
        artifact: Artifact,
        recovery_root: str | os.PathLike[str],
        *,
        verify: bool = True,
        content_hash: str | None = None,
        source_root: str | os.PathLike[str] | None = None,
        append: bool = True,
    ) -> ArtifactRecoveryCopyRegistration:
        return self._archive_service.register_artifact_recovery_copy(
            artifact,
            recovery_root,
            verify=verify,
            content_hash=content_hash,
            source_root=source_root,
            append=append,
        )

    def _register_artifact_recovery_copy(
        self,
        artifact: Artifact,
        recovery_root: str | os.PathLike[str],
        *,
        verify: bool,
        content_hash: str | None,
        source_root: str | os.PathLike[str] | None = None,
        append: bool,
        persist: bool,
    ) -> ArtifactRecoveryCopyRegistration:
        return self._archive_service._register_artifact_recovery_copy(
            artifact,
            recovery_root,
            verify=verify,
            content_hash=content_hash,
            source_root=source_root,
            append=append,
            persist=persist,
        )

    def resolve_artifact_relative_path(self, artifact: Artifact) -> Optional[Path]:
        """Return the portable run-relative ``Path`` for ``artifact.uri``."""
        return self.fs.get_remappable_relative_path(artifact.uri)

    def evict_artifact(
        self,
        artifact: Artifact,
        *,
        path: Optional[str | os.PathLike[str]] = None,
        scratch_path: Optional[str | os.PathLike[str]] = None,
    ) -> Path:
        """Safely evict a verified local scratch copy when an archive or ingested table survives."""
        return self._archive_service.evict_artifact(
            artifact, path=path, scratch_path=scratch_path
        )

    def _set_artifact_recovery_roots_bulk(
        self,
        artifacts: Sequence[Artifact],
        roots: str | os.PathLike[str] | Sequence[str | os.PathLike[str]],
        *,
        append: bool,
        site: str = "advisory",
        verified_roots: Sequence[str | os.PathLike[str]] | None = None,
    ) -> dict[str, Artifact]:
        return self._archive_service._set_artifact_recovery_roots_bulk(
            artifacts,
            roots,
            append=append,
            site=site,
            verified_roots=verified_roots,
        )

    def register_run_output_recovery_copies(
        self,
        run_id: str,
        recovery_root: str | os.PathLike[str],
        *,
        keys: Sequence[str] | None = None,
        verify: bool = True,
        append: bool = True,
        content_hashes: Mapping[str, str] | None = None,
        source_root: str | os.PathLike[str] | None = None,
    ) -> RunOutputRecoveryCopiesRegistration:
        return self._archive_service.register_run_output_recovery_copies(
            run_id,
            recovery_root,
            keys=keys,
            verify=verify,
            append=append,
            content_hashes=content_hashes,
            source_root=source_root,
        )

    def archive_run_output_files(
        self,
        run_id: str,
        recovery_root: str | os.PathLike[str],
        *,
        keys: Sequence[str] | None = None,
        preserve_existing: bool = True,
        verify: bool = True,
        append: bool = True,
    ) -> ArchivedRunOutputFilesReport:
        return self._archive_service.archive_run_output_files(
            run_id,
            recovery_root,
            keys=keys,
            preserve_existing=preserve_existing,
            verify=verify,
            append=append,
        )

    def archive_run_outputs(
        self,
        run_id: str,
        archive_root: str | os.PathLike[str],
        *,
        keys: Sequence[str] | None = None,
        mode: Literal["copy", "move"] = "copy",
        append: bool = True,
        prepend_source_mount_root: bool = True,
    ) -> ArchivedOutputs:
        return self._archive_service.archive_run_outputs(
            run_id,
            archive_root,
            keys=keys,
            mode=mode,
            append=append,
            prepend_source_mount_root=prepend_source_mount_root,
        )

    def archive_current_run_outputs(
        self,
        archive_root: str | os.PathLike[str],
        *,
        keys: Sequence[str] | None = None,
        mode: Literal["copy", "move"] = "copy",
        append: bool = True,
        prepend_source_mount_root: bool = True,
    ) -> ArchivedOutputs:
        return self._archive_service.archive_current_run_outputs(
            archive_root,
            keys=keys,
            mode=mode,
            append=append,
            prepend_source_mount_root=prepend_source_mount_root,
        )

    def _parse_artifact_facet_from_registered_parsers(
        self, key: str
    ) -> Optional[FacetLike]:
        for prefix, parser_fn in self._artifact_facet_parsers:
            if not key.startswith(prefix):
                continue
            try:
                parsed = parser_fn(key)
            except Exception as exc:
                logging.warning(
                    "[Consist] Artifact facet parser failed for key=%s prefix=%s: %s",
                    key,
                    prefix,
                    exc,
                )
                continue
            if parsed is not None:
                return parsed
        return None

    def _allow_external_paths_for_run(self, run: Optional[Run]) -> bool:
        if run and isinstance(run.meta, Mapping) and "allow_external_paths" in run.meta:
            return bool(run.meta["allow_external_paths"])
        return self.allow_external_paths

    def _run_lookup(self, run_id: str) -> Optional[Run]:
        return self._runs_by_id.get(run_id)

    def _openlineage_inputs(self) -> List[Artifact]:
        if self.current_consist is None:
            return []
        return list(self.current_consist.inputs)

    def _openlineage_run_facet(self, run: Run) -> Dict[str, Any]:
        if self.current_consist is None:
            return {}
        if self.current_consist.run.id != run.id:
            return {}
        facet: Dict[str, Any] = {}
        if self.current_consist.facet:
            facet["config_facet"] = dict(self.current_consist.facet)
        if self.current_consist.config:
            facet["config_keys"] = sorted(self.current_consist.config.keys())
        return facet

    # --- Run Management ---

    def begin_run(
        self,
        run_id: str,
        model: str,
        config: Union[Dict[str, Any], BaseModel, None] = None,
        inputs: Optional[list[ArtifactRef]] = None,
        tags: Optional[List[str]] = None,
        description: Optional[str] = None,
        cache_mode: str = "reuse",
        *,
        artifact_dir: Optional[Union[str, Path]] = None,
        allow_external_paths: Optional[bool] = None,
        facet: Optional[FacetLike] = None,
        facet_from: Optional[List[str]] = None,
        hash_inputs: HashInputs = None,
        code_identity: Optional[CodeIdentityMode] = None,
        code_identity_extra_deps: Optional[List[str]] = None,
        facet_schema_version: Optional[Union[str, int]] = None,
        facet_index: bool = True,
        **kwargs: Any,
    ) -> Run:
        """
        Start a run imperatively (without context manager).

        Use this when run start and end are in separate methods, or when integrating
        with frameworks that have their own lifecycle management. Returns the Run object.
        Call end_run() when complete.

        This provides an alternative to the context manager pattern when you need more
        control over the run lifecycle, such as in external model integrations where
        start_model_run() and complete_model_run() are separate method calls.

        Parameters
        ----------
        run_id : str
            A unique identifier for the current run.
        model : str
            A descriptive name for the model or process being executed (non-empty,
            length-limited).
        config : Union[Dict[str, Any], BaseModel, None], optional
            Configuration parameters for this run.
            Keys must be strings; extremely large string values are rejected.
        inputs : Optional[list[ArtifactRef]], optional
            A list of input paths (str/Path) or Artifact references.
        tags : Optional[List[str]], optional
            A list of string labels for categorization and filtering (non-empty, length-limited).
        description : Optional[str], optional
            A human-readable description of the run's purpose.
        cache_mode : str, default "reuse"
            Strategy for caching: "reuse", "overwrite", or "readonly".
        artifact_dir : Optional[Union[str, Path]], optional
            Override the per-run artifact directory. Relative paths are resolved
            under ``<run_dir>/outputs``. Absolute paths must remain within ``run_dir``
            unless allow_external_paths is enabled.
        allow_external_paths : Optional[bool], optional
            Allow artifact_dir and cached-output materialization outside ``run_dir``.
            Defaults to the Tracker setting when unset.
        facet : Optional[FacetLike], optional
            Optional small, queryable configuration facet to persist alongside the run.
            This is distinct from `config` (which is hashed and stored in the JSON snapshot).
        facet_from : Optional[List[str]], optional
            List of config keys to extract into the facet. Extracted values are merged
            with any explicit `facet`, with explicit keys taking precedence.
        hash_inputs : HashInputs, optional
            Extra inputs to include in the run identity hash without logging them as run
            inputs/outputs. Useful for config bundles or auxiliary files. Each entry is
            either a path (str/Path) or a named tuple `(name, path)`.
        code_identity : Optional[CodeIdentityMode], optional
            Strategy for hashing code identity in cache keys. ``"repo_git"`` (default)
            uses repository git state. ``"callable_module"`` and ``"callable_source"``
            scope identity to the callable executed by ``tracker.run``.
        code_identity_extra_deps : Optional[List[str]], optional
            Extra dependency file paths to fold into callable-scoped code identity.
        facet_schema_version : Optional[Union[str, int]], optional
            Optional schema version tag for the persisted facet.
        facet_index : bool, default True
            Whether to flatten and index facet keys/values for DB querying.
        **kwargs : Any
            Additional metadata. Special keywords `year`, `iteration`, `stage`,
            and `phase` are recognized, with `stage` and `phase` persisted on
            the run as workflow metadata.
            Metadata keys/values are validated and size-limited; use
            CONSIST_MAX_METADATA_ITEMS/KEY_LENGTH/VALUE_LENGTH to override.

        Returns
        -------
        Run
            The Run object representing the started run.

        Raises
        ------
        RuntimeError
            If there is already an active run.

        Example
        -------
        ```python
        run = tracker.begin_run("run_001", "urbansim", config={...})
        try:
            tracker.log_artifact(input_file, direction="input")
            # ... do work ...
            tracker.log_artifact(output_file, direction="output")
            tracker.end_run("completed")
        except Exception as e:
            tracker.end_run("failed", error=e)
            raise
        ```
        """
        return self._run_lifecycle.begin_run(
            run_id=run_id,
            model=model,
            config=config,
            inputs=inputs,
            tags=tags,
            description=description,
            cache_mode=cache_mode,
            artifact_dir=artifact_dir,
            allow_external_paths=allow_external_paths,
            facet=facet,
            facet_from=facet_from,
            hash_inputs=hash_inputs,
            code_identity=code_identity,
            code_identity_extra_deps=code_identity_extra_deps,
            facet_schema_version=facet_schema_version,
            facet_index=facet_index,
            **kwargs,
        )

    @contextmanager
    def start_run(
        self,
        run_id: str,
        model: str,
        **kwargs: Any,
    ) -> Iterator["Tracker"]:
        """
        Context manager to initiate and manage the lifecycle of a Consist run.

        This is the primary entry point for defining a reproducible and observable unit
        of work. It wraps the imperative `begin_run()`/`end_run()` methods to provide
        automatic cleanup and exception handling.

        Parameters
        ----------
        run_id : str
            A unique identifier for the current run.
        model : str
            A descriptive name for the model or process being executed.
        **kwargs : Any
            Additional arguments forwarded to `begin_run()`, including commonly used keys:

            - `config`: Union[Dict[str, Any], BaseModel, None]
            - `inputs`: Optional[list[ArtifactRef]]
            - `tags`: Optional[List[str]]
            - `description`: Optional[str]
            - `cache_mode`: str ("reuse", "overwrite", "readonly")
            - `facet`, `facet_from`, `hash_inputs`, `facet_schema_version`, `facet_index`
            - `year`, `iteration`, `stage`, `phase`

        Yields
        ------
        Tracker
            The current `Tracker` instance for use within the `with` block.

        Raises
        ------
        ValueError
            If raw strict-binding controls are supplied. Strict binding runs
            must be initiated through ``ScenarioContext.run(binding=...)``.
        Exception
            Any exception raised within the `with` block will be caught, the run
            marked as "failed", and then re-raised after cleanup.

        See Also
        --------
        begin_run : Imperative alternative for starting runs.
        end_run : Imperative alternative for ending runs.

        Example
        -------
        ```python
         with tracker.start_run("run_1", "my_model", config={"p": 1}):
             tracker.log_artifact("data.csv", "input")
             # ... execution ...
             tracker.log_artifact("results.parquet", "output")
        ```
        """
        _reject_raw_strict_binding_controls(kwargs)
        self.begin_run(run_id=run_id, model=model, **kwargs)
        try:
            yield self
            self.end_run(status="completed")
        except Exception as e:
            self.end_run(status="failed", error=e)
            raise

    def run(
        self,
        fn: Optional[Callable[..., Any]] = None,
        name: Optional[str] = None,
        *,
        run_id: Optional[str] = None,
        model: Optional[str] = None,
        description: Optional[str] = None,
        config: Optional[Dict[str, Any]] = None,
        adapter: Optional[ConfigAdapter] = None,
        config_plan_ingest: bool = True,
        config_plan_profile_schema: bool = False,
        inputs: Optional[
            Union[Mapping[str, RunInputRef], Iterable[RunInputRef], Any]
        ] = None,
        input_keys: Optional[Iterable[str] | str] = None,
        optional_input_keys: Optional[Iterable[str] | str] = None,
        depends_on: Optional[List[RunInputRef]] = None,
        tags: Optional[List[str]] = None,
        facet: Optional[FacetLike] = None,
        facet_from: Optional[List[str]] = None,
        facet_schema_version: Optional[Union[str, int]] = None,
        facet_index: Optional[bool] = None,
        identity_inputs: IdentityInputs = None,
        year: Optional[int] = None,
        iteration: Optional[int] = None,
        phase: Optional[str] = None,
        stage: Optional[str] = None,
        parent_run_id: Optional[str] = None,
        outputs: Optional[Union[Sequence[str], Mapping[str, OutputPathRef]]] = None,
        output_paths: Optional[Mapping[str, OutputPathRef]] = None,
        output_sets: Optional[Mapping[str, OutputSet]] = None,
        profile_file_schema: bool | Literal["if_changed"] | None = None,
        capture_dir: Optional[Path] = None,
        capture_pattern: str = "*",
        cache_options: Optional[CacheOptions] = None,
        output_policy: Optional[OutputPolicyOptions] = None,
        execution_options: Optional[ExecutionOptions] = None,
        runtime_kwargs: Optional[Mapping[str, Any]] = None,
        _apply_step_defaults: Optional[bool] = None,
        _strict_binding_context: _StrictBindingInvocationContext | None = None,
    ) -> RunResult:
        """
        Execute a function-shaped run with caching and output handling.

        This method executes a callable (or container) with automatic provenance tracking,
        intelligent caching based on code+config+inputs, and artifact logging.

        Parameters
        ----------
        fn : Optional[Callable]
            The function to execute. Required for executor='python'. Can be None for executor='container'.
        name : Optional[str]
            Human-readable name for the run. Defaults to function name if not provided.
        run_id : Optional[str], optional
            Unique identifier for this run. Auto-generated if not provided.
        model : Optional[str], optional
            Model/component name for categorizing runs. Defaults to the run name.
        description : Optional[str], optional
            Human-readable description of the run.
        config : Optional[Dict[str, Any]], optional
            Configuration parameters. Becomes part of the cache signature. Can be a dict or Pydantic model.
        adapter : Optional[ConfigAdapter], optional
            Config adapter used to derive a config plan before execution.
        config_plan_ingest : bool, default True
            Whether to ingest tables from the config plan.
        config_plan_profile_schema : bool, default False
            Whether to profile ingested schemas for the config plan.
        inputs : Optional[Mapping[str, RunInputRef] | Iterable[RunInputRef]], optional
            Input files or artifacts.
            - Dict: Maps names to paths/Artifacts. Named inputs can bind into function
              parameters according to `execution_options.input_binding` (or legacy
              `load_inputs`).
            - List/Iterable: Hashed for cache key but not automatically bound.
        input_keys : Optional[Iterable[str] | str], optional
            Deprecated. Use `inputs` mapping instead. Direct ``Tracker.run``
            calls warn when this is provided, including when it is supplied by
            the callable's decorated step metadata.
        optional_input_keys : Optional[Iterable[str] | str], optional
            Deprecated. Use `inputs` mapping instead. Direct ``Tracker.run``
            calls warn when this is provided, including when it is supplied by
            the callable's decorated step metadata.
        depends_on : Optional[List[RunInputRef]], optional
            Additional file paths or artifacts to hash for the cache signature (e.g., config files).

        tags : Optional[List[str]], optional
            Labels for filtering and organizing runs (e.g., ["production", "baseline"]).
        facet : Optional[FacetLike], optional
            Queryable metadata facets (small config values) logged to the run.
        facet_from : Optional[List[str]], optional
            List of config keys to extract and log as facets.
        facet_schema_version : Optional[Union[str, int]], optional
            Schema version for facet compatibility tracking.
        facet_index : Optional[bool], optional
            Whether to index facets for faster queries.

        identity_inputs : Optional[IdentityInputs], optional
            Additional hash-only identity inputs (for example config files or
            directories) that should affect cache keys without being logged as
            run inputs.

        year : Optional[int], optional
            Year metadata (for multi-year simulations). Included in provenance.
        iteration : Optional[int], optional
            Iteration count (for iterative workflows). Included in provenance.
        phase : Optional[str], optional
            Optional lifecycle phase label persisted in run metadata.
        stage : Optional[str], optional
            Optional workflow stage label persisted in run metadata.
        parent_run_id : Optional[str], optional
            Parent run ID (for nested runs in scenarios).

        outputs : Optional[List[str]], optional
            Output artifact keys for return-value logging with executor='python'.
            Supports DataFrame/Series/xarray returns and path-like returns. If omitted,
            Consist auto-logs artifact-like returns (Path/str/Artifact or dict[str, ...])
            when ``output_paths`` is not provided.
        output_paths : Optional[Mapping[str, OutputPathRef]], optional
            Output file or directory paths to log. Dict maps artifact keys to host
            paths, ``Artifact`` refs, or ``OutputArtifactSpec`` declarations.
        profile_file_schema : bool | {"if_changed"} | None, optional
            Run-scoped default for automatic file schema profiling of logged
            inputs and declared file outputs. Per-artifact specs can override it.
        output_sets : Optional[Mapping[str, OutputSet]], optional
            Logical output declarations for directory or chunked outputs. Each
            mapping key becomes the parent artifact key. Each ``OutputSet`` needs
            only ``root`` and ``include``; ``expected_members`` and
            ``expected_count`` are optional completeness checks, not required
            fields.
        capture_dir : Optional[Path], optional
            Directory to scan for outputs (legacy tools that write to specific dirs).
        capture_pattern : str, default "*"
            Glob pattern for capturing outputs (used with capture_dir).
        cache_options : Optional[CacheOptions], optional
            Grouped cache controls (`cache_mode`, `cache_hydration`, `cache_version`,
            `cache_epoch`, `validate_cached_outputs`, `code_identity`,
            `code_identity_extra_deps`).
        output_policy : Optional[OutputPolicyOptions], optional
            Grouped output policies (`output_mismatch`, `output_missing`,
            `run_completion_archive`).
        execution_options : Optional[ExecutionOptions], optional
            Grouped execution controls (`input_binding`, legacy `load_inputs`,
            `input_materialization`, `input_paths`,
            `input_materialization_mode`, `executor`, `container`,
            `runtime_kwargs`, `inject_context`). Use requested input
            materialization with path-bound runs when a callable or external
            tool expects inputs at specific local paths on both cache misses
            and cache hits.
        runtime_kwargs : Optional[Mapping[str, Any]], optional
            Top-level alias for `execution_options.runtime_kwargs`. This is
            mutually exclusive with
            `execution_options=ExecutionOptions(runtime_kwargs=...)`.

        Returns
        -------
        RunResult
            Contains:
            - `outputs`: Dict[str, Artifact] of logged output artifacts
            - `cache_hit`: bool indicating if this was a cache hit
            - `run_id`: The run's unique identifier

        Raises
        ------
        ValueError
            If fn is None (for executor='python'), or if container/output_paths not provided for executor='container'.
        RuntimeError
            If the function execution fails or container execution returns non-zero code.

        Notes
        -----
        Strict ``ResolvedBinding`` cache semantics are available only through
        ``ScenarioContext.run(binding=...)``. Direct ``Tracker.run`` callers
        cannot supply strict-binding identity, evidence, or staging controls.

        Examples
        --------
        Execute a basic data processing step:

        ```python
        def clean_data(raw: pd.DataFrame) -> pd.DataFrame:
            return raw[raw['value'] > 0.5]

        result = tracker.run(
            fn=clean_data,
            inputs={"raw": Path("raw.csv")},
            outputs=["cleaned"],
        )
        ```

        Configure identity hashing for granular cache control:

        ```python
        result = tracker.run(
            fn=clean_data,
            inputs={"raw": Path("raw.csv")},
            config={"threshold": 0.5},
            outputs=["cleaned"],
        )
        ```

        See Also
        --------
        start_run : Manual run context management (more control)
        trace : Context manager alternative (always executes, even on cache hit)
        """
        return self._run_with_strict_binding_context(
            _strict_binding_context,
            self._run_trace.run,
            fn=fn,
            name=name,
            run_id=run_id,
            model=model,
            description=description,
            config=config,
            adapter=adapter,
            config_plan_ingest=config_plan_ingest,
            config_plan_profile_schema=config_plan_profile_schema,
            inputs=inputs,
            input_keys=input_keys,
            optional_input_keys=optional_input_keys,
            depends_on=depends_on,
            tags=tags,
            facet=facet,
            facet_from=facet_from,
            facet_schema_version=facet_schema_version,
            facet_index=facet_index,
            identity_inputs=identity_inputs,
            year=year,
            iteration=iteration,
            phase=phase,
            stage=stage,
            parent_run_id=parent_run_id,
            outputs=outputs,
            output_paths=output_paths,
            output_sets=output_sets,
            profile_file_schema=profile_file_schema,
            capture_dir=capture_dir,
            capture_pattern=capture_pattern,
            cache_options=cache_options,
            output_policy=output_policy,
            execution_options=execution_options,
            runtime_kwargs=runtime_kwargs,
            _apply_step_defaults=_apply_step_defaults,
        )

    def _run_with_strict_binding_context(
        self,
        context: _StrictBindingInvocationContext | None,
        run: Callable[..., RunResult],
        **kwargs: Any,
    ) -> RunResult:
        """Bind Scenario-validated strict facts for one internal execution handoff."""
        if context is not None:
            _validate_strict_binding_invocation_context(context)
        token = self._strict_binding_context.set(context)
        try:
            return run(**kwargs)
        finally:
            self._strict_binding_context.reset(token)

    @contextmanager
    def _input_binding_roles_context(
        self, roles: list[InputBindingRole]
    ) -> Iterator[None]:
        """Make orchestration-produced input roles available to one lifecycle call."""
        token = self._input_binding_roles.set(roles)
        try:
            yield
        finally:
            self._input_binding_roles.reset(token)

    @contextmanager
    def _manifest_input_bindings_context(
        self, bindings: list[ManifestInputBinding] | None
    ) -> Iterator[None]:
        """Make orchestration-produced manifest input bindings available to one lifecycle call."""
        token = self._manifest_input_bindings.set(bindings)
        try:
            yield
        finally:
            self._manifest_input_bindings.reset(token)

    def run_with_config_overrides(
        self,
        *,
        adapter: SupportsRunWithConfigOverrides,
        base_run_id: Optional[str] = None,
        base_config_dirs: Optional[Sequence[Path]] = None,
        base_primary_config: Optional[Path] = None,
        overrides: Any,
        output_dir: Path,
        fn: Callable[..., Any],
        name: str,
        model: Optional[str] = None,
        config: Optional[Dict[str, Any]] = None,
        outputs: Optional[Union[Sequence[str], Mapping[str, OutputPathRef]]] = None,
        execution_options: Optional[ExecutionOptions] = None,
        strict: bool = True,
        identity_inputs: IdentityInputs = None,
        resolved_config_identity: Literal["auto", "off"] = "auto",
        identity_label: str = "activitysim_config",
        override_runtime_kwargs: Optional[Mapping[str, Any]] = None,
        **run_kwargs: Any,
    ) -> RunResult:
        """
        Delegate config-override execution to an adapter-specific implementation.

        The tracker remains adapter-agnostic by forwarding to
        ``adapter.run_with_config_overrides(...)`` when available.

        Exactly one base selector is required:
        ``base_run_id`` or ``base_config_dirs``.
        ``base_primary_config`` is optional and only applies to
        ``base_config_dirs`` flows.
        """
        if not isinstance(adapter, SupportsRunWithConfigOverrides):
            raise TypeError(
                format_problem_cause_fix(
                    problem=(
                        "Adapter does not support run_with_config_overrides delegation."
                    ),
                    cause=(
                        "The provided adapter does not implement "
                        "run_with_config_overrides(...)."
                    ),
                    fix=(
                        "Use an adapter that implements override execution, or "
                        "materialize configs manually then call tracker.run(...)."
                    ),
                )
            )
        if base_run_id is not None and base_config_dirs is not None:
            raise ValueError(
                "run_with_config_overrides requires exactly one base selector. "
                "Provide either base_run_id or base_config_dirs, not both."
            )
        if base_run_id is None and base_config_dirs is None:
            raise ValueError(
                "run_with_config_overrides requires a base selector. "
                "Provide either base_run_id or base_config_dirs."
            )
        if base_run_id is not None and not str(base_run_id).strip():
            raise ValueError("base_run_id must be a non-empty string when provided.")
        if base_config_dirs is not None and len(base_config_dirs) == 0:
            raise ValueError(
                "base_config_dirs must contain at least one directory when provided."
            )
        if resolved_config_identity not in {"auto", "off"}:
            raise ValueError(
                "resolved_config_identity must be either 'auto' or 'off'. "
                f"Got {resolved_config_identity!r}."
            )
        return adapter.run_with_config_overrides(
            tracker=self,
            base_run_id=base_run_id,
            base_config_dirs=base_config_dirs,
            base_primary_config=base_primary_config,
            overrides=overrides,
            output_dir=output_dir,
            fn=fn,
            name=name,
            model=model,
            config=config,
            outputs=outputs,
            execution_options=execution_options,
            strict=strict,
            identity_inputs=identity_inputs,
            resolved_config_identity=resolved_config_identity,
            identity_label=identity_label,
            override_runtime_kwargs=override_runtime_kwargs,
            **run_kwargs,
        )

    def exec(
        self,
        name: str,
        argv: Sequence[str] | str,
        *,
        inputs: Optional[Mapping[str, Path | str]] = None,
        outputs: Optional[Mapping[str, Path | str]] = None,
        outputs_dir: Optional[Path | str] = None,
        cwd: Optional[Path | str] = None,
        env: Optional[Mapping[str, str]] = None,
        dry_run: bool = False,
        shell: bool = False,
        accept_suggested: bool = False,
        stream_output: bool = True,
        log_dir: Optional[Path | str] = None,
        tags: Optional[List[str]] = None,
        description: Optional[str] = None,
        compare_baseline: bool = True,
        check: bool = False,
        run_id: Optional[str] = None,
        max_memory_stream_bytes: int = 4 * 1024 * 1024,
        cache_mode: Literal["overwrite", "reuse", "readonly"] = "overwrite",
        identity_inputs: IdentityInputs = None,
        adapter: Optional[ConfigAdapter] = None,
        year: Optional[int] = None,
        config: Optional[Mapping[str, Any]] = None,
        parent_run_id: Optional[str] = None,
        cache_options: Optional[CacheOptions] = None,
        allow_external_paths: Optional[bool] = None,
        **kwargs: Any,
    ) -> "CommandExecutionResult":
        """
        Execute an external command and record its provenance boundary in Consist.

        Parameters
        ----------
        name : str
            Semantic identifier for the command run.
        argv : Sequence[str] | str
            The command and arguments to execute.
        inputs : Optional[Mapping[str, Path | str]]
            Declared input files mapped by role/key.
        outputs : Optional[Mapping[str, Path | str]]
            Declared output files mapped by role/key.
        outputs_dir : Optional[Path | str]
            Directory monitored for newly generated or modified files.
        cwd : Optional[Path | str]
            Working directory for execution.
        env : Optional[Mapping[str, str]]
            Custom environment variables for subprocess.
        dry_run : bool
            If True, only inspect and plan without executing.
        shell : bool
            If True, run command through shell.
        accept_suggested : bool
            If True, automatically declare existing files in argv as inputs.
        stream_output : bool
            If True, stream stdout/stderr live to sys.stdout/sys.stderr.
        log_dir : Optional[Path | str]
            Directory to store stdout.log and stderr.log sidecars.
        tags : Optional[List[str]]
            Tags for the run.
        description : Optional[str]
            Description for the run.
        compare_baseline : bool
            If True, compare inputs/outputs/duration against the most recent run.
        check : bool
            If True, raise CommandExecutionError on non-zero exit or missing outputs.
        run_id : Optional[str]
            Explicit run ID.
        max_memory_stream_bytes : int
            Maximum number of bytes to accumulate in-memory for stdout and stderr (default: 4MB).
        **kwargs : Any
            Additional keyword arguments forwarded to begin_run.

        Returns
        -------
        CommandExecutionResult
        """
        from consist.core.command_exec import execute_command

        return execute_command(
            tracker=self,
            name=name,
            argv=argv,
            inputs=inputs,
            outputs=outputs,
            outputs_dir=outputs_dir,
            cwd=cwd,
            env=env,
            dry_run=dry_run,
            shell=shell,
            accept_suggested=accept_suggested,
            stream_output=stream_output,
            log_dir=log_dir,
            tags=tags,
            description=description,
            compare_baseline=compare_baseline,
            check=check,
            run_id=run_id,
            max_memory_stream_bytes=max_memory_stream_bytes,
            cache_mode=cache_mode,
            identity_inputs=identity_inputs,
            adapter=adapter,
            year=year,
            config=config,
            parent_run_id=parent_run_id,
            cache_options=cache_options,
            allow_external_paths=allow_external_paths,
            **kwargs,
        )

    def run_subcommand(
        self,
        argv: Sequence[str] | str,
        *,
        name: Optional[str] = None,
        cwd: Optional[Path | str] = None,
        env: Optional[Mapping[str, str]] = None,
        shell: bool = False,
        stream_output: bool = False,
        log_dir: Optional[Path | str] = None,
        check: bool = True,
        record_meta: bool = True,
        max_memory_stream_bytes: int = 4 * 1024 * 1024,
    ) -> "SubcommandResult":
        """
        Execute an external subcommand within the current run or standalone.

        Unlike ``Tracker.exec``, ``run_subcommand`` never calls ``begin_run`` or
        ``end_run``, making it safe to call inside ``tracker.run(...)``,
        ``ScenarioContext.run(...)``, ``tracker.trace(...)``, or
        ``tracker.run_with_config_overrides(...)``. It suspends file-backed DuckDB
        handles while the child process runs, tees live ``stdout.log`` and
        ``stderr.log`` sidecars (disambiguating repeated calls in the same
        directory), and records command telemetry into ``run.meta["command"]`` and
        ``run.meta["commands"]`` when an active non-cached run exists and
        ``record_meta=True``.

        Parameters
        ----------
        argv : Sequence[str] | str
            The command and arguments to execute.
        name : Optional[str]
            Optional label used for command metadata and log file disambiguation.
        cwd : Optional[Path | str]
            Working directory for the subprocess.
        env : Optional[Mapping[str, str]]
            Custom environment variables merged into the process environment.
        shell : bool
            If True, execute the command through the system shell.
        stream_output : bool
            If True, stream stdout/stderr live to ``sys.stdout``/``sys.stderr``.
            Defaults to False (sidecar logs are still written to disk).
        log_dir : Optional[Path | str]
            Explicit directory for stdout/stderr log sidecars. Defaults to
            ``tracker.run_artifact_dir(active_run)`` for non-ephemeral active runs.
        check : bool
            If True (default), raise ``CommandExecutionError`` on non-zero exit.
        record_meta : bool
            If True (default), record command metadata on the active run.
        max_memory_stream_bytes : int
            Maximum number of bytes to retain in-memory per stream.

        Returns
        -------
        SubcommandResult
        """
        from consist.core.command_exec import run_subcommand as _run_subcommand

        return _run_subcommand(
            argv=argv,
            tracker=self,
            name=name,
            cwd=cwd,
            env=env,
            shell=shell,
            stream_output=stream_output,
            log_dir=log_dir,
            check=check,
            record_meta=record_meta,
            max_memory_stream_bytes=max_memory_stream_bytes,
        )

    @contextmanager
    def trace(
        self,
        name: str,
        *,
        run_id: Optional[str] = None,
        model: Optional[str] = None,
        description: Optional[str] = None,
        config: Optional[Dict[str, Any]] = None,
        adapter: Optional[ConfigAdapter] = None,
        config_plan_ingest: bool = True,
        config_plan_profile_schema: bool = False,
        inputs: Optional[
            Union[Mapping[str, RunInputRef], Iterable[RunInputRef], Any]
        ] = None,
        input_keys: Optional[Iterable[str] | str] = None,
        optional_input_keys: Optional[Iterable[str] | str] = None,
        depends_on: Optional[List[RunInputRef]] = None,
        tags: Optional[List[str]] = None,
        facet: Optional[FacetLike] = None,
        facet_from: Optional[List[str]] = None,
        facet_schema_version: Optional[Union[str, int]] = None,
        facet_index: Optional[bool] = None,
        identity_inputs: IdentityInputs = None,
        year: Optional[int] = None,
        iteration: Optional[int] = None,
        parent_run_id: Optional[str] = None,
        outputs: Optional[Union[Sequence[str], Mapping[str, OutputPathRef]]] = None,
        output_paths: Optional[Mapping[str, OutputPathRef]] = None,
        capture_dir: Optional[Path] = None,
        capture_pattern: str = "*",
        cache_mode: str = "reuse",
        cache_hydration: Optional[str] = None,
        cache_version: Optional[int] = None,
        cache_epoch: Optional[int] = None,
        validate_cached_outputs: str = "lazy",
        validate_materialized_inputs: Optional[bool] = None,
        code_identity: Optional[CodeIdentityMode] = None,
        code_identity_extra_deps: Optional[List[str]] = None,
        output_mismatch: str = "warn",
        output_missing: str = "warn",
        output_policy: Optional[OutputPolicyOptions] = None,
        run_completion_archive: Optional[
            Union[RunCompletionArchivePolicy, Literal[False]]
        ] = None,
    ) -> Iterator["Tracker"]:
        """
        Context manager for inline tracing of a run with inline execution.

        This context manager allows you to define a run directly within a `with` block,
        with the Python code inside executing every time (even on cache hits). This differs
        from `tracker.run()`, which skips execution on cache hits.

        Use `trace()` when you need inline control: for data loading, file I/O, or
        integrations that require code execution regardless of cache state.

        Parameters
        ----------
        name : str
            Human-readable name for the run. Also defaults the model name if not provided.
        run_id : Optional[str], optional
            Unique identifier for this run. Auto-generated if not provided.
        model : Optional[str], optional
            Model/component name for categorizing runs. Defaults to the run name.
        description : Optional[str], optional
            Human-readable description of the run.
        config : Optional[Dict[str, Any]], optional
            Configuration parameters. Becomes part of the cache signature. Can be a dict or Pydantic model.
        adapter : Optional[ConfigAdapter], optional
            Config adapter used to derive a config plan before execution.
        config_plan_ingest : bool, default True
            Whether to ingest tables from the config plan.
        config_plan_profile_schema : bool, default False
            Whether to profile ingested schemas for the config plan.

        inputs : Optional[Mapping[str, RunInputRef] | Iterable[RunInputRef]], optional
            Input files or artifacts.
            - Dict: Maps names to paths/Artifacts. Logged as inputs but not auto-loaded.
            - List/Iterable: Hashed for cache key but not auto-loaded.
        input_keys : Optional[Iterable[str] | str], optional
            Deprecated. Use `inputs` mapping instead.
        optional_input_keys : Optional[Iterable[str] | str], optional
            Deprecated. Use `inputs` mapping instead.
        depends_on : Optional[List[RunInputRef]], optional
            Additional file paths or artifacts to hash for the cache signature (e.g., config files).

        tags : Optional[List[str]], optional
            Labels for filtering and organizing runs (e.g., ["production", "baseline"]).
        facet : Optional[FacetLike], optional
            Queryable metadata facets (small config values) logged to the run.
        facet_from : Optional[List[str]], optional
            List of config keys to extract and log as facets.
        facet_schema_version : Optional[Union[str, int]], optional
            Schema version for facet compatibility tracking.
        facet_index : Optional[bool], optional
            Whether to index facets for faster queries.

        identity_inputs : Optional[IdentityInputs], optional
            Additional hash-only identity inputs (for example config files or
            directories) that should affect cache keys without being logged as
            run inputs.

        year : Optional[int], optional
            Year metadata (for multi-year simulations). Included in provenance.
        iteration : Optional[int], optional
            Iteration count (for iterative workflows). Included in provenance.
        parent_run_id : Optional[str], optional
            Parent run ID (for nested runs in scenarios).

        outputs : Optional[List[str]], optional
            Names of output artifacts to log. Each item is a key name for logged outputs.
        output_paths : Optional[Mapping[str, OutputPathRef]], optional
            Output file or directory paths to log. Dict maps artifact keys to host
            paths, ``Artifact`` refs, or ``OutputArtifactSpec`` declarations.
        capture_dir : Optional[Path], optional
            Directory to scan for outputs. New/modified files are auto-logged.
        capture_pattern : str, default "*"
            Glob pattern for capturing outputs (used with capture_dir).

        cache_mode : str, default "reuse"
            Cache behavior: "reuse" (return cache hit), "overwrite" (always re-execute), or "skip_check".
        cache_hydration : Optional[str], optional
            Materialization strategy for cache hits:
            - "outputs-requested": Copy only output_paths to disk
            - "outputs-all": Copy all cached outputs to run_artifact_dir
            - "inputs-missing": Backfill missing inputs from prior runs before executing
        cache_version : Optional[int], optional
            Optional cache-version discriminator folded into run identity.
        cache_epoch : Optional[int], optional
            Optional cache-epoch discriminator folded into run identity.
        validate_cached_outputs : str, default "lazy"
            Validation for cached outputs: "lazy" (check if files exist), "strict", or "none".
        validate_materialized_inputs : bool or None, optional
            When True with ``cache_hydration="inputs-missing"``, validate
            existing cache-miss input destinations before preserving them.
        code_identity : Optional[CodeIdentityMode], optional
            Strategy for hashing code identity in cache keys.
        code_identity_extra_deps : Optional[List[str]], optional
            Extra dependency file paths folded into code identity hashing.

        output_mismatch : str, default "warn"
            Behavior when output count doesn't match: "warn", "error", or "ignore".
        output_missing : str, default "warn"
            Behavior when expected outputs are missing: "warn", "error", or "ignore".
        output_policy : Optional[OutputPolicyOptions], optional
            Grouped output policies (`output_mismatch`, `output_missing`,
            `run_completion_archive`).
        run_completion_archive : Optional[Union[RunCompletionArchivePolicy, Literal[False]]], optional
            Optional run-completion archive policy for this traced run, or ``False``
            to disable a scenario-level archive policy.

        Yields
        ------
        Tracker
            The current `Tracker` instance for use within the `with` block.

        Raises
        ------
        ValueError
            If output_mismatch or output_missing are invalid values.
        RuntimeError
            If output validation fails based on validation settings.

        Notes
        -----
        Unlike `tracker.run()`, the Python code inside a `trace()` block ALWAYS executes,
        even on cache hits. This is useful for side effects, data loading, or code that
        should run regardless of cache state.

        If you want to skip execution on cache hits (like `tracker.run()`), consider using
        `tracker.run()` with a callable instead.

        Examples
        --------
        Simple inline tracing with file capture:

        ```python
        with tracker.trace(
            "my_analysis",
            output_paths={"results": "./results.csv"}
        ):
            df = pd.read_csv("raw.csv")
            df["value"] = df["value"] * 2
            df.to_csv("./results.csv", index=False)
        ```

        Multi-year simulation loop:

        ```python
        with tracker.scenario("baseline") as sc:
            for year in [2020, 2030, 2040]:
                with sc.trace(name="simulate", year=year):
                    results = run_model(year)
                    tracker.log_artifact(results, key="output")
        ```

        See Also
        --------
        run : Function-shaped alternative (skips on cache hit)
        scenario : Multi-step workflow grouping
        start_run : Imperative alternative for run lifecycle management
        """
        with self._run_trace.trace(
            name=name,
            run_id=run_id,
            model=model,
            description=description,
            config=config,
            adapter=adapter,
            config_plan_ingest=config_plan_ingest,
            config_plan_profile_schema=config_plan_profile_schema,
            inputs=inputs,
            input_keys=input_keys,
            optional_input_keys=optional_input_keys,
            depends_on=depends_on,
            tags=tags,
            facet=facet,
            facet_from=facet_from,
            facet_schema_version=facet_schema_version,
            facet_index=facet_index,
            identity_inputs=identity_inputs,
            year=year,
            iteration=iteration,
            parent_run_id=parent_run_id,
            outputs=outputs,
            output_paths=output_paths,
            capture_dir=capture_dir,
            capture_pattern=capture_pattern,
            cache_mode=cache_mode,
            cache_hydration=cache_hydration,
            cache_version=cache_version,
            cache_epoch=cache_epoch,
            validate_cached_outputs=validate_cached_outputs,
            validate_materialized_inputs=validate_materialized_inputs,
            code_identity=code_identity,
            code_identity_extra_deps=code_identity_extra_deps,
            output_mismatch=output_mismatch,
            output_missing=output_missing,
            output_policy=output_policy,
            run_completion_archive=run_completion_archive,
        ) as active_tracker:
            yield active_tracker

    def scenario(
        self,
        name: str,
        config: Optional[Dict[str, Any]] = None,
        tags: Optional[List[str]] = None,
        model: str = "scenario",
        step_tags: Optional[List[str]] = None,
        step_facet: Optional[Dict[str, Any]] = None,
        step_cache_hydration: Optional[str] = None,
        name_template: Optional[str] = None,
        cache_epoch: Optional[int] = None,
        coupler: Optional["Coupler"] = None,
        require_outputs: Optional[Iterable[str]] = None,
        resume_from_run_id: Optional[str] = None,
        resume_phase: CouplerSnapshotPhase = "post",
        step_run_completion_archive: Optional[
            Union[
                RunCompletionArchivePolicy,
                Callable[[str], Optional[RunCompletionArchivePolicy]],
            ]
        ] = None,
        **kwargs: Any,
    ) -> ScenarioContext:
        """
        Create a ScenarioContext to manage a grouped workflow of steps.

        This method initializes a scenario context manager that acts as a "header"
        run. It allows defining multiple steps (runs) that are automatically
        linked to this header run via `parent_run_id`, without manual threading.

        The scenario run is started, then immediately suspended (allowing steps
        to run), and finally restored and completed when the context exits.

        Parameters
        ----------
        name : str
            The name of the scenario. This will become the Run ID.
        config : Optional[Dict[str, Any]], optional
            Scenario-level configuration. Stored on the header run but NOT
            automatically inherited by steps.
        tags : Optional[List[str]], optional
            Tags for the scenario. "scenario_header" is automatically appended.
        model : str, default "scenario"
            The model name for the header run.
        step_tags : Optional[List[str]], optional
            Default tags applied to every child ``scenario.run(...)`` and
            ``scenario.trace(...)`` call. These do not apply to the scenario
            header run itself. Per-step ``tags=...`` values are preserved and
            take precedence when duplicates exist.
        step_facet : Optional[Dict[str, Any]], optional
            Default facet mapping merged into every child ``scenario.run(...)``
            and ``scenario.trace(...)`` call. These defaults do not apply to
            the scenario header run itself. Per-step ``facet=...`` values win
            on key collisions.
        step_cache_hydration : Optional[str], optional
            Default cache hydration policy for all scenario steps unless overridden
            in a specific `scenario.trace(...)` or `scenario.run(...)`.
        name_template : Optional[str], optional
            Optional step name template applied when scenario.run() is called without
            an explicit name and no step-level template is provided.
        cache_epoch : Optional[int], optional
            Scenario-level cache epoch override for all steps in this scenario.
        coupler : Optional[Coupler], optional
            Optional Coupler instance to use for the scenario.
        require_outputs : Optional[Iterable[str]], optional
            Declare required outputs at scenario creation time.
        resume_from_run_id : Optional[str], optional
            If specified, restores the coupler snapshot from this run ID upon entering
            the scenario.
        resume_phase : CouplerSnapshotPhase, default "post"
            The snapshot phase ("init", "pre", or "post") to restore when resuming.
        step_run_completion_archive : Optional[Union[RunCompletionArchivePolicy, Callable[[str], Optional[RunCompletionArchivePolicy]]]], optional
            Default run-completion archive policy (or a ``Callable[[step_name], Optional[RunCompletionArchivePolicy]]``)
            for all ``scenario.run(...)`` and ``scenario.trace(...)`` steps unless
            overridden per step via ``run_completion_archive`` or
            ``output_policy.run_completion_archive`` (including ``False`` to disable).
        **kwargs : Any
            Additional metadata or arguments for the header run (including `facet_from`).

        Returns
        -------
        ScenarioContext
            A context manager object that provides `.trace()` and `.add_input()` methods.

        Example
        -------
        ```python
        with tracker.scenario("baseline", config={"mode": "test"}) as sc:
            sc.add_input("data.csv", key="data")
            with sc.step("init"):
                ...
        ```
        """
        return ScenarioContext(
            self,
            name,
            config,
            tags,
            model,
            step_tags=step_tags,
            step_facet=step_facet,
            step_cache_hydration=step_cache_hydration,
            name_template=name_template,
            cache_epoch=cache_epoch,
            coupler=coupler,
            require_outputs=require_outputs,
            resume_from_run_id=resume_from_run_id,
            resume_phase=resume_phase,
            step_run_completion_archive=step_run_completion_archive,
            **kwargs,
        )

    def end_run(
        self,
        status: str = "completed",
        error: Optional[Exception] = None,
    ) -> Run:
        """
        End the current run started with begin_run().

        This method finalizes the run, persists the final state to JSON and database,
        and emits lifecycle hooks. It is idempotent - calling it multiple times
        on an already-ended run will log a warning but not raise an error.

        Parameters
        ----------
        status : str, default "completed"
            The final status of the run. Typically "completed" or "failed".
        error : Optional[Exception], optional
            The exception that caused the failure, if status is "failed".
            The error message will be stored in the run's metadata.

        Returns
        -------
        Run
            The completed Run object.

        Raises
        ------
        RuntimeError
            If there is no active run to end.

        Example
        -------
        ```python
        run = tracker.begin_run("run_001", "urbansim")
        try:
            # ... do work ...
            tracker.end_run("completed")
        except Exception as e:
            tracker.end_run("failed", error=e)
            raise
        ```
        """
        return self._run_lifecycle.end_run(status=status, error=error)

    # --- Query Helpers ---

    def find_runs(
        self,
        tags: Optional[List[str]] = None,
        year: Optional[int] = None,
        iteration: Optional[int] = None,
        stage: Optional[str] = None,
        phase: Optional[str] = None,
        model: Optional[str] = None,
        status: Optional[str] = None,
        parent_id: Optional[str] = None,
        facet: Optional[Dict[str, Any]] = None,
        metadata: Optional[Dict[str, Any]] = None,
        limit: int = 100,
        index_by: Optional[Union[str, IndexBySpec]] = None,
        name: Optional[str] = None,
        offset: int = 0,
    ) -> Union[List[Run], Dict[Hashable, Run]]:
        """
        Retrieve runs matching the specified criteria.

        Parameters
        ----------
        tags : Optional[List[str]], optional
            Filter runs that contain all provided tags.
        year : Optional[int], optional
            Filter by run year.
        iteration : Optional[int], optional
            Filter by run iteration.
        stage : Optional[str], optional
            Filter by run stage.
        phase : Optional[str], optional
            Filter by run phase.
        model : Optional[str], optional
            Filter by run model name.
        status : Optional[str], optional
            Filter by run status (e.g., "completed", "failed").
        parent_id : Optional[str], optional
            Filter by scenario/header parent id.
        facet : Optional[Dict[str, Any]], optional
            Filter by exact matches against persisted run facet values. Nested
            mappings are matched by their flattened key paths.
        metadata : Optional[Dict[str, Any]], optional
            Filter by exact matches in `Run.meta` (client-side filter).
        limit : int, default 100
            Maximum number of runs to return.
        index_by : Optional[Union[str, IndexBySpec]], optional
            If provided, returns a dict keyed by a run attribute or facet value.
            Supported forms:
            - `"year"` / `"iteration"` / any Run attribute name
            - `"facet.<key>"` or `"facet:<key>"` to key by a persisted facet value
            - `IndexBySpec` helpers like `index_by_field(...)` / `index_by_facet(...)`

            Note: if multiple runs share the same key, the last one wins.
        name : Optional[str], optional
            Filter by `Run.model_name`/name alias used by DatabaseManager.

        Returns
        -------
        Union[List[Run], Dict[Hashable, Run]]
            List of runs, or a dict keyed by `index_by` when requested.

        Raises
        ------
        TypeError
            If `index_by` is an unsupported type.
        """
        return self.queries.find_runs(
            tags=tags,
            year=year,
            iteration=iteration,
            stage=stage,
            phase=phase,
            model=model,
            status=status,
            parent_id=parent_id,
            facet=facet,
            metadata=metadata,
            limit=limit,
            index_by=index_by,
            name=name,
            offset=offset,
        )

    def find_run(self, **kwargs) -> Run:
        """
        Find exactly one run matching the criteria.

        This is a convenience wrapper around `find_runs(...)` that enforces uniqueness.

        Parameters
        ----------
        **kwargs : Any
            Filters forwarded to `find_runs(...)`.
            Special cases:
            - `id` or `run_id`: if provided, performs a direct primary-key lookup.

        Returns
        -------
        Run
            The matching run.

        Raises
        ------
        ValueError
            If no runs match, or more than one run matches.
        """
        return self.queries.find_run(**kwargs)

    def run_set(self, label: Optional[str] = None, **filters: Any) -> "RunSet":
        """
        Build a RunSet from ``find_runs`` filters.

        Parameters
        ----------
        label : Optional[str], optional
            Optional label attached to the returned RunSet.
        **filters : Any
            Filters forwarded to ``find_runs``.

        Returns
        -------
        RunSet
            A tracker-backed RunSet for fluent grouping/alignment analysis.

        Notes
        -----
        This is equivalent to ``RunSet.from_query(self, label=label, **filters)``.
        """
        from consist.runset import RunSet

        return RunSet.from_query(self, label=label, **filters)

    def run_query(
        self,
        query: str | ParameterizedSQL,
        params: Optional[Sequence[Any] | Mapping[str, Any]] = None,
    ) -> list[Any]:
        """
        Execute a validated read-only DuckDB SQL query via the metadata store.

        Parameters
        ----------
        query : str | ParameterizedSQL
            Read-only ``SELECT`` / ``WITH ... SELECT`` SQL string or ``ParameterizedSQL``.
        params : Optional[Sequence[Any] | Mapping[str, Any]], optional
            Optional positional or named query parameters.

        Returns
        -------
        list[Any]
            Scalar values (for single-column queries) or tuples (for multi-column queries).

        Raises
        ------
        RuntimeError
            If no database is configured for this tracker.
        ValueError
            If the SQL statement is not a single read-only ``SELECT`` query.
        """
        return self.query_rows(query, params)

    def find_latest_run(
        self,
        *,
        parent_id: Optional[str] = None,
        model: Optional[str] = None,
        status: Optional[str] = None,
        year: Optional[int] = None,
        iteration: Optional[int] = None,
        stage: Optional[str] = None,
        phase: Optional[str] = None,
        tags: Optional[List[str]] = None,
        facet: Optional[Dict[str, Any]] = None,
        metadata: Optional[Dict[str, Any]] = None,
        limit: int = 10_000,
        name: Optional[str] = None,
    ) -> Run:
        """
        Return the most recent run matching the filters.

        Selection priority:
        1) Highest `iteration` (when present)
        2) Newest `created_at` (fallback when no iteration is set)

        Parameters
        ----------
        parent_id : Optional[str], optional
            Filter by scenario/parent run ID.
        model : Optional[str], optional
            Filter by model name.
        status : Optional[str], optional
            Filter by run status.
        year : Optional[int], optional
            Filter by run year.
        iteration : Optional[int], optional
            Filter by run iteration.
        stage : Optional[str], optional
            Filter by run stage.
        phase : Optional[str], optional
            Filter by run phase.
        tags : Optional[List[str]], optional
            Filter runs that contain all provided tags.
        facet : Optional[Dict[str, Any]], optional
            Filter by exact matches against persisted run facet values.
        metadata : Optional[Dict[str, Any]], optional
            Filter by exact matches in ``Run.meta`` (client-side filter).
        limit : int, default 10_000
            Maximum number of runs to consider.
        name : Optional[str], optional
            Filter by run description/name alias.
        """
        return self.queries.find_latest_run(
            parent_id=parent_id,
            model=model,
            status=status,
            year=year,
            iteration=iteration,
            stage=stage,
            phase=phase,
            tags=tags,
            facet=facet,
            metadata=metadata,
            limit=limit,
            name=name,
        )

    def find_matching_runs(
        self,
        *,
        model: Optional[str] = None,
        status: Optional[str] = None,
        year: Optional[Union[int, str]] = None,
        iteration: Optional[Union[int, str]] = None,
        stage: Optional[str] = None,
        phase: Optional[str] = None,
        cache_epoch: Optional[Union[int, str]] = None,
        run_scope: Optional[str] = None,
        parent_id: Optional[str] = None,
        facet: Optional[Dict[str, Any]] = None,
        limit: int = 100,
        allow_missing_cache_epoch: bool = False,
    ) -> List[Run]:
        """
        Return runs matching semantic workflow fields in recency order.

        This helper is intended for historical run reuse and restart recovery.
        It supports canonical run fields such as ``model``, ``status``,
        ``year``, ``iteration``, ``stage``, and ``phase``; exact facet and
        optional ``cache_epoch`` matching; and a caller-owned ``run_scope``
        prefix.

        ``run_scope`` is a string prefix constraint applied to ``Run.id`` and
        ``Run.description``. A run matches when either field equals the scope or
        starts with ``f"{run_scope}__"``. Consist does not derive this value from
        paths, workspaces, or archive roots.

        Missing ``cache_epoch`` values do not match by default. Set
        ``allow_missing_cache_epoch=True`` only when a caller explicitly wants a
        migration path for older stores.

        Unexpected query failures are not swallowed by this helper.
        """
        return self.queries.find_matching_runs(
            model=model,
            status=status,
            year=year,
            iteration=iteration,
            stage=stage,
            phase=phase,
            cache_epoch=cache_epoch,
            run_scope=run_scope,
            parent_id=parent_id,
            facet=facet,
            limit=limit,
            allow_missing_cache_epoch=allow_missing_cache_epoch,
        )

    def get_latest_run_id(self, **kwargs) -> str:
        """
        Convenience wrapper to return the latest run ID for the given filters.

        Parameters
        ----------
        **kwargs : Any
            Filters forwarded to ``find_latest_run``.

        Returns
        -------
        str
            The run ID of the latest matching run.

        Raises
        ------
        ValueError
            If no runs match the provided filters.
        """
        return self.queries.get_latest_run_id(**kwargs)

    # --- Artifact Logging & Ingestion ---

    def log_artifact(
        self,
        path: ArtifactRef,
        key: Optional[str] = None,
        direction: str = "output",
        schema: Optional[Type[BaseModel]] = None,
        strict_schema: bool = False,
        driver: Optional[str] = None,
        member: Optional[str] = None,
        content_hash: Optional[str | Digest] = None,
        digest: Optional[Digest] = None,
        force_hash_override: bool = False,
        validate_content_hash: bool = False,
        reuse_if_unchanged: bool = False,
        reuse_scope: Literal["same_uri", "any_uri"] = "same_uri",
        parent_artifact_id: Optional[uuid.UUID] = None,
        profile_file_schema: bool | Literal["if_changed"] | None = None,
        file_schema_sample_rows: Optional[int] = None,
        facet: Optional[FacetLike] = None,
        facet_schema_version: Optional[Union[str, int]] = None,
        facet_index: bool = False,
        hashing_strategy: Optional[Literal["full", "fast"]] = None,
        **meta: Any,
    ) -> Artifact:
        """
        Log an artifact (file or data reference) within the current run context.
        """
        return self._artifact_logging.log_artifact(
            path=path,
            key=key,
            direction=direction,
            schema=schema,
            strict_schema=strict_schema,
            driver=driver,
            member=member,
            content_hash=content_hash,
            digest=digest,
            force_hash_override=force_hash_override,
            validate_content_hash=validate_content_hash,
            reuse_if_unchanged=reuse_if_unchanged,
            reuse_scope=reuse_scope,
            parent_artifact_id=parent_artifact_id,
            profile_file_schema=profile_file_schema,
            file_schema_sample_rows=file_schema_sample_rows,
            facet=facet,
            facet_schema_version=facet_schema_version,
            facet_index=facet_index,
            hashing_strategy=hashing_strategy,
            **meta,
        )

    def log_dataframe(
        self,
        df: pd.DataFrame,
        key: str,
        schema: Optional[Type[BaseModel]] = None,
        direction: str = "output",
        path: Optional[Union[str, Path]] = None,
        driver: Optional[str] = None,
        meta: Optional[Dict[str, Any]] = None,
        parent_artifact_id: Optional[uuid.UUID] = None,
        profile_file_schema: bool = False,
        file_schema_sample_rows: Optional[int] = 1000,
        **to_file_kwargs: Any,
    ) -> Artifact:
        """
        Serialize a DataFrame, log it as an artifact, and trigger optional ingestion.

        Parameters
        ----------
        df : pd.DataFrame
            Data to persist.
        key : str
            Logical artifact key.
        schema : Optional[Type[SQLModel]], optional
            Schema used for ingestion, if provided.
        direction : str, default "output"
            Artifact direction relative to the run.
        path : Optional[Union[str, Path]], optional
            Output path; defaults to `<run_dir>/outputs/<run_subdir>/<key>.<driver>` where
            ``run_subdir`` is derived from ``run_subdir_fn`` (or the default pattern).
        driver : Optional[str], optional
            File format driver (e.g., "parquet" or "csv").
        meta : Optional[Dict[str, Any]], optional
            Additional metadata for the artifact.
        parent_artifact_id : uuid.UUID | None, optional
            Canonical parent artifact relation for child/member artifacts.
        profile_file_schema : bool, default False
            If True, profile a lightweight schema for file-based tabular artifacts.
        file_schema_sample_rows : Optional[int], default 1000
            Maximum rows to sample when profiling file-based schemas.
        **to_file_kwargs : Any
            Keyword arguments forwarded to ``pd.DataFrame.to_parquet`` or ``to_csv``.

        Returns
        -------
        Artifact
            The artifact logged for the written dataset.

        Raises
        ------
        ValueError
            If the requested driver is unsupported.
        """
        if path is None:
            base_dir = self.run_artifact_dir()
            resolved_path = base_dir / f"{key}.{driver or 'parquet'}"
        else:
            resolved_path = Path(path)

        inferred_driver = driver
        if inferred_driver is None:
            suffix = resolved_path.suffix.lower().lstrip(".")
            inferred_driver = suffix or "parquet"

        resolved_path.parent.mkdir(parents=True, exist_ok=True)
        if inferred_driver == "parquet":
            df.to_parquet(resolved_path, **to_file_kwargs)
        elif inferred_driver == "csv":
            df.to_csv(resolved_path, index=False, **to_file_kwargs)
        else:
            raise ValueError(f"Unsupported driver for log_dataframe: {inferred_driver}")

        meta_payload = meta or {}
        art = self.log_artifact(
            resolved_path,
            key=key,
            direction=direction,
            schema=schema,
            driver=inferred_driver,
            parent_artifact_id=parent_artifact_id,
            profile_file_schema=profile_file_schema,
            file_schema_sample_rows=file_schema_sample_rows,
            **meta_payload,
        )
        if schema is not None:
            self.ingest(art, df, schema=schema)
        return art

    def log_artifacts(
        self,
        outputs: Mapping[str, ArtifactRef],
        direction: str = "output",
        driver: Optional[str] = None,
        metadata_by_key: Optional[Mapping[str, Dict[str, Any]]] = None,
        facets_by_key: Optional[Mapping[str, FacetLike]] = None,
        facet_schema_versions_by_key: Optional[Mapping[str, Union[str, int]]] = None,
        facet_index: bool = False,
        reuse_if_unchanged: bool = False,
        reuse_scope: Literal["same_uri", "any_uri"] = "same_uri",
        **shared_meta: Any,
    ) -> Dict[str, Artifact]:
        """
        Log multiple artifacts in a single call for efficiency.

        This is a convenience method for bulk artifact logging, particularly useful
        when a model produces many output files or when registering multiple inputs.
        This requires an explicit mapping so artifact keys are always deliberate.
        For efficiency, persistence is batched: JSON flush and DB artifact sync occur
        once at the end of the call (not once per artifact).

        Parameters
        ----------
        outputs : mapping
            Mapping of key -> path/Artifact to log.
        direction : str, default "output"
            Specifies whether the artifacts are "input" or "output" for the current run.
        driver : Optional[str], optional
            Explicitly specify the driver for all artifacts. If None, driver is inferred
            from each file's extension individually.
        metadata_by_key : Optional[Mapping[str, Dict[str, Any]]], optional
            Per-key metadata overrides applied on top of shared metadata.
        facets_by_key : Optional[Mapping[str, FacetLike]], optional
            Per-key artifact facet payloads.
        facet_schema_versions_by_key : Optional[Mapping[str, Union[str, int]]], optional
            Optional per-key schema versions for artifact facet payloads.
        facet_index : bool, default False
            Whether to index scalar artifact facet values in ``artifact_kv``.
        reuse_if_unchanged : bool, default False
            Deprecated for outputs. Batch output logging still creates a fresh artifact
            row per call; identical bytes are deduplicated via ``artifact.content_id``.
            Setting this on outputs emits a warning and does not reuse prior rows.
            Input-side behavior is unaffected.
        reuse_scope : {"same_uri", "any_uri"}, default "same_uri"
            Deprecated for outputs. ``any_uri`` is ignored for outputs; deduplication
            is governed by ``content_id`` instead. Input-side behavior is unaffected.
        **shared_meta : Any
            Metadata key-value pairs to apply to ALL logged artifacts.
            Useful for tagging a batch of related files.

        Returns
        -------
        Dict[str, Artifact]
            Mapping of key -> logged Artifact.

        Raises
        ------
        RuntimeError
            If called outside an active run context.
        ValueError
            If metadata_by_key contains keys not present in outputs.
        TypeError
            If mapping keys are not strings.

        Example
        -------
        ```python
        # Log explicit outputs
        outputs = tracker.log_artifacts(
            {"persons": "output/persons.parquet", "households": "output/households.parquet"},
            metadata_by_key={"households": {"role": "primary"}},
            year=2030,
        )
        ```
        """
        if not self.current_consist:
            raise RuntimeError("Cannot log artifacts outside of a run context.")

        if not isinstance(outputs, MappingABC):
            raise TypeError("log_artifacts requires a mapping of key -> artifact.")

        if metadata_by_key:
            extra_keys = set(metadata_by_key).difference(outputs)
            if extra_keys:
                extras = ", ".join(sorted(str(key) for key in extra_keys))
                raise ValueError(
                    f"metadata_by_key contains keys not present in outputs: {extras}"
                )
        if facets_by_key:
            extra_keys = set(facets_by_key).difference(outputs)
            if extra_keys:
                extras = ", ".join(sorted(str(key) for key in extra_keys))
                raise ValueError(
                    f"facets_by_key contains keys not present in outputs: {extras}"
                )
        if facet_schema_versions_by_key:
            extra_keys = set(facet_schema_versions_by_key).difference(outputs)
            if extra_keys:
                extras = ", ".join(sorted(str(key) for key in extra_keys))
                raise ValueError(
                    "facet_schema_versions_by_key contains keys not present in "
                    f"outputs: {extras}"
                )

        keys = list(outputs.keys())
        for key in keys:
            if not isinstance(key, str):
                raise TypeError("log_artifacts keys must be strings.")

        base_meta = dict(shared_meta)
        logged: Dict[str, Artifact] = {}
        with self.persistence.batch_artifact_writes():
            for key in sorted(keys):
                value = outputs[key]
                if value is None:
                    raise ValueError(f"log_artifacts received None for key {key!r}.")
                meta = dict(base_meta)
                if metadata_by_key and key in metadata_by_key:
                    meta.update(metadata_by_key[key])
                facet = facets_by_key.get(key) if facets_by_key else None
                facet_schema_version = (
                    facet_schema_versions_by_key.get(key)
                    if facet_schema_versions_by_key
                    else None
                )
                logged[key] = self.log_artifact(
                    value,
                    key=key,
                    direction=direction,
                    driver=driver,
                    facet=facet,
                    facet_schema_version=facet_schema_version,
                    facet_index=facet_index,
                    reuse_if_unchanged=reuse_if_unchanged,
                    reuse_scope=reuse_scope,
                    **meta,
                )
        return logged

    def log_input(
        self,
        path: ArtifactRef,
        key: Optional[str] = None,
        content_hash: Optional[str | Digest] = None,
        force_hash_override: bool = False,
        validate_content_hash: bool = False,
        facet: Optional[FacetLike] = None,
        facet_schema_version: Optional[Union[str, int]] = None,
        facet_index: bool = False,
        **meta: Any,
    ) -> Artifact:
        """
        Log an input artifact. Convenience wrapper for log_artifact(direction='input').

        Parameters
        ----------
        path : ArtifactRef
            A file path (str/Path) or an existing `Artifact` reference to be logged.
        key : Optional[str], optional
            A semantic, human-readable name for the artifact.
        content_hash : Optional[str], optional
            Precomputed artifact fingerprint to use instead of hashing the path
            on disk. When provided, Consist stores it on the canonical public
            fingerprint field, ``artifact.hash``.
        force_hash_override : bool, default False
            If True, overwrite an existing artifact hash when it differs from
            `content_hash`. By default, mismatched overrides are ignored with a warning.
        validate_content_hash : bool, default False
            If True, verify `content_hash` against the on-disk data and raise on mismatch.
        facet : Optional[FacetLike], optional
            Optional artifact-level facet payload for this input artifact.
        facet_schema_version : Optional[Union[str, int]], optional
            Optional facet schema version.
        facet_index : bool, default False
            Whether to index scalar facet fields for querying.
        **meta : Any
            Additional key-value pairs to store in the artifact's `meta` field.

        Returns
        -------
        Artifact
            The created or updated `Artifact` object.
        """
        return self.log_artifact(
            path,
            key=key,
            direction="input",
            content_hash=content_hash,
            force_hash_override=force_hash_override,
            validate_content_hash=validate_content_hash,
            facet=facet,
            facet_schema_version=facet_schema_version,
            facet_index=facet_index,
            **meta,
        )

    def log_output(
        self,
        path: ArtifactRef,
        key: Optional[str] = None,
        content_hash: Optional[str | Digest] = None,
        force_hash_override: bool = False,
        validate_content_hash: bool = False,
        reuse_if_unchanged: bool = False,
        reuse_scope: Literal["same_uri", "any_uri"] = "same_uri",
        facet: Optional[FacetLike] = None,
        facet_schema_version: Optional[Union[str, int]] = None,
        facet_index: bool = False,
        *,
        artifact_kind: Literal["file", "directory"] = "file",
        schema: Optional[Type[BaseModel]] = None,
        driver: Optional[str] = None,
        **meta: Any,
    ) -> Artifact:
        """
        Log an output artifact. Convenience wrapper for log_artifact(direction='output').

        Parameters
        ----------
        path : ArtifactRef
            A file path (str/Path) or an existing `Artifact` reference to be logged.
        key : Optional[str], optional
            A semantic, human-readable name for the artifact.
        artifact_kind : {"file", "directory"}, default "file"
            Declare an immutable logical directory artifact. Directory outputs
            persist a complete member manifest while retaining their content
            driver for archive-safe recovery and format-aware loading.
        schema : Optional[Type[SQLModel]], optional
            Optional schema metadata for the output artifact.
        driver : Optional[str], optional
            Explicit content driver. Zarr directories infer ``"zarr"`` when
            the path ends in ``.zarr``.
        content_hash : Optional[str], optional
            Precomputed artifact fingerprint to use instead of hashing the path
            on disk. When provided, Consist stores it on the canonical public
            fingerprint field, ``artifact.hash``.
        force_hash_override : bool, default False
            If True, overwrite an existing artifact hash when it differs from
            `content_hash`. By default, mismatched overrides are ignored with a warning.
        validate_content_hash : bool, default False
            If True, verify `content_hash` against the on-disk data and raise on mismatch.
        reuse_if_unchanged : bool, default False
            Deprecated for outputs. A fresh output artifact row is always created; identical
            bytes share `content_id`. Setting this emits a warning and does not reuse prior rows.
        reuse_scope : {"same_uri", "any_uri"}, default "same_uri"
            Deprecated for outputs. `any_uri` is ignored; deduplication is by `content_id`.
        facet : Optional[FacetLike], optional
            Optional artifact-level facet payload for this output artifact.
        facet_schema_version : Optional[Union[str, int]], optional
            Optional facet schema version.
        facet_index : bool, default False
            Whether to index scalar facet fields for querying.
        **meta : Any
            Additional key-value pairs to store in the artifact's `meta` field.
            For directory outputs (``artifact_kind="directory"`` or Zarr
            directories), pass ``allow_extra_files=True`` (or
            ``directory_allow_extra_files=True``) to tolerate extra unrecorded
            files during cache validation and historical recovery.

        Returns
        -------
        Artifact
            The created or updated `Artifact` object.
        """
        if artifact_kind not in {"file", "directory"}:
            raise ValueError("artifact_kind must be 'file' or 'directory'.")

        if artifact_kind == "directory":
            if isinstance(path, Artifact) or not isinstance(path, (str, Path)):
                raise TypeError("directory outputs must be logged from a path.")
            if driver == "artifact_directory":
                raise ValueError(
                    "artifact_directory is not a content driver; use a format driver "
                    "such as 'zarr' or let Consist infer one."
                )
            return self.log_artifact(
                path,
                key=key,
                direction="output",
                schema=schema,
                driver=driver,
                content_hash=content_hash,
                force_hash_override=force_hash_override,
                validate_content_hash=validate_content_hash,
                reuse_if_unchanged=reuse_if_unchanged,
                reuse_scope=reuse_scope,
                facet=facet,
                facet_schema_version=facet_schema_version,
                facet_index=facet_index,
                directory_artifact=True,
                **meta,
            )

        return self.log_artifact(
            path,
            key=key,
            direction="output",
            schema=schema,
            driver=driver,
            content_hash=content_hash,
            force_hash_override=force_hash_override,
            validate_content_hash=validate_content_hash,
            reuse_if_unchanged=reuse_if_unchanged,
            reuse_scope=reuse_scope,
            facet=facet,
            facet_schema_version=facet_schema_version,
            facet_index=facet_index,
            **meta,
        )

    def load(
        self,
        artifact: Artifact,
        *,
        columns: Optional[Sequence[str] | Mapping[str, Sequence[str]]] = None,
        **kwargs: Any,
    ) -> Any:
        """
        Load an artifact using the public API while binding this tracker context.

        This is equivalent to ``consist.load(artifact, tracker=self, ...)`` and
        uses the artifact driver to select the appropriate loader.

        Parameters
        ----------
        artifact : Artifact
            The artifact to load.
        columns : Optional[Sequence[str]], optional
            Optional subset of column names to project when loading tabular artifacts.
        **kwargs : Any
            Loader-specific options forwarded to ``consist.load``.

        Returns
        -------
        Any
            The loaded data object (e.g., DuckDB Relation, xarray.Dataset, etc.).
        """
        from consist.api import load as api_load

        return api_load(artifact, tracker=self, columns=columns, **kwargs)

    def log_h5_container(
        self,
        path: Union[str, Path],
        key: Optional[str] = None,
        direction: str = "output",
        discover_tables: bool = True,
        table_filter: Optional[Union[Callable[[str], bool], List[str]]] = None,
        hash_tables: Literal["always", "if_unchanged", "never"] = "if_unchanged",
        table_hash_chunk_rows: Optional[int] = None,
        child_specs: Optional[Mapping[str, H5ChildSpec]] = None,
        child_selection: H5ChildSelectionMode = "all",
        container_recovery_unit: ContainerRecoveryUnit | None = None,
        child_recovery_policy: ChildRecoveryPolicy | None = None,
        representation_policy: Optional[Mapping[str, Any]] = None,
        **meta: Any,
    ) -> Tuple[Artifact, List[Artifact]]:
        """
        Log an HDF5 file and optionally discover its internal tables.

        This method provides first-class HDF5 container support, automatically
        discovering and logging internal tables as child artifacts. This is
        particularly useful for model pipelines that use HDF5 files containing
        multiple datasets or tables.

        Parameters
        ----------
        path : Union[str, Path]
            Path to the HDF5 file.
        key : Optional[str], optional
            Semantic name for the container. If not provided, uses the file stem.
        direction : str, default "output"
            Whether this is an "input" or "output" artifact.
        discover_tables : bool, default True
            If True, scan the file and create child artifacts for each table/dataset.
        table_filter : Optional[Union[Callable[[str], bool], List[str]]], optional
            Filter which tables to log. Can be:
            - A callable that takes a table name and returns True to include
            - A list of table names to include (exact match)
            If None, all tables are included.
        hash_tables : Literal["always", "if_unchanged", "never"], default "if_unchanged"
            Whether to compute content hashes for discovered tables. "if_unchanged"
            skips hashing when a table appears unchanged based on lightweight checks.
        table_hash_chunk_rows : Optional[int], optional
            Row chunk size to use when hashing large tables.
        child_specs : Optional[Mapping[str, H5ChildSpec]], optional
            Optional per-dataset semantic customization keyed by HDF5 dataset path.
            Keys may be written with or without a leading ``/``.
        child_selection : {"all", "include_only"}, default "all"
            Whether all discovered datasets are eligible for logging or only the
            dataset paths named in ``child_specs``.
        container_recovery_unit : {"parent_file", "derived_children"}, optional
            Recovery authority for the HDF5 container. Use ``"parent_file"`` when
            verified recovery roots apply to the whole H5 file.
        child_recovery_policy : {"descriptive_only", "independent"}, optional
            Recovery policy for child ``h5_table`` artifacts. Use
            ``"descriptive_only"`` when children are lineage/schema records and
            not independently recoverable.
        representation_policy : Optional[Mapping[str, Any]], optional
            Optional policy metadata for derived physical representations such
            as future parquet inspection caches.
        **meta : Any
            Additional metadata for the container artifact.

        Returns
        -------
        Tuple[Artifact, List[Artifact]]
            A tuple of (container_artifact, list_of_table_artifacts).

        Raises
        ------
        RuntimeError
            If called outside an active run context.
        ImportError
            If h5py is not installed and discover_tables is True.

        Example
        -------
        ```python
        # Log HDF5 file with auto-discovery of all tables
        container, tables = tracker.log_h5_container("data.h5", key="urbansim_data")
        print(f"Logged {len(tables)} tables from container")

        # Filter tables by callable
        container, tables = tracker.log_h5_container(
            "data.h5",
            key="urbansim_data",
            table_filter=lambda name: name.startswith("/2025/")
        )

        # Filter tables by list of names
        container, tables = tracker.log_h5_container(
            "data.h5",
            key="urbansim_data",
            table_filter=["households", "persons", "buildings"]
        )
        ```
        """
        return self.artifacts.log_h5_container(
            path,
            key=key,
            direction=direction,
            discover_tables=discover_tables,
            table_filter=table_filter,
            hash_tables=hash_tables,
            table_hash_chunk_rows=table_hash_chunk_rows,
            child_specs=child_specs,
            child_selection=child_selection,
            container_recovery_unit=container_recovery_unit,
            child_recovery_policy=child_recovery_policy,
            representation_policy=representation_policy,
            **meta,
        )

    def log_h5_table(
        self,
        path: Union[str, Path],
        *,
        table_path: str,
        key: Optional[str] = None,
        direction: str = "output",
        parent: Optional[Artifact] = None,
        hash_table: bool = True,
        table_hash_chunk_rows: Optional[int] = None,
        profile_file_schema: bool | Literal["if_changed"] = False,
        file_schema_sample_rows: Optional[int] = None,
        description: Optional[str] = None,
        facet: Optional[FacetLike] = None,
        facet_schema_version: Optional[Union[str, int]] = None,
        facet_index: bool = False,
        **meta: Any,
    ) -> Artifact:
        """
        Log a single HDF5 table as an artifact without scanning the container.

        Parameters
        ----------
        path : Union[str, Path]
            Path to the HDF5 file on disk.
        table_path : str
            Internal table/dataset path inside the HDF5 container.
        key : Optional[str], optional
            Semantic key for the table artifact. Defaults to the dataset name.
        direction : str, default "output"
            Whether the table is an "input" or "output".
        parent : Optional[Artifact], optional
            Optional parent container artifact to link this table to.
        hash_table : bool, default True
            Whether to compute a content hash for the table.
        table_hash_chunk_rows : Optional[int], optional
            Chunk size for hashing large tables.
        profile_file_schema : bool | Literal["if_changed"], default False
            Whether to profile table schema and store it as metadata. Use
            ``"if_changed"`` to skip profiling when matching content identity
            already has a schema (prefers ``content_id`` and falls back to hash
            for legacy rows).
        file_schema_sample_rows : Optional[int], optional
            Number of rows to sample when profiling schema.
        description : Optional[str], optional
            Optional description stored in the child artifact metadata.
        facet : Optional[FacetLike], optional
            Optional artifact-level facet payload for this child artifact.
        facet_schema_version : Optional[Union[str, int]], optional
            Optional facet schema version.
        facet_index : bool, default False
            Whether to index scalar facet fields for querying.
        **meta : Any
            Additional metadata to store on the artifact.

        Returns
        -------
        Artifact
            The created table artifact.
        """
        return self.artifacts.log_h5_table(
            path,
            table_path=table_path,
            key=key,
            direction=direction,
            parent=parent,
            hash_table=hash_table,
            table_hash_chunk_rows=table_hash_chunk_rows,
            profile_file_schema=profile_file_schema,
            file_schema_sample_rows=file_schema_sample_rows,
            description=description,
            facet=facet,
            facet_schema_version=facet_schema_version,
            facet_index=facet_index,
            **meta,
        )

    def log_netcdf_file(
        self,
        path: Union[str, Path],
        key: Optional[str] = None,
        direction: str = "output",
        **meta: Any,
    ) -> Artifact:
        """
        Log a NetCDF file as an artifact with metadata extraction.

        This method provides convenient logging for NetCDF files, automatically
        detecting the driver and storing structural metadata about variables,
        dimensions, and coordinates.

        Parameters
        ----------
        path : Union[str, Path]
            Path to the NetCDF file.
        key : Optional[str], optional
            Semantic name for the artifact. If not provided, uses the file stem.
        direction : str, default "output"
            Whether this is an "input" or "output" artifact.
        **meta : Any
            Additional metadata for the artifact.

        Returns
        -------
        Artifact
            The logged artifact with metadata extracted from the NetCDF structure.

        Raises
        ------
        RuntimeError
            If called outside an active run context.
        ImportError
            If xarray is not installed.

        Example
        -------
        ```python
        # Log NetCDF file
        art = tracker.log_netcdf_file("climate_data.nc", key="temperature")
        # Optionally ingest metadata
        tracker.ingest(art)
        ```
        """
        if not self.current_consist:
            raise RuntimeError("Cannot log artifact outside of a run context.")

        path_obj = Path(path)
        if key is None:
            key = path_obj.stem

        artifact = self.log_artifact(
            str(path_obj),
            key=key,
            direction=direction,
            driver="netcdf",
            **meta,
        )
        return artifact

    def log_openmatrix_file(
        self,
        path: Union[str, Path],
        key: Optional[str] = None,
        direction: str = "output",
        **meta: Any,
    ) -> Artifact:
        """
        Log an OpenMatrix (OMX) file as an artifact with metadata extraction.

        This method provides convenient logging for OpenMatrix files, automatically
        detecting the driver and storing structural metadata about matrices,
        dimensions, and attributes.

        Parameters
        ----------
        path : Union[str, Path]
            Path to the OpenMatrix file.
        key : Optional[str], optional
            Semantic name for the artifact. If not provided, uses the file stem.
        direction : str, default "output"
            Whether this is an "input" or "output" artifact.
        **meta : Any
            Additional metadata for the artifact.

        Returns
        -------
        Artifact
            The logged artifact with metadata extracted from the OpenMatrix structure.

        Raises
        ------
        RuntimeError
            If called outside an active run context.
        ImportError
            If neither h5py nor openmatrix is installed.

        Example
        -------
        ```python
        # Log OpenMatrix file (e.g., ActivitySim travel demand)
        art = tracker.log_openmatrix_file("demand.omx", key="travel_demand")
        # Optionally ingest metadata
        tracker.ingest(art)
        ```
        """
        if not self.current_consist:
            raise RuntimeError("Cannot log artifact outside of a run context.")

        path_obj = Path(path)
        if key is None:
            key = path_obj.stem

        artifact = self.log_artifact(
            str(path_obj),
            key=key,
            direction=direction,
            driver="openmatrix",
            **meta,
        )
        return artifact

    def ingest(
        self,
        artifact: Artifact,
        data: Optional[Union[Iterable[Dict[str, Any]], Any]] = None,
        schema: Optional[Type[BaseModel]] = None,
        run: Optional[Run] = None,
        profile_schema: bool = True,
    ) -> Any:
        """
        Ingests data associated with an ``Artifact`` into the Consist DuckDB database.
        """
        self._ensure_write_data()

        resolved_schema = schema
        if resolved_schema is None:
            schema_name = (
                artifact.meta.get("schema_name")
                if isinstance(artifact.meta, Mapping)
                else None
            )
            if isinstance(schema_name, str):
                normalized_schema_name = schema_name.strip()
                if normalized_schema_name:
                    resolved_schema = self.get_registered_schema(normalized_schema_name)
            if resolved_schema is not None:
                logging.debug(
                    "[Consist] Resolved schema '%s' for artifact=%s from registered schemas",
                    schema_name,
                    artifact.key,
                )

        return ingest_artifact(
            tracker=self,
            artifact=artifact,
            data=data,
            schema=resolved_schema,
            run=run,
            profile_schema=profile_schema,
        )

    def _adapter_accepts_options(
        self, adapter: ConfigAdapter, method_name: str
    ) -> bool:
        return self._config_plan_service._adapter_accepts_options(adapter, method_name)

    def _discover_config(
        self,
        adapter: ConfigAdapter,
        config_dir_paths: list[Path],
        strict: bool,
        options: Optional[ConfigAdapterOptions],
    ) -> CanonicalConfig:
        return self._config_plan_service._discover_config(
            adapter,
            config_dir_paths,
            strict,
            options,
        )

    def _canonicalize_config(
        self,
        adapter: ConfigAdapter,
        canonical: CanonicalConfig,
        *,
        run: Optional[Run],
        tracker: Optional["Tracker"],
        strict: bool,
        plan_only: bool,
        options: Optional[ConfigAdapterOptions],
    ) -> CanonicalizationResult:
        return self._config_plan_service._canonicalize_config(
            adapter,
            canonical,
            run=run,
            tracker=tracker,
            strict=strict,
            plan_only=plan_only,
            options=options,
        )

    def canonicalize_config(
        self,
        adapter: ConfigAdapter,
        config_dirs: Iterable[Union[str, Path]],
        *,
        run: Optional[Run] = None,
        run_id: Optional[str] = None,
        strict: bool = False,
        ingest: bool = True,
        profile_schema: bool = False,
        options: Optional[ConfigAdapterOptions] = None,
    ) -> ConfigContribution:
        """
        Canonicalize a model-specific config directory and ingest queryable slices.

        Parameters
        ----------
        adapter : ConfigAdapter
            Adapter implementation for the model (e.g., ActivitySim).
        config_dirs : Iterable[Union[str, Path]]
            Ordered config directories to canonicalize.
        run : Optional[Run], optional
            Run context to attach to; defaults to the active run.
        run_id : Optional[str], optional
            Run identifier; must match the active run when provided.
        strict : bool, default False
            If True, adapter should error on missing references.
        ingest : bool, default True
            Whether to ingest any queryable tables produced by the adapter.
        profile_schema : bool, default False
            Whether to profile ingested schemas.
        options : Optional[ConfigAdapterOptions], optional
            Shared adapter options that override strict/ingest defaults.

        Returns
        -------
        ConfigContribution
            Structured summary of logged artifacts and ingestables.
        """
        return self._config_plan_service.canonicalize_config(
            adapter,
            config_dirs,
            run=run,
            run_id=run_id,
            strict=strict,
            ingest=ingest,
            profile_schema=profile_schema,
            options=options,
        )

    def canonicalize_gtfs(
        self,
        feed_paths: Sequence[Union[str, Path]],
        *,
        service_date: Optional[Union[date, datetime, str]] = None,
        feed_keys: Optional[Sequence[str]] = None,
        run: Optional[Run] = None,
        run_id: Optional[str] = None,
        key: str = GTFS_BUNDLE_SOURCE_KEY,
        ingest: bool = True,
        profile_schema: bool = False,
        log_sources: bool = True,
    ) -> GtfsCanonicalizationResult:
        """
        Canonicalize GTFS feeds for standalone selected-service workflows.

        This wraps :func:`canonicalize_gtfs_bundle` with tracker-managed
        provenance: source feeds are logged as inputs, the selected-service
        slice is logged as a logical parent artifact, the selected-service
        manifest is logged as a JSON artifact, GTFS identity metadata is
        recorded on the run, selected tables are logged as child artifacts for
        downstream runs, and selected tables can be ingested for querying. Raw
        GTFS loads remain source-faithful; ``feed_key`` is attached by the
        canonicalizer on selected-service tables.
        """
        if run is not None and run_id is not None:
            raise ValueError("Provide either run= or run_id=, not both.")
        if self.current_consist is None:
            raise RuntimeError("canonicalize_gtfs requires an active run.")

        target_run = self.current_consist.run
        if run is not None and run.id != target_run.id:
            raise RuntimeError("canonicalize_gtfs run= must match the active run.")
        if run_id is not None and run_id != target_run.id:
            raise RuntimeError("canonicalize_gtfs run_id= must match the active run.")

        resolved_feed_paths = [Path(path).resolve() for path in feed_paths]
        result = canonicalize_gtfs_bundle(
            resolved_feed_paths,
            service_date=service_date,
            feed_keys=feed_keys,
            source_key=key,
        )

        source_artifacts: list[Artifact] = []
        if log_sources:
            for snapshot in result.snapshots:
                source_key = f"{key}_{snapshot.feed_key}_source"
                source_artifacts.append(
                    self.log_artifact(
                        snapshot.source_path,
                        key=source_key,
                        direction="input",
                        driver="gtfs",
                        content_hash=snapshot.source_feed_hash,
                        force_hash_override=True,
                        gtfs_feed=True,
                        feed_key=snapshot.feed_key,
                        source_feed_hash=snapshot.source_feed_hash,
                        source_bundle_hash=result.source_bundle_hash,
                    )
                )

        manifest_dir = self.run_artifact_dir(target_run) / "gtfs"
        manifest_dir.mkdir(parents=True, exist_ok=True)
        safe_key = self._safe_run_id(key)
        manifest_path = manifest_dir / f"{safe_key}_manifest.json"
        manifest_payload = normalize_json(result.manifest)
        manifest_path.write_text(
            json.dumps(manifest_payload, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )

        manifest_hash = result.service_slice_hash or result.source_bundle_hash
        manifest_artifact = self.log_artifact(
            manifest_path,
            key=f"{key}_manifest",
            direction="output",
            driver="json",
            content_hash=manifest_hash,
            force_hash_override=True,
            gtfs_manifest=True,
            source_bundle_hash=result.source_bundle_hash,
            service_slice_hash=result.service_slice_hash,
            service_date=result.manifest.get("service_date"),
        )
        selected_service_artifact = self.log_artifact(
            manifest_path,
            key=key,
            direction="output",
            driver="gtfs_selected_service",
            content_hash=manifest_hash,
            force_hash_override=True,
            gtfs_selected_service=True,
            gtfs_manifest_artifact_id=str(manifest_artifact.id),
            kind="selected-service-slice",
            source_bundle_hash=result.source_bundle_hash,
            service_slice_hash=result.service_slice_hash,
            service_date=result.manifest.get("service_date"),
            table_count=len(result.selected_tables),
            source_feed_count=len(result.snapshots),
        )
        table_artifacts: dict[str, Artifact] = {}
        for table_name, frame in sorted(result.selected_tables.items()):
            table_key = f"{key}_{table_name}"
            table_artifacts[table_name] = self.log_dataframe(
                frame,
                key=table_key,
                direction="output",
                parent_artifact_id=selected_service_artifact.id,
                meta={
                    "gtfs_selected_table": True,
                    "gtfs_table_name": table_name,
                    "source_bundle_hash": result.source_bundle_hash,
                    "service_slice_hash": result.service_slice_hash,
                    "service_date": result.manifest.get("service_date"),
                },
            )

        if ingest:
            dlt_logger = logging.getLogger("dlt")
            previous_dlt_level = dlt_logger.level
            dlt_logger.setLevel(logging.ERROR)
            try:
                for spec in result.ingestables:
                    if spec.dedupe_on_hash and spec.content_hash:
                        if self._ingest_cache_hit(spec.table_name, spec.content_hash):
                            logging.info(
                                "[Consist] Skipping ingest for %s; cache hit for %s.",
                                spec.table_name,
                                spec.content_hash,
                            )
                            continue
                    rows = list(spec.materialize_rows(target_run.id))
                    self.ingest(
                        selected_service_artifact,
                        data=rows,
                        schema=spec.schema,
                        run=target_run,
                        profile_schema=profile_schema,
                    )
            finally:
                dlt_logger.setLevel(previous_dlt_level)

        self.log_meta(
            gtfs_source_bundle_hash=result.source_bundle_hash,
            gtfs_service_slice_hash=result.service_slice_hash,
            gtfs_selected_service_artifact_id=str(selected_service_artifact.id),
            gtfs_identity_manifest=result.identity_payload,
        )

        return replace(
            result,
            selected_service_artifact=selected_service_artifact,
            manifest_artifact=manifest_artifact,
            source_artifacts=tuple(source_artifacts),
            table_artifacts=table_artifacts,
        )

    def prepare_config(
        self,
        adapter: ConfigAdapter,
        config_dirs: Iterable[Union[str, Path]],
        *,
        strict: bool = False,
        options: Optional[ConfigAdapterOptions] = None,
        validate_only: bool = False,
        facet_spec: Optional[Dict[str, Any]] = None,
        facet_schema_name: Optional[str] = None,
        facet_schema_version: Optional[Union[str, int]] = None,
        facet_index: Optional[bool] = None,
    ) -> ConfigPlan:
        """
        Prepare a config plan without logging artifacts or ingesting data.

        Parameters
        ----------
        adapter : ConfigAdapter
            Adapter implementation for the model (e.g., ActivitySim).
        config_dirs : Iterable[Union[str, Path]]
            Ordered config directories to canonicalize.
        strict : bool, default False
            If True, adapter should error on missing references.
        options : Optional[ConfigAdapterOptions], optional
            Shared adapter options that override strict defaults.
        validate_only : bool, default False
            If True, validate ingestables without logging or ingesting.
        facet_spec : Optional[Dict[str, Any]], optional
            Adapter-specific facet extraction spec.
        facet_schema_name : Optional[str], optional
            Optional facet schema name for persistence.
        facet_schema_version : Optional[Union[str, int]], optional
            Optional facet schema version for persistence.
        facet_index : Optional[bool], optional
            Optional flag controlling KV facet indexing.

        Returns
        -------
        ConfigPlan
            Pre-run config plan containing artifacts and ingestables.
        """
        return self._config_plan_service.prepare_config(
            adapter,
            config_dirs,
            strict=strict,
            options=options,
            validate_only=validate_only,
            facet_spec=facet_spec,
            facet_schema_name=facet_schema_name,
            facet_schema_version=facet_schema_version,
            facet_index=facet_index,
        )

    def prepare_config_resolver(
        self,
        adapter: ConfigAdapter,
        *,
        config_dirs: Optional[Iterable[Union[str, Path]]] = None,
        config_dirs_from: Optional[
            Union[
                str,
                Callable[["StepContext"], Iterable[Union[str, Path]]],
            ]
        ] = None,
        strict: bool = False,
        options: Optional[ConfigAdapterOptions] = None,
        validate_only: bool = False,
        facet_spec: Optional[Dict[str, Any]] = None,
        facet_schema_name: Optional[str] = None,
        facet_schema_version: Optional[Union[str, int]] = None,
        facet_index: Optional[bool] = None,
    ) -> Callable[["StepContext"], ConfigPlan]:
        """
        Build a StepContext resolver for use with `@define_step(adapter=...)`.

        Exactly one config-directory source must be provided:
        - `config_dirs`: static iterable of directories.
        - `config_dirs_from`: runtime source (dot-path string or callable).

        The returned callable is metadata-safe (pre-run) and delegates to
        `prepare_config(...)`.
        """
        return self._config_plan_service.prepare_config_resolver(
            adapter,
            config_dirs=config_dirs,
            config_dirs_from=config_dirs_from,
            strict=strict,
            options=options,
            validate_only=validate_only,
            facet_spec=facet_spec,
            facet_schema_name=facet_schema_name,
            facet_schema_version=facet_schema_version,
            facet_index=facet_index,
        )

    def apply_config_plan(
        self,
        plan: ConfigPlan,
        *,
        run: Optional[Run] = None,
        ingest: bool = True,
        profile_schema: bool = False,
        adapter: Optional[ConfigAdapter] = None,
        options: Optional[ConfigAdapterOptions] = None,
    ) -> ConfigContribution:
        """
        Apply a pre-run config plan to the active run.

        Parameters
        ----------
        plan : ConfigPlan
            Plan produced by `prepare_config`.
        run : Optional[Run], optional
            Run context to attach to; defaults to the active run.
        ingest : bool, default True
            Whether to ingest any queryable tables produced by the adapter.
        profile_schema : bool, default False
            Whether to profile ingested schemas.
        adapter : Optional[ConfigAdapter], optional
            Adapter instance used to create run-scoped artifacts, if needed.
        options : Optional[ConfigAdapterOptions], optional
            Shared adapter options that override ingest defaults.

        Returns
        -------
        ConfigContribution
            Structured summary of logged artifacts and ingestables.
        """
        return self._config_plan_service.apply_config_plan(
            plan,
            run=run,
            ingest=ingest,
            profile_schema=profile_schema,
            adapter=adapter,
            options=options,
        )

    def identity_from_config_plan(self, plan: ConfigPlan) -> str:
        return self._config_plan_service.identity_from_config_plan(plan)

    def _apply_config_contribution(
        self,
        contribution: ConfigContribution,
        *,
        run: Run,
        ingest: bool,
        profile_schema: bool,
    ) -> Dict[str, Artifact]:
        return self._config_plan_service._apply_config_contribution(
            contribution,
            run=run,
            ingest=ingest,
            profile_schema=profile_schema,
        )

    def _ingest_cache_hit(self, table_name: str, content_hash: str) -> bool:
        config_plan_service = self._compat_attr("_config_plan_service")
        if config_plan_service is None:
            # Compatibility fallback for legacy/partial Tracker stubs that are
            # constructed via ``Tracker.__new__`` in focused unit tests.
            config_plan_service = TrackerConfigPlanService(self)
            self._config_plan_service = config_plan_service
        return config_plan_service._ingest_cache_hit(table_name, content_hash)

    # --- View Factory ---

    def view(self, model: Type[Any], key: Optional[str] = None) -> Type[Any]:
        """Deprecated stub for removed SQLModel ORM view registration."""
        _ = (model, key)
        msg = (
            "Tracker.view(...) and SQLModel ORM hybrid views were removed in Consist v0.5.0. "
            "Use tracker.create_view(view_name, concept_key) with tracker.query_df(...) / "
            "tracker.query_rows(..., model=...), or consist.ibis_view(tracker, model) instead."
        )
        warnings.warn(msg, DeprecationWarning, stacklevel=2)
        raise DeprecatedViewsError(msg)

    def register_views(self, *models: Type[Any]) -> None:
        """Deprecated stub for removed bulk SQLModel ORM view registration."""
        _ = models
        msg = (
            "Tracker.register_views(...) was removed in Consist v0.5.0. "
            "Use tracker.create_view(view_name, concept_key) with tracker.query_df(...) / "
            "tracker.query_rows(..., model=...), or consist.ibis_view(tracker, model) instead."
        )
        warnings.warn(msg, DeprecationWarning, stacklevel=2)
        raise DeprecatedViewsError(msg)

    @property
    def views(self) -> Any:
        """Deprecated stub for removed SQLModel ORM views namespace."""
        msg = (
            "Tracker.views and SQLModel ORM hybrid views were removed in Consist v0.5.0. "
            "Use tracker.create_view(view_name, concept_key) with tracker.query_df(...) / "
            "tracker.query_rows(..., model=...), or consist.ibis_view(tracker, model) instead."
        )
        warnings.warn(msg, DeprecationWarning, stacklevel=2)
        raise DeprecatedViewsError(msg)

    def db_session(self, *args: Any, **kwargs: Any) -> Any:
        """Removed v0.4 SQLAlchemy session helper."""
        _ = (args, kwargs)
        raise NotImplementedError(
            "Tracker.db_session() was removed in Consist v0.5.0. "
            "Use tracker.query_df(...), tracker.query_rows(...), "
            "tracker.db.connection, tracker.db.transaction(), or consist.ibis_connection(tracker) instead."
        )

    def create_view(self, view_name: str, concept_key: str) -> Any:
        """
        Create a named hybrid view over a registered concept.

        It is useful when you
        want to create multiple named views over the same concept key, or when you
        want explicit control over the view name.

        Parameters
        ----------
        view_name : str
            The SQL view name to create in the database (e.g., `"v_persons"`).
        concept_key : str
            The registered concept key to materialize (typically a table/artifact key).

        Returns
        -------
        Any
            Backend-specific result from `ViewFactory.create_hybrid_view`.
        """
        factory = ViewFactory(self)
        return factory.create_hybrid_view(view_name, concept_key)

    def find_artifact_schema_summaries(
        self,
        *,
        key: Optional[str] = None,
        driver: Optional[str] = None,
        drivers: Optional[Sequence[str]] = None,
        limit: Optional[int] = None,
    ) -> List[Dict[str, Any]]:
        """Return summaries of distinct artifact keys, drivers, schema IDs, and run counts."""
        if not self.db:
            return []
        return self.db.find_artifact_schema_summaries(
            key=key, driver=driver, drivers=drivers, limit=limit
        )

    def create_grouped_view(
        self,
        view_name: str,
        *,
        schema_id: Optional[str] = None,
        schema: Optional[Type[BaseModel]] = None,
        key: Optional[str] = None,
        namespace: Optional[str] = None,
        params: Optional[Iterable[str]] = None,
        drivers: Optional[List[str]] = None,
        attach_facets: Optional[List[str]] = None,
        include_system_columns: bool = True,
        mode: Literal["hybrid", "hot_only", "cold_only"] = "hybrid",
        if_exists: Literal["replace", "error"] = "replace",
        missing_files: Literal["warn", "error", "skip_silent"] = "warn",
        run_id: Optional[str] = None,
        parent_run_id: Optional[str] = None,
        model: Optional[str] = None,
        status: Optional[str] = None,
        year: Optional[int] = None,
        iteration: Optional[int] = None,
        schema_compatible: bool = False,
    ) -> Any:
        """
        Create one analysis view across many artifacts selected by schema/facets.

        Unlike ``create_view(view_name, concept_key)``, which targets one key,
        this method selects artifacts by ``schema_id`` plus optional facet/run
        filters and materializes a single view over hot and/or cold data.

        Parameters
        ----------
        view_name : str
            Name of the SQL view to create.
        schema_id : Optional[str], optional
            Schema identity used as the primary artifact selector.
        schema : Optional[Type[SQLModel]], optional
            SQLModel class selector convenience. When provided, Consist resolves
            matching stored schema ids from this model definition, first by exact
            field names and then by compatible subset/superset field-name matching.
        namespace : Optional[str], optional
            Default ArtifactKV namespace applied to facet predicates that do not
            include an explicit namespace.
        params : Optional[Iterable[str]], optional
            Facet predicate expressions, each in one of:
            ``<key>=<value>``, ``<key>>=<value>``, ``<key><=<value>``.
            A leading namespace is supported, for example
            ``beam.phys_sim_iteration=2``.
        drivers : Optional[List[str]], optional
            Optional artifact-driver filter, e.g. ``["parquet"]``.
        attach_facets : Optional[List[str]], optional
            Facet key paths to project into the view as typed ``facet_<key>``
            columns.
        include_system_columns : bool, default True
            Whether to include Consist system columns in the view.
        mode : {"hybrid", "hot_only", "cold_only"}, default "hybrid"
            Which storage tier(s) to include in the view.
        if_exists : {"replace", "error"}, default "replace"
            Behavior when ``view_name`` already exists.
        missing_files : {"warn", "error", "skip_silent"}, default "warn"
            Behavior when a selected cold file is missing.
        run_id : Optional[str], optional
            Optional exact run-id filter.
        parent_run_id : Optional[str], optional
            Optional parent/scenario run-id filter.
        model : Optional[str], optional
            Optional run model-name filter.
        status : Optional[str], optional
            Optional run status filter.
        year : Optional[int], optional
            Optional run year filter.
        iteration : Optional[int], optional
            Optional run iteration filter.
        schema_compatible : bool, default False
            If True, allow schema-compatible subset/superset variants by field
            names in addition to exact ``schema_id`` matches.

        Returns
        -------
        Any
            Backend-specific result from ``ViewFactory.create_grouped_hybrid_view``.

        Raises
        ------
        RuntimeError
            If no database is configured.
        ValueError
            If selector or facet predicates are invalid, or view policies are invalid.

        Examples
        --------
        ```python
        tracker.create_grouped_view(
            "v_linkstats_all",
            schema_id="abc123...",
            namespace="beam",
            params=["artifact_family=linkstats", "year=2018"],
            attach_facets=["artifact_family", "phys_sim_iteration"],
            drivers=["parquet"],
            mode="hybrid",
        )
        ```
        """
        if not self.db:
            raise RuntimeError("Database required to create grouped views.")
        provided_selectors = sum(x is not None for x in (schema_id, schema, key))
        if provided_selectors != 1:
            raise ValueError("Provide exactly one of schema_id or schema (or key).")

        if key is not None:
            summaries = self.find_artifact_schema_summaries(key=key, drivers=drivers)
            distinct_sids = list(
                dict.fromkeys(s["schema_id"] for s in summaries if s.get("schema_id"))
            )
            if not distinct_sids:
                raise ValueError(
                    f"No schemas found for artifact key '{key}'. "
                    "Inspect available schemas with 'consist schemas'."
                )
            if len(distinct_sids) > 1:
                sids_str = ", ".join(distinct_sids)
                raise ValueError(
                    f"Multiple schema IDs found for artifact key '{key}': {sids_str}. "
                    "Specify schema_id to disambiguate (or inspect with 'consist schemas')."
                )
            schema_id = distinct_sids[0]

        resolved_schema_ids: Optional[List[str]] = None
        if schema is not None:
            if not isinstance(schema, type) or not issubclass(schema, BaseModel):
                raise ValueError(
                    "schema must be a Pydantic BaseModel or SQLModel class."
                )
            resolved_schema_ids = self.db.find_schema_ids_for_model(
                schema_model=schema, compatible=False
            )
            if not resolved_schema_ids:
                resolved_schema_ids = self.db.find_schema_ids_for_model(
                    schema_model=schema, compatible=True
                )
            if not resolved_schema_ids:
                raise ValueError(
                    "No stored schema ids matched the provided schema model class."
                )

        predicates = (
            [self._parse_artifact_param_expression(param) for param in params]
            if params
            else []
        )

        factory = ViewFactory(self)
        return factory.create_grouped_hybrid_view(
            view_name=view_name,
            schema_id=schema_id,
            schema_ids=resolved_schema_ids,
            schema_compatible=schema_compatible,
            predicates=predicates,
            namespace=namespace,
            drivers=drivers,
            attach_facets=attach_facets,
            include_system_columns=include_system_columns,
            mode=mode,
            if_exists=if_exists,
            missing_files=missing_files,
            key=key,
            run_id=run_id,
            parent_run_id=parent_run_id,
            model=model,
            status=status,
            year=year,
            iteration=iteration,
        )

    def ibis_connection(self) -> "IbisDuckDBBackend":
        """
        Return an Ibis DuckDB backend bound to this tracker's database.
        """
        from consist.integrations.ibis import ibis_connection

        return ibis_connection(self)

    def ibis_view(
        self,
        model: Type[BaseModel],
        key: Optional[str] = None,
    ) -> "IbisTable":
        """
        Create or refresh a Consist view and return it as an Ibis table.
        """
        from consist.integrations.ibis import ibis_view

        return ibis_view(self, model=model, key=key)

    def ibis_grouped_view(
        self,
        *,
        view_name: str,
        artifact_id: uuid.UUID,
        namespace: Optional[str] = None,
        params: Optional[Iterable[str]] = None,
        drivers: Optional[List[str]] = None,
        attach_facets: Optional[List[str]] = None,
        include_system_columns: bool = True,
        mode: Literal["hybrid", "hot_only", "cold_only"] = "hybrid",
        if_exists: Literal["replace", "error"] = "replace",
        missing_files: Literal["warn", "error", "skip_silent"] = "warn",
        run_id: Optional[str] = None,
        parent_run_id: Optional[str] = None,
        model: Optional[str] = None,
        status: Optional[str] = None,
        year: Optional[int] = None,
        iteration: Optional[int] = None,
        schema_compatible: bool = False,
    ) -> ContextManager["IbisTable"]:
        """
        Create a grouped Consist view and expose it as a native Ibis table.
        """
        from consist.integrations.ibis import ibis_grouped_view

        return ibis_grouped_view(
            self,
            view_name=view_name,
            artifact_id=artifact_id,
            namespace=namespace,
            params=params,
            drivers=drivers,
            attach_facets=attach_facets,
            include_system_columns=include_system_columns,
            mode=mode,
            if_exists=if_exists,
            missing_files=missing_files,
            run_id=run_id,
            parent_run_id=parent_run_id,
            model=model,
            status=status,
            year=year,
            iteration=iteration,
            schema_compatible=schema_compatible,
        )

    def load_matrix(
        self,
        concept_key: str,
        variables: Optional[List[str]] = None,
        *,
        run_ids: Optional[List[str]] = None,
        parent_id: Optional[str] = None,
        model: Optional[str] = None,
        status: Optional[str] = None,
    ) -> Any:
        """
        Convenience wrapper for loading a matrix view from tracked artifacts.

        Parameters
        ----------
        concept_key : str
            Semantic key for the matrix artifacts.
        variables : Optional[List[str]], optional
            Variables to load from each Zarr store; defaults to all variables.
        run_ids : Optional[List[str]], optional
            Restrict to specific run IDs.
        parent_id : Optional[str], optional
            Filter by scenario/parent run ID.
        model : Optional[str], optional
            Filter by model name.
        status : Optional[str], optional
            Filter by run status.

        Returns
        -------
        Any
            An ``xarray.Dataset`` containing the combined matrix data.
        """
        factory = MatrixViewFactory(self)
        return factory.load_matrix_view(
            concept_key,
            variables,
            run_ids=run_ids,
            parent_id=parent_id,
            model=model,
            status=status,
        )

    def netcdf_metadata(self, concept_key: str) -> NetCdfMetadataView:
        """
        Access NetCDF metadata views for a given artifact key.

        This provides convenient access to query and explore NetCDF file structures
        stored in Consist's metadata catalog.

        Parameters
        ----------
        concept_key : str
            The semantic key identifying the NetCDF artifact.

        Returns
        -------
        NetCdfMetadataView
            A view object with methods to explore variables, dimensions, and attributes.

        Example
        -------
        ```python
        view = tracker.netcdf_metadata("climate")
        variables = view.get_variables(year=2024)
        print(view.summary("climate"))
        ```
        """
        return NetCdfMetadataView(self)

    def openmatrix_metadata(self, concept_key: str) -> OpenMatrixMetadataView:
        """
        Access OpenMatrix metadata views for a given artifact key.

        This provides convenient access to query and explore OpenMatrix file structures
        stored in Consist's metadata catalog.

        Parameters
        ----------
        concept_key : str
            The semantic key identifying the OpenMatrix artifact.

        Returns
        -------
        OpenMatrixMetadataView
            A view object with methods to explore matrices, zones, and attributes.

        Example
        -------
        ```python
        view = tracker.openmatrix_metadata("demand")
        matrices = view.get_matrices(year=2024)
        zones = view.get_zone_counts()
        print(view.summary("demand"))
        ```
        """
        return OpenMatrixMetadataView(self)

    def spatial_metadata(self, concept_key: str) -> SpatialMetadataView:
        """
        Access spatial metadata views for a given artifact key.

        Parameters
        ----------
        concept_key : str
            The semantic key identifying the spatial artifact.

        Returns
        -------
        SpatialMetadataView
            A view object with methods to explore spatial metadata.

        Example
        -------
        ```python
        view = tracker.spatial_metadata("parcels")
        bounds = view.get_bounds("parcels")
        ```
        """
        return SpatialMetadataView(self)

    def materialize(
        self,
        artifact: Artifact,
        destination_path: Union[str, Path],
        *,
        on_missing: Literal["warn", "raise"] = "warn",
    ) -> Optional[str]:
        """
        Materialize a cached artifact onto the filesystem.

        This copies bytes from the resolved artifact URI to ``destination_path``.
        It does not perform database-backed reconstruction.

        Returns
        -------
        Optional[str]
            The destination path for the materialized artifact, or ``None`` if
            missing and ``on_missing="warn"``.
        """
        return self._recovery_service.materialize(
            artifact,
            destination_path,
            on_missing=on_missing,
        )

    def stage_artifact(
        self,
        artifact: Artifact,
        *,
        destination: str | Path,
        mode: Literal["copy", "hardlink", "symlink"] = "copy",
        overwrite: bool = False,
        validate_content_hash: Literal["never", "if-present", "always"] = "if-present",
        allow_external_paths: Optional[bool] = None,
    ) -> "StagedInput":
        """
        Stage one canonical input artifact to an explicit local destination.

        This is the low-level input-side equivalent of output hydration. It
        does not create a new tracked artifact identity; it returns a detached
        staged artifact view whose runtime path points at the staged location
        when successful.

        Prefer ``execution_options=ExecutionOptions(
        input_materialization="requested", input_paths={...})`` on
        ``Tracker.run(...)`` when you want the staging side effect to happen as
        part of a normal run lifecycle.
        """
        return self._recovery_service.stage_artifact(
            artifact,
            destination=destination,
            mode=mode,
            overwrite=overwrite,
            validate_content_hash=validate_content_hash,
            allow_external_paths=allow_external_paths,
        )

    def materialize_artifact(
        self,
        artifact: Artifact,
        *,
        target_root: str | Path,
        source_root: str | Path | None = None,
        preserve_existing: bool = True,
        on_missing: Literal["warn", "raise"] = "warn",
        validate_content_hash: Literal["never", "if-present", "always"] = "if-present",
        allow_external_paths: Optional[bool] = None,
        scheme_prefixes: Optional[Mapping[str, Union[str, Path]]] = None,
    ) -> "MaterializedArtifact":
        """
        Materialize one tracked artifact under a target root.

        This single-artifact recovery primitive uses the artifact's
        remappable URI layout, owning run metadata, optional ``source_root``,
        and recorded ``recovery_roots`` to make bytes available at
        ``target_root / <artifact-relative-path>``. It returns a structured
        result instead of requiring callers to manually rewrite historical
        workspace paths.
        """
        return self._recovery_service.materialize_artifact(
            artifact,
            target_root=target_root,
            source_root=source_root,
            preserve_existing=preserve_existing,
            on_missing=on_missing,
            validate_content_hash=validate_content_hash,
            allow_external_paths=allow_external_paths,
            scheme_prefixes=scheme_prefixes,
        )

    def stage_inputs(
        self,
        inputs_by_key: Mapping[str, Artifact],
        *,
        destinations_by_key: Mapping[str, str | Path],
        mode: Literal["copy", "hardlink", "symlink"] = "copy",
        overwrite: bool = False,
        validate_content_hash: Literal["never", "if-present", "always"] = "if-present",
        allow_external_paths: Optional[bool] = None,
    ) -> "StagedInputsResult":
        """
        Stage multiple canonical input artifacts to explicit local destinations.

        This low-level helper is most useful for custom orchestration or
        preflight setup. Standard workflow code should usually request the same
        behavior through ``ExecutionOptions`` on ``run(...)`` or
        ``ScenarioContext.run(...)``.
        """
        return self._recovery_service.stage_inputs(
            inputs_by_key,
            destinations_by_key=destinations_by_key,
            mode=mode,
            overwrite=overwrite,
            validate_content_hash=validate_content_hash,
            allow_external_paths=allow_external_paths,
        )

    # --- Retrieval Helpers ---

    def get_artifact(
        self,
        key_or_id: Union[str, uuid.UUID],
        *,
        run_id: Optional[str] = None,
    ) -> Optional[Artifact]:
        return self._artifact_queries.get_artifact(key_or_id, run_id=run_id)

    def find_artifacts_with_same_content(
        self, artifact: Union[Artifact, str, uuid.UUID]
    ) -> List[Artifact]:
        return self._artifact_queries.find_artifacts_with_same_content(artifact)

    def find_runs_producing_same_content(
        self, artifact: Union[Artifact, str, uuid.UUID]
    ) -> List[str]:
        return self._artifact_queries.find_runs_producing_same_content(artifact)

    def get_child_artifacts(
        self, parent: Union[Artifact, str, uuid.UUID]
    ) -> List[Artifact]:
        return self._artifact_queries.get_child_artifacts(parent)

    def get_parent_artifact(
        self, child: Union[Artifact, str, uuid.UUID]
    ) -> Optional[Artifact]:
        return self._artifact_queries.get_parent_artifact(child)

    def select_artifact_schema_for_artifact(
        self,
        *,
        artifact_id: Union[str, uuid.UUID],
        source: Optional[SchemaProfileSource] = None,
        strict_source: bool = False,
    ) -> Optional[ArtifactSchemaSelection]:
        return self._artifact_queries.select_artifact_schema_for_artifact(
            artifact_id=artifact_id,
            source=source,
            strict_source=strict_source,
        )

    def get_artifact_by_uri(
        self,
        uri: str,
        *,
        member: Optional[str] = None,
    ) -> Optional[Artifact]:
        return self._artifact_queries.get_artifact_by_uri(
            uri,
            member=member,
        )

    def find_artifacts(
        self,
        *,
        creator: Optional[Union[str, Run]] = None,
        consumer: Optional[Union[str, Run]] = None,
        key: Optional[str] = None,
        limit: int = 100,
    ) -> List[Artifact]:
        return self._artifact_queries.find_artifacts(
            creator=creator,
            consumer=consumer,
            key=key,
            limit=limit,
        )

    @staticmethod
    def _parse_artifact_param_value(raw: str) -> tuple[str, Any]:
        return TrackerArtifactQueryService._parse_artifact_param_value(raw)

    def _parse_artifact_param_expression(self, expression: str) -> Dict[str, Any]:
        return self._artifact_queries._parse_artifact_param_expression(expression)

    def find_artifacts_by_params(
        self,
        *,
        params: Optional[Iterable[str]] = None,
        namespace: Optional[str] = None,
        key_prefix: Optional[str] = None,
        artifact_family_prefix: Optional[str] = None,
        limit: int = 100,
    ) -> List[Artifact]:
        return self._artifact_queries.find_artifacts_by_params(
            params=params,
            namespace=namespace,
            key_prefix=key_prefix,
            artifact_family_prefix=artifact_family_prefix,
            limit=limit,
        )

    def get_artifact_kv(
        self,
        artifact: Union[Artifact, uuid.UUID],
        *,
        namespace: Optional[str] = None,
        prefix: Optional[str] = None,
        limit: int = 10_000,
    ):
        return self._artifact_queries.get_artifact_kv(
            artifact,
            namespace=namespace,
            prefix=prefix,
            limit=limit,
        )

    # --- Config Facet Query Helpers ---

    def get_config_facet(self, facet_id: str):
        """
        Retrieve a single persisted config facet by ID.

        Parameters
        ----------
        facet_id : str
            The facet identifier.

        Returns
        -------
        Any
            The facet record if present, otherwise `None`.
        """
        return self.queries.get_config_facet(facet_id)

    def get_config_facets(
        self,
        *,
        namespace: Optional[str] = None,
        schema_name: Optional[str] = None,
        limit: int = 100,
    ):
        """
        List persisted config facets, optionally filtered.

        Parameters
        ----------
        namespace : Optional[str], optional
            Filter facets by namespace.
        schema_name : Optional[str], optional
            Filter facets by schema name.
        limit : int, default 100
            Maximum number of facet records to return.

        Returns
        -------
        list
            A list of facet records (empty if DB is not configured).
        """
        return self.queries.get_config_facets(
            namespace=namespace, schema_name=schema_name, limit=limit
        )

    def get_run_config_kv(
        self,
        run_id: str,
        *,
        namespace: Optional[str] = None,
        prefix: Optional[str] = None,
        limit: int = 10_000,
    ):
        """
        Retrieve flattened key/value config entries for a run.

        This is primarily used for querying and debugging indexed config facets.

        Parameters
        ----------
        run_id : str
            Run identifier.
        namespace : Optional[str], optional
            Filter by namespace.
        prefix : Optional[str], optional
            Filter keys by prefix (e.g. `"inputs."`).
        limit : int, default 10_000
            Maximum number of entries to return.

        Returns
        -------
        list
            A list of key/value rows (empty if DB is not configured).
        """
        return self.queries.get_run_config_kv(
            run_id, namespace=namespace, prefix=prefix, limit=limit
        )

    def get_config_values(
        self,
        run_id: str,
        *,
        namespace: Optional[str] = None,
        prefix: Optional[str] = None,
        keys: Optional[Iterable[str]] = None,
        limit: int = 10_000,
        resolve_canonical: bool = True,
    ) -> Dict[str, Any]:
        """
        Return a flattened config facet as a dict of key/value pairs.

        Parameters
        ----------
        run_id : str
            Run identifier.
        namespace : Optional[str], optional
            Namespace for the facet. Defaults to the run's model name when available.
        prefix : Optional[str], optional
            Filter keys by prefix (e.g. ``"inputs."``).
        keys : Optional[Iterable[str]], optional
            Only include specific keys when provided.
        limit : int, default 10_000
            Maximum number of entries to return.
        resolve_canonical : bool, default True
            When True and ``run_id`` has no config KV rows, follow ``cache_source``
            links to query the canonical producer run.

        Returns
        -------
        dict
            Mapping of flattened keys to typed values.

        Notes
        -----
        Keys are stored as flattened dotted paths. If an original key contains a
        literal dot, it is escaped as ``"\\."`` in the stored key.
        """
        return self.queries.get_config_values(
            run_id,
            namespace=namespace,
            prefix=prefix,
            keys=keys,
            limit=limit,
            resolve_canonical=resolve_canonical,
        )

    def diff_runs(
        self,
        run_id_a: str,
        run_id_b: str,
        *,
        namespace: Optional[str] = None,
        prefix: Optional[str] = None,
        keys: Optional[Iterable[str]] = None,
        limit: int = 10_000,
        include_equal: bool = False,
    ) -> Dict[str, Any]:
        """
        Compare flattened config facets between two runs.

        Parameters
        ----------
        run_id_a : str
            Baseline run identifier.
        run_id_b : str
            Comparison run identifier.
        namespace : Optional[str], optional
            Namespace for facets. Defaults to each run's model name.
        prefix : Optional[str], optional
            Filter keys by prefix (e.g. ``"inputs."``).
        keys : Optional[Iterable[str]], optional
            Only include specific keys when provided.
        limit : int, default 10_000
            Maximum number of entries to inspect per run.
        include_equal : bool, default False
            If True, include keys whose values are unchanged.

        Returns
        -------
        dict
            A dict with `namespace` metadata and `changes` mapping keys to values.
        """
        return self.queries.diff_runs(
            run_id_a,
            run_id_b,
            namespace=namespace,
            prefix=prefix,
            keys=keys,
            limit=limit,
            include_equal=include_equal,
        )

    def get_config_value(
        self,
        run_id: str,
        key: str,
        *,
        namespace: Optional[str] = None,
        default: Any = None,
        resolve_canonical: bool = True,
    ) -> Any:
        """
        Retrieve a single config value from a flattened config facet.

        Parameters
        ----------
        run_id : str
            Run identifier.
        key : str
            Flattened key to fetch.
        namespace : Optional[str], optional
            Namespace for the facet. Defaults to the run's model name when available.
        default : Any, optional
            Value to return when the key is missing.
        resolve_canonical : bool, default True
            When True and ``run_id`` has no config KV rows, follow ``cache_source``
            links to query the canonical producer run.

        Returns
        -------
        Any
            The typed value for the key, or ``default`` if missing.
        """
        return self.queries.get_config_value(
            run_id,
            key,
            namespace=namespace,
            default=default,
            resolve_canonical=resolve_canonical,
        )

    def find_runs_by_facet_kv(
        self,
        *,
        namespace: str,
        key: str,
        value_type: Optional[str] = None,
        value_str: Optional[str] = None,
        value_num: Optional[float] = None,
        value_bool: Optional[bool] = None,
        limit: int = 100,
    ):
        """
        Find runs by a flattened config facet key/value.

        Parameters
        ----------
        namespace : str
            Facet namespace.
        key : str
            Flattened facet key.
        value_type : Optional[str], optional
            Optional discriminator for the value column (implementation dependent).
        value_str : Optional[str], optional
            String value to match.
        value_num : Optional[float], optional
            Numeric value to match.
        value_bool : Optional[bool], optional
            Boolean value to match.
        limit : int, default 100
            Maximum number of runs to return.

        Returns
        -------
        list
            Matching run records (empty if DB is not configured).
        """
        return self.queries.find_runs_by_facet_kv(
            namespace=namespace,
            key=key,
            value_type=value_type,
            value_str=value_str,
            value_num=value_num,
            value_bool=value_bool,
            limit=limit,
        )

    def resolve_historical_path(self, artifact: Artifact, run: Run) -> Path:
        return self._history_service.resolve_historical_path(artifact, run)

    def resolve_canonical_run_id(
        self,
        run_or_id: Run | str,
        *,
        max_depth: int = 100,
    ) -> str:
        return self._history_service.resolve_canonical_run_id(
            run_or_id, max_depth=max_depth
        )

    def get_run(self, run_id: str, *, resolve_canonical: bool = False) -> Optional[Run]:
        return self._history_service.get_run(
            run_id, resolve_canonical=resolve_canonical
        )

    def snapshot_db(
        self, dest_path: str | os.PathLike[str], checkpoint: bool = True
    ) -> Path:
        return self._history_service.snapshot_db(dest_path, checkpoint=checkpoint)

    def get_run_record(
        self, run_id: str, *, allow_missing: bool = False
    ) -> Optional[ConsistRecord]:
        return self._history_service.get_run_record(run_id, allow_missing=allow_missing)

    def get_run_config(
        self, run_id: str, *, allow_missing: bool = False
    ) -> Optional[Dict[str, Any]]:
        return self._history_service.get_run_config(run_id, allow_missing=allow_missing)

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
        copy_mode: MaterializeCopyMode = "auto",
        allow_hardlink: bool = False,
        validate: bool = True,
    ) -> "MaterializationResult":
        """
        Restore historical run outputs and return the legacy summary result.

        This method performs the same copy/export work as
        ``hydrate_run_outputs(...)`` but folds the keyed outcomes into the older
        ``MaterializationResult`` buckets. Use it when you only need to know
        which keys were restored, skipped, or failed.

        For new restart or cross-workspace recovery flows, prefer
        ``hydrate_run_outputs(...)`` because it returns detached artifacts and
        directly usable per-key paths.

        Parameters
        ----------
        run_id : str
            Identifier of the historical run whose outputs should be restored.
        target_root : str | Path
            Destination root under which historical relative layout is recreated.
        source_root : str | Path | None, optional
            Optional alternate root to probe before the original historical
            filesystem location. This is useful for archive mirrors.
        keys : Sequence[str] | None, optional
            Optional subset of output keys to restore. ``None`` means all
            outputs linked to the run.
        preserve_existing : bool, default True
            If ``True``, existing destinations are treated as reusable and
            reported in ``skipped_existing``.
        on_missing : {"warn", "raise"}, default "warn"
            Error handling policy for missing source bytes and copy/export
            failures.
        db_fallback : {"never", "if_ingested"}, default "if_ingested"
            Whether ingested CSV/Parquet artifacts may be exported from DuckDB
            when cold filesystem bytes are unavailable.

        Returns
        -------
        MaterializationResult
            Aggregate summary of the selected outputs.
        """
        return self._recovery_service.materialize_run_outputs(
            run_id,
            target_root=target_root,
            source_root=source_root,
            keys=keys,
            preserve_existing=preserve_existing,
            on_missing=on_missing,
            db_fallback=db_fallback,
            copy_mode=copy_mode,
            allow_hardlink=allow_hardlink,
            validate=validate,
        )

    def hydrate_run_outputs(
        self,
        run_id: str,
        *,
        target_root: str | Path,
        source_root: str | Path | None = None,
        keys: Sequence[str] | None = None,
        preserve_existing: bool = True,
        on_missing: Literal["warn", "raise"] = "warn",
        db_fallback: Literal["never", "if_ingested"] = "if_ingested",
        copy_mode: MaterializeCopyMode = "auto",
        allow_hardlink: bool = False,
        validate: bool = True,
    ) -> "HydratedRunOutputsResult":
        """
        Hydrate the output artifacts linked to a historical run.

        This is the first-class historical recovery API. It rematerializes
        selected run outputs into ``target_root`` and returns one keyed result
        per output, including:

        - a detached artifact view for that key
        - the resolved destination path under the new workspace root
        - a status describing how recovery happened
        - whether the detached artifact is immediately resolvable

        Compared with ``materialize_run_outputs(...)``, this method removes the
        need for separate output lookup and post-hoc "is this usable now?"
        checks. The returned detached artifacts preserve provenance metadata but
        are no longer attached to the original tracker state.

        Parameters
        ----------
        run_id : str
            Identifier of the run whose linked outputs should be restored.
        target_root : str | Path
            Destination root under which historical relative layout is recreated.
        source_root : str | Path | None, optional
            Optional alternate root to probe before the original historical
            filesystem location. This is useful for archive mirrors or copied
            cold-storage trees.
        keys : Sequence[str] | None, optional
            Optional subset of output keys to restore. ``None`` means all
            outputs linked to the run. Unknown keys raise ``KeyError`` before
            any copy/export work starts.
        preserve_existing : bool, default True
            If ``True``, existing destinations are treated as reusable and
            returned with ``status="preserved_existing"``.
        on_missing : {"warn", "raise"}, default "warn"
            Error handling policy for missing filesystem bytes or copy/export
            failures. ``"warn"`` returns per-key ``missing_source`` / ``failed``
            statuses. ``"raise"`` aborts on execution-time failures.
        db_fallback : {"never", "if_ingested"}, default "if_ingested"
            Whether ingested csv/parquet artifacts may be exported from DuckDB
            when cold filesystem bytes are unavailable.

        Returns
        -------
        HydratedRunOutputsResult
            Keyed hydration outcomes for the selected historical outputs.

        Notes
        -----
        Status values have the following meanings:

        - ``materialized_from_filesystem``: copied from historical cold bytes
        - ``materialized_from_db``: exported from DuckDB for an ingested output
        - ``preserved_existing``: destination already existed and was reused
        - ``skipped_unmapped``: no safe historical relative-path mapping exists
        - ``missing_source``: historical bytes were unavailable and not
          recoverable
        - ``failed``: recovery was attempted but failed

        Examples
        --------
        Restore two outputs into a new workspace root and inspect statuses:

        >>> hydrated = tracker.hydrate_run_outputs(
        ...     "prior_run_id",
        ...     keys=["persons", "households"],
        ...     target_root="restored",
        ... )
        >>> hydrated["persons"].status
        'materialized_from_filesystem'
        >>> hydrated.paths["persons"]
        PosixPath('.../restored/.../persons.parquet')

        Use the detached hydrated artifact directly:

        >>> persons = hydrated["persons"]
        >>> persons.resolvable
        True
        >>> persons.artifact.as_path()
        PosixPath('.../restored/.../persons.parquet')
        """
        return self._recovery_service.hydrate_run_outputs(
            run_id,
            target_root=target_root,
            source_root=source_root,
            keys=keys,
            preserve_existing=preserve_existing,
            on_missing=on_missing,
            db_fallback=db_fallback,
            copy_mode=copy_mode,
            allow_hardlink=allow_hardlink,
            validate=validate,
        )

    def hydrate_run_outputs_to_destinations(
        self,
        run_id: str,
        *,
        destinations_by_key: Mapping[str, str | Path],
        source_root: str | Path | None = None,
        preserve_existing: bool = True,
        on_missing: Literal["warn", "raise"] = "warn",
        db_fallback: Literal["never", "if_ingested"] = "if_ingested",
    ) -> "HydratedRunOutputsResult":
        """Hydrate selected historical outputs to exact destinations by key.

        ``destinations_by_key`` is both the requested-output selection and the
        exact destination mapping. Every destination must be inside the
        tracker's configured run or mount roots unless external paths are
        explicitly enabled.
        """
        return self._recovery_service.hydrate_run_outputs_to_destinations(
            run_id,
            destinations_by_key=destinations_by_key,
            source_root=source_root,
            preserve_existing=preserve_existing,
            on_missing=on_missing,
            db_fallback=db_fallback,
        )

    def get_config_bundle(
        self,
        run_id: str,
        *,
        adapter: str | None = None,
        role: str = "bundle",
        allow_missing: bool = False,
        resolve_canonical: bool = True,
    ) -> Path | None:
        return self._history_service.get_config_bundle(
            run_id,
            adapter=adapter,
            role=role,
            allow_missing=allow_missing,
            resolve_canonical=resolve_canonical,
        )

    def get_artifacts_for_run(self, run_id: str) -> RunArtifacts:
        return self._history_service.get_artifacts_for_run(run_id)

    def get_run_outputs(self, run_id: str) -> Dict[str, Artifact]:
        return self._history_service.get_run_outputs(run_id)

    def get_run_result(
        self,
        run_id: str,
        *,
        keys: Optional[Iterable[str]] = None,
        validate: Literal["lazy", "strict", "none"] = "lazy",
        resolve_canonical: bool = False,
    ) -> RunResult:
        return self._history_service.get_run_result(
            run_id,
            keys=keys,
            validate=validate,
            resolve_canonical=resolve_canonical,
        )

    def resolve_run_output_paths(
        self,
        run_ids: Sequence[str],
        *,
        keys: Optional[Sequence[str]] = None,
        existing_only: bool = False,
    ) -> dict[str, dict[str, Path]]:
        return self._history_service.resolve_run_output_paths(
            run_ids,
            keys=keys,
            existing_only=existing_only,
        )

    def get_run_inputs(self, run_id: str) -> Dict[str, Artifact]:
        return self._history_service.get_run_inputs(run_id)

    def get_run_artifact(
        self,
        run_id: str,
        key: Optional[str] = None,
        key_contains: Optional[str] = None,
        direction: str = "output",
    ) -> Optional[Artifact]:
        return self._history_service.get_run_artifact(
            run_id,
            key=key,
            key_contains=key_contains,
            direction=direction,
        )

    def load_run_output(
        self,
        run_id: str,
        key: str,
        *,
        columns: Optional[Sequence[str]] = None,
        **kwargs: Any,
    ) -> Any:
        return self._history_service.load_run_output(
            run_id,
            key,
            columns=columns,
            **kwargs,
        )

    def get_coupler_snapshot(
        self,
        run_id: str,
        phase: CouplerSnapshotPhase = "post",
        *,
        must_exist: bool = False,
    ) -> Dict[str, Artifact]:
        """
        Retrieve artifacts mapped by role_key for a given run_id and snapshot phase.

        Parameters
        ----------
        run_id : str
            The run identifier whose coupler snapshot should be retrieved.
        phase : CouplerSnapshotPhase, default "post"
            The lifecycle phase ("init", "pre", or "post").
        must_exist : bool, default False
            If True, raises KeyError when no snapshot exists for the given run_id
            and phase. If False, returns an empty dictionary.

        Returns
        -------
        Dict[str, Artifact]
            Mapping of role keys to Artifact objects with tracker references attached.
        """
        if self.db is None:
            if must_exist:
                raise RuntimeError(
                    "Metadata database is required to retrieve coupler snapshots."
                )
            return {}
        artifacts = self.db.get_run_coupler_snapshot(
            run_id=run_id, phase=phase, must_exist=must_exist
        )
        return {
            role: artifact.with_resolver(self) for role, artifact in artifacts.items()
        }

    def diff_coupler_snapshots(
        self,
        left_run_id: str,
        right_run_id: str,
        *,
        left_phase: CouplerSnapshotPhase = "post",
        right_phase: CouplerSnapshotPhase = "post",
    ) -> pd.DataFrame:
        """
        Compare two coupler snapshots and return differences as a DataFrame.
        """
        if self.db is None:
            raise RuntimeError(
                "Metadata database is required to diff coupler snapshots."
            )
        return self.db.diff_coupler_snapshots(
            left_run_id=left_run_id,
            right_run_id=right_run_id,
            left_phase=left_phase,
            right_phase=right_phase,
        )

    def find_matching_run(
        self,
        config_hash: Optional[str] = None,
        input_hash: Optional[str] = None,
        git_hash: Optional[str] = None,
        *,
        signature: Optional[str] = None,
        **filters: Any,
    ) -> Optional[Run]:
        """
        Return a matching run by cache identity or semantic workflow filters.

        Positional ``config_hash``, ``input_hash``, and ``git_hash`` preserve
        the original cache-identity lookup. When called with keyword semantic
        filters such as ``model=``, ``stage=``, ``phase=``, ``year=``,
        ``iteration=``, ``cache_epoch=``, or ``run_scope=``, the method returns
        the latest semantic match or ``None``.
        """
        if config_hash is None and input_hash is None and git_hash is None:
            if signature is not None:
                raise TypeError(
                    "signature matching requires config_hash, input_hash, and git_hash"
                )
            return self.queries.find_matching_run(**filters)
        if filters:
            unexpected = ", ".join(sorted(filters))
            raise TypeError(
                "semantic filters cannot be combined with cache-identity "
                f"matching arguments: {unexpected}"
            )
        if config_hash is None or input_hash is None or git_hash is None:
            raise TypeError(
                "cache-identity matching requires config_hash, input_hash, and git_hash"
            )
        return self._history_service.find_matching_run(
            config_hash,
            input_hash,
            git_hash,
            signature=signature,
        )

    def _find_matching_cached_runs(
        self,
        config_hash: str,
        input_hash: str,
        git_hash: str,
        *,
        signature: Optional[str] = None,
    ) -> list[Run]:
        """Return completed cache candidates for internal hydration admission.

        Parameters
        ----------
        config_hash : str
            Digest of the identity-relevant configuration.
        input_hash : str
            Digest of the declared input artifacts.
        git_hash : str
            Digest of the code identity.
        signature : str, optional
            Composite cache signature used to prioritize matching candidates.

        Returns
        -------
        list[Run]
            Deduplicated completed candidates in cache-preference order. The
            list is empty when the tracker has no persistent cache history or
            no candidate matches.

        Notes
        -----
        This private wrapper keeps lifecycle orchestration independent of the
        history-service implementation. It returns candidates only; hydration
        and validation determine whether any candidate becomes a cache hit.
        """
        return self._history_service.find_matching_cached_runs(
            config_hash,
            input_hash,
            git_hash,
            signature=signature,
        )

    def find_recent_completed_runs_for_model(
        self, model_name: str, *, limit: int = 20
    ) -> list[Run]:
        return self._history_service.find_recent_completed_runs_for_model(
            model_name,
            limit=limit,
        )

    def get_artifact_lineage(
        self,
        artifact_key_or_id: Union[str, uuid.UUID],
        *,
        max_depth: Optional[int] = None,
    ) -> Optional[Dict[str, Any]]:
        """
        Recursively builds a lineage tree for a given artifact.

        Parameters
        ----------
        artifact_key_or_id : Union[str, uuid.UUID]
            Artifact key or UUID.
        max_depth : Optional[int], optional
            Maximum depth to traverse (0 returns only the artifact). Useful for
            large graphs or iterative workflows.
        """
        return self.lineage.get_lineage(
            artifact_key_or_id=artifact_key_or_id,
            max_depth=max_depth,
        )

    def print_lineage(
        self,
        artifact_key_or_id: Union[str, uuid.UUID],
        *,
        max_depth: Optional[int] = None,
        show_run_ids: bool = False,
    ) -> None:
        """
        Print a formatted lineage tree for an artifact.

        Parameters
        ----------
        artifact_key_or_id : Union[str, uuid.UUID]
            Artifact key or UUID to print.
        max_depth : Optional[int], optional
            Maximum depth to traverse (0 prints only the artifact).
        show_run_ids : bool, default False
            Include run IDs alongside artifact entries.
        """
        self.lineage.print_lineage(
            artifact_key_or_id=artifact_key_or_id,
            max_depth=max_depth,
            show_run_ids=show_run_ids,
        )

        # --- Permission Helpers ---

    def _ensure_write_provenance(self):
        """Guard for start_run, log_artifact"""
        if self.access_mode != "standard":
            raise RuntimeError(
                f"Operation forbidden in '{self.access_mode}' mode. "
                "Switch to access_mode='standard' to create new runs or artifacts."
            )

    def _ensure_write_data(self):
        """Guard for ingest"""
        if self.access_mode == "read_only":
            raise RuntimeError(
                "Ingestion forbidden in 'read_only' mode. "
                "Switch to access_mode='analysis' or 'standard'."
            )

    # --- Path Resolution & Utils ---

    def resolve_uri(self, uri: str) -> str:
        """
        ** Delegates to FileSystemManager. **

        Converts a portable Consist URI back into an absolute file system path.

        This is the inverse operation of `_virtualize_path`, crucial for **"Path Resolution & Mounts"**.
        It uses the configured `mounts` and the `run_dir` to reconstruct the local
        absolute path to an artifact, making runs portable across different environments.

        Parameters
        ----------
        uri : str
            The portable URI (e.g., "inputs://file.csv", "./output/data.parquet")
            to resolve.

        Returns
        -------
        str
            The absolute file system path corresponding to the given URI.
            If the URI cannot be fully resolved (e.g., scheme not mounted),
            it returns the most resolved path or the original URI after
            attempting to make it absolute.
            Mounted URIs are validated to prevent path traversal outside the mount root.
        """
        return self.fs.resolve_uri(uri)

    def _virtualize_path(self, path: str) -> str:
        """
        ** Delegates to FileSystemManager. **

        Converts an absolute file system path into a portable Consist URI.

        This method is a key part of **"Path Resolution & Mounts"**, attempting to
        replace parts of the absolute path with scheme-based URIs (e.g., "inputs://")
        if a matching mount is configured, or makes it relative to the `run_dir`
        if possible. This ensures artifact paths stored in the provenance are portable
        across different execution environments, making Consist runs reproducible.

        Parameters
        ----------
        path : str
            The absolute file system path to virtualize.

        Returns
        -------
        str
            A portable URI representation of the path (e.g., "inputs://file.csv",
            "./output/data.parquet"). If no virtualization is possible, the original
            absolute path is returned.
        """
        return self.fs.virtualize_path(path)

    # --- Hooks ---

    def on_run_start(self, callback: Callable[[Run], None]):
        """
        Register a callback to be invoked when a run starts.

        The callback receives the `Run` object after it has been initialized
        but before any user code executes. This is useful for external integrations
        like OpenLineage event emission, logging, or notifications.

        Parameters
        ----------
        callback : Callable[[Run], None]
            A function that takes a `Run` object as its only argument.

        Returns
        -------
        Callable[[Run], None]
            The same callback, allowing use as a decorator.

        Example
        -------
        ```python
        @tracker.on_run_start
        def log_start(run):
            print(f"Starting run: {run.id}")

        # Or without decorator:
        tracker.on_run_start(my_callback_function)
        ```
        """
        return self.events.on_run_start(callback)

    def on_run_complete(self, callback: Callable[[Run, List[Artifact]], None]):
        """
        Register a callback to be invoked when a run completes successfully.

        Parameters
        ----------
        callback : Callable[[Run, List[Artifact]], None]
            Called with the completed `Run` and its output artifacts.

        Returns
        -------
        Callable[[Run, List[Artifact]], None]
            The same callback, allowing use as a decorator.
        """
        return self.events.on_run_complete(callback)

    def on_run_failed(self, callback: Callable[[Run, Exception], None]):
        """
        Register a callback to be invoked when a run fails.

        Parameters
        ----------
        callback : Callable[[Run, Exception], None]
            Called with the failed `Run` and the raised exception.

        Returns
        -------
        Callable[[Run, Exception], None]
            The same callback, allowing use as a decorator.
        """
        return self.events.on_run_failed(callback)

    def off_run_start(self, callback: Callable[[Run], None]) -> None:
        """Unregister a previously registered start callback if present."""
        self.events.off_run_start(callback)

    def off_run_complete(self, callback: Callable[[Run, List[Artifact]], None]) -> None:
        """Unregister a previously registered completion callback if present."""
        self.events.off_run_complete(callback)

    def off_run_failed(self, callback: Callable[[Run, Exception], None]) -> None:
        """Unregister a previously registered failure callback if present."""
        self.events.off_run_failed(callback)

    def _emit_run_start(self, run: Run):
        self.events.emit_start(run)

    def _emit_run_complete(self, run: Run, outputs: List[Artifact]):
        self.events.emit_complete(run, outputs)

    def _emit_run_failed(self, run: Run, error: Exception):
        self.events.emit_failed(run, error)

    # --- Internal Persistence ---

    def _flush_json(self) -> None:
        """
        Writes the current `ConsistRecord` (in-memory state of the run) to a `consist.json` file.

        This operation is performed using an atomic write pattern (write to a temporary file,
        then rename) to ensure data integrity and prevent corruption, even if the process
        is interrupted.

        This is a critical part of the **"Dual-Write Safety"** strategy: the JSON file
        is always flushed first, ensuring that a human-readable record of the run exists
        even if the subsequent database synchronization fails.
        """
        self.persistence.flush_json()

    def _flush_run_snapshot(self, run: Run) -> None:
        """
        Flush JSON snapshots for a specific run record.

        This supports post-run metadata updates (for example adapter-managed
        identity metadata) when no active run context exists.
        """
        if self.current_consist is not None and self.current_consist.run.id == run.id:
            self._flush_json()
            return
        if self._last_consist is not None and self._last_consist.run.id == run.id:
            self.persistence.flush_record_json(self._last_consist)

    def _sync_run_to_db(
        self,
        run: Run,
        *,
        binding_invocation: Optional[RunBindingInvocation] = None,
        require_success: bool = False,
    ) -> None:
        """
        Synchronizes the state of a `Run` object to the DuckDB database.

        This method either updates an existing run record or inserts a new one,
        ensuring that the database reflects the most current status and metadata
        of the run. It uses a **"Clone and Push"** strategy to avoid binding the
        live run object to the session, which helps prevent potential ORM issues.

        As part of the **"Dual-Write Safety"** mechanism, this method
        tolerates database failures (logs a warning instead of crashing),
        prioritizing the completion of the user's run.

        Parameters
        ----------
        run : Run
            The `Run` object whose state needs to be synchronized with the database.
        """
        if binding_invocation is None:
            self.persistence.sync_run(run)
        else:
            self.persistence.sync_run(
                run,
                binding_invocation=binding_invocation,
                require_success=require_success,
            )

    def _sync_artifact_to_db(
        self,
        artifact: Artifact,
        direction: str,
        *,
        profile_label: Optional[str] = None,
        role: Optional[str] = None,
        recovery_roots: Optional[Sequence[str]] = None,
    ) -> None:
        """
        Synchronizes an `Artifact` object and its `RunArtifactLink` to the DuckDB database.

        This method merges the artifact (either creating it or updating an existing one)
        into the database and creates a `RunArtifactLink` entry. This link explicitly
        associates the artifact with the current run and its role (input or output).

        As part of the **"Dual-Write Safety"** mechanism, this method
        tolerates database failures (logs a warning instead of crashing),
        prioritizing the completion of the user's run.

        Parameters
        ----------
        artifact : Artifact
            The `Artifact` object to synchronize.
        direction : str
            The direction of the artifact relative to the current run
            ("input" or "output").
        """
        self.persistence.sync_artifact(
            artifact,
            direction,
            profile_label=profile_label,
            role=role,
            recovery_roots=recovery_roots,
        )

    def history(
        self, limit: int = 10, tags: Optional[List[str]] = None
    ) -> pd.DataFrame:
        return self._history_service.history(limit=limit, tags=tags)

    def load_input_bundle(self, run_id: str) -> dict[str, Artifact]:
        return self._history_service.load_input_bundle(run_id)

    def _resolve_cached_artifact_abs_path(self, artifact: Artifact) -> Artifact:
        if artifact.abs_path:
            return artifact
        try:
            return artifact.with_abs_path(self.resolve_uri(artifact.uri))
        except Exception:
            return artifact

    def _auto_capture_output_artifact(self, f_path: Path) -> Artifact | None:
        key = f_path.stem
        try:
            return self.log_artifact(
                str(f_path),
                key=key,
                direction="output",
                captured_automatically=True,
            )
        except Exception as exc:
            logging.error("[Consist] Failed to auto-capture %s: %s", f_path, exc)
            return None

    @contextmanager
    def capture_outputs(
        self, directory: Union[str, Path], pattern: str = "*", recursive: bool = False
    ) -> Iterator[OutputCapture]:
        """
        A context manager to automatically capture and log new or modified files in a directory.

        This context manager is used within a `tracker.run`/`tracker.trace` call or `start_run` block
        to monitor a specified directory. Any files created or modified within this
        directory during the execution of the `with` block will be automatically
        logged as output artifacts of the current run.

        Parameters
        ----------
        directory : Union[str, Path]
            The path to the directory to monitor for new or modified files.
        pattern : str, default "*"
            A glob pattern (e.g., "*.csv", "data_*.parquet") to filter which files
            are captured within the specified directory. Defaults to all files.
        recursive : bool, default False
            If True, the capture will recursively scan subdirectories within `directory`.

        Yields
        ------
        OutputCapture
            An `OutputCapture` object containing a list of `Artifact` objects that were
            captured and logged after the `with` block finishes.

        Raises
        ------
        RuntimeError
            If `capture_outputs` is used outside of an active `start_run` context.
        """
        if not self.current_consist:
            raise RuntimeError(
                "capture_outputs must be used within a start_run context."
            )

        # Use FS service to scan
        before_state = self.fs.scan_directory(directory, pattern, recursive)
        capture_result = OutputCapture()

        try:
            yield capture_result
        finally:
            after_state = self.fs.scan_directory(directory, pattern, recursive)

            for f_path, mtime in after_state.items():
                # Check if file is new or modified
                if f_path not in before_state or mtime > before_state[f_path]:
                    art = self._auto_capture_output_artifact(f_path)
                    if art is not None:
                        capture_result.artifacts.append(art)

    def log_meta(self, **kwargs: Any) -> None:
        """
        Updates the metadata for the current run.

        This method allows logging additional key-value pairs to the `meta` field
        of the currently active `Run` object. This is particularly useful for
        recording runtime metrics (e.g., accuracy, loss, F1-score), tags, or
        any other arbitrary information generated during the run's execution.
        The metadata is immediately flushed to both the JSON log and the database.

        Parameters
        ----------
        **kwargs : Any
            Arbitrary key-value pairs to merge into the `meta` dictionary of
            the current run. Existing keys will be updated, and new keys will be added.
        """
        if not self.current_consist:
            logging.warning("[Consist] Cannot log_meta: No active run.")
            return

        # 1. Update In-Memory
        if self.current_consist.run.meta is None:
            self.current_consist.run.meta = {}

        normalized = normalize_json(kwargs)
        if "stage" in normalized:
            stage_val = normalized.get("stage")
            if isinstance(stage_val, str) or stage_val is None:
                self.current_consist.run.stage = stage_val
        if "phase" in normalized:
            phase_val = normalized.get("phase")
            if isinstance(phase_val, str) or phase_val is None:
                self.current_consist.run.phase = phase_val
        self.current_consist.run.meta.update(normalized)

        # 2. Persist
        self._flush_json()
        # We also sync to DB immediately so external monitors can see progress/tags
        self._sync_run_to_db(self.current_consist.run)

    def set_output_meta(
        self,
        key: str,
        meta: Mapping[str, Any],
        *,
        merge: bool = True,
    ) -> None:
        """
        Attach or queue metadata for a declared or logged output artifact key.

        If an output artifact with ``key`` has already been logged in the active
        run (for example via ``log_output`` or ``log_artifact``), its metadata is
        updated immediately in memory, DuckDB, and ``consist.json``. When the step
        finishes on a cache miss, Consist also merges (or replaces, when
        ``merge=False``) this metadata into any declared output logged for ``key``
        before persisting to DuckDB, applying ``RunCompletionArchivePolicy``,
        flushing ``consist.json``, and snapshotting the scenario coupler. On cache
        hits, calling ``set_output_meta`` is a no-op.

        Parameters
        ----------
        key : str
            Declared or logged output artifact key to update.
        meta : Mapping[str, Any]
            JSON-serializable metadata mapping to merge into (or replace on) the
            output artifact's ``meta`` dictionary.
        merge : bool, default True
            When ``True``, merge ``meta`` into existing user metadata on the
            output artifact. When ``False``, replace existing user metadata while
            preserving Consist system metadata keys.

        Raises
        ------
        RuntimeError
            If no run is currently active.
        ValueError
            If ``key`` is empty or whitespace-only.
        TypeError
            If ``meta`` is not a mapping or does not normalize to a JSON object.
        """
        if not self.current_consist:
            raise RuntimeError("set_output_meta requires an active run.")
        if not isinstance(key, str) or not key.strip():
            raise ValueError("key must be a non-empty string.")
        if not isinstance(meta, MappingABC):
            raise TypeError("meta must be a mapping.")
        normalized = normalize_json(dict(meta))
        if not isinstance(normalized, dict):
            raise TypeError("meta must normalize to a JSON object mapping.")
        from consist.models.run import _PendingOutputMetaEntry

        existing_entry = self.current_consist._pending_output_meta.get(key)
        if merge and existing_entry is not None:
            merged_pending = dict(existing_entry.meta)
            merged_pending.update(normalized)
            entry = _PendingOutputMetaEntry(
                meta=merged_pending,
                merge=existing_entry.merge,
            )
        else:
            entry = _PendingOutputMetaEntry(meta=dict(normalized), merge=merge)
        self.current_consist._pending_output_meta[key] = entry

        if self.is_cached:
            return

        from consist.models.artifact import merge_artifact_output_meta

        updated_any = False
        new_outputs: list[Artifact] = []
        for art in self.current_consist.outputs:
            if art.key == key:
                existing_art_meta = (
                    dict(art.meta) if isinstance(art.meta, Mapping) else {}
                )
                merged_meta = merge_artifact_output_meta(
                    existing_art_meta, normalized, merge=merge
                )
                updated_art = art.with_meta(merged_meta).with_resolver(self)
                entry.applied_object_ids.add(id(updated_art))
                if self.db is not None:
                    self.db.update_artifact_meta(
                        updated_art, dict(updated_art.meta), replace=not merge
                    )
                if (
                    self._active_coupler is not None
                    and key in self._active_coupler._artifacts
                    and isinstance(self._active_coupler._artifacts[key], Artifact)
                    and self._active_coupler._artifacts[key].id == updated_art.id
                ):
                    self._active_coupler._artifacts[key] = updated_art
                new_outputs.append(updated_art)
                updated_any = True
            else:
                new_outputs.append(art)
        if updated_any:
            self.current_consist.outputs = new_outputs
            self._flush_json()

    set_pending_output_meta = set_output_meta

    def set_archive_root(
        self,
        archive_root: Union[
            str,
            os.PathLike[str],
            Callable[[], Optional[Union[str, os.PathLike[str]]]],
            None,
        ],
        *,
        mode: Literal["copy"] = "copy",
        prepend_source_mount_root: bool = True,
    ) -> None:
        """
        Dynamically set, override, or disable the run-completion archive policy
        for the currently active run.

        Passing ``archive_root=None`` disables run-completion archival for the
        active run even if a scenario- or step-level ``RunCompletionArchivePolicy``
        was configured.

        Parameters
        ----------
        archive_root : Union[str, os.PathLike[str], Callable[[], Optional[Union[str, os.PathLike[str]]]], None]
            Destination directory path, a zero-argument callable returning an
            optional destination path, or ``None`` to disable run-completion
            archival for the active run.
        mode : Literal["copy"], default "copy"
            Archive transfer mode (``"copy"``).
        prepend_source_mount_root : bool, default True
            When ``True``, nest archived files under the last path segment of the
            source mount root to prevent layout collisions across mounts.

        Raises
        ------
        RuntimeError
            If no run is currently active.
        ValueError
            If ``archive_root`` is an empty string or ``mode`` is invalid.
        TypeError
            If ``archive_root`` or ``prepend_source_mount_root`` has an invalid type.
        """
        if not self.current_consist:
            raise RuntimeError("set_archive_root requires an active run.")
        if archive_root is None:
            self.current_consist._pending_archive_policy = False
            return
        self.current_consist._pending_archive_policy = RunCompletionArchivePolicy(
            archive_root=archive_root,
            mode=mode,
            prepend_source_mount_root=prepend_source_mount_root,
        )

    def define_step(self, **kwargs) -> Callable:
        """
        Attach metadata to a function without changing execution behavior.

        This decorator lets you attach defaults such as ``outputs``, ``tags``, or
        ``cache_mode`` to a function. ``Tracker.run`` and ``ScenarioContext.run``
        read this metadata when executing the function.

        Parameters
        ----------
        **kwargs : Any
            Step metadata (e.g., ``outputs``, ``tags``, ``cache_mode``,
            ``inject_context``) to attach to the function.

        Returns
        -------
        Callable
            A decorator that returns the original function with attached metadata.
        """
        return define_step_decorator(**kwargs)

    @property
    def last_run(self) -> Optional[ConsistRecord]:
        """
        Return the most recent run record observed by this tracker.

        Returns
        -------
        Optional[ConsistRecord]
            The last completed/failed run record for this tracker instance,
            or `None` if no run has executed yet.
        """
        return self._last_consist

    @property
    def is_cached(self) -> bool:
        """
        Whether the currently active run is a cache hit.

        Returns
        -------
        bool
            True if the current `start_run`/`run`/`trace` execution is reusing a cached run.
            Returns ``False`` if no run is active.
        """
        return bool(
            self.current_consist and self.current_consist.cached_run is not None
        )

    def suspend_cache_options(self) -> ActiveRunCacheOptions:
        """
        Suspend active-run cache options and reset them to defaults.

        This is useful for helper functions that want default cache behavior
        without mutating the caller's options.

        Returns
        -------
        ActiveRunCacheOptions
            The previously active cache options, for later restoration.
        """
        suspended = self._active_run_cache_options
        self._active_run_cache_options = ActiveRunCacheOptions()
        return suspended

    def restore_cache_options(self, options: ActiveRunCacheOptions) -> None:
        """
        Restore previously suspended active-run cache options.

        This should typically be paired with a prior ``suspend_cache_options``
        call to restore the caller's cache behavior.

        Parameters
        ----------
        options : ActiveRunCacheOptions
            Cache options to restore (usually returned by
            ``suspend_cache_options``).
        """
        self._active_run_cache_options = options

    def cached_artifacts(self, direction: str = "output"):
        """
        Returns hydrated artifacts for the active run when it is a cache hit.

        Parameters
        ----------
        direction : str, default "output"
            "output" or "input" to filter hydrated artifacts.

        Returns
        -------
        Dict[str, Artifact]
            Mapping of artifact key to Artifact for the specified direction.
            Returns an empty dict if no cache hit or no artifacts.
        """
        if not self.current_consist or not self.current_consist.cached_run:
            return {}
        if direction == "output":
            return {a.key: a for a in self.current_consist.outputs}
        if direction == "input":
            return {a.key: a for a in self.current_consist.inputs}
        return {}

    def cached_output(self, key: Optional[str] = None):
        """
        Convenience to fetch a hydrated cached output artifact for the current run.

        Parameters
        ----------
        key : Optional[str]
            If provided, returns the artifact with this key; otherwise returns the
            first available cached output.

        Returns
        -------
        Optional[Artifact]
            The cached output artifact, or None if not cached / not found.
        """
        outputs = self.cached_artifacts(direction="output")
        if not outputs:
            return None
        artifact = outputs.get(key) if key else next(iter(outputs.values()))
        if artifact:
            artifact = self._resolve_cached_artifact_abs_path(artifact).with_resolver(
                self
            )
            if self.current_consist is not None:
                self.current_consist.replace_artifact(artifact)
        return artifact


_TRACKER_WRAPPER_DOCS = (
    (Tracker.get_artifact, TrackerArtifactQueryService.get_artifact),
    (
        Tracker.find_artifacts_with_same_content,
        TrackerArtifactQueryService.find_artifacts_with_same_content,
    ),
    (
        Tracker.find_runs_producing_same_content,
        TrackerArtifactQueryService.find_runs_producing_same_content,
    ),
    (Tracker.get_child_artifacts, TrackerArtifactQueryService.get_child_artifacts),
    (Tracker.get_parent_artifact, TrackerArtifactQueryService.get_parent_artifact),
    (
        Tracker.select_artifact_schema_for_artifact,
        TrackerArtifactQueryService.select_artifact_schema_for_artifact,
    ),
    (Tracker.get_artifact_by_uri, TrackerArtifactQueryService.get_artifact_by_uri),
    (Tracker.find_artifacts, TrackerArtifactQueryService.find_artifacts),
    (
        Tracker.find_artifacts_by_params,
        TrackerArtifactQueryService.find_artifacts_by_params,
    ),
    (Tracker.get_artifact_kv, TrackerArtifactQueryService.get_artifact_kv),
    (Tracker.resolve_historical_path, TrackerHistoryService.resolve_historical_path),
    (Tracker.get_run, TrackerHistoryService.get_run),
    (Tracker.snapshot_db, TrackerHistoryService.snapshot_db),
    (Tracker.get_run_record, TrackerHistoryService.get_run_record),
    (Tracker.get_run_config, TrackerHistoryService.get_run_config),
    (Tracker.get_config_bundle, TrackerHistoryService.get_config_bundle),
    (Tracker.get_artifacts_for_run, TrackerHistoryService.get_artifacts_for_run),
    (Tracker.get_run_outputs, TrackerHistoryService.get_run_outputs),
    (Tracker.resolve_run_output_paths, TrackerHistoryService.resolve_run_output_paths),
    (Tracker.get_run_result, TrackerHistoryService.get_run_result),
    (Tracker.get_run_inputs, TrackerHistoryService.get_run_inputs),
    (Tracker.get_run_artifact, TrackerHistoryService.get_run_artifact),
    (Tracker.load_run_output, TrackerHistoryService.load_run_output),
    (
        Tracker.find_recent_completed_runs_for_model,
        TrackerHistoryService.find_recent_completed_runs_for_model,
    ),
    (Tracker.history, TrackerHistoryService.history),
    (Tracker.load_input_bundle, TrackerHistoryService.load_input_bundle),
    (
        Tracker.set_artifact_recovery_roots,
        TrackerArchiveService.set_artifact_recovery_roots,
    ),
    (Tracker.archive_artifact, TrackerArchiveService.archive_artifact),
    (
        Tracker.register_artifact_recovery_copy,
        TrackerArchiveService.register_artifact_recovery_copy,
    ),
    (
        Tracker.register_run_output_recovery_copies,
        TrackerArchiveService.register_run_output_recovery_copies,
    ),
    (Tracker.archive_run_output_files, TrackerArchiveService.archive_run_output_files),
    (Tracker.archive_run_outputs, TrackerArchiveService.archive_run_outputs),
    (
        Tracker.archive_current_run_outputs,
        TrackerArchiveService.archive_current_run_outputs,
    ),
    (Tracker.materialize, TrackerRecoveryService.materialize),
    (Tracker.stage_artifact, TrackerRecoveryService.stage_artifact),
    (Tracker.materialize_artifact, TrackerRecoveryService.materialize_artifact),
    (Tracker.stage_inputs, TrackerRecoveryService.stage_inputs),
    (Tracker.materialize_run_outputs, TrackerRecoveryService.materialize_run_outputs),
    (Tracker.hydrate_run_outputs, TrackerRecoveryService.hydrate_run_outputs),
    (
        Tracker.hydrate_run_outputs_to_destinations,
        TrackerRecoveryService.hydrate_run_outputs_to_destinations,
    ),
)

for _target, _source in _TRACKER_WRAPPER_DOCS:
    _target.__doc__ = _source.__doc__
