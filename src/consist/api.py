from collections.abc import Mapping as MappingABC
from contextlib import contextmanager
import importlib
import logging
import os
import uuid
import warnings
from pathlib import Path
from types import ModuleType
from typing import (
    Any,
    Callable,
    Dict,
    Hashable,
    ContextManager,
    Iterable,
    Iterator,
    Literal,
    List,
    Mapping,
    Optional,
    Sequence,
    TYPE_CHECKING,
    Type,
    TypeVar,
    TypeGuard,
    Union,
    cast,
    overload,
)
import weakref

import duckdb
import pandas as pd
from pydantic import BaseModel
from typing_extensions import Protocol, runtime_checkable

# Internal imports
from consist.core.context import (
    get_active_tracker,
    get_default_tracker,
    set_default_tracker,
    use_tracker as _use_tracker,
)
from consist.core.decorators import (
    MetaValue,
    OutputPathRef,
    define_step as define_step_decorator,
    require_runtime_kwargs as require_runtime_kwargs_decorator,
)
from consist.core.drivers import (
    ARRAY_DRIVERS,
    TABLE_DRIVERS,
    ArrayInfo,
    TableInfo,
    _is_enodata_error,
    _load_parquet_arrow_no_mmap,
    _normalize_columns,
)
from consist.core.gtfs import GTFS_BUNDLE_SOURCE_KEY, GtfsCanonicalizationResult
from consist.errors import DeprecatedViewsError
from consist.core.migrate import (
    MigrationReport as MigrationReport,
    migrate_database as migrate_database,
    undo_migrate_database as undo_migrate_database,
)
from consist.core.persistence import (
    close_tracked_relation_tokens,
    extract_tracked_relation_tokens,
    lookup_live_db_by_path,
    register_tracked_relation_cursor,
    tracked_relation_count,
)
from consist.core.queries import (
    build_config_run_query,
    build_pivot_facets,
    execute_config_run_rows,
)
from consist.core.run_options import raise_legacy_policy_kwargs_error
from consist.core.stores import get_hot_data_db, get_hot_data_db_path
from consist.core.views import _quote_ident
from consist.core.workflow import OutputCapture, RunContext
from consist.digest import Digest
from consist.integrations.ibis import (
    ibis_grouped_view as _ibis_grouped_view,
    ibis_connection as _ibis_connection,
    ibis_view as _ibis_view,
)
from consist.models.artifact import Artifact, ArchivedOutputs
from consist.object_drivers import get_object_driver, load_with_object_driver
from consist.models.run import (
    ConsistRecord,
    CouplerSnapshotPhase,
    Run,
    RunResult,
    resolve_run_result_output,
)
from consist.models.run_config_kv import RunConfigKV
from consist.core.tracker import Tracker
from consist.protocols import ArtifactRecordLike
from consist.types import (
    ArtifactRef,
    CacheOptions,
    DriverType,
    EnumCapture as EnumCapture,
    ExecutionOptions,
    FilenameCapture as FilenameCapture,
    FilenamePattern as FilenamePattern,
    InputBindingMode,
    IdentityInputs,
    IntCapture as IntCapture,
    OutputPolicyOptions,
    ParameterizedSQL,
    OutputSet,
    RunCompletionArchivePolicy,
    StringCapture as StringCapture,
)
from consist.core.command_exec import (
    CommandExecutionError as CommandExecutionError,
    CommandExecutionResult as CommandExecutionResult,
    SubcommandResult as SubcommandResult,
    run_subcommand as _run_subcommand,
)

if TYPE_CHECKING:
    from consist.core.tracker_recovery import ArtifactPathResolution
    from consist.core.storage_summary import StorageGroupBy, StorageSummary
    from consist.core.config_canonicalization import ConfigAdapter
    from consist.core.materialize import (
        ArchivedRunOutputFilesReport,
        ArtifactRecoveryCopyRegistration,
        HydratedRunOutputsResult,
        MaterializedArtifact,
        MaterializationResult,
        RunOutputRecoveryCopiesRegistration,
        StagedInput,
        StagedInputsResult,
    )
    from consist.runset import RunSet
    from ibis.backends.duckdb import Backend as IbisDuckDBBackend
    from ibis.expr.types import Table as IbisTable
    from consist.core.tracker import Tracker

GeoDataFrameType = Any
XarrayDatasetType = Any

# Import loaders for specific formats lazily on first use
_UNSET = object()
tables: Any = _UNSET
gpd: Any = _UNSET


def _get_tables() -> Optional[ModuleType]:
    global tables
    if tables is _UNSET:
        try:
            tables = importlib.import_module("tables")
        except ImportError:
            tables = None
    if tables is not None:
        from consist.core.security import defang_pytables_unpickler

        defang_pytables_unpickler()
    return tables


def _get_gpd() -> Optional[ModuleType]:
    global gpd
    if gpd is _UNSET:
        try:
            gpd = importlib.import_module("geopandas")
        except ImportError:
            gpd = None
    return gpd


T = TypeVar("T", bound=BaseModel)


LoadResult = Union[
    duckdb.DuckDBPyRelation,
    pd.DataFrame,
    pd.Series,
    GeoDataFrameType,
    XarrayDatasetType,
    pd.HDFStore,
]


ArtifactLike = ArtifactRecordLike


class DataFrameArtifact(ArtifactLike, Protocol):
    """Artifact that loads as DuckDB Relation."""

    @property
    def driver(self) -> Literal["parquet", "csv", "gtfs", "h5_table"]: ...


class TabularArtifact(ArtifactLike, Protocol):
    """Artifact that loads as tabular data (DuckDB Relation)."""

    @property
    def driver(self) -> Literal["parquet", "csv", "gtfs", "h5_table", "json"]: ...


class JsonArtifact(ArtifactLike, Protocol):
    """Artifact that loads as DuckDB Relation from JSON."""

    @property
    def driver(self) -> Literal["json"]: ...


class ZarrArtifact(ArtifactLike, Protocol):
    """Artifact that loads as xarray.Dataset."""

    @property
    def driver(self) -> Literal["zarr"]: ...


class HdfStoreArtifact(ArtifactLike, Protocol):
    """Artifact that loads as pandas HDFStore."""

    @property
    def driver(self) -> Literal["h5", "hdf5"]: ...


class NetCdfArtifact(ArtifactLike, Protocol):
    """Artifact that loads as xarray.Dataset (NetCDF format)."""

    @property
    def driver(self) -> Literal["netcdf"]: ...


class OpenMatrixArtifact(ArtifactLike, Protocol):
    """Artifact that loads as xarray.Dataset (OpenMatrix format)."""

    @property
    def driver(self) -> Literal["openmatrix"]: ...


class SpatialArtifact(ArtifactLike, Protocol):
    """Artifact that loads as GeoDataFrame (spatial formats)."""

    @property
    def driver(
        self,
    ) -> Literal[
        "geojson",
        "geoparquet",
        "shapefile",
        "geopackage",
    ]: ...


_QueryModelT = TypeVar("_QueryModelT")
_ViewModelT = TypeVar("_ViewModelT")


def view(model: Type[_ViewModelT], name: Optional[str] = None) -> Type[_ViewModelT]:
    """Deprecated stub for removed SQLModel ORM view creation."""
    _ = (model, name)
    msg = (
        "consist.view(...) and SQLModel ORM hybrid views were removed in Consist v0.5.0. "
        "Use tracker.create_view(view_name, concept_key) with consist.query_df(...) / "
        "consist.query_rows(..., model=...), or consist.ibis_view(tracker, model=...) instead."
    )
    warnings.warn(msg, DeprecationWarning, stacklevel=2)
    raise DeprecatedViewsError(msg)


def register_views(*models: Type[Any]) -> Dict[str, Type[Any]]:
    """Deprecated stub for removed bulk SQLModel ORM view registration."""
    _ = models
    msg = (
        "consist.register_views(...) was removed in Consist v0.5.0. "
        "Use tracker.create_view(view_name, concept_key) with consist.query_df(...) / "
        "consist.query_rows(..., model=...), or consist.ibis_view(tracker, model=...) instead."
    )
    warnings.warn(msg, DeprecationWarning, stacklevel=2)
    raise DeprecatedViewsError(msg)


def db_session(*args: Any, **kwargs: Any) -> Any:
    """Removed v0.4 SQLAlchemy session helper."""
    _ = (args, kwargs)
    raise NotImplementedError(
        "consist.db_session() was removed in Consist v0.5.0. "
        "Use consist.query_df(...), consist.query_rows(...), "
        "tracker.db.connection, tracker.db.transaction(), or consist.ibis_connection(tracker) instead."
    )


def noop_scenario(*args: Any, **kwargs: Any) -> Any:
    """Removed v0.4 no-op scenario context manager."""
    _ = (args, kwargs)
    raise NotImplementedError(
        "consist.noop_scenario() was removed in Consist v0.5.0. "
        "Use Tracker() (Ephemeral Mode) or Tracker(run_dir=..., db_path=None) "
        "(JSON-Only Mode) with scenario(...) instead."
    )


@runtime_checkable
class _DuckDBRelationLike(Protocol):
    def df(self) -> pd.DataFrame: ...


def ibis_connection(
    tracker: Optional["Tracker"] = None,
) -> "IbisDuckDBBackend":
    """
    Return an Ibis DuckDB backend connected to the active Consist database.
    """
    return _ibis_connection(tracker)


def ibis_view(
    tracker: Optional["Tracker"] = None,
    *,
    model: Type[BaseModel],
    key: Optional[str] = None,
) -> "IbisTable":
    """
    Ensure a Consist view exists and return it as a native Ibis table.
    """
    return _ibis_view(tracker, model=model, key=key)


def ibis_grouped_view(
    tracker: Optional["Tracker"] = None,
    *,
    view_name: str,
    artifact_id: uuid.UUID,
    namespace: Optional[str] = None,
    params: Optional[Iterable[str]] = None,
    drivers: Optional[list[str]] = None,
    attach_facets: Optional[list[str]] = None,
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
    return _ibis_grouped_view(
        tracker,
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


# --- Core Access ---


def _resolve_tracker(tracker: Optional["Tracker"]) -> "Tracker":
    if tracker is not None:
        return tracker
    default = get_default_tracker()
    if default is None:
        raise RuntimeError(
            "No default tracker configured for consist.run(). Provide one of:\n"
            "  1. Pass tracker= argument: consist.run(fn=..., tracker=my_tracker)\n"
            "  2. Set default context: with consist.use_tracker(my_tracker): consist.run(...)\n"
            "  3. Use Tracker directly: my_tracker.run(fn=...)"
        )
    return default


def _warn_deprecated_global_wrapper(wrapper: str, replacement: str) -> None:
    warnings.warn(
        f"{wrapper} is deprecated; prefer {replacement}.",
        DeprecationWarning,
        stacklevel=2,
    )


@contextmanager
def use_tracker(tracker: "Tracker") -> Iterator["Tracker"]:
    """
    Set a fallback (default) tracker for Consist API entrypoints.

    This configures which tracker is used by consist.run(), consist.start_run(), etc.
    when called outside an active run context (i.e., when the tracker stack is empty).
    Once inside a run, the tracker becomes "active" via push_tracker() and is accessed
    by logging functions like consist.log_artifact().
    """
    with _use_tracker(tracker) as tr:
        yield tr


def set_current_tracker(tracker: Optional["Tracker"]) -> Optional["Tracker"]:
    """
    Set the default (fallback) tracker used by Consist entrypoints.

    Entrypoints like `consist.run()`, `consist.start_run()`, and `consist.scenario()`
    use this tracker if they are called outside of an active run context and no
    explicit `tracker=` argument is provided.

    Parameters
    ----------
    tracker : Optional[Tracker]
        The tracker instance to set as the default, or `None` to clear.

    Returns
    -------
    Optional[Tracker]
        The previously configured default tracker, if any.
    """
    return set_default_tracker(tracker)


def define_step(
    *,
    model: Optional[MetaValue[str]] = None,
    name_template: Optional[MetaValue[str]] = None,
    outputs: Optional[MetaValue[Union[Sequence[str], Mapping[str, OutputPathRef]]]] = (
        None
    ),
    schema_outputs: Optional[MetaValue[List[str]]] = None,
    output_paths: Optional[MetaValue[Mapping[str, Any]]] = None,
    output_sets: Optional[MetaValue[Mapping[str, OutputSet]]] = None,
    inputs: Optional[MetaValue[Union[Mapping[str, Any], Iterable[Any]]]] = None,
    input_keys: Optional[MetaValue[Union[Iterable[str], str]]] = None,
    optional_input_keys: Optional[MetaValue[Union[Iterable[str], str]]] = None,
    config: Optional[MetaValue[Dict[str, Any]]] = None,
    adapter: Optional[MetaValue["ConfigAdapter"]] = None,
    identity_inputs: Optional[MetaValue[IdentityInputs]] = None,
    facet: Optional[MetaValue[Any]] = None,
    facet_index: Optional[MetaValue[bool]] = None,
    cache_mode: Optional[MetaValue[str]] = None,
    cache_hydration: Optional[MetaValue[str]] = None,
    cache_version: Optional[MetaValue[int]] = None,
    validate_cached_outputs: Optional[MetaValue[str]] = None,
    input_binding: Optional[MetaValue[InputBindingMode]] = None,
    load_inputs: Optional[MetaValue[bool]] = None,
    tags: Optional[MetaValue[List[str]]] = None,
    facet_from: Optional[MetaValue[List[str]]] = None,
    facet_schema_version: Optional[MetaValue[Union[str, int]]] = None,
    description: Optional[MetaValue[str]] = None,
    **extra: Any,
) -> Callable[[Callable], Callable]:
    """
    Attach metadata to a function without changing execution behavior.

    This decorator lets you attach defaults such as ``outputs`` or ``tags`` to a
    function. ``Tracker.run`` and ``ScenarioContext.run`` read this metadata.
    Callable values are resolved at runtime with a StepContext.

    Use ``output_sets`` for defaults that describe one logical output written as
    many files. Each ``OutputSet`` requires ``root`` and ``include``. Optional
    fields such as ``expected_members`` and ``expected_count`` add completeness
    checks but are not required.
    """
    return define_step_decorator(
        model=model,
        name_template=name_template,
        outputs=outputs,
        schema_outputs=schema_outputs,
        output_paths=output_paths,
        output_sets=output_sets,
        inputs=inputs,
        input_keys=input_keys,
        optional_input_keys=optional_input_keys,
        config=config,
        adapter=adapter,
        identity_inputs=identity_inputs,
        facet=facet,
        facet_index=facet_index,
        cache_mode=cache_mode,
        cache_hydration=cache_hydration,
        cache_version=cache_version,
        validate_cached_outputs=validate_cached_outputs,
        input_binding=input_binding,
        load_inputs=load_inputs,
        tags=tags,
        facet_from=facet_from,
        facet_schema_version=facet_schema_version,
        description=description,
        **extra,
    )


def require_runtime_kwargs(*names: str) -> Callable[[Callable[..., Any]], Callable]:
    """
    Enforce the presence of required runtime_kwargs when a step is executed.

    Use this decorator to catch missing runtime-only inputs early, before
    executing a run. It validates that each required name is present in the
    `runtime_kwargs` passed to `Tracker.run` or `ScenarioContext.run`.
    """
    return require_runtime_kwargs_decorator(*names)


def _require_enabled(enabled: bool, api_name: str) -> None:
    if not enabled:
        raise ValueError(
            f"{api_name} with enabled=False is no longer supported; NoopTracker and "
            "noop mode were removed in Consist v0.5. Use Tracker() (Ephemeral Mode) "
            "or Tracker(run_dir=..., db_path=None) (JSON-Only Mode) for database-free "
            "execution."
        )


def scenario(
    name: str,
    tracker: Optional["Tracker"] = None,
    *,
    enabled: bool = True,
    step_tags: Optional[list[str]] = None,
    step_facet: Optional[dict[str, Any]] = None,
    step_run_completion_archive: Optional[
        Union[
            RunCompletionArchivePolicy,
            Callable[[str], Optional[RunCompletionArchivePolicy]],
        ]
    ] = None,
    **kwargs: Any,
):
    """
    Context manager for grouping multiple execution steps into a semantic scenario.

    A scenario creates a parent "header" run that aggregates metadata, lineage,
    and artifacts from all nested steps. This enables multi-stage simulations
    to be tracked as a single unit while maintaining fine-grained provenance
    for each internal component.

    Parameters
    ----------
    name : str
        Unique identifier or name for the scenario header.
    tracker : Optional[Tracker], optional
        The Tracker instance to use for persistence. Defaults to the active
        global tracker.
    enabled : bool, default True
        Must be ``True``. Passing ``False`` raises ``ValueError``; use
        ``Tracker()`` (Ephemeral Mode) or ``Tracker(run_dir=..., db_path=None)``
        (JSON-Only Mode) for database-free execution.
    step_tags : Optional[list[str]], optional
        Default tags applied to child ``scenario.run(...)`` and
        ``scenario.trace(...)`` calls. These defaults do not apply to the
        scenario header run itself.
    step_facet : Optional[dict[str, Any]], optional
        Default facet mapping applied to child ``scenario.run(...)`` and
        ``scenario.trace(...)`` calls. These defaults do not apply to the
        scenario header run itself, and per-step ``facet=...`` values take
        precedence on key collisions.
    step_run_completion_archive : Optional[Union[RunCompletionArchivePolicy, Callable[[str], Optional[RunCompletionArchivePolicy]]]], optional
        Default run-completion archive policy (or per-step callback taking
        ``step_name``) applied to child ``scenario.run(...)`` and
        ``scenario.trace(...)`` calls unless overridden by a step's
        ``output_policy.run_completion_archive``.
    **kwargs : Any
        Additional metadata (e.g., tags, config) forwarded to the header run.

    Yields
    ------
    ScenarioContext
        An active scenario context with an internal Coupler for artifact chaining.
    """
    _require_enabled(enabled, "consist.scenario")

    @contextmanager
    def _scenario_cm():
        tr = _resolve_tracker(tracker)
        with tr.scenario(
            name,
            step_tags=step_tags,
            step_facet=step_facet,
            step_run_completion_archive=step_run_completion_archive,
            **kwargs,
        ) as sc:
            yield sc

    return _scenario_cm()


@contextmanager
def single_step_scenario(
    name: str,
    step_name: Optional[str] = None,
    tracker: Optional["Tracker"] = None,
    **kwargs: Any,
):
    """
    Convenience wrapper that exposes a single step scenario.

    Parameters
    ----------
    name : str
        Name of the scenario header.
    step_name : Optional[str], optional
        Name for the single step; defaults to ``name``.
    tracker : Optional[Tracker], optional
        Tracker to execute the scenario; defaults to the active tracker.
    **kwargs : Any
        Arguments forwarded to ``Tracker.scenario``.

    Yields
    ------
    ScenarioContext
        Scenario context manager for the single step.
    """
    tr = _resolve_tracker(tracker)
    with tr.scenario(name, **kwargs) as sc:
        with sc.trace(step_name or name):
            yield sc


@contextmanager
def start_run(
    run_id: str,
    model: str,
    tracker: Optional["Tracker"] = None,
    **kwargs: Any,
) -> Iterator["Tracker"]:
    """
    Initiate and manage a Consist run.

    This context manager marks the beginning of a discrete unit of work (a "run").
    All artifacts logged within this context will be associated with this run.

    Parameters
    ----------
    run_id : str
        A unique identifier for this run.
    model : str
        The name of the model or system being run.
    tracker : Optional[Tracker]
        The tracker instance to use. Defaults to the active global tracker.
    **kwargs : Any
        Additional parameters for the run, such as `tags`, `config`, or `inputs`.

    Yields
    ------
    Tracker
        The active tracker instance.

    Example
    -------
    ```python
    with consist.start_run("run_123", "my_model"):
        consist.log_artifact("data.csv", "input_data")
    ```
    """
    _warn_deprecated_global_wrapper(
        "consist.start_run(...)",
        "tracker.start_run(...)",
    )
    tr = _resolve_tracker(tracker)
    with tr.start_run(run_id=run_id, model=model, **kwargs) as active:
        yield active


def run(
    fn: Optional[Callable[..., Any]] = None,
    name: Optional[str] = None,
    *,
    tracker: Optional["Tracker"] = None,
    adapter: Optional["ConfigAdapter"] = None,
    identity_inputs: IdentityInputs = None,
    cache_options: Optional[CacheOptions] = None,
    output_policy: Optional[OutputPolicyOptions] = None,
    execution_options: Optional[ExecutionOptions] = None,
    **kwargs: Any,
) -> RunResult:
    """
    Execute a computational task as a tracked and cached Consist run.

    This high-level entrypoint encapsulates the execution of a callable within
    a managed provenance context. It automates the lifecycle of the run,
    including signature computation for cache identity, artifact capture,
    and result persistence.

    Parameters
    ----------
    fn : Optional[Callable]
        The computational function to execute.
    name : Optional[str]
        A semantic identifier for the run. If omitted, the function's
        `__name__` is utilized as the default.
    tracker : Optional[Tracker]
        The Tracker instance responsible for provenance and caching.
        If None, the active global tracker is resolved.
    adapter : Optional[ConfigAdapter]
        Config adapter used to resolve adapter-driven identity for the run.
    identity_inputs : IdentityInputs
        Additional hash-only identity inputs that contribute to cache keys.
    cache_options : Optional[CacheOptions]
        Grouped cache controls for run execution.
    output_policy : Optional[OutputPolicyOptions]
        Grouped output mismatch, missing, and run-completion archive policy controls.
    execution_options : Optional[ExecutionOptions]
        Grouped runtime execution controls. For path-bound workflows, this is
        also where you request local input staging via
        ``ExecutionOptions(input_binding="paths", input_materialization="requested",
        input_paths={...})``.
    **kwargs : Any
        Arguments forwarded to `Tracker.run`, including `inputs`, `config`,
        `tags`, and other core run metadata.

        Legacy direct policy kwargs are rejected (for example `cache_mode`,
        `output_missing`, `inject_context`). Use options objects instead:
        `cache_options=CacheOptions(...)`,
        `output_policy=OutputPolicyOptions(...)`, and
        `execution_options=ExecutionOptions(...)`.

    Returns
    -------
    RunResult
        A container holding the function's return value and the
        immutable `Run` record.

    Raises
    ------
    TypeError
        Raised when legacy run-policy kwargs are provided directly instead of
        via options objects.
    """
    raise_legacy_policy_kwargs_error(
        api_name="consist.run",
        kwargs=kwargs,
    )
    _warn_deprecated_global_wrapper("consist.run(...)", "tracker.run(...)")
    tr = _resolve_tracker(tracker)
    return tr.run(
        fn=fn,
        name=name,
        adapter=adapter,
        identity_inputs=identity_inputs,
        cache_options=cache_options,
        output_policy=output_policy,
        execution_options=execution_options,
        **kwargs,
    )


def exec(
    name: str,
    argv: Sequence[str] | str,
    *,
    tracker: Optional["Tracker"] = None,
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
    adapter: Optional["ConfigAdapter"] = None,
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
    tracker : Optional[Tracker]
        The Tracker instance to use. If None, resolves the active/default tracker.
    inputs : Optional[Mapping[str, Path | str]]
        Declared input files mapped by role/key.
    outputs : Optional[Mapping[str, Path | str]]
        Declared output files mapped by role/key.
    outputs_dir : Optional[Path | str]
        Directory monitored for newly generated or modified files.
    cwd : Optional[Path | str]
        Working directory for the subprocess.
    env : Optional[Mapping[str, str]]
        Custom environment variables.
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
        Additional arguments forwarded to tracker.exec.

    Returns
    -------
    CommandExecutionResult
    """
    tr = _resolve_tracker(tracker)
    return tr.exec(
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
    argv: Sequence[str] | str,
    *,
    tracker: Optional["Tracker"] = None,
    name: Optional[str] = None,
    cwd: Optional[Path | str] = None,
    env: Optional[Mapping[str, str]] = None,
    shell: bool = False,
    stream_output: bool = False,
    log_dir: Optional[Path | str] = None,
    check: bool = True,
    record_meta: bool = True,
    max_memory_stream_bytes: int = 4 * 1024 * 1024,
) -> SubcommandResult:
    """
    Execute an external subcommand with optional active-run integration.

    Intended for Python steps (``tracker.run``, ``ScenarioContext.run``,
    ``tracker.run_with_config_overrides``) that launch external CLI binaries.
    Uses ``tracker`` if provided, otherwise resolves the active (or default)
    tracker when available, and falls back to standalone execution when no
    tracker is active. Never calls ``begin_run`` or ``end_run``.

    Parameters
    ----------
    argv : Sequence[str] | str
        The command and arguments to execute.
    tracker : Optional[Tracker]
        Explicit Tracker instance. If None, resolves active/default tracker.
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
        Explicit directory for stdout/stderr log sidecars.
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
    resolved_tracker = tracker
    if resolved_tracker is None:
        try:
            resolved_tracker = get_active_tracker()
        except RuntimeError:
            resolved_tracker = get_default_tracker()

    return _run_subcommand(
        argv=argv,
        tracker=resolved_tracker,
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


def ref(run_result: RunResult, key: Optional[str] = None) -> Artifact:
    """
    Select a specific output artifact from a ``RunResult``.

    Parameters
    ----------
    run_result : RunResult
        Result object returned by ``consist.run``/``tracker.run``.
    key : Optional[str], optional
        Output key to select. If omitted, ``run_result`` must have exactly one
        output.

    Returns
    -------
    Artifact
        Selected artifact reference, suitable for ``inputs=...``.
    """
    return resolve_run_result_output(run_result, key=key)


def _set_ref_mapping_value(
    output_map: Dict[str, Artifact], key: str, artifact: Artifact
) -> None:
    if key in output_map:
        raise ValueError(
            f"Duplicate input key {key!r} while building refs mapping. "
            "Use unique keys or keyword aliases in consist.refs(...)."
        )
    output_map[key] = artifact


def _add_run_result_refs(
    output_map: Dict[str, Artifact],
    run_result: RunResult,
    keys: Optional[Iterable[str]],
) -> None:
    if keys is None:
        for output_key, artifact in run_result.outputs.items():
            _set_ref_mapping_value(output_map, output_key, artifact)
        return

    for key in keys:
        if not isinstance(key, str):
            raise TypeError(
                f"consist.refs(...) output keys must be strings (got {type(key)})."
            )
        _set_ref_mapping_value(
            output_map, key, resolve_run_result_output(run_result, key=key)
        )


@overload
def refs(
    run_result: RunResult,
    /,
) -> Dict[str, Artifact]: ...


@overload
def refs(
    run_result: RunResult,
    /,
    *keys: str,
) -> Dict[str, Artifact]: ...


@overload
def refs(
    run_result: RunResult,
    alias_map: Mapping[str, str],
    /,
) -> Dict[str, Artifact]: ...


@overload
def refs(
    *selectors: tuple[Any, ...],
    **aliases: Union[RunResult, tuple[RunResult, str]],
) -> Dict[str, Artifact]: ...


def refs(
    *selectors: Any,
    **aliases: Union[RunResult, tuple[RunResult, str]],
) -> Dict[str, Artifact]:
    """
    Build an ``inputs={...}`` mapping from one or more ``RunResult`` objects.

    Supported forms
    ---------------
    - Single result shorthand:
      ``consist.refs(prep, "households", "persons")``
    - Single result alias mapping:
      ``consist.refs(prep, {"hh": "households", "pp": "persons"})``
    - Multi-result positional groups:
      ``consist.refs((prep, "households"), (skim, "skims"))``
    - Keyword aliases:
      ``consist.refs(hh=(prep, "households"), skims=(skim, "skims"))``

    Notes
    -----
    Bare string selectors (for example ``consist.refs("households")``) are not
    supported. Provide a ``RunResult`` context via positional or keyword forms.

    Returns
    -------
    Dict[str, Artifact]
        Mapping suitable for ``inputs=...``.
    """
    result: Dict[str, Artifact] = {}

    if selectors:
        first = selectors[0]
        if isinstance(first, RunResult):
            if len(selectors) == 1:
                _add_run_result_refs(result, first, keys=None)
            elif len(selectors) == 2 and isinstance(selectors[1], MappingABC):
                alias_map = cast(Mapping[Any, Any], selectors[1])
                if not alias_map:
                    raise ValueError(
                        "consist.refs(..., {alias: key}) alias mapping cannot be empty."
                    )
                for alias, key in alias_map.items():
                    if not isinstance(alias, str):
                        raise TypeError(
                            "consist.refs(..., {alias: key}) alias mapping keys must "
                            f"be strings (got {type(alias)})."
                        )
                    if not isinstance(key, str):
                        raise TypeError(
                            "consist.refs(..., {alias: key}) alias mapping values must "
                            f"be strings output keys (got {type(key)})."
                        )
                    _set_ref_mapping_value(
                        result, alias, resolve_run_result_output(first, key=key)
                    )
            else:
                keys = selectors[1:]
                if not all(isinstance(key, str) for key in keys):
                    raise TypeError(
                        "When consist.refs(...) starts with a RunResult, remaining "
                        "positional arguments must be output keys (str), or a single "
                        "alias mapping {alias: key}."
                    )
                _add_run_result_refs(result, first, keys=cast(Iterable[str], keys))
        else:
            for selector in selectors:
                if not isinstance(selector, tuple) or not selector:
                    raise TypeError(
                        "Positional selectors for consist.refs(...) must be non-empty "
                        "tuples of the form (run_result, *keys)."
                    )
                run_result = selector[0]
                if not isinstance(run_result, RunResult):
                    raise TypeError(
                        "Tuple selectors for consist.refs(...) must start with "
                        f"RunResult (got {type(run_result)})."
                    )
                _add_run_result_refs(
                    result,
                    run_result,
                    keys=cast(Optional[Iterable[str]], selector[1:] or None),
                )

    for alias, selector in aliases.items():
        if isinstance(selector, RunResult):
            artifact = resolve_run_result_output(selector)
        elif (
            isinstance(selector, tuple)
            and len(selector) == 2
            and isinstance(selector[0], RunResult)
            and isinstance(selector[1], str)
        ):
            artifact = resolve_run_result_output(selector[0], key=selector[1])
        else:
            raise TypeError(
                "Keyword selectors for consist.refs(...) must be RunResult or "
                "(RunResult, key)."
            )
        _set_ref_mapping_value(result, alias, artifact)

    if not result:
        raise ValueError("consist.refs(...) requires at least one selector.")

    return result


@contextmanager
def trace(
    name: str,
    *,
    tracker: Optional["Tracker"] = None,
    adapter: Optional["ConfigAdapter"] = None,
    identity_inputs: IdentityInputs = None,
    output_policy: Optional[OutputPolicyOptions] = None,
    run_completion_archive: Optional[
        Union[RunCompletionArchivePolicy, Literal[False]]
    ] = None,
    **kwargs: Any,
) -> Iterator["Tracker"]:
    """
    Create a nested tracing context within an active run.

    Use `trace` to break down a large run into smaller, logical steps. Each
    traced step is recorded as a sub-run with its own inputs and outputs.

    Parameters
    ----------
    name : str
        Semantic name for this step/trace.
    tracker : Optional[Tracker]
        The tracker instance to use.
    adapter : Optional[ConfigAdapter]
        Config adapter used to resolve adapter-driven identity for the trace.
    identity_inputs : IdentityInputs
        Additional hash-only identity inputs that contribute to cache keys.
    output_policy : Optional[OutputPolicyOptions]
        Optional output policy options for the trace.
    run_completion_archive : Optional[Union[RunCompletionArchivePolicy, Literal[False]]]
        Optional run-completion archive policy (or ``False`` to explicitly opt out).
    **kwargs : Any
        Additional metadata or parameters for this trace.

    Yields
    ------
    Tracker
        The active tracker instance.
    """
    _warn_deprecated_global_wrapper(
        "consist.trace(...)",
        "tracker.trace(...) or scenario.trace(...)",
    )
    tr = _resolve_tracker(tracker)
    with tr.trace(
        name=name,
        adapter=adapter,
        identity_inputs=identity_inputs,
        output_policy=output_policy,
        run_completion_archive=run_completion_archive,
        **kwargs,
    ) as active:
        yield active


def current_tracker() -> "Tracker":
    """
    Retrieves the active `Tracker` instance from the global context.

    If no run is active, this function falls back to the default tracker (if set
    via `consist.use_tracker` or `consist.set_current_tracker`).

    Returns
    -------
    Tracker
        The `Tracker` instance currently active in the execution context.

    Raises
    ------
    RuntimeError
        If no `Tracker` is active in the current context and no default tracker
        has been configured.
    """
    try:
        return get_active_tracker()
    except RuntimeError:
        default = get_default_tracker()
        if default is None:
            raise RuntimeError(
                "No active Consist run and no default tracker configured. "
                "Use consist.set_current_tracker(tracker) or "
                "with consist.use_tracker(tracker): ..."
            ) from None
        return default


def resolve_artifact_path(
    artifact: Artifact,
    tracker: Optional[Tracker] = None,
    *,
    allow_recovery_roots: bool = True,
    verify_digest: bool = False,
    ignore_runtime_abs_path: bool = False,
) -> Optional[Path]:
    """Resolve an artifact to an existing local or recovered path."""
    return (tracker or current_tracker()).resolve_artifact_path(
        artifact,
        allow_recovery_roots=allow_recovery_roots,
        verify_digest=verify_digest,
        ignore_runtime_abs_path=ignore_runtime_abs_path,
    )


def inspect_artifact_path(
    artifact: Artifact,
    tracker: Optional[Tracker] = None,
    *,
    allow_recovery_roots: bool = True,
    verify_digest: bool = False,
    ignore_runtime_abs_path: bool = False,
) -> "ArtifactPathResolution":
    """Inspect how an artifact resolves without changing its location ledger."""
    return (tracker or current_tracker()).inspect_artifact_path(
        artifact,
        allow_recovery_roots=allow_recovery_roots,
        verify_digest=verify_digest,
        ignore_runtime_abs_path=ignore_runtime_abs_path,
    )


def storage_summary(
    tracker: Optional[Tracker] = None,
    *,
    parent_id: str | None = None,
    run_ids: Sequence[str] | None = None,
    year: int | None = None,
    model: str | None = None,
    group_by: Sequence["StorageGroupBy"] = ("model", "driver"),
    include_inputs: bool = False,
    expand_output_sets: bool = False,
) -> "StorageSummary":
    """Summarize persisted artifact size metadata."""
    return (tracker or current_tracker()).storage_summary(
        parent_id=parent_id,
        run_ids=run_ids,
        year=year,
        model=model,
        group_by=group_by,
        include_inputs=include_inputs,
        expand_output_sets=expand_output_sets,
    )


def current_run() -> Optional[Run]:
    """
    Return the active `Run` record if one is in progress, otherwise ``None``.

    A `Run` record contains metadata about the current execution, such as its
    unique ID, model name, and start time.
    """
    try:
        tracker = get_active_tracker()
    except RuntimeError:
        return None
    current_consist = tracker.current_consist
    return current_consist.run if current_consist else None


def current_consist() -> Optional[ConsistRecord]:
    """
    Return the active `ConsistRecord` if one is in progress, otherwise ``None``.

    The `ConsistRecord` is the internal state object that tracks the active
    run's inputs, outputs, and metadata during execution.
    """
    try:
        tracker = get_active_tracker()
    except RuntimeError:
        return None
    return tracker.current_consist


def _require_active_run_tracker() -> "Tracker":
    """
    Return the tracker for the current active run context.

    Raises
    ------
    RuntimeError
        If there is no active run context.
    """
    tracker = get_active_tracker()
    if tracker.current_consist is None:
        raise RuntimeError(
            "No active Consist run found. "
            "Ensure you are within a run or active scenario step."
        )
    return tracker


def output_dir(namespace: Optional[str] = None) -> Path:
    """
    Resolve the managed output directory for the active run context.

    Parameters
    ----------
    namespace : Optional[str], optional
        Optional relative subdirectory under the active run's managed output
        directory.

    Returns
    -------
    Path
        Absolute path to the managed output directory.

    Raises
    ------
    RuntimeError
        If called outside an active run context.
    """
    return RunContext(_require_active_run_tracker()).output_dir(namespace=namespace)


def output_path(key: str, ext: str = "parquet") -> Path:
    """
    Resolve a deterministic managed output path for the active run context.

    Parameters
    ----------
    key : str
        Artifact key used as the output filename stem.
    ext : str, default "parquet"
        File extension to append to the output filename.

    Returns
    -------
    Path
        Absolute managed output path for the current run.

    Raises
    ------
    RuntimeError
        If called outside an active run context.
    """
    return RunContext(_require_active_run_tracker()).output_path(key=key, ext=ext)


# --- Cache helpers ---


def cached_artifacts(direction: str = "output") -> Dict[str, Artifact]:
    """
    Returns hydrated cached artifacts for the active run, if any.

    Parameters
    ----------
    direction : str, default "output"
        "output" or "input".

    Returns
    -------
    Dict[str, Artifact]
        Mapping from artifact key to Artifact, or empty dict if no cache hit.
    """
    try:
        tracker = get_active_tracker()
    except RuntimeError:
        return {}
    return tracker.cached_artifacts(direction=direction)


def cached_output(key: Optional[str] = None) -> Optional[Artifact]:
    """
    Fetch a hydrated cached output artifact for the active run.

    Parameters
    ----------
    key : Optional[str]
        Specific artifact key to look up; defaults to the first available artifact.

    Returns
    -------
    Optional[Artifact]
        Cached artifact instance or ``None`` if no cache hit exists.
    """
    try:
        tracker = get_active_tracker()
    except RuntimeError:
        return None
    return tracker.cached_output(key=key)


def resolve_canonical_run_id(
    run_or_id: Run | str,
    *,
    max_depth: int = 100,
    tracker: Optional["Tracker"] = None,
) -> str:
    """
    Follow ``run.meta['cache_source']`` links to the root producer run ID.

    Parameters
    ----------
    run_or_id : Run | str
        Run instance or run identifier to resolve.
    max_depth : int, default 100
        Maximum number of ``cache_source`` hops to traverse.
    tracker : Optional[Tracker], optional
        Tracker instance to query. If omitted, resolves the active/default tracker.

    Returns
    -------
    str
        Canonical producer run identifier.
    """
    return _resolve_tracker(tracker).resolve_canonical_run_id(
        run_or_id, max_depth=max_depth
    )


def get_run_result(
    run_id: str,
    *,
    keys: Optional[Iterable[str]] = None,
    validate: Literal["lazy", "strict", "none"] = "lazy",
    resolve_canonical: bool = False,
    tracker: Optional["Tracker"] = None,
) -> RunResult:
    """
    Retrieve a historical run as a ``RunResult`` with selected outputs.

    Parameters
    ----------
    run_id : str
        Identifier of the historical run.
    keys : Optional[Iterable[str]], optional
        Optional output keys to include. If omitted, includes all outputs.
    validate : {"lazy", "strict", "none"}, default "lazy"
        Output validation policy forwarded to ``Tracker.get_run_result``.
    resolve_canonical : bool, default False
        When True, resolve ``run_id`` to the canonical producer run across
        cache-hit chains.
    tracker : Optional[Tracker], optional
        Tracker instance to query. If omitted, resolves the active/default tracker.

    Returns
    -------
    RunResult
        Historical run metadata plus selected outputs.
    """
    return _resolve_tracker(tracker).get_run_result(
        run_id,
        keys=keys,
        validate=validate,
        resolve_canonical=resolve_canonical,
    )


def get_coupler_snapshot(
    run_id: str,
    phase: CouplerSnapshotPhase = "post",
    *,
    must_exist: bool = False,
    tracker: Optional["Tracker"] = None,
) -> Dict[str, Artifact]:
    """
    Retrieve artifacts mapped by role_key for a given run_id and snapshot phase.
    """
    return _resolve_tracker(tracker).get_coupler_snapshot(
        run_id=run_id, phase=phase, must_exist=must_exist
    )


def diff_coupler_snapshots(
    left_run_id: str,
    right_run_id: str,
    *,
    left_phase: CouplerSnapshotPhase = "post",
    right_phase: CouplerSnapshotPhase = "post",
    tracker: Optional["Tracker"] = None,
) -> pd.DataFrame:
    """
    Compare two coupler snapshots and return differences as a DataFrame.
    """
    return _resolve_tracker(tracker).diff_coupler_snapshots(
        left_run_id=left_run_id,
        right_run_id=right_run_id,
        left_phase=left_phase,
        right_phase=right_phase,
    )


def materialize_run_outputs(
    run_id: str,
    *,
    target_root: str | Path,
    source_root: str | Path | None = None,
    keys: Sequence[str] | None = None,
    preserve_existing: bool = True,
    on_missing: Literal["warn", "raise"] = "warn",
    db_fallback: Literal["never", "if_ingested"] = "if_ingested",
    tracker: Optional["Tracker"] = None,
) -> "MaterializationResult":
    """
    Materialize the linked outputs of a historical run into a new root.

    This is the top-level convenience wrapper around
    ``Tracker.materialize_run_outputs(...)``. It restores historical bytes and
    returns the legacy aggregate ``MaterializationResult`` summary.

    Prefer ``hydrate_run_outputs(...)`` when you want a result keyed by output
    name, detached hydrated artifacts, or directly usable destination paths.

    Parameters
    ----------
    run_id : str
        Identifier of the run whose outputs should be restored.
    target_root : str | Path
        Destination root for rematerialized outputs.
    source_root : str | Path | None, optional
        Optional alternate source root for filesystem-backed recovery.
    keys : Sequence[str] | None, optional
        Optional subset of output keys to restore.
    preserve_existing : bool, default True
        If True, existing destinations are preserved and reported as skipped.
    on_missing : {"warn", "raise"}, default "warn"
        Missing-source handling policy forwarded to the tracker.
    db_fallback : {"never", "if_ingested"}, default "if_ingested"
        DB export fallback policy forwarded to the tracker.
    tracker : Optional[Tracker], optional
        Tracker instance to use. If omitted, resolves the active/default tracker.

    Returns
    -------
    MaterializationResult
        Structured materialization outcome for the selected run outputs.

    Examples
    --------
    >>> restored = consist.materialize_run_outputs(
    ...     "prior_run_id",
    ...     keys=["persons"],
    ...     target_root="restored",
    ... )
    >>> restored.materialized
    {'persons': '.../restored/.../persons.parquet'}
    """
    return _resolve_tracker(tracker).materialize_run_outputs(
        run_id,
        target_root=target_root,
        source_root=source_root,
        keys=keys,
        preserve_existing=preserve_existing,
        on_missing=on_missing,
        db_fallback=db_fallback,
    )


def resolve_run_output_paths(
    run_ids: Sequence[str],
    *,
    keys: Sequence[str] | None = None,
    existing_only: bool = False,
    tracker: Optional["Tracker"] = None,
) -> dict[str, dict[str, Path]]:
    """
    Resolve output artifact filesystem paths for multiple runs in bulk.

    Parameters
    ----------
    run_ids : Sequence[str]
        Run identifiers to inspect.
    keys : Sequence[str] | None, optional
        Optional subset of artifact keys to resolve per run.
    existing_only : bool, default False
        When True, omit paths that do not exist on disk.
    tracker : Optional[Tracker], optional
        Tracker instance to use. If omitted, resolves the active/default tracker.

    Returns
    -------
    dict[str, dict[str, Path]]
        Mapping from ``run_id`` to ``{artifact_key: resolved_path}``.
    """
    return _resolve_tracker(tracker).resolve_run_output_paths(
        run_ids,
        keys=keys,
        existing_only=existing_only,
    )


def hydrate_run_outputs(
    run_id: str,
    *,
    target_root: str | Path,
    source_root: str | Path | None = None,
    keys: Sequence[str] | None = None,
    preserve_existing: bool = True,
    on_missing: Literal["warn", "raise"] = "warn",
    db_fallback: Literal["never", "if_ingested"] = "if_ingested",
    tracker: Optional["Tracker"] = None,
) -> "HydratedRunOutputsResult":
    """
    Hydrate the linked outputs of a historical run into a new root.

    This is the higher-level historical recovery helper. It performs the same
    physical copy/export work as ``materialize_run_outputs(...)`` but returns a
    keyed result with detached artifacts, destination paths, statuses, and
    resolvability information for each requested output.

    Parameters
    ----------
    run_id : str
        Identifier of the run whose outputs should be restored.
    target_root : str | Path
        Destination root for hydrated outputs.
    source_root : str | Path | None, optional
        Optional alternate source root for filesystem-backed recovery.
    keys : Sequence[str] | None, optional
        Optional subset of output keys to restore.
    preserve_existing : bool, default True
        If True, existing destinations are preserved and reported as reusable.
    on_missing : {"warn", "raise"}, default "warn"
        Missing-source handling policy forwarded to the tracker.
    db_fallback : {"never", "if_ingested"}, default "if_ingested"
        DB export fallback policy forwarded to the tracker.
    tracker : Optional[Tracker], optional
        Tracker instance to use. If omitted, resolves the active/default tracker.

    Returns
    -------
    HydratedRunOutputsResult
        Keyed hydration outcome for the selected run outputs. Each detached
        returned artifact preserves the canonical fingerprint surface on
        ``artifact.digest``.

    Examples
    --------
    >>> hydrated = consist.hydrate_run_outputs(
    ...     "prior_run_id",
    ...     keys=["persons"],
    ...     target_root="restored",
    ... )
    >>> hydrated["persons"].status
    'materialized_from_filesystem'
    >>> hydrated["persons"].artifact.as_path()
    PosixPath('.../restored/.../persons.parquet')
    """
    return _resolve_tracker(tracker).hydrate_run_outputs(
        run_id,
        target_root=target_root,
        source_root=source_root,
        keys=keys,
        preserve_existing=preserve_existing,
        on_missing=on_missing,
        db_fallback=db_fallback,
    )


def hydrate_run_outputs_to_destinations(
    run_id: str,
    *,
    destinations_by_key: Mapping[str, str | Path],
    source_root: str | Path | None = None,
    preserve_existing: bool = True,
    on_missing: Literal["warn", "raise"] = "warn",
    db_fallback: Literal["never", "if_ingested"] = "if_ingested",
    tracker: Optional["Tracker"] = None,
) -> "HydratedRunOutputsResult":
    """Hydrate selected historical outputs to caller-chosen destinations.

    ``destinations_by_key`` is the complete requested output set: each key is
    restored exactly to its corresponding path. Destinations must be under the
    tracker's run directory or configured mount roots unless external paths are
    enabled on the tracker. The returned keyed result can describe a mixture of
    successful, preserved, and unavailable outputs.

    Parameters
    ----------
    run_id : str
        Identifier of the historical run whose outputs should be restored.
    destinations_by_key : Mapping[str, str | Path]
        Exact destination path for each requested output key.
    source_root : str | Path | None, optional
        Optional alternate source root for filesystem-backed recovery.
    preserve_existing : bool, default True
        If True, existing destinations are preserved and reported as reusable.
    on_missing : {"warn", "raise"}, default "warn"
        Missing-source handling policy forwarded to the tracker.
    db_fallback : {"never", "if_ingested"}, default "if_ingested"
        DB export fallback policy forwarded to the tracker.
    tracker : Optional[Tracker], optional
        Tracker instance to use. If omitted, resolves the active/default tracker.

    Returns
    -------
    HydratedRunOutputsResult
        Keyed hydration outcome for the requested outputs.
    """
    return _resolve_tracker(tracker).hydrate_run_outputs_to_destinations(
        run_id,
        destinations_by_key=destinations_by_key,
        source_root=source_root,
        preserve_existing=preserve_existing,
        on_missing=on_missing,
        db_fallback=db_fallback,
    )


def stage_artifact(
    artifact: Artifact,
    *,
    destination: str | Path,
    overwrite: bool = False,
    mode: Literal["copy", "hardlink", "symlink"] = "copy",
    validate_content_hash: Literal["never", "if-present", "always"] = "if-present",
    allow_external_paths: Optional[bool] = None,
    tracker: Optional["Tracker"] = None,
) -> "StagedInput":
    """
    Stage a single artifact to a requested filesystem destination.

    This is the low-level convenience wrapper for canonical input staging. It
    copies the artifact bytes into the requested destination, preserving
    existing identical content when possible and returning a detached staged
    artifact view for immediate reuse.

    Prefer ``ExecutionOptions(input_materialization="requested",
    input_paths={...})`` on ``run(...)`` or ``ScenarioContext.run(...)`` when
    the goal is to prepare declared inputs for one execution. Use this helper
    when you need the same staging behavior outside a run lifecycle.
    """
    return _resolve_tracker(tracker).stage_artifact(
        artifact,
        destination=destination,
        mode=mode,
        overwrite=overwrite,
        validate_content_hash=validate_content_hash,
        allow_external_paths=allow_external_paths,
    )


def materialize_artifact(
    artifact: Artifact,
    *,
    target_root: str | Path,
    source_root: str | Path | None = None,
    preserve_existing: bool = True,
    on_missing: Literal["warn", "raise"] = "warn",
    validate_content_hash: Literal["never", "if-present", "always"] = "if-present",
    allow_external_paths: Optional[bool] = None,
    scheme_prefixes: Optional[Mapping[str, Union[str, Path]]] = None,
    tracker: Optional["Tracker"] = None,
) -> "MaterializedArtifact":
    """
    Materialize one tracked artifact under a target root.

    Use this helper when you already have an artifact object and need its bytes
    restored into a fresh workspace root. For known historical run outputs,
    prefer ``hydrate_run_outputs(...)``.
    """
    return _resolve_tracker(tracker).materialize_artifact(
        artifact,
        target_root=target_root,
        source_root=source_root,
        preserve_existing=preserve_existing,
        on_missing=on_missing,
        validate_content_hash=validate_content_hash,
        allow_external_paths=allow_external_paths,
        scheme_prefixes=scheme_prefixes,
    )


def ensure_local_path(
    artifact: Artifact,
    *,
    tracker: Optional["Tracker"] = None,
    target_root: Optional[Path | str] = None,
    source_root: Optional[Path | str] = None,
    on_missing: Literal["warn", "raise"] = "warn",
) -> Optional[Path]:
    """
    Ensure a tracked artifact exists locally on disk and return its ``Path``.

    Returns the existing local path if already present on disk, or attempts
    recovery/materialization via ``tracker`` (or ``artifact.tracker``) and
    returns the materialized ``Path`` (or ``None`` if unrecoverable and
    ``on_missing="warn"``).
    """
    return artifact.ensure_local_path(
        tracker=tracker,
        target_root=target_root,
        source_root=source_root,
        on_missing=on_missing,
    )


def stage_inputs(
    inputs_by_key: Mapping[str, Artifact],
    *,
    destinations_by_key: Mapping[str, str | Path],
    overwrite: bool = False,
    mode: Literal["copy", "hardlink", "symlink"] = "copy",
    validate_content_hash: Literal["never", "if-present", "always"] = "if-present",
    allow_external_paths: Optional[bool] = None,
    tracker: Optional["Tracker"] = None,
) -> "StagedInputsResult":
    """
    Stage multiple keyed artifacts to explicitly requested filesystem paths.

    Keys must match the input artifact mapping keys. The returned result is
    keyed in the same order as ``destinations_by_key``.

    Prefer run-level requested input materialization for standard workflow
    code. Use this helper when you already have resolved artifacts and need to
    stage them before or outside normal run execution.
    """
    return _resolve_tracker(tracker).stage_inputs(
        inputs_by_key,
        destinations_by_key=destinations_by_key,
        mode=mode,
        overwrite=overwrite,
        validate_content_hash=validate_content_hash,
        allow_external_paths=allow_external_paths,
    )


def set_artifact_recovery_roots(
    artifact: Artifact,
    roots: str | Path | Sequence[str | Path],
    *,
    append: bool = False,
    tracker: Optional["Tracker"] = None,
) -> Artifact:
    """
    Persist ordered advisory recovery roots for an artifact.

    These roots are probed after per-call overrides and historical run/mount
    locations when rematerializing historical outputs or hydrating cache-hit
    outputs. Use this when a workflow promotes bytes into a stable archive root
    but you want to keep ``uri`` as the canonical logical location.

    Parameters
    ----------
    artifact : Artifact
        Artifact whose recovery metadata should be updated.
    roots : str | Path | Sequence[str | Path]
        One or more filesystem roots. The artifact's URI-relative layout is
        preserved beneath each root.
    append : bool, default False
        If True, append unique roots after existing ones. If False, replace the
        existing list. Passing an empty sequence clears ``recovery_roots``.
    tracker : Tracker | None, optional
        Tracker used for persistence. If omitted, resolves the active/default
        tracker.

    Returns
    -------
    Artifact
        The supplied artifact with refreshed in-memory recovery metadata.
    """
    return _resolve_tracker(tracker).set_artifact_recovery_roots(
        artifact, roots, append=append
    )


def register_artifact_recovery_copy(
    artifact: Artifact,
    recovery_root: str | Path,
    *,
    verify: bool = True,
    content_hash: str | None = None,
    source_root: str | Path | None = None,
    append: bool = True,
    tracker: Optional["Tracker"] = None,
) -> "ArtifactRecoveryCopyRegistration":
    """Verify and register an externally copied artifact recovery location.

    Parameters
    ----------
    artifact : Artifact
        Artifact represented by an existing recovery copy.
    recovery_root : str | Path
        Root containing the artifact at its URI-relative path.
    verify : bool, default True
        Whether to verify the copy's full-file SHA-256 digest.
    content_hash : str | None, optional
        Expected SHA-256 digest, taking precedence over ``artifact.digest``.
    source_root : str | Path | None, optional
        Optional root containing the unpromoted source file at its URI-relative
        path, hashed only when ``verify=True``, ``content_hash is None``, and
        ``artifact`` lacks a verifiable full digest.
    append : bool, default True
        Whether to append rather than replace recovery-root metadata.
    tracker : Tracker | None, optional
        Tracker used for validation and persistence.

    Returns
    -------
    ArtifactRecoveryCopyRegistration
        Per-artifact verification and metadata-persistence outcome.

    Notes
    -----
    This function never copies bytes. Directory artifacts and HDF5 child tables
    are deliberately blocked until they have an independent recovery contract.
    """
    if source_root is None:
        return _resolve_tracker(tracker).register_artifact_recovery_copy(
            artifact,
            recovery_root,
            verify=verify,
            content_hash=content_hash,
            append=append,
        )
    return _resolve_tracker(tracker).register_artifact_recovery_copy(
        artifact,
        recovery_root,
        verify=verify,
        content_hash=content_hash,
        source_root=source_root,
        append=append,
    )


def register_run_output_recovery_copies(
    run_id: str,
    recovery_root: str | Path,
    *,
    keys: Sequence[str] | None = None,
    verify: bool = True,
    append: bool = True,
    content_hashes: Mapping[str, str] | None = None,
    source_root: str | Path | None = None,
    tracker: Optional["Tracker"] = None,
) -> "RunOutputRecoveryCopiesRegistration":
    """Verify and register existing recovery copies for run outputs.

    Parameters
    ----------
    run_id : str
        Completed run whose outputs are being registered.
    recovery_root : str | Path
        Root containing URI-relative recovery copies.
    keys : sequence of str | None, optional
        Outputs to register; ``None`` selects all outputs.
    verify : bool, default True
        Whether selected copies require a matching full-file hash.
    append : bool, default True
        Whether successful registrations append recovery-root metadata.
    content_hashes : mapping of str to str | None, optional
        Optional per-key SHA-256 proofs for artifacts without full hashes.
    source_root : str | Path | None, optional
        Optional root containing unpromoted source files at their URI-relative
        paths, hashed only for outputs without ``content_hashes[key]`` or a
        verifiable full digest when ``verify=True``.
    tracker : Tracker | None, optional
        Tracker used for validation and persistence.

    Returns
    -------
    RunOutputRecoveryCopiesRegistration
        Mapping-style result with one registration outcome per selected key.

    Raises
    ------
    KeyError
        If requested output or content-hash keys are unknown.
    """
    if source_root is None:
        return _resolve_tracker(tracker).register_run_output_recovery_copies(
            run_id,
            recovery_root,
            keys=keys,
            verify=verify,
            append=append,
            content_hashes=content_hashes,
        )
    return _resolve_tracker(tracker).register_run_output_recovery_copies(
        run_id,
        recovery_root,
        keys=keys,
        verify=verify,
        append=append,
        content_hashes=content_hashes,
        source_root=source_root,
    )


def archive_artifact(
    artifact: Artifact,
    archive_root: str | Path,
    *,
    mode: Literal["copy", "move"] = "copy",
    append: bool = True,
    tracker: Optional["Tracker"] = None,
) -> Path:
    """Archive an artifact into a stable recovery root and register it.

    Parameters
    ----------
    artifact : Artifact
        Artifact whose bytes will be copied or moved.
    archive_root : str | Path
        Root below which its URI-relative layout is recreated.
    mode : {"copy", "move"}, default "copy"
        Filesystem operation used when the destination is absent.
    append : bool, default True
        Whether to append ``archive_root`` to recovery-root metadata.
    tracker : Tracker | None, optional
        Tracker that owns the artifact and metadata database.

    Returns
    -------
    Path
        Archive destination containing the artifact bytes.
    """
    return _resolve_tracker(tracker).archive_artifact(
        artifact,
        archive_root,
        mode=mode,
        append=append,
    )


def evict_artifact(
    artifact: Artifact,
    *,
    path: Optional[str | Path] = None,
    scratch_path: Optional[str | Path] = None,
    tracker: Optional["Tracker"] = None,
) -> Path:
    """Safely evict a verified local scratch copy when an archive or ingested table survives."""
    return _resolve_tracker(tracker).evict_artifact(
        artifact, path=path, scratch_path=scratch_path
    )


def archive_run_outputs(
    run_id: str,
    archive_root: str | Path,
    *,
    keys: Sequence[str] | None = None,
    mode: Literal["copy", "move"] = "copy",
    append: bool = True,
    tracker: Optional["Tracker"] = None,
) -> ArchivedOutputs:
    """Archive selected historical run outputs into a recovery root.

    Parameters
    ----------
    run_id : str
        Completed run whose outputs should be archived.
    archive_root : str | Path
        Root below which URI-relative output paths are recreated.
    keys : sequence of str | None, optional
        Output keys to archive; ``None`` selects all outputs.
    mode : {"copy", "move"}, default "copy"
        Filesystem operation used for each output.
    append : bool, default True
        Whether to append the root to recovery-root metadata.
    tracker : Tracker | None, optional
        Tracker that owns the historical run.

    Returns
    -------
    ArchivedOutputs
        Read-only key-to-path mapping plus refreshed output artifacts.

    Notes
    -----
    Manifest-backed OutputSets are archived as one validated logical recovery
    unit. Use :func:`archive_run_output_files` for no-overwrite, per-key report
    semantics for regular files.
    """
    return _resolve_tracker(tracker).archive_run_outputs(
        run_id,
        archive_root,
        keys=keys,
        mode=mode,
        append=append,
    )


def archive_run_output_files(
    run_id: str,
    recovery_root: str | Path,
    *,
    keys: Sequence[str] | None = None,
    preserve_existing: bool = True,
    verify: bool = True,
    append: bool = True,
    tracker: Optional["Tracker"] = None,
) -> "ArchivedRunOutputFilesReport":
    """Archive regular run-output files with per-key copy and metadata status.

    Parameters
    ----------
    run_id : str
        Completed run whose regular output files should be archived.
    recovery_root : str | Path
        Root below which canonical URI-relative paths are created.
    keys : sequence of str | None, optional
        Output keys to archive; ``None`` selects all outputs.
    preserve_existing : bool, default True
        Whether a matching existing target may be retained.
    verify : bool, default True
        Whether copied or retained files require full-hash verification.
    append : bool, default True
        Whether successful registrations append recovery-root metadata.
    tracker : Tracker | None, optional
        Tracker that owns the historical run.

    Returns
    -------
    ArchivedRunOutputFilesReport
        Mapping-style per-key copy, verification, and metadata results.

    Raises
    ------
    KeyError
        If a requested output key is unknown, before target mutation.

    Notes
    -----
    This file-only helper never overwrites a target. ``complete`` is an
    invocation result, not a durable archive-workflow state claim.
    """
    return _resolve_tracker(tracker).archive_run_output_files(
        run_id,
        recovery_root,
        keys=keys,
        preserve_existing=preserve_existing,
        verify=verify,
        append=append,
    )


def archive_current_run_outputs(
    archive_root: str | Path,
    *,
    keys: Sequence[str] | None = None,
    mode: Literal["copy", "move"] = "copy",
    append: bool = True,
    tracker: Optional["Tracker"] = None,
) -> ArchivedOutputs:
    """Archive outputs for the current active run using legacy semantics.

    Parameters
    ----------
    archive_root : str | Path
        Root below which URI-relative output paths are recreated.
    keys : sequence of str | None, optional
        Output keys to archive; ``None`` selects all active-run outputs.
    mode : {"copy", "move"}, default "copy"
        Filesystem operation used for each output.
    append : bool, default True
        Whether to append the root to recovery-root metadata.
    tracker : Tracker | None, optional
        Tracker that owns the active run context.

    Returns
    -------
    ArchivedOutputs
        Read-only key-to-path mapping plus refreshed output artifacts.

    Raises
    ------
    RuntimeError
        If no run is active in the supplied tracker context.
    """
    return _resolve_tracker(tracker).archive_current_run_outputs(
        archive_root,
        keys=keys,
        mode=mode,
        append=append,
    )


def get_artifact(
    run_id: str,
    key: Optional[str] = None,
    key_contains: Optional[str] = None,
    direction: str = "output",
) -> Optional[Artifact]:
    """
    Retrieve a single artifact from a historical run.

    Parameters
    ----------
    run_id : str
        Identifier of the run that produced the artifact.
    key : Optional[str], optional
        Exact artifact key to match.
    key_contains : Optional[str], optional
        Substring filter for artifact keys.
    direction : str, default "output"
        Either "input" or "output".

    Returns
    -------
    Optional[Artifact]
        Matching artifact or ``None`` if not found.
    """
    return current_tracker().get_run_artifact(
        run_id, key=key, key_contains=key_contains, direction=direction
    )


def register_artifact_facet_parser(
    prefix: str,
    parser_fn: Callable[[str], Optional[Any]],
    *,
    tracker: Optional["Tracker"] = None,
) -> None:
    """
    Register a key-prefix parser for deriving artifact facets at log time.

    The parser is invoked when logging an artifact without an explicit ``facet=``.
    """
    _resolve_tracker(tracker).register_artifact_facet_parser(prefix, parser_fn)


# --- Proxy Functions ---


def log_artifact(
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
    facet: Optional[Any] = None,
    facet_schema_version: Optional[Union[str, int]] = None,
    facet_index: bool = False,
    *,
    enabled: bool = True,
    **meta,
) -> ArtifactLike:
    """
    Logs an artifact (file or data reference) to the currently active run.

    This function is a convenient proxy to `consist.core.tracker.Tracker.log_artifact`.
    It automatically links the artifact to the current run context, handles path
    virtualization, and performs lineage discovery.

    Parameters
    ----------
    path : ArtifactRef
        A file path (str/Path) or an existing `Artifact` reference to be logged.
    key : Optional[str], optional
        A semantic, human-readable name for the artifact (e.g., "households").
        Required if `path` is a path-like (str/Path).
    direction : str, default "output"
        Specifies whether the artifact is an "input" or "output" for the
        current run. Defaults to "output".
    schema : Optional[Type[BaseModel]], optional
        An optional Pydantic/SQLModel class that names the artifact's logical schema.
        Its name will be stored in artifact metadata. This tags metadata; it
        does not validate file contents by default.
    strict_schema : bool, default False
        Whether a schema tag should also mark the artifact as strict for
        validation workflows. Schema tagging itself is non-strict by default.
    driver : Optional[str], optional
        Explicitly specify the driver (e.g., 'h5_table').
        If None, the driver is inferred from the file extension.
    content_hash : Optional[str | Digest], optional
        Precomputed artifact fingerprint to use instead of hashing the path on
        disk. When provided, Consist stores it on ``artifact.digest``.
    force_hash_override : bool, default False
        If True, overwrite an existing artifact hash when it differs from
        `content_hash`. By default, mismatched overrides are ignored with a warning.
    validate_content_hash : bool, default False
        If True, verify `content_hash` against the on-disk data and raise on mismatch.
    reuse_if_unchanged : bool, default False
        Deprecated for outputs. Consist always creates a fresh output artifact row;
        identical bytes are deduplicated via `artifact.content_id`. Setting this on
        outputs emits a warning and does not reuse prior rows. Input-side behavior is
        unaffected.
    reuse_scope : {"same_uri", "any_uri"}, default "same_uri"
        Deprecated for outputs. `any_uri` is ignored for outputs; content identity
        (`content_id`) governs deduplication. Input-side behavior is unaffected.
    parent_artifact_id : uuid.UUID | None, optional
        Canonical parent artifact relation for child/member artifacts.
    facet : Optional[Any], optional
        Optional artifact-level facet payload (dict or Pydantic model).
    facet_schema_version : Optional[Union[str, int]], optional
        Optional schema version for artifact facet compatibility.
    facet_index : bool, default False
        If True, flatten scalar facet values for fast artifact querying.
    enabled : bool, default True
        If False, returns a noop artifact object without requiring an active run.
    **meta : Any
        Additional key-value pairs to store in the artifact's flexible `meta` field.
        ``recovery_roots`` may be supplied here and will be normalized to an
        ordered list of absolute filesystem roots.

    Returns
    -------
    Artifact
        The created or updated `Artifact` object.

    Raises
    ------
    RuntimeError
        If called outside an active run context.
    ValueError
        If `key` is not provided when `path` is a path-like (str/Path).
    """
    _require_enabled(enabled, "consist.log_artifact")
    return get_active_tracker().log_artifact(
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
        facet=facet,
        facet_schema_version=facet_schema_version,
        facet_index=facet_index,
        **meta,
    )


def log_artifacts(
    outputs: Mapping[str, ArtifactRef],
    *,
    direction: str = "output",
    driver: Optional[str] = None,
    metadata_by_key: Optional[Mapping[str, Dict[str, Any]]] = None,
    facets_by_key: Optional[Mapping[str, Any]] = None,
    facet_schema_versions_by_key: Optional[Mapping[str, Union[str, int]]] = None,
    facet_index: bool = False,
    reuse_if_unchanged: bool = False,
    reuse_scope: Literal["same_uri", "any_uri"] = "same_uri",
    enabled: bool = True,
    **shared_meta: Any,
) -> Mapping[str, ArtifactLike]:
    """
    Log multiple artifacts in a single call for efficiency.

    This function is a convenient proxy to `consist.core.tracker.Tracker.log_artifacts`.
    It logs a batch of related artifacts with optional per-key metadata customization.

    Parameters
    ----------
    outputs : Mapping[str, ArtifactRef]
        Mapping of key -> path/Artifact to log. Keys must be strings and explicitly
        chosen by the caller (not inferred from filenames).
    direction : str, default "output"
        "input" or "output" for the current run context.
    driver : Optional[str], optional
        Explicitly specify driver for all artifacts. If None, inferred from file extension.
    metadata_by_key : Optional[Mapping[str, Dict[str, Any]]], optional
        Per-key metadata overrides applied on top of shared metadata.
    facets_by_key : Optional[Mapping[str, Any]], optional
        Per-key artifact facet payloads.
    facet_schema_versions_by_key : Optional[Mapping[str, Union[str, int]]], optional
        Optional per-key schema versions for artifact facets.
    facet_index : bool, default False
        Whether to index scalar artifact facet fields in ``artifact_kv``.
    reuse_if_unchanged : bool, default False
        Deprecated for outputs. Batch output logging still creates a fresh artifact
        row per call; identical bytes are deduplicated via ``artifact.content_id``.
        Setting this on outputs emits a warning and does not reuse prior rows.
        Input-side behavior is unaffected.
    reuse_scope : {"same_uri", "any_uri"}, default "same_uri"
        Deprecated for outputs. ``any_uri`` is ignored for outputs; deduplication is
        governed by ``content_id`` instead. Input-side behavior is unaffected.
    enabled : bool, default True
        If False, returns noop artifact objects without requiring an active run.
    **shared_meta : Any
        Metadata key-value pairs applied to ALL logged artifacts.

    Returns
    -------
    Mapping[str, ArtifactLike]
        Mapping of key -> logged Artifact-like objects.

    Raises
    ------
    RuntimeError
        If called outside an active run context.
    ValueError
        If metadata_by_key contains keys not in outputs, or if any value is None.
    TypeError
        If mapping keys are not strings.

    Examples
    --------
    Log multiple outputs with shared metadata:
    ```python
    artifacts = consist.log_artifacts(
        {
            "persons": "results/persons.parquet",
            "households": "results/households.parquet",
            "jobs": "results/jobs.parquet"
        },
        year=2030,
        scenario="base"
    )
    # All three artifacts get year=2030 and scenario="base"
    ```

    Mix shared and per-key metadata:
    ```python
    artifacts = consist.log_artifacts(
        {
            "persons": "output/persons.parquet",
            "households": "output/households.parquet"
        },
        metadata_by_key={
            "households": {"role": "primary_unit", "weight": 1.0}
        },
        dataset_version="v2",
        simulation_id="run_001"
    )
    # persons gets: dataset_version="v2", simulation_id="run_001"
    # households gets: dataset_version="v2", simulation_id="run_001",
    #                  role="primary_unit", weight=1.0
    ```
    """
    _require_enabled(enabled, "consist.log_artifacts")
    return get_active_tracker().log_artifacts(
        outputs,
        direction=direction,
        driver=driver,
        metadata_by_key=metadata_by_key,
        facets_by_key=facets_by_key,
        facet_schema_versions_by_key=facet_schema_versions_by_key,
        facet_index=facet_index,
        reuse_if_unchanged=reuse_if_unchanged,
        reuse_scope=reuse_scope,
        **shared_meta,
    )


def log_input(
    path: ArtifactRef,
    key: Optional[str] = None,
    *,
    schema: Optional[Type[BaseModel]] = None,
    driver: Optional[str] = None,
    member: Optional[str] = None,
    content_hash: Optional[str | Digest] = None,
    digest: Optional[Digest] = None,
    force_hash_override: bool = False,
    validate_content_hash: bool = False,
    facet: Optional[Any] = None,
    facet_schema_version: Optional[Union[str, int]] = None,
    facet_index: bool = False,
    enabled: bool = True,
    **meta,
) -> ArtifactLike:
    """
    Log an input artifact to the active run.

    An input artifact represents a data source that the current run reads from.
    Logging it creates a lineage link, allowing Consist to track which versions
    of data produced which results.

    Parameters
    ----------
    path : ArtifactRef
        File path (str/Path) or an existing `Artifact` object.
    key : Optional[str]
        Semantic name for the artifact (e.g. "raw_households"). Required if `path`
        is a file path.
    schema : Optional[Type[BaseModel]]
        Optional Pydantic/SQLModel class defining the data structure.
    driver : Optional[str]
        Explicit format driver (e.g. "parquet"). Inferred from extension if None.
    content_hash : Optional[str | Digest]
        Precomputed artifact fingerprint to avoid re-hashing large files. When
        provided, Consist stores it on ``artifact.digest``.
    force_hash_override : bool, default False
        Overwrite existing hash in the database if different from `content_hash`.
    validate_content_hash : bool, default False
        Re-hash the file on disk to ensure it matches the provided `content_hash`.
    facet : Optional[Any], optional
        Optional artifact-level facet payload.
    facet_schema_version : Optional[Union[str, int]], optional
        Optional facet schema version.
    facet_index : bool, default False
        Whether to index scalar facet fields for querying.
    enabled : bool, default True
        If False, returns a dummy artifact object for disconnected execution.
    **meta : Any
        Additional metadata fields to store with the artifact.

    Returns
    -------
    ArtifactLike
        The logged artifact reference.
    """
    return log_artifact(
        path=path,
        key=key,
        direction="input",
        schema=schema,
        driver=driver,
        member=member,
        content_hash=content_hash,
        digest=digest,
        force_hash_override=force_hash_override,
        validate_content_hash=validate_content_hash,
        facet=facet,
        facet_schema_version=facet_schema_version,
        facet_index=facet_index,
        enabled=enabled,
        **meta,
    )


def log_output(
    path: ArtifactRef,
    key: Optional[str] = None,
    *,
    artifact_kind: Literal["file", "directory"] = "file",
    schema: Optional[Type[BaseModel]] = None,
    driver: Optional[str] = None,
    member: Optional[str] = None,
    content_hash: Optional[str | Digest] = None,
    digest: Optional[Digest] = None,
    force_hash_override: bool = False,
    validate_content_hash: bool = False,
    reuse_if_unchanged: bool = False,
    reuse_scope: Literal["same_uri", "any_uri"] = "same_uri",
    facet: Optional[Any] = None,
    facet_schema_version: Optional[Union[str, int]] = None,
    facet_index: bool = False,
    enabled: bool = True,
    **meta,
) -> ArtifactLike:
    """
    Log an output artifact produced by the current run.

    Parameters
    ----------
    path : ArtifactRef
        File path (str/Path) or an existing `Artifact` object.
    key : Optional[str]
        Semantic name for the artifact (e.g. "processed_results"). Required if `path`
        is a file path.
    artifact_kind : {"file", "directory"}, default "file"
        Declare an immutable directory artifact with a complete persisted tree
        manifest. The artifact retains its content driver (for example,
        ``"zarr"``) for loading and type narrowing.
    schema : Optional[Type[BaseModel]]
        Optional Pydantic/SQLModel class defining the data structure.
    driver : Optional[str]
        Explicit format driver (e.g. "parquet"). Inferred from extension if None.
    content_hash : Optional[str | Digest]
        Precomputed artifact fingerprint to avoid re-hashing large files. When
        provided, Consist stores it on ``artifact.digest``.
    force_hash_override : bool, default False
        Overwrite existing hash in the database if different from `content_hash`.
    validate_content_hash : bool, default False
        Re-hash the file on disk to ensure it matches the provided `content_hash`.
    reuse_if_unchanged : bool, default False
        Deprecated for outputs. A fresh output artifact row is always created; identical
        bytes share `content_id`. Setting this emits a warning and does not reuse prior rows.
    reuse_scope : {"same_uri", "any_uri"}, default "same_uri"
        Deprecated for outputs. `any_uri` is ignored; deduplication is by `content_id`.
    facet : Optional[Any], optional
        Optional artifact-level facet payload.
    facet_schema_version : Optional[Union[str, int]], optional
        Optional facet schema version.
    facet_index : bool, default False
        Whether to index scalar facet fields for querying.
    enabled : bool, default True
        If False, returns a dummy artifact object.
    **meta : Any
        Additional metadata fields to store.

    Returns
    -------
    ArtifactLike
        The logged artifact reference.
    """
    if artifact_kind not in {"file", "directory"}:
        raise ValueError("artifact_kind must be 'file' or 'directory'.")
    if artifact_kind == "directory" and enabled:
        return get_active_tracker().log_output(
            path,
            key=key,
            artifact_kind=artifact_kind,
            schema=schema,
            driver=driver,
            member=member,
            content_hash=content_hash,
            digest=digest,
            force_hash_override=force_hash_override,
            validate_content_hash=validate_content_hash,
            reuse_if_unchanged=reuse_if_unchanged,
            reuse_scope=reuse_scope,
            facet=facet,
            facet_schema_version=facet_schema_version,
            facet_index=facet_index,
            **meta,
        )
    return log_artifact(
        path=path,
        key=key,
        direction="output",
        schema=schema,
        driver=driver,
        member=member,
        content_hash=content_hash,
        digest=digest,
        force_hash_override=force_hash_override,
        validate_content_hash=validate_content_hash,
        reuse_if_unchanged=reuse_if_unchanged,
        reuse_scope=reuse_scope,
        facet=facet,
        facet_schema_version=facet_schema_version,
        facet_index=facet_index,
        enabled=enabled,
        **meta,
    )


def ingest(
    artifact: Artifact,
    data: Optional[Union[Iterable[Dict[str, Any]], Any]] = None,
    schema: Optional[Type[BaseModel]] = None,
    run: Optional[Run] = None,
) -> Any:
    """
    Ingests data associated with an `Artifact` into the active run's database.

    This function is a convenient proxy to `consist.core.tracker.Tracker.ingest`.
    It materializes data into the DuckDB, leveraging `dlt` for efficient loading
    and injecting provenance information. This is part of the "Hot Data Strategy".

    Parameters
    ----------
    artifact : Artifact
        The artifact object representing the data being ingested.
    data : Optional[Union[Iterable[Dict[str, Any]], Any]], optional
        The data to ingest. Can be an iterable of dictionaries (rows), a file path
        (str or Path), a Pandas DataFrame, or any other data type that `dlt`
        can handle. If `None`, Consist attempts to read the data directly
        from the artifact's resolved file path.
    schema : Optional[Type[BaseModel]], optional
        An optional Pydantic/SQLModel class that defines the expected schema for the ingested data.
        If provided, `dlt` will use this for strict validation and schema inference.
    run : Optional[Run], optional
        The `Run` context for ingestion. If provided, the data will be tagged with
        this run's ID (Offline Mode). If `None`, it defaults to the currently active run (Online Mode).

    Returns
    -------
    Any
        The result information from the underlying `dlt` ingestion process.

    Raises
    ------
    RuntimeError
        If no database is configured for the active `Tracker` or if `ingest` is
        called outside of an active run context.
    Exception
        Any exception raised by the underlying `dlt` ingestion process.
    """
    return get_active_tracker().ingest(
        artifact=artifact, data=data, schema=schema, run=run
    )


def canonicalize_gtfs(
    feed_paths: Sequence[Union[str, Path]],
    *,
    service_date: Optional[Any] = None,
    feed_keys: Optional[Sequence[str]] = None,
    run: Optional[Run] = None,
    run_id: Optional[str] = None,
    key: str = GTFS_BUNDLE_SOURCE_KEY,
    ingest: bool = True,
    profile_schema: bool = False,
    log_sources: bool = True,
    tracker: Optional["Tracker"] = None,
) -> GtfsCanonicalizationResult:
    """
    Canonicalize GTFS feeds with tracker-managed provenance and ingestion.

    This is a convenience proxy to :meth:`Tracker.canonicalize_gtfs`.
    """
    return _resolve_tracker(tracker).canonicalize_gtfs(
        feed_paths,
        service_date=service_date,
        feed_keys=feed_keys,
        run=run,
        run_id=run_id,
        key=key,
        ingest=ingest,
        profile_schema=profile_schema,
        log_sources=log_sources,
    )


def log_dataframe(
    df: pd.DataFrame,
    key: str,
    schema: Optional[Type[BaseModel]] = None,
    direction: str = "output",
    tracker: Optional["Tracker"] = None,
    path: Optional[Union[str, Path]] = None,
    driver: Optional[str] = None,
    meta: Optional[Dict[str, Any]] = None,
    parent_artifact_id: Optional[uuid.UUID] = None,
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
    schema : Optional[Type[BaseModel]], optional
        Schema used for ingestion, if provided.
    direction : str, default "output"
        Artifact direction relative to the run.
    tracker : Optional[Tracker], optional
        Tracker instance to use; defaults to the active tracker.
        If None and no active run context exists, raises RuntimeError.
    path : Optional[Union[str, Path]], optional
        Output path; defaults to `<run_dir>/outputs/<run_subdir>/<key>.<driver>` for the
        active run as determined by the tracker's run subdir configuration.
    driver : Optional[str], optional
        File format driver (e.g., "parquet" or "csv").
    meta : Optional[Dict[str, Any]], optional
        Additional metadata for the artifact.
    parent_artifact_id : uuid.UUID | None, optional
        Canonical parent artifact relation for child/member artifacts.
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
    tr = tracker or current_tracker()
    # Resolve path and driver
    if path is None:
        base_dir = tr.run_artifact_dir()
        resolved_path = Path(base_dir) / f"{key}.{driver or 'parquet'}"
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
    art = tr.log_artifact(
        resolved_path,
        key=key,
        direction=direction,
        schema=schema,
        driver=inferred_driver,
        parent_artifact_id=parent_artifact_id,
        **meta_payload,
    )
    if schema is not None:
        tr.ingest(art, df, schema=schema)
    return art


def find_run(tracker: Optional["Tracker"] = None, **filters: Any) -> Optional[Run]:
    """
    Convenience proxy for ``Tracker.find_run``.

    Parameters
    ----------
    tracker : Optional[Tracker], optional
        Tracker instance to query; defaults to the active tracker.
    **filters : Any
        Filter values forwarded to ``Tracker.find_run``.

    Returns
    -------
    Optional[Run]
        Matching run or ``None`` when no match exists.
    """
    tr = tracker or current_tracker()
    return tr.find_run(**filters)


def find_runs(
    tracker: Optional["Tracker"] = None, **filters: Any
) -> Union[list[Run], Dict[Hashable, Run]]:
    """
    Convenience proxy for ``Tracker.find_runs``.

    Parameters
    ----------
    tracker : Optional[Tracker], optional
        Tracker instance to query; defaults to the active tracker.
    **filters : Any
        Filter values forwarded to ``Tracker.find_runs``. This includes
        workflow filters such as ``stage`` and ``phase`` and facet predicates
        via ``facet={...}``.

    Returns
    -------
    Union[list[Run], Dict[Hashable, Run]]
        Results returned by ``Tracker.find_runs``.
    """
    tr = tracker or current_tracker()
    return tr.find_runs(**filters)


def find_latest_run(tracker: Optional["Tracker"] = None, **filters: Any) -> Run:
    """
    Convenience proxy for ``Tracker.find_latest_run``.

    Parameters
    ----------
    tracker : Optional[Tracker], optional
        Tracker instance to query; defaults to the active tracker.
    **filters : Any
        Filter values forwarded to ``Tracker.find_latest_run``. This includes
        workflow filters such as ``stage`` and ``phase`` and facet predicates
        via ``facet={...}``.

    Returns
    -------
    Run
        The latest matching run.
    """
    tr = tracker or current_tracker()
    return tr.find_latest_run(**filters)


def find_matching_runs(
    tracker: Optional["Tracker"] = None, **filters: Any
) -> list[Run]:
    """
    Convenience proxy for ``Tracker.find_matching_runs``.

    Parameters
    ----------
    tracker : Optional[Tracker], optional
        Tracker instance to query; defaults to the active tracker.
    **filters : Any
        Semantic filters forwarded to ``Tracker.find_matching_runs``.

    Returns
    -------
    list[Run]
        Matching runs in deterministic recency order.
    """
    tr = tracker or current_tracker()
    return tr.find_matching_runs(**filters)


def find_matching_run(
    tracker: Optional["Tracker"] = None, **filters: Any
) -> Optional[Run]:
    """
    Convenience proxy for ``Tracker.find_matching_run``.

    Parameters
    ----------
    tracker : Optional[Tracker], optional
        Tracker instance to query; defaults to the active tracker.
    **filters : Any
        Semantic filters forwarded to ``Tracker.find_matching_run``.

    Returns
    -------
    Optional[Run]
        Latest matching run, or ``None`` when no run matches.
    """
    tr = tracker or current_tracker()
    return tr.find_matching_run(**filters)


def run_set(
    tracker: Optional["Tracker"] = None,
    label: Optional[str] = None,
    **filters: Any,
) -> "RunSet":
    """
    Convenience proxy for ``Tracker.run_set``.

    Parameters
    ----------
    tracker : Optional[Tracker], optional
        Tracker instance to query; defaults to the active tracker.
    label : Optional[str], optional
        Optional label attached to the returned RunSet.
    **filters : Any
        Filter values forwarded to ``Tracker.run_set``.

    Returns
    -------
    RunSet
        A tracker-backed RunSet for grouping/alignment workflows.

    Notes
    -----
    This convenience helper resolves a tracker from context and forwards to
    ``Tracker.run_set(...)``.
    """
    tr = tracker or current_tracker()
    return tr.run_set(label=label, **filters)


def run_query(
    query: str | ParameterizedSQL,
    params: Optional[Sequence[Any] | Mapping[str, Any]] = None,
    tracker: Optional["Tracker"] = None,
) -> list[Any]:
    """
    Execute a validated read-only DuckDB SQL query via the tracker database.
    """
    tr = tracker or current_tracker()
    return tr.run_query(query, params=params)


def query_df(
    sql: str | ParameterizedSQL,
    params: Optional[Sequence[Any] | Mapping[str, Any]] = None,
    *,
    tracker: Optional["Tracker"] = None,
) -> pd.DataFrame:
    """
    Execute a validated read-only SQL query and return a DataFrame.
    """
    tr = tracker or current_tracker()
    return tr.query_df(sql, params=params)


def query_rows(
    sql: str | ParameterizedSQL,
    params: Optional[Sequence[Any] | Mapping[str, Any]] = None,
    *,
    model: Optional[Type[_QueryModelT]] = None,
    tracker: Optional["Tracker"] = None,
) -> list[Any]:
    """
    Execute a validated read-only SQL query and return rows or validated models.
    """
    tr = tracker or current_tracker()
    return tr.query_rows(sql, params=params, model=model)


def config_run_query(
    table: Type[BaseModel] | str,
    *,
    link_table: Type[BaseModel] | str,
    table_name: Optional[str] = None,
    columns: Optional[Iterable[Any]] = None,
    where: Optional[Union[Iterable[Any], Any]] = None,
    join_on: Optional[Iterable[str]] = None,
    tracker: Optional["Tracker"] = None,
) -> ParameterizedSQL:
    """
    Build a parameterized DuckDB SQL query joining a config cache table to its run-link table.
    """
    if tracker is not None:
        active_db = tracker.db
    else:
        try:
            active_db = current_tracker().db
        except RuntimeError:
            active_db = None
    return build_config_run_query(
        table,
        link_table=link_table,
        table_name=table_name,
        columns=columns,
        where=where,
        join_on=join_on,
        db=active_db,
    )


def config_run_rows(
    table: Type[BaseModel] | str,
    *,
    link_table: Type[BaseModel] | str,
    table_name: Optional[str] = None,
    columns: Optional[Iterable[Any]] = None,
    where: Optional[Union[Iterable[Any], Any]] = None,
    join_on: Optional[Iterable[str]] = None,
    tracker: Optional["Tracker"] = None,
) -> list[Any]:
    """
    Execute a config-to-run join query and return hydrated rows.
    """
    tr = tracker or current_tracker()
    if tr.db is None:
        raise RuntimeError("Database connection required.")
    return execute_config_run_rows(
        tr.db,
        table,
        link_table=link_table,
        table_name=table_name,
        columns=columns,
        where=where,
        join_on=join_on,
    )


def pivot_facets(
    *,
    namespace: Optional[str] = None,
    keys: Iterable[str],
    value_column: str = "value_num",
    value_columns: Optional[Mapping[str, str]] = None,
    label_prefix: str = "",
    label_map: Optional[Mapping[str, str]] = None,
    run_id_label: str = "run_id",
    table: Type[RunConfigKV] | str = RunConfigKV,
) -> ParameterizedSQL:
    """
    Build a parameterized DuckDB SQL query pivoting flattened config facets keyed by run_id.
    """
    return build_pivot_facets(
        namespace=namespace,
        keys=keys,
        value_column=value_column,
        value_columns=value_columns,
        label_prefix=label_prefix,
        label_map=label_map,
        run_id_label=run_id_label,
        table=table,
    )


@contextmanager
def capture_outputs(
    directory: Union[str, Path], pattern: str = "*", recursive: bool = False
) -> Iterator[OutputCapture]:
    """
    Context manager to automatically capture and log new or modified files in a directory
    within the current active run context.

    This function is a convenient proxy to `consist.core.tracker.Tracker.capture_outputs`.
    It watches a specified `directory` for any file changes (creations or modifications)
    that occur within its `with` block. These changes are then automatically logged
    as output artifacts of the current Consist run.

    Parameters
    ----------
    directory : Union[str, Path]
        The path to the directory to monitor for new or modified files.
    pattern : str, default "*"
        A glob pattern (e.g., "*.csv", "data_*.parquet") to filter which files
        are captured within the specified directory. Defaults to all files.
    recursive : bool, default False
        If True, the capture will recursively scan subdirectories within `directory`
        for changes.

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
    with get_active_tracker().capture_outputs(directory, pattern, recursive) as capture:
        yield capture


# --- Data Loading ---


# Type Guards for artifact narrowing
# These enable runtime type checking with static type refinement


def is_dataframe_artifact(artifact: ArtifactLike) -> TypeGuard[DataFrameArtifact]:
    """
    Type guard: narrow artifact to tabular types (parquet, csv, gtfs, h5_table).

    Use this to enable type-safe loading and IDE autocomplete:

    ```python
    if is_dataframe_artifact(artifact):
        rel = load(artifact)  # Type checker knows return is Relation
        df.head()  # IDE autocomplete works!
    ```

    Parameters
    ----------
    artifact : ArtifactLike
        Artifact to check.

    Returns
    -------
    bool
        True if artifact driver is parquet, csv, gtfs, or h5_table.
    """
    return artifact.driver in DriverType.dataframe_drivers()


def is_tabular_artifact(artifact: ArtifactLike) -> TypeGuard[TabularArtifact]:
    """
    Type guard: narrow artifact to any tabular format (parquet, csv, h5_table, json).

    Note: This is broader than `is_dataframe_artifact()`, so `load()` returns
    a Relation for tabular artifacts. Use `load_df()` for a pandas escape hatch.

    Parameters
    ----------
    artifact : ArtifactLike
        Artifact to check.

    Returns
    -------
    bool
        True if artifact driver produces tabular data.
    """
    return artifact.driver in DriverType.tabular_drivers()


def is_json_artifact(artifact: ArtifactLike) -> TypeGuard[JsonArtifact]:
    """
    Type guard: narrow artifact to JSON format.

    Parameters
    ----------
    artifact : ArtifactLike
        Artifact to check.

    Returns
    -------
    bool
        True if artifact driver is json.
    """
    return artifact.driver == DriverType.JSON.value


def is_zarr_artifact(artifact: ArtifactLike) -> TypeGuard[ZarrArtifact]:
    """
    Type guard: narrow artifact to Zarr format.

    Use this when you know an artifact should be Zarr and want type-safe loading:

    ```python
    if is_zarr_artifact(artifact):
        ds = load(artifact)  # Type checker knows return is xarray.Dataset
        ds.dims  # IDE autocomplete works!
    ```

    Parameters
    ----------
    artifact : ArtifactLike
        Artifact to check.

    Returns
    -------
    bool
        True if artifact driver is zarr.
    """
    return artifact.driver in DriverType.zarr_drivers()


def is_hdf_artifact(artifact: ArtifactLike) -> TypeGuard[HdfStoreArtifact]:
    """
    Type guard: narrow artifact to HDF5 format (h5 or hdf5).

    Parameters
    ----------
    artifact : ArtifactLike
        Artifact to check.

    Returns
    -------
    bool
        True if artifact driver is h5 or hdf5.
    """
    return artifact.driver in DriverType.hdf_drivers()


def is_netcdf_artifact(artifact: ArtifactLike) -> TypeGuard[NetCdfArtifact]:
    """
    Type guard: narrow artifact to NetCDF format.

    Use this when you know an artifact should be NetCDF and want type-safe loading:

    ```python
    if is_netcdf_artifact(artifact):
        ds = load(artifact)  # Type checker knows return is xarray.Dataset
        ds.dims  # IDE autocomplete works!
    ```

    Parameters
    ----------
    artifact : ArtifactLike
        Artifact to check.

    Returns
    -------
    bool
        True if artifact driver is netcdf.
    """
    return artifact.driver == DriverType.NETCDF.value


def is_openmatrix_artifact(artifact: ArtifactLike) -> TypeGuard[OpenMatrixArtifact]:
    """
    Type guard: narrow artifact to OpenMatrix format.

    Use this when you know an artifact should be OpenMatrix and want type-safe loading:

    ```python
    if is_openmatrix_artifact(artifact):
        matrix_data = load(artifact)  # Type checker knows return is appropriate type
    ```

    Parameters
    ----------
    artifact : ArtifactLike
        Artifact to check.

    Returns
    -------
    bool
        True if artifact driver is openmatrix.
    """
    return artifact.driver == DriverType.OPENMATRIX.value


def is_spatial_artifact(artifact: ArtifactLike) -> TypeGuard[SpatialArtifact]:
    """
    Type guard: narrow artifact to spatial formats (GeoDataFrame outputs).

    Parameters
    ----------
    artifact : ArtifactLike
        Artifact to check.

    Returns
    -------
    bool
        True if artifact driver is geojson, geoparquet, shapefile, or geopackage.
    """
    return artifact.driver in DriverType.spatial_drivers()


# Overload signatures ordered from most specific to least specific
# Type checkers evaluate overloads in declaration order


@overload
def load(
    artifact: ZarrArtifact,
    tracker: Optional["Tracker"] = None,
    *,
    db_fallback: str = "inputs-only",
    allow_recovery_roots: bool = True,
    **kwargs: Any,
) -> XarrayDatasetType: ...


@overload
def load(
    artifact: NetCdfArtifact,
    tracker: Optional["Tracker"] = None,
    *,
    db_fallback: str = "inputs-only",
    allow_recovery_roots: bool = True,
    **kwargs: Any,
) -> XarrayDatasetType: ...


@overload
def load(
    artifact: OpenMatrixArtifact,
    tracker: Optional["Tracker"] = None,
    *,
    db_fallback: str = "inputs-only",
    allow_recovery_roots: bool = True,
    **kwargs: Any,
) -> XarrayDatasetType: ...


@overload
def load(
    artifact: SpatialArtifact,
    tracker: Optional["Tracker"] = None,
    *,
    db_fallback: str = "inputs-only",
    allow_recovery_roots: bool = True,
    **kwargs: Any,
) -> GeoDataFrameType: ...


@overload
def load(
    artifact: HdfStoreArtifact,
    tracker: Optional["Tracker"] = None,
    *,
    db_fallback: str = "inputs-only",
    allow_recovery_roots: bool = True,
    **kwargs: Any,
) -> pd.HDFStore: ...


@overload
def load(
    artifact: DataFrameArtifact,
    tracker: Optional["Tracker"] = None,
    *,
    db_fallback: str = "inputs-only",
    columns: Optional[Sequence[str] | Mapping[str, Sequence[str]]] = None,
    allow_recovery_roots: bool = True,
    **kwargs: Any,
) -> duckdb.DuckDBPyRelation: ...


@overload
def load(
    artifact: JsonArtifact,
    tracker: Optional["Tracker"] = None,
    *,
    db_fallback: str = "inputs-only",
    columns: Optional[Sequence[str] | Mapping[str, Sequence[str]]] = None,
    allow_recovery_roots: bool = True,
    **kwargs: Any,
) -> duckdb.DuckDBPyRelation: ...


@overload
def load(
    artifact: TabularArtifact,
    tracker: Optional["Tracker"] = None,
    *,
    db_fallback: str = "inputs-only",
    columns: Optional[Sequence[str] | Mapping[str, Sequence[str]]] = None,
    allow_recovery_roots: bool = True,
    **kwargs: Any,
) -> duckdb.DuckDBPyRelation: ...


@overload
def load(
    artifact: Artifact,
    tracker: Optional["Tracker"] = None,
    *,
    db_fallback: str = "inputs-only",
    columns: Optional[Sequence[str] | Mapping[str, Sequence[str]]] = None,
    allow_recovery_roots: bool = True,
    **kwargs: Any,
) -> LoadResult: ...


@overload
def load(
    artifact: ArtifactLike,
    tracker: Optional["Tracker"] = None,
    *,
    db_fallback: str = "inputs-only",
    columns: Optional[Sequence[str] | Mapping[str, Sequence[str]]] = None,
    allow_recovery_roots: bool = True,
    **kwargs: Any,
) -> LoadResult: ...


def load(
    artifact: ArtifactLike,
    tracker: Optional["Tracker"] = None,
    *,
    db_fallback: str = "inputs-only",
    columns: Optional[Sequence[str] | Mapping[str, Sequence[str]]] = None,
    allow_recovery_roots: bool = True,
    **kwargs: Any,
) -> LoadResult:
    """
    Smart loader that retrieves data for an artifact from the best available source.

    This function attempts to load the data associated with an `Artifact` object.
    It prioritizes loading from disk (raw format) if the file exists. If the file
    is missing but the artifact is marked as ingested, it can optionally recover the
    data from the Consist DuckDB database ("Ghost Mode"). By default, DB recovery is
    only allowed when the artifact is an input to an active, non-cached run.

    Parameters
    ----------
    artifact : Artifact
        The Consist `Artifact` object whose data is to be loaded.
    tracker : Optional[Tracker], optional
        The `Tracker` instance to use for path resolution and database access.
        If `None`, the function attempts to use the active global tracker context.
        Explicitly passing a `tracker` is recommended for clarity or when
        no global context is available.
    db_fallback : str, default "inputs-only"
        Controls when the loader is allowed to fall back to DuckDB ("Ghost Mode") when
        the file is missing but the artifact is marked as ingested.

        - "inputs-only": allow DB fallback only if the artifact is declared as an input
          to the current active run AND the current run is not a cache hit.
        - "always": allow DB fallback whenever `artifact.meta["is_ingested"]` is true and
          a tracker with a DB connection is available.
        - "never": disable DB fallback entirely.
    **kwargs : Any
        Additional keyword arguments to pass to the underlying data loader function
        (e.g., `pd.read_parquet`, `pd.read_csv`, `xr.open_zarr`, `pd.read_sql`).

    Returns
    -------
    LoadResult
        The loaded data, typically a DuckDB Relation for tabular data, an xarray
        Dataset for array formats, or another data object depending on the artifact's
        `driver` and the data format.

    Raises
    ------
    RuntimeError
        If no `Tracker` instance can be resolved (neither provided nor active in context)
        and the artifact's absolute path is not directly resolvable.
        Also if the artifact is marked as ingested but no tracker with a DB connection is available.
    FileNotFoundError
        If the artifact's data cannot be found on disk or recovered from the database.
    """

    # 1. Resolve Tracker
    explicit_tracker = tracker is not None
    attached_tracker: Optional[Tracker] = None
    resolver = artifact.resolver if isinstance(artifact, Artifact) else None
    if isinstance(resolver, Tracker):
        attached_tracker = resolver

    if tracker is None:
        try:
            tracker = get_active_tracker()
        except RuntimeError:
            tracker = None

    if tracker is None and attached_tracker is not None:
        tracker = attached_tracker

    if tracker is None:
        # If we have a resolved path available, allow direct disk loading without a tracker.
        try:
            candidate_path = artifact.path
        except RuntimeError:
            candidate_path = None
        if candidate_path and Path(candidate_path).exists():
            pass
        else:
            raise RuntimeError(
                "consist.load() requires a Tracker instance to resolve paths or access the database. "
                "Pass it explicitly: consist.load(art, tracker=my_tracker)"
            )

    # 2. Prepare loader kwargs
    # Only pass caller-provided kwargs to the loader; artifact.meta can contain
    # flags (e.g., schema_name) not accepted by pandas/xarray readers.
    load_kwargs = dict(kwargs)
    if columns is not None:
        load_kwargs["columns"] = columns

    # Driver-specific hints from metadata
    if (
        artifact.driver in DriverType.table_path_drivers()
        and "table_path" not in load_kwargs
    ):
        if artifact.member:
            load_kwargs["table_path"] = artifact.member
    if artifact.driver in DriverType.array_drivers():
        if "array_path" not in load_kwargs:
            if artifact.member:
                load_kwargs["array_path"] = artifact.member

    obj_driver = get_object_driver(artifact.driver)
    if obj_driver is not None:
        if artifact.member is not None:
            load_kwargs.setdefault("member", artifact.member)

    # 3. Try Verified Disk / Archive Load (Priority 1)
    saw_digest_mismatch = False
    resolved_disk_path: Optional[Path] = None
    if isinstance(tracker, Tracker) and isinstance(artifact, Artifact):
        from consist.core.tracker_recovery import (
            resolve_verified_local_path_with_diagnostics,
        )

        resolved_disk_path, resolver_mismatch = (
            resolve_verified_local_path_with_diagnostics(
                tracker,
                artifact,
                allow_recovery_roots=allow_recovery_roots,
                ignore_runtime_abs_path=(
                    explicit_tracker and tracker is not attached_tracker
                ),
            )
        )
        if resolver_mismatch:
            saw_digest_mismatch = True

        try:
            path: str | Path = (
                resolved_disk_path
                if resolved_disk_path is not None
                else tracker.resolve_uri(artifact.uri)
            )
        except (OSError, RuntimeError, ValueError, TypeError):
            path = artifact.abs_path or artifact.uri
    else:
        if tracker:
            path = tracker.resolve_uri(artifact.uri)
            if (
                not Path(path).exists()
                and artifact.abs_path
                and Path(artifact.abs_path).exists()
            ):
                path = artifact.abs_path
        else:
            try:
                path = artifact.path
            except RuntimeError:
                path = artifact.uri
        if Path(path).exists():
            resolved_disk_path = Path(path)

    if resolved_disk_path is not None:
        return _load_from_disk(str(resolved_disk_path), artifact.driver, **load_kwargs)

    # 4. Try Database Load (Priority 2 - Ghost Mode)
    if (
        not artifact.meta.get("is_ingested", False)
        and isinstance(tracker, Tracker)
        and tracker.db is not None
    ):
        db_artifact = tracker.db.get_artifact(artifact.id)
        if db_artifact is not None and db_artifact.meta.get("is_ingested", False):
            artifact = db_artifact.with_resolver(tracker)

    if saw_digest_mismatch and not artifact.meta.get("is_ingested", False):
        raise ValueError(
            f"Artifact '{artifact.key}' (ID: {artifact.id}) "
            f"failed digest verification ({artifact.digest})."
        )

    if artifact.meta.get("is_ingested", False):
        if db_fallback not in {"inputs-only", "always", "never"}:
            raise ValueError(
                f"Invalid db_fallback={db_fallback!r}. Expected 'inputs-only', 'always', or 'never'."
            )

        if artifact.driver == DriverType.GEOPARQUET.value:
            raise FileNotFoundError(
                f"GeoParquet artifact '{artifact.key}' (ID: {artifact.id}) not found.\n"
                f" - Disk Path: {path} (Missing)\n"
                " - Database: Ingested metadata only; GeoParquet geometry rows "
                "cannot be reconstructed from the Consist database.\n"
                "Hint: restore the GeoParquet file from the original artifact copy, "
                "a recovery root, or rerun the producing workflow."
            )

        if db_fallback == "never":
            raise FileNotFoundError(
                f"Artifact '{artifact.key}' (ID: {artifact.id}) not found.\n"
                f" - Disk Path: {path} (Missing)\n"
                f" - Database: Ingested, but db_fallback='never'\n"
                f"Hint: pass db_fallback='always' (or load within an active run where the artifact is a declared input)."
            )

        if db_fallback == "inputs-only":
            evicted_to_db = False
            if isinstance(tracker, Tracker) and tracker.db is not None:
                m_name, m_inst, loc_uri = tracker.fs.location_coordinate_for_uri(
                    artifact.uri
                )
                loc_site = (
                    "workspace" if m_name in ("workspace", "runs") else "external"
                )
                extra_insts: list[str] = []
                if isinstance(artifact, Artifact) and artifact.run_id is not None:
                    owning_run = tracker.get_run(str(artifact.run_id))
                    run_meta = (
                        owning_run.meta
                        if owning_run is not None
                        and isinstance(owning_run.meta, MappingABC)
                        else {}
                    )
                    mounts_meta = run_meta.get("mounts")
                    hist_root = (
                        mounts_meta.get(m_name)
                        if isinstance(mounts_meta, MappingABC)
                        else None
                    ) or (
                        run_meta.get("_physical_run_dir")
                        if m_name in ("workspace", "runs")
                        else None
                    )
                    if isinstance(hist_root, str) and hist_root:
                        from consist.location import workspace_mount_instance_id

                        hist_inst = workspace_mount_instance_id(hist_root)
                        if hist_inst != m_inst:
                            extra_insts.append(hist_inst)
                evicted_to_db = tracker.db.has_evicted_artifact_location(
                    artifact_id=artifact.id,
                    digest=artifact.digest,
                    member=artifact.member,
                    site=loc_site,
                    mount_name=m_name,
                    mount_instance_id=m_inst,
                    extra_mount_instance_ids=extra_insts,
                    uri=loc_uri,
                )
            if not evicted_to_db:
                if not tracker or not tracker.current_consist:
                    raise FileNotFoundError(
                        f"Artifact '{artifact.key}' (ID: {artifact.id}) not found.\n"
                        f" - Disk Path: {path} (Missing)\n"
                        f" - Database: Ingested, but no active run context\n"
                        f"Hint: call consist.load(...) within a tracker.start_run(..., inputs=[...]) context, "
                        f"or pass db_fallback='always'."
                    )
                if tracker.is_cached:
                    raise FileNotFoundError(
                        f"Artifact '{artifact.key}' (ID: {artifact.id}) not found.\n"
                        f" - Disk Path: {path} (Missing)\n"
                        f" - Database: Ingested, but current run is a cache hit\n"
                        f"Hint: pass db_fallback='always' if you explicitly want DB recovery here."
                    )
                is_declared_input = any(
                    (a.id == artifact.id) or (a.uri == artifact.uri)
                    for a in tracker.current_consist.inputs
                )
                if not is_declared_input:
                    raise FileNotFoundError(
                        f"Artifact '{artifact.key}' (ID: {artifact.id}) not found.\n"
                        f" - Disk Path: {path} (Missing)\n"
                        f" - Database: Ingested, but artifact is not a declared input to the active run\n"
                        f"Hint: add it to inputs=[...] when starting the run, or pass db_fallback='always'."
                    )

        if not tracker or get_hot_data_db_path(tracker) is None:
            raise RuntimeError(
                f"Artifact {artifact.key} is missing from disk, but marked as ingested. Provide a tracker with a DB connection to load it."
            )
        return _load_from_db(artifact, tracker, **load_kwargs)

    # 5. Failure
    raise FileNotFoundError(
        f"Artifact '{artifact.key}' (ID: {artifact.id}) not found.\n"
        f" - Disk Path: {path} (Missing)\n"
        f" - Database: Not Ingested\n"
        f"The run that produced this output may need to be re-run."
    )


def _load_from_disk(path: str, driver: str, **kwargs: Any) -> LoadResult:
    """
    Dispatches to the correct file reader based on the artifact's driver.

    This internal helper returns DuckDB Relations for tabular formats and
    format-specific objects for array/spatial formats.

    Parameters
    ----------
    path : str
        The absolute file system path to the data file.
    driver : str
        The driver string indicating the format of the file (e.g., "parquet", "csv", "zarr", "h5_table").
    **kwargs : Any
        Additional keyword arguments to pass to the specific file reading function.

    Returns
    -------
    LoadResult
        The loaded data, typically a DuckDB Relation for tabular formats, an
        xarray Dataset for array formats, or another format-specific data object.

    Raises
    ------
    ImportError
        If a required library for a specific driver (e.g., `xarray` for Zarr, `tables` for HDF5)
        is not installed.
    ValueError
        If an unsupported `driver` is provided, or if essential metadata (like `table_path`
        for 'h5_table' driver) is missing.
    """
    obj_driver = get_object_driver(driver)
    if obj_driver is not None:
        return load_with_object_driver(obj_driver, path, **kwargs)
    if driver in DriverType.tabular_drivers():
        conn = duckdb.connect()
        load_kwargs = dict(kwargs)
        table_path = load_kwargs.pop("table_path", None)
        nrows = load_kwargs.pop("nrows", None)
        info = TableInfo(
            role=Path(path).stem,
            table_path=table_path,
            container_uri=path,
            driver=driver,
            schema_id=None,
        )
        try:
            raw_relation = cast(
                duckdb.DuckDBPyRelation,
                TABLE_DRIVERS.get(driver).load(info, conn, **load_kwargs),
            )
            token = uuid.uuid4().hex[:16]
            alias = f"__consist_rel_{token}"
            raw_relation.create_view(alias, replace=True)
            relation = conn.sql(f"SELECT * FROM {alias}")
            if nrows is not None:
                relation = relation.limit(int(nrows))
        except Exception:
            conn.close()
            raise
        register_tracked_relation_cursor(token, conn, None)
        if driver == DriverType.PARQUET.value:
            fallback_spec = (
                path,
                _normalize_columns(load_kwargs.get("columns")),
                int(nrows) if nrows is not None else None,
            )
            _RELATION_PARQUET_FALLBACKS[relation] = fallback_spec
            _RELATION_PARQUET_FALLBACKS_BY_TOKEN[token] = fallback_spec
        _maybe_warn_relation_leaks()
        return relation
    elif driver in DriverType.array_drivers():
        info = ArrayInfo(
            role=Path(path).stem,
            array_path=kwargs.get("array_path"),
            container_uri=path,
            driver=driver,
            schema_id=None,
        )
        return ARRAY_DRIVERS.get(driver).load(info)
    elif driver in DriverType.spatial_drivers():
        gpd_module = _get_gpd()
        if gpd_module is None:
            raise ImportError(
                "geopandas is required for spatial formats. "
                'Install with `pip install "consist[spatial]"`.'
            )
        if driver == DriverType.GEOPARQUET.value:
            return gpd_module.read_parquet(path, **kwargs)
        return gpd_module.read_file(path, **kwargs)
    elif driver in ("h5", "hdf5"):
        if not _get_tables():
            raise ImportError("PyTables is required.")
        return pd.HDFStore(path, mode="r")
    else:
        raise ValueError(
            f"Unsupported driver for disk load: {driver!r}. "
            "If this is an external store/object driver, ensure its package "
            "registers a 'consist.drivers' entry point and is installed in this environment."
        )


def _load_from_db(
    artifact: ArtifactLike, tracker: "Tracker", **kwargs: Any
) -> duckdb.DuckDBPyRelation:
    """
    Recovers data for an artifact from the Consist DuckDB database as a Relation.
    """
    hot_db = get_hot_data_db(tracker)
    hot_data_db_path = get_hot_data_db_path(tracker)
    if hot_db is None and hot_data_db_path:
        hot_db = lookup_live_db_by_path(hot_data_db_path)
    if hot_db is None and not hot_data_db_path:
        raise RuntimeError("Tracker has no DuckDB path configured.")

    table_name = artifact.meta.get("dlt_table_name") or artifact.key
    if not isinstance(table_name, str) or not table_name:
        raise RuntimeError(f"Invalid table name for DuckDB load: {table_name!r}")

    artifact_id = str(artifact.id).replace("'", "''")
    artifact_run_id: Optional[str] = (
        artifact.run_id if isinstance(artifact, Artifact) else None
    )
    quoted_table = _quote_ident(table_name)
    columns = _normalize_columns(kwargs.get("columns"))
    select_sql = ", ".join(_quote_ident(col) for col in columns) if columns else "*"
    nrows = kwargs.get("nrows")

    if hot_db is not None and not hot_db._closed:
        has_art_col = hot_db.has_table_column(
            table_schema="global_tables",
            table_name=table_name,
            column_name="consist_artifact_id",
        )
        has_run_col = hot_db.has_table_column(
            table_schema="global_tables",
            table_name=table_name,
            column_name="consist_run_id",
        )
        if has_art_col and has_run_col and artifact_run_id is not None:
            escaped_run = str(artifact_run_id).replace("'", "''")
            where_sql = (
                f"CAST(consist_artifact_id AS VARCHAR) = '{artifact_id}' "
                f"OR (consist_artifact_id IS NULL AND CAST(consist_run_id AS VARCHAR) = '{escaped_run}')"
            )
        elif has_art_col or artifact_run_id is None:
            where_sql = f"CAST(consist_artifact_id AS VARCHAR) = '{artifact_id}'"
        else:
            escaped_run = str(artifact_run_id).replace("'", "''")
            where_sql = f"CAST(consist_run_id AS VARCHAR) = '{escaped_run}'"

        sql = f"SELECT {select_sql} FROM global_tables.{quoted_table} WHERE {where_sql}"
        relation = hot_db.relation_query(sql)
        if nrows is not None:
            relation = relation.limit(int(nrows))
        _maybe_warn_relation_leaks()
        return relation

    assert hot_data_db_path is not None
    conn = duckdb.connect(hot_data_db_path, read_only=True)
    try:
        if artifact_run_id is None:
            where_sql = f"CAST(consist_artifact_id AS VARCHAR) = '{artifact_id}'"
        else:
            col_rows = conn.execute(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = 'global_tables' AND table_name = ?",
                [table_name],
            ).fetchall()
            col_names = {str(r[0]) for r in col_rows}
            has_art_col = "consist_artifact_id" in col_names if col_names else True
            has_run_col = "consist_run_id" in col_names
            escaped_run = str(artifact_run_id).replace("'", "''")
            if has_art_col and has_run_col:
                where_sql = (
                    f"CAST(consist_artifact_id AS VARCHAR) = '{artifact_id}' "
                    f"OR (consist_artifact_id IS NULL AND CAST(consist_run_id AS VARCHAR) = '{escaped_run}')"
                )
            elif has_art_col:
                where_sql = f"CAST(consist_artifact_id AS VARCHAR) = '{artifact_id}'"
            else:
                where_sql = f"CAST(consist_run_id AS VARCHAR) = '{escaped_run}'"

        token = uuid.uuid4().hex[:16]
        alias = f"__consist_rel_{token}"
        relation = conn.sql(
            f"SELECT * FROM ("
            f"SELECT {select_sql} FROM global_tables.{quoted_table} WHERE {where_sql}"
            f") AS {alias}"
        )
        if nrows is not None:
            relation = relation.limit(int(nrows))
    except Exception:
        if isinstance(conn, duckdb.DuckDBPyConnection):
            conn.close()
        raise
    register_tracked_relation_cursor(token, conn, None)
    _maybe_warn_relation_leaks()
    return relation


def _close_relation_connection(relation: duckdb.DuckDBPyRelation) -> None:
    tokens = extract_tracked_relation_tokens(relation)
    for token in tokens:
        _RELATION_PARQUET_FALLBACKS_BY_TOKEN.pop(token, None)
    close_tracked_relation_tokens(tokens)
    _RELATION_PARQUET_FALLBACKS.pop(relation, None)
    conn = _RELATION_CONNECTIONS.pop(relation, None)
    if conn is not None:
        conn.close()


_RELATION_CONNECTIONS: "weakref.WeakKeyDictionary[duckdb.DuckDBPyRelation, duckdb.DuckDBPyConnection]" = weakref.WeakKeyDictionary()
_RELATION_PARQUET_FALLBACKS: "weakref.WeakKeyDictionary[duckdb.DuckDBPyRelation, tuple[str, list[str], Optional[int]]]" = weakref.WeakKeyDictionary()
_RELATION_PARQUET_FALLBACKS_BY_TOKEN: dict[
    str, tuple[str, list[str], Optional[int]]
] = {}


class RelationConnectionLeakWarning(RuntimeWarning):
    """Warning emitted when relation connections appear to accumulate."""


def active_relation_count() -> int:
    """Return the number of active DuckDB relations tracked by Consist."""
    return len(_RELATION_CONNECTIONS) + tracked_relation_count()


def _relation_warn_threshold() -> int:
    raw = os.getenv("CONSIST_RELATION_WARN_THRESHOLD", "")
    if not raw:
        return 100
    try:
        value = int(raw)
    except ValueError:
        return 100
    return max(1, value)


def _maybe_warn_relation_leaks() -> None:
    count = active_relation_count()
    threshold = _relation_warn_threshold()
    if count < threshold:
        return
    message = (
        "Consist has %d active DuckDB relations. "
        "This may indicate unclosed relations. "
        "Use consist.to_df(..., close=True) or "
        "consist.load_relation(...) to ensure connections are closed."
    )
    logging.warning(message, count)
    warnings.warn(message % count, RelationConnectionLeakWarning, stacklevel=2)


def to_df(relation: duckdb.DuckDBPyRelation, *, close: bool = True) -> pd.DataFrame:
    """
    Convert a DuckDB Relation to a pandas DataFrame.

    Parameters
    ----------
    relation : duckdb.DuckDBPyRelation
        Relation to materialize into a DataFrame.
    close : bool, default True
        Whether to close the underlying DuckDB connection after materialization.
        Use `close=False` if you plan to continue using the relation.
    """
    if not isinstance(relation, (duckdb.DuckDBPyRelation, _DuckDBRelationLike)):
        raise TypeError("to_df expects a DuckDB Relation.")
    parquet_fallback = _RELATION_PARQUET_FALLBACKS.get(relation)
    if parquet_fallback is None:
        for token in extract_tracked_relation_tokens(relation):
            parquet_fallback = _RELATION_PARQUET_FALLBACKS_BY_TOKEN.get(token)
            if parquet_fallback is not None:
                break
    try:
        return relation.df()
    except (OSError, duckdb.IOException) as exc:
        if parquet_fallback is None or not _is_enodata_error(exc):
            raise
        path, columns, nrows = parquet_fallback
        return _load_parquet_arrow_no_mmap(path, columns, nrows=nrows).to_pandas()
    finally:
        if close:
            _close_relation_connection(relation)


def load_df(
    artifact: ArtifactLike,
    tracker: Optional["Tracker"] = None,
    *,
    db_fallback: str = "inputs-only",
    columns: Optional[Sequence[str]] = None,
    close: bool = True,
    **kwargs: Any,
) -> pd.DataFrame:
    """
    Load a tabular artifact and return a pandas DataFrame.

    Parameters
    ----------
    artifact : ArtifactLike
        Artifact to load.
    tracker : Optional[Tracker]
        Tracker to use for resolving paths or DB fallback.
    db_fallback : str, default "inputs-only"
        Controls when DB recovery is allowed for ingested artifacts.
    columns : Optional[Sequence[str]], optional
        Optional subset of column names to project when loading.
    close : bool, default True
        Whether to close the underlying DuckDB connection after materialization
        when the load returns a Relation.
    **kwargs : Any
        Additional loader options.
    """
    result = load(
        artifact,
        tracker=tracker,
        db_fallback=db_fallback,
        columns=columns,
        **kwargs,
    )
    if isinstance(result, duckdb.DuckDBPyRelation):
        # Relations are intended to be short-lived; close the underlying
        # connection by default after materialization. TODO: consider a bulk
        # materializer that reuses a shared connection for batch loads.
        return to_df(result, close=close)
    if isinstance(result, pd.DataFrame):
        return result
    if isinstance(result, pd.Series):
        return result.to_frame()
    raise TypeError("load_df requires a tabular artifact.")


@contextmanager
def load_relation(
    artifact: ArtifactLike,
    tracker: Optional["Tracker"] = None,
    *,
    db_fallback: str = "inputs-only",
    columns: Optional[Sequence[str]] = None,
    **kwargs: Any,
) -> Iterator[duckdb.DuckDBPyRelation]:
    """
    Context manager that yields a DuckDB Relation and ensures the underlying
    connection is closed on exit.
    """
    result = load(
        artifact,
        tracker=tracker,
        db_fallback=db_fallback,
        columns=columns,
        **kwargs,
    )
    if not isinstance(result, duckdb.DuckDBPyRelation):
        raise TypeError("load_relation requires a tabular artifact.")
    try:
        yield result
    finally:
        _close_relation_connection(result)


def log_meta(**kwargs: Any) -> None:
    """
    Updates the active run's metadata with the provided key-value pairs.

    This function is a convenient proxy to `consist.core.tracker.Tracker.log_meta`.
    It allows users to log additional information about the current run, such as
    performance metrics, experimental parameters, or tags, directly to the run's
    metadata. This information is then persisted to both the JSON log and the
    DuckDB database.

    Parameters
    ----------
    **kwargs : Any
        Arbitrary key-value pairs to merge into the `meta` dictionary of
        the current run. Existing keys will be updated, and new keys will be added.

    Raises
    ------
    RuntimeError
        If called when no `Tracker` is active in the current context.
    """
    get_active_tracker().log_meta(**kwargs)


def set_output_meta(
    key: str,
    meta: Mapping[str, Any],
    *,
    merge: bool = True,
    tracker: Optional["Tracker"] = None,
) -> None:
    """
    Register metadata to attach to a declared output artifact on run completion.

    Parameters
    ----------
    key : str
        Output artifact key.
    meta : Mapping[str, Any]
        Metadata dictionary to merge into or replace on the output artifact.
    merge : bool, default True
        When True, merge ``meta`` into any existing metadata on the output artifact.
        When False, replace any existing metadata on the output artifact.
    tracker : Optional[Tracker], optional
        Tracker instance to use. Defaults to the active run's tracker.
    """
    tr = tracker if tracker is not None else _require_active_run_tracker()
    tr.set_output_meta(key, meta, merge=merge)


set_pending_output_meta = set_output_meta


def export_manifest(
    run_id: str,
    *,
    tracker: Optional["Tracker"] = None,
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
    """Export a completed run's outputs as a portable ``(RealizationManifest, LocationIndex)``."""
    tr = _resolve_tracker(tracker)
    return tr.export_manifest(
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


def __getattr__(name: str) -> Any:
    from consist import _DEPRECATED_TOP_LEVEL_EXPORTS

    if name in _DEPRECATED_TOP_LEVEL_EXPORTS:
        target_mod, target_attr = _DEPRECATED_TOP_LEVEL_EXPORTS[name]
        warnings.warn(
            f"Importing {name!r} from 'consist.api' is deprecated; use '{target_mod}.{target_attr}' instead.",
            DeprecationWarning,
            stacklevel=2,
        )
        module = importlib.import_module(target_mod)
        return module.__dict__[target_attr]

    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
