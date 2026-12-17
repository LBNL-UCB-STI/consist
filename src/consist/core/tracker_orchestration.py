"""Internal orchestration for tracker function-style execution paths.

This module centralizes ``Tracker.run`` and ``Tracker.trace`` control flow:
option normalization, metadata resolution, run context setup, callable/container
execution, output handling, and cache-hit behavior. Public API remains on
``Tracker``; this module exists to reduce tracker-file complexity.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping as MappingABC
from contextlib import contextmanager
from dataclasses import dataclass, field
import hashlib
import inspect
import logging
from pathlib import Path
import sys
import time
from typing import (
    Any,
    Callable,
    Dict,
    Iterator,
    List,
    Literal,
    Mapping,
    Optional,
    Sequence,
    TYPE_CHECKING,
    Union,
    cast,
)
from typing_extensions import Protocol
import uuid
import warnings

import pandas as pd
from pydantic import BaseModel

from consist.core.error_messages import (
    MissingOutputError,
    StaleOutputError,
    format_problem_cause_fix,
)
from consist.core.output_sets import register_output_sets, validate_cached_output_sets
from consist.core.output_sets import build_output_set_captures_identity
from consist.core.run_invocation import (
    DeclaredOutputSpec,
    build_declared_outputs_identity,
    infer_parameter_binding_kinds,
    infer_parameter_target_types,
    is_pyarrow_table_annotation,
    normalize_declared_outputs_mapping,
    prepare_declared_output_targets,
    resolve_run_invocation,
)
from consist.core.directory_artifacts import resolve_artifact_entry_path
from consist.core.tracker_recovery import (
    resolve_verified_local_path,
    verify_and_settle_candidate,
)
from consist.location import DirTreeStat, FileStat
from consist.core.run_options import (
    resolve_runtime_kwargs_alias,
    resolve_trace_output_policy,
)
from consist.core.run_resolution import (
    InputBindingRole,
    ManifestInputBinding,
    partition_manifest_inputs,
)
from consist.manifest import ManifestEntry, RealizationManifest
from consist.core.workflow import RunContext
from consist.models.artifact import Artifact
from consist.object_drivers import get_object_driver
from consist.models.run import RunResult
from consist.object_drivers import (
    manages_artifact_bytes,
    is_store_driver,
)
from consist.types import (
    ArtifactRef,
    CacheOptions,
    CodeIdentityMode,
    DriverType,
    ExecutionOptions,
    FacetLike,
    HasConsistArtifact,
    InputBindingMode,
    IdentityInputs,
    OutputArtifactSpec,
    OutputPolicyOptions,
    OutputPathRef,
    OutputSet,
    RunCompletionArchivePolicy,
    RunInputRef,
)

if TYPE_CHECKING:
    from consist.core.config_canonicalization import (
        CanonicalizationSnapshot,
        ConfigAdapter,
        ConfigPlan,
    )
    from consist.core.run_invocation import ResolvedRunInvocation
    from consist.core.tracker import Tracker


class ResolveInputRefsFn(Protocol):
    def __call__(
        self,
        tracker: "Tracker",
        inputs: Optional[Union[Mapping[str, RunInputRef], Iterable[RunInputRef]]],
        depends_on: Optional[List[RunInputRef]],
        *,
        include_keyed_artifacts: bool,
    ) -> tuple[List[ArtifactRef], Dict[str, Artifact]]: ...


class PreviewRunArtifactDirFn(Protocol):
    def __call__(
        self,
        tracker: "Tracker",
        *,
        run_id: str,
        model: str,
        description: Optional[str],
        year: Optional[int],
        iteration: Optional[int],
        parent_run_id: Optional[str],
        tags: Optional[List[str]],
    ) -> Path: ...


class ResolveOutputPathFn(Protocol):
    def __call__(
        self, tracker: "Tracker", ref: ArtifactRef, base_dir: Path
    ) -> Path: ...


@dataclass(frozen=True)
class RunTraceHelpers:
    """Injected helper surface used by ``RunTraceCoordinator``.

    Parameters
    ----------
    resolve_input_refs : ResolveInputRefsFn
        Shared input/dependency resolution routine.
    preview_run_artifact_dir : PreviewRunArtifactDirFn
        Resolver for deterministic run output base directory previews.
    resolve_output_path : ResolveOutputPathFn
        Output path normalization routine.
    is_xarray_dataset : Callable[[Any], bool]
        Runtime type guard for xarray dataset outputs.
    write_xarray_dataset : Callable[[Any, Path], None]
        Serializer for xarray dataset outputs.

    Notes
    -----
    Helper injection avoids re-implementing tracker-local behavior in this
    module and provides a narrow seam for focused testing/mocking.
    """

    resolve_input_refs: ResolveInputRefsFn
    preview_run_artifact_dir: PreviewRunArtifactDirFn
    resolve_output_path: ResolveOutputPathFn
    is_xarray_dataset: Callable[[Any], bool]
    write_xarray_dataset: Callable[[Any, Path], None]


@dataclass(frozen=True)
class RunInvocationContext:
    resolved_name: str
    config: Optional[Union[Dict[str, Any], BaseModel]]
    config_plan: Optional["ConfigPlan"]
    outputs: Optional[List[str]]
    output_paths: Optional[Mapping[str, OutputPathRef]]
    output_sets: Optional[Mapping[str, OutputSet]]
    profile_file_schema: bool | Literal["if_changed"] | None
    inputs: Optional[Union[Mapping[str, RunInputRef], Iterable[RunInputRef]]]
    output_mismatch: Literal["warn", "error", "ignore"]
    output_missing: Literal["warn", "error", "ignore"]
    run_completion_archive: Optional[Union[RunCompletionArchivePolicy, Literal[False]]]
    executor: Literal["python", "container"]
    container: Any
    runtime_kwargs: Optional[Mapping[str, Any]]
    inject_context: Optional[Union[bool, str]]
    input_binding: InputBindingMode
    resolved_inputs: List[ArtifactRef]
    input_binding_roles: list[InputBindingRole]
    input_artifacts_by_key: Dict[str, Artifact]
    requested_input_paths: Optional[Dict[str, Path]]
    requested_input_materialization: Optional[str]
    requested_input_materialization_mode: Optional[str]
    requested_input_artifact_ids: Optional[Mapping[str, str]]
    run_id: str
    start_kwargs: Dict[str, Any]
    declared_output_specs: Optional[Dict[str, DeclaredOutputSpec]] = None
    requested_input_binding: Optional[InputBindingMode] = None
    declared_input_roles: frozenset[str] = frozenset()
    manifest_bindings: list[ManifestInputBinding] = field(default_factory=list)
    manifest_entries_by_key: Dict[str, Union[ManifestEntry, RealizationManifest]] = (
        field(default_factory=dict)
    )
    source_manifest: Optional[RealizationManifest] = None


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while chunk := f.read(1024 * 1024):
            h.update(chunk)
    return h.hexdigest()


def _hdf5_member_digest(path: Path, member: str) -> Optional[str]:
    try:
        from consist.digest import compute_h5_fixed_digest

        return str(compute_h5_fixed_digest(path, member=member))
    except Exception:
        return None


def _is_pyarrow_table(value: Any) -> bool:
    if "pyarrow" not in sys.modules:
        return False
    try:
        import pyarrow as pa

        return isinstance(value, pa.Table)
    except ImportError:
        return False


def _snapshot_pre_step_outputs(
    declared_target_paths: Mapping[str, Path],
    declared_output_specs: Mapping[str, DeclaredOutputSpec],
    *,
    skip_pre_hash: bool = False,
) -> Dict[str, tuple[str, Any, Optional[str]]]:
    """Capture pre-step stat + content/member digest for pre-existing declared outputs."""
    snapshots: Dict[str, tuple[str, Any, Optional[str]]] = {}
    for role, target_path in declared_target_paths.items():
        if not target_path.exists():
            continue
        spec = declared_output_specs[role]
        if spec.artifact_spec is not None and is_store_driver(
            spec.artifact_spec.driver
        ):
            continue
        if spec.is_dir or target_path.is_dir():
            snapshots[role] = (
                "dir",
                DirTreeStat.capture_dir(target_path),
                None,
            )
        elif (
            spec.artifact_spec is not None
            and spec.artifact_spec.member
            and target_path.suffix.lower() in {".h5", ".hdf5", ".hdf"}
        ):
            snapshots[role] = (
                "hdf5_member",
                FileStat.capture(target_path),
                None
                if skip_pre_hash
                else _hdf5_member_digest(target_path, spec.artifact_spec.member),
            )
        else:
            snapshots[role] = (
                "file",
                FileStat.capture(target_path),
                None if skip_pre_hash else _sha256_file(target_path),
            )
    return snapshots


def _dir_tree_signature(tree: DirTreeStat) -> tuple[Any, ...]:
    return (
        tree.file_count,
        tree.total_bytes,
        tree.max_mtime_ns,
        tree.subdirs,
        tuple((name, fs._stat_tuple()) for name, fs in tree.entries),
    )


def _verify_outputs_not_stale(
    snapshots: Mapping[str, tuple[str, Any, Optional[str]]],
    declared_target_paths: Mapping[str, Path],
    declared_output_specs: Mapping[str, DeclaredOutputSpec],
) -> None:
    """Raise ``StaleOutputError`` if a pre-existing output was untouched by the step."""
    for role, (kind, pre_stat, pre_digest) in snapshots.items():
        target_path = declared_target_paths[role]
        if not target_path.exists():
            continue
        if kind == "dir":
            post_tree = DirTreeStat.capture_dir(target_path)
            if isinstance(pre_stat, DirTreeStat) and _dir_tree_signature(
                post_tree
            ) == _dir_tree_signature(pre_stat):
                raise StaleOutputError(role=role, path=target_path)
        elif kind == "hdf5_member":
            post_stat = FileStat.capture(target_path)
            is_racy = (
                abs(time.time_ns() - max(post_stat.mtime_ns, post_stat.ctime_ns))
                < 2_000_000_000
            )
            art_spec = declared_output_specs[role].artifact_spec
            if art_spec is not None and art_spec.member is not None:
                if pre_digest is not None:
                    if _hdf5_member_digest(target_path, art_spec.member) == pre_digest:
                        raise StaleOutputError(role=role, path=target_path)
                elif (
                    isinstance(pre_stat, FileStat)
                    and post_stat._stat_tuple() == pre_stat._stat_tuple()
                    and not is_racy
                ):
                    raise StaleOutputError(role=role, path=target_path)
        else:
            post_stat = FileStat.capture(target_path)
            is_racy = (
                abs(time.time_ns() - max(post_stat.mtime_ns, post_stat.ctime_ns))
                < 2_000_000_000
            )
            if (
                isinstance(pre_stat, FileStat)
                and post_stat._stat_tuple() == pre_stat._stat_tuple()
            ):
                if pre_digest is not None:
                    if _sha256_file(target_path) == pre_digest:
                        raise StaleOutputError(role=role, path=target_path)
                elif not is_racy:
                    raise StaleOutputError(role=role, path=target_path)


def _output_spec_path(ref: OutputPathRef) -> ArtifactRef:
    if isinstance(ref, OutputArtifactSpec):
        return ref.path
    return ref


def _output_spec_log_kwargs(
    ref: OutputPathRef,
    *,
    default_profile_file_schema: bool | Literal["if_changed"] | None,
) -> Dict[str, Any]:
    if not isinstance(ref, OutputArtifactSpec):
        if default_profile_file_schema is None:
            return {}
        return {"profile_file_schema": default_profile_file_schema}

    kwargs: Dict[str, Any] = {
        "schema": ref.schema,
        "strict_schema": False,
        "driver": ref.driver,
        "member": ref.member,
        "facet": ref.facet,
        "facet_schema_version": ref.facet_schema_version,
        "facet_index": ref.facet_index,
        "profile_file_schema": (
            default_profile_file_schema
            if ref.profile_file_schema is None
            else ref.profile_file_schema
        ),
        "file_schema_sample_rows": ref.file_schema_sample_rows,
        "hashing_strategy": ref.hashing_strategy,
    }
    if ref.meta is not None:
        kwargs.update(dict(ref.meta))
    return {key: value for key, value in kwargs.items() if value is not None}


class RunTraceCoordinator:
    """Coordinate internal ``Tracker.run`` and ``Tracker.trace`` workflows."""

    def __init__(self, tracker: "Tracker", helpers: RunTraceHelpers) -> None:
        self._tracker = tracker
        self._helpers = helpers

    @staticmethod
    def _raise_unexpected_kwargs(kwargs: Mapping[str, Any]) -> None:
        names = sorted(kwargs.keys())
        if not names:
            return
        if len(names) == 1:
            raise TypeError(f"unexpected keyword argument '{names[0]}'")
        joined = "', '".join(names)
        raise TypeError(f"unexpected keyword arguments '{joined}'")

    def _resolve_adapter_config_dirs(self, adapter: "ConfigAdapter") -> list[Any]:
        def _coerce_roots(value: Any) -> Optional[list[Any]]:
            if value is None:
                return None
            if isinstance(value, (str, Path)):
                return [value]
            try:
                values = list(value)
            except TypeError as exc:
                raise TypeError(
                    format_problem_cause_fix(
                        problem=(
                            "adapter root_dirs/config_dirs must be a path or iterable "
                            "of paths."
                        ),
                        cause=(
                            "The adapter did not provide usable config roots for "
                            "identity resolution."
                        ),
                        fix=(
                            "Expose adapter.root_dirs or adapter.config_dirs as "
                            "Path/str values (or iterables of them)."
                        ),
                    )
                ) from exc
            return values or None

        root_dirs = _coerce_roots(getattr(adapter, "root_dirs", None))
        if root_dirs is None:
            root_dirs = _coerce_roots(getattr(adapter, "config_dirs", None))
        if root_dirs is None:
            primary_config = getattr(adapter, "primary_config", None)
            if primary_config is not None:
                root_dirs = [Path(primary_config).expanduser().resolve().parent]
        if root_dirs is None:
            raise ValueError(
                format_problem_cause_fix(
                    problem=(
                        "adapter= requires config roots via "
                        "adapter.root_dirs/config_dirs or adapter.primary_config."
                    ),
                    cause="The adapter cannot locate configuration files to hash.",
                    fix=(
                        "Use the recommended path and provide adapter.root_dirs "
                        "(or config_dirs), or set adapter.primary_config."
                    ),
                )
            )
        return root_dirs

    def _prepare_config_plan(
        self,
        *,
        adapter: Optional["ConfigAdapter"],
    ) -> Optional["ConfigPlan"]:
        if adapter is None:
            return None
        tracker = self._tracker
        return tracker.prepare_config(
            adapter=adapter,
            config_dirs=self._resolve_adapter_config_dirs(adapter),
        )

    @staticmethod
    def _build_config_for_run(
        *,
        config: Optional[Union[Dict[str, Any], BaseModel]],
        config_plan: Optional["ConfigPlan"],
        run_id: str,
    ) -> Optional[Union[Dict[str, Any], BaseModel]]:
        """Attach config-plan metadata to config when a plan is present."""
        config_for_run = config
        if config_plan is None:
            return config_for_run
        if config is None:
            config_for_run = {}
        elif isinstance(config, BaseModel):
            config_for_run = config.model_dump()
        else:
            config_for_run = dict(config)
        if "__consist_config_plan__" in config_for_run:
            logging.warning(
                "[Consist] Overwriting user-provided '__consist_config_plan__' in config for run %s.",
                run_id,
            )
        config_for_run["__consist_config_plan__"] = {
            "adapter": config_plan.adapter_name,
            "hash": config_plan.identity_hash,
            "adapter_version": config_plan.adapter_version,
        }
        return config_for_run

    @staticmethod
    def _build_start_kwargs(
        *,
        invocation: "ResolvedRunInvocation",
        run_id: str,
        config_for_run: Optional[Union[Dict[str, Any], BaseModel]],
        resolved_inputs: List[ArtifactRef],
        input_binding_roles: list[InputBindingRole],
        cache_mode: str,
        cache_hydration: Optional[str],
        resolved_cache_epoch: int,
        year: Optional[int],
        iteration: Optional[int],
        parent_run_id: Optional[str],
        phase: Optional[str] = None,
        stage: Optional[str] = None,
        code_identity_callable: Optional[Callable[..., Any]] = None,
        materialize_cached_output_paths: Optional[Dict[str, Path]] = None,
        materialize_cached_output_set_roots: Optional[Dict[str, Path]] = None,
        materialize_cached_outputs_dir: Optional[Path] = None,
        materialize_cached_outputs_source_root: Optional[Path] = None,
        output_sets: Optional[Mapping[str, OutputSet]] = None,
        requested_input_paths: Optional[Mapping[str, Any]] = None,
        requested_input_materialization: Optional[str] = None,
        requested_input_materialization_mode: Optional[str] = None,
        requested_input_artifact_ids: Optional[Mapping[str, str]] = None,
        profile_file_schema: bool | Literal["if_changed"] | None = None,
    ) -> Dict[str, Any]:
        """Build the kwargs payload passed into ``tracker.start_run``."""
        start_kwargs: Dict[str, Any] = {
            "run_id": run_id,
            "model": invocation.model,
            "config": config_for_run,
            "inputs": resolved_inputs or None,
            "tags": invocation.tags,
            "description": invocation.description,
            "cache_mode": cache_mode,
            "facet": invocation.facet,
            "facet_from": invocation.facet_from,
            "hash_inputs": invocation.identity_inputs,
            "year": year,
            "iteration": iteration,
            "parent_run_id": parent_run_id,
            "validate_cached_outputs": invocation.validate_cached_outputs,
            "validate_materialized_inputs": invocation.validate_materialized_inputs,
            "materialize_copy_mode": invocation.materialize_copy_mode,
            "cache_hydration_failure": invocation.cache_hydration_failure,
            "cache_epoch": resolved_cache_epoch,
        }
        if invocation.code_identity is not None:
            start_kwargs["code_identity"] = invocation.code_identity
        if invocation.code_identity_extra_deps is not None:
            start_kwargs["code_identity_extra_deps"] = list(
                invocation.code_identity_extra_deps
            )
        if code_identity_callable is not None:
            start_kwargs["_consist_code_identity_callable"] = code_identity_callable
        if invocation.command_identity is not None:
            start_kwargs["_consist_command_identity"] = dict(
                invocation.command_identity
            )
        if requested_input_materialization is not None:
            start_kwargs["requested_input_materialization"] = (
                requested_input_materialization
            )
        if requested_input_paths is not None:
            start_kwargs["requested_input_paths"] = {
                str(key): str(Path(value))
                for key, value in requested_input_paths.items()
            }
        if requested_input_artifact_ids is not None:
            start_kwargs["requested_input_artifact_ids"] = dict(
                requested_input_artifact_ids
            )
        identity_overrides: dict[str, Any] = {}
        capture_identity = build_output_set_captures_identity(output_sets)
        if capture_identity is not None:
            identity_overrides["__consist_output_set_captures__"] = capture_identity
        if invocation.declared_output_specs is not None:
            identity_overrides["__consist_declared_outputs__"] = (
                build_declared_outputs_identity(invocation.declared_output_specs)
            )
        if identity_overrides:
            start_kwargs["_consist_identity_config_overrides"] = identity_overrides
        requested_mode = requested_input_materialization_mode or (
            "copy" if requested_input_materialization == "requested" else None
        )
        if requested_mode is not None:
            start_kwargs["requested_input_materialization_mode"] = requested_mode
        optional_values: Dict[str, Any] = {
            "cache_version": invocation.cache_version,
            "phase": phase,
            "stage": stage,
            "facet_schema_version": invocation.facet_schema_version,
            "facet_index": invocation.facet_index,
            "cache_hydration": cache_hydration,
            "materialize_cached_output_paths": materialize_cached_output_paths,
            "materialize_cached_output_set_roots": materialize_cached_output_set_roots,
            "materialize_cached_outputs_dir": materialize_cached_outputs_dir,
            "materialize_cached_outputs_source_root": (
                materialize_cached_outputs_source_root
            ),
            "profile_file_schema": profile_file_schema,
            "allow_external_paths": invocation.allow_external_paths,
        }
        for key, value in optional_values.items():
            if value is not None:
                start_kwargs[key] = value
        return start_kwargs

    def _resolve_cache_hydration_targets(
        self,
        *,
        tracker: "Tracker",
        cache_hydration: Optional[str],
        validate_cached_outputs: Optional[str] = None,
        output_paths: Optional[Mapping[str, OutputPathRef]],
        output_sets: Optional[Mapping[str, OutputSet]],
        declared_output_specs: Optional[Mapping[str, DeclaredOutputSpec]] = None,
        run_id: str,
        model: str,
        description: Optional[str],
        year: Optional[int],
        iteration: Optional[int],
        parent_run_id: Optional[str],
        tags: Optional[List[str]],
    ) -> tuple[Optional[Dict[str, Path]], Optional[Dict[str, Path]], Optional[Path]]:
        """Resolve cache-hydration output materialization targets, if requested."""
        materialize_cached_output_paths: Optional[Dict[str, Path]] = None
        materialize_cached_output_set_roots: Optional[Dict[str, Path]] = None
        materialize_cached_outputs_dir: Optional[Path] = None
        if cache_hydration == "outputs-requested":
            if (
                output_paths is None
                and output_sets is None
                and declared_output_specs is None
            ):
                if validate_cached_outputs == "eager":
                    return {}, None, None
                raise ValueError(
                    format_problem_cause_fix(
                        problem=(
                            "cache_hydration='outputs-requested' requires "
                            "output_paths (or outputs={role: path} / output_sets)."
                        ),
                        cause=(
                            "Requested-output hydration needs explicit destination "
                            "paths."
                        ),
                        fix=(
                            "Declare outputs={key: path}, output_paths={key: path}, or "
                            "output_sets={key: OutputSet(root=...)} when using "
                            "cache_hydration='outputs-requested'."
                        ),
                    )
                )
            output_base_dir = self._helpers.preview_run_artifact_dir(
                tracker,
                run_id=run_id,
                model=model,
                description=description,
                year=year,
                iteration=iteration,
                parent_run_id=parent_run_id,
                tags=tags,
            )
            cached_specs = (
                declared_output_specs
                if declared_output_specs is not None
                else (
                    normalize_declared_outputs_mapping(output_paths)
                    if output_paths is not None
                    else None
                )
            )
            if cached_specs is not None:
                materialize_cached_output_paths = {
                    str(output_key): self._helpers.resolve_output_path(
                        tracker,
                        spec.raw_value,
                        output_base_dir,
                    )
                    for output_key, spec in cached_specs.items()
                }
            if output_sets is not None:
                materialize_cached_output_set_roots = {
                    str(output_key): self._helpers.resolve_output_path(
                        tracker,
                        output_set.root,
                        output_base_dir,
                    )
                    for output_key, output_set in output_sets.items()
                }
        elif cache_hydration == "outputs-all":
            materialize_cached_outputs_dir = self._helpers.preview_run_artifact_dir(
                tracker,
                run_id=run_id,
                model=model,
                description=description,
                year=year,
                iteration=iteration,
                parent_run_id=parent_run_id,
                tags=tags,
            )

        return (
            materialize_cached_output_paths,
            materialize_cached_output_set_roots,
            materialize_cached_outputs_dir,
        )

    def _prepare_run_invocation_context(
        self,
        *,
        fn: Optional[Callable[..., Any]],
        name: Optional[str],
        run_id: Optional[str],
        model: Optional[str],
        description: Optional[str],
        config: Optional[Dict[str, Any]],
        adapter: Optional["ConfigAdapter"],
        inputs: Optional[Union[Mapping[str, RunInputRef], Iterable[RunInputRef]]],
        input_keys: Optional[Iterable[str] | str],
        optional_input_keys: Optional[Iterable[str] | str],
        depends_on: Optional[List[RunInputRef]],
        tags: Optional[List[str]],
        facet: Optional[FacetLike],
        facet_from: Optional[List[str]],
        facet_schema_version: Optional[Union[str, int]],
        facet_index: Optional[bool],
        identity_inputs: IdentityInputs,
        year: Optional[int],
        iteration: Optional[int],
        phase: Optional[str],
        stage: Optional[str],
        parent_run_id: Optional[str],
        outputs: Optional[Union[Sequence[str], Mapping[str, OutputPathRef]]],
        output_paths: Optional[Mapping[str, OutputPathRef]],
        output_sets: Optional[Mapping[str, OutputSet]],
        profile_file_schema: bool | Literal["if_changed"] | None,
        cache_options: Optional[CacheOptions],
        output_policy: Optional[OutputPolicyOptions],
        execution_options: Optional[ExecutionOptions],
        runtime_kwargs: Optional[Mapping[str, Any]],
        apply_step_defaults: Optional[bool],
    ) -> RunInvocationContext:
        tracker = self._tracker
        execution_options = resolve_runtime_kwargs_alias(
            api_name="Tracker.run",
            execution_options=execution_options,
            runtime_kwargs=runtime_kwargs,
        )

        invocation = resolve_run_invocation(
            fn=fn,
            name=name,
            model=model,
            description=description,
            config=config,
            adapter=adapter,
            identity_inputs=identity_inputs,
            inputs=inputs,
            input_keys=input_keys,
            optional_input_keys=optional_input_keys,
            tags=tags,
            facet=facet,
            facet_from=facet_from,
            facet_schema_version=facet_schema_version,
            facet_index=facet_index,
            year=year,
            iteration=iteration,
            phase=phase,
            stage=stage,
            outputs=outputs,
            output_paths=output_paths,
            output_sets=output_sets,
            cache_options=cache_options,
            output_policy=output_policy,
            execution_options=execution_options,
            default_name_template=None,
            allow_template=None,
            apply_step_defaults=apply_step_defaults,
            consist_settings=tracker.settings,
            consist_workspace=tracker.run_dir,
            consist_state=tracker.current_consist,
            missing_name_error="Tracker.run requires a run name.",
            python_missing_fn_error="Tracker.run requires a callable fn.",
        )

        resolved_name = invocation.name
        config_plan = self._prepare_config_plan(
            adapter=invocation.adapter,
        )
        input_binding = invocation.input_binding
        requested_input_paths = invocation.input_paths
        requested_input_materialization = invocation.input_materialization
        requested_input_materialization_mode = invocation.input_materialization_mode
        requested_input_artifact_ids = invocation.requested_input_artifact_ids
        if (
            input_binding != "none"
            and invocation.inputs is not None
            and not isinstance(invocation.inputs, (Mapping, RealizationManifest))
        ):
            problem = (
                "load_inputs=True requires inputs to be a dict."
                if invocation.load_inputs is True and input_binding == "loaded"
                else f"input_binding={input_binding!r} requires inputs to be a dict."
            )
            fix = (
                "Pass inputs as a mapping (for example {'data': path}) or set "
                "ExecutionOptions(load_inputs=False)."
                if invocation.load_inputs is True and input_binding == "loaded"
                else "Pass inputs as a mapping (for example {'data': path}) or use "
                "input_binding='none' when inputs are identity-only."
            )
            raise ValueError(
                format_problem_cause_fix(
                    problem=problem,
                    cause=(
                        "Automatic input binding needs named inputs so Consist can "
                        "match function parameters."
                    ),
                    fix=fix,
                )
            )

        cache_hydration = invocation.cache_hydration
        if cache_hydration is None and input_binding != "none":
            needs_pre_step_hydration = invocation.requested_input_binding in {
                "paths",
                "loaded",
            }
            if not needs_pre_step_hydration and fn is not None:
                declared_out_keys = set(invocation.declared_output_specs or ()) | set(
                    invocation.output_paths or ()
                )
                param_kinds = infer_parameter_binding_kinds(fn)
                needs_pre_step_hydration = any(
                    kind in {"path", "loaded"}
                    and param_name not in declared_out_keys
                    and (not isinstance(inputs, Mapping) or param_name in inputs)
                    for param_name, kind in param_kinds.items()
                )
            if needs_pre_step_hydration:
                cache_hydration = "inputs-missing"

        if (
            invocation.input_keys is not None
            or invocation.optional_input_keys is not None
        ):
            warnings.warn(
                "Tracker.run ignores input_keys/optional_input_keys; use inputs mapping instead.",
                DeprecationWarning,
                stacklevel=2,
            )

        partitioned_inputs = partition_manifest_inputs(
            invocation.inputs,
            depends_on,
        )
        inputs_for_resolution = partitioned_inputs.ordinary_inputs
        input_binding_roles = partitioned_inputs.input_binding_roles
        resolved_inputs, input_artifacts_by_key = self._helpers.resolve_input_refs(
            tracker,
            inputs_for_resolution,
            partitioned_inputs.ordinary_depends_on,
            include_keyed_artifacts=(
                invocation.executor == "python"
                or requested_input_materialization == "requested"
            ),
        )
        if (
            requested_input_materialization == "requested"
            and requested_input_paths is not None
        ):
            missing_requested_keys = sorted(
                set(requested_input_paths) - set(input_artifacts_by_key)
            )
            if missing_requested_keys:
                raise ValueError(
                    format_problem_cause_fix(
                        problem=(
                            "execution_options.input_paths contains keys that are "
                            "not present in the resolved input artifact set."
                        ),
                        cause=(
                            "Requested input staging only works for explicitly keyed "
                            "input artifacts."
                        ),
                        fix=(
                            "Use input_paths keys drawn from the resolved inputs "
                            f"mapping. Unknown keys: {missing_requested_keys}."
                        ),
                    )
                )
            requested_input_artifact_ids = {
                key: str(input_artifacts_by_key[key].id)
                for key in requested_input_paths
            }

        if run_id is None:
            run_id = f"{resolved_name}_{uuid.uuid4().hex[:8]}"

        (
            materialize_cached_output_paths,
            materialize_cached_output_set_roots,
            materialize_cached_outputs_dir,
        ) = self._resolve_cache_hydration_targets(
            tracker=tracker,
            cache_hydration=cache_hydration,
            validate_cached_outputs=invocation.validate_cached_outputs,
            output_paths=invocation.output_paths,
            output_sets=invocation.output_sets,
            declared_output_specs=invocation.declared_output_specs,
            run_id=run_id,
            model=invocation.model,
            description=invocation.description,
            year=year,
            iteration=iteration,
            parent_run_id=parent_run_id,
            tags=invocation.tags,
        )

        cache_mode = invocation.cache_mode
        if invocation.executor == "container" and cache_mode != "overwrite":
            logging.warning(
                "[Consist] executor='container' uses container-level caching; forcing cache_mode='overwrite'."
            )
            cache_mode = "overwrite"

        resolved_cache_epoch = (
            tracker._cache_epoch
            if invocation.cache_epoch is None
            else invocation.cache_epoch
        )
        config_for_run = self._build_config_for_run(
            config=invocation.config,
            config_plan=config_plan,
            run_id=run_id,
        )
        start_kwargs = self._build_start_kwargs(
            invocation=invocation,
            run_id=run_id,
            config_for_run=config_for_run,
            resolved_inputs=resolved_inputs,
            input_binding_roles=input_binding_roles,
            cache_mode=cache_mode,
            cache_hydration=cache_hydration,
            resolved_cache_epoch=resolved_cache_epoch,
            year=year,
            iteration=iteration,
            parent_run_id=parent_run_id,
            phase=phase,
            stage=stage,
            code_identity_callable=(
                fn if invocation.executor == "python" and fn is not None else None
            ),
            materialize_cached_output_paths=materialize_cached_output_paths,
            materialize_cached_output_set_roots=materialize_cached_output_set_roots,
            materialize_cached_outputs_dir=materialize_cached_outputs_dir,
            materialize_cached_outputs_source_root=(
                Path(invocation.materialize_cached_outputs_source_root)
                if invocation.materialize_cached_outputs_source_root is not None
                else None
            ),
            output_sets=invocation.output_sets,
            requested_input_paths=requested_input_paths,
            requested_input_materialization=requested_input_materialization,
            requested_input_materialization_mode=(requested_input_materialization_mode),
            requested_input_artifact_ids=requested_input_artifact_ids,
            profile_file_schema=profile_file_schema,
        )

        declared_input_role_set: set[str] = set()
        for raw_keys in (invocation.input_keys, invocation.optional_input_keys):
            if isinstance(raw_keys, str):
                declared_input_role_set.add(raw_keys)
            elif raw_keys is not None:
                declared_input_role_set.update(str(k) for k in raw_keys)
        if isinstance(invocation.inputs, Mapping):
            declared_input_role_set.update(str(k) for k in invocation.inputs.keys())
        if fn is not None:
            from consist.core.decorators import StepDefinition

            try:
                fn_dict = fn.__dict__
            except AttributeError:
                fn_dict = {}
            step_def = fn_dict.get("__consist_step__")
            if isinstance(step_def, StepDefinition):
                for raw_keys in (step_def.input_keys, step_def.optional_input_keys):
                    if isinstance(raw_keys, str):
                        declared_input_role_set.add(raw_keys)
                    elif isinstance(raw_keys, Iterable):
                        declared_input_role_set.update(str(k) for k in raw_keys)
                if isinstance(step_def.inputs, Mapping):
                    declared_input_role_set.update(
                        str(k) for k in step_def.inputs.keys()
                    )

        return RunInvocationContext(
            resolved_name=resolved_name,
            config=invocation.config,
            config_plan=config_plan,
            outputs=invocation.outputs,
            output_paths=invocation.output_paths,
            output_sets=invocation.output_sets,
            profile_file_schema=profile_file_schema,
            inputs=inputs_for_resolution,
            output_mismatch=invocation.output_mismatch,
            output_missing=invocation.output_missing,
            run_completion_archive=invocation.run_completion_archive,
            executor=invocation.executor,
            container=invocation.container,
            runtime_kwargs=invocation.runtime_kwargs,
            inject_context=invocation.inject_context,
            input_binding=input_binding,
            resolved_inputs=resolved_inputs,
            input_binding_roles=input_binding_roles,
            input_artifacts_by_key=input_artifacts_by_key,
            requested_input_paths=(
                {str(key): Path(value) for key, value in requested_input_paths.items()}
                if requested_input_paths is not None
                else None
            ),
            requested_input_materialization=requested_input_materialization,
            requested_input_materialization_mode=(requested_input_materialization_mode),
            requested_input_artifact_ids=requested_input_artifact_ids,
            run_id=run_id,
            start_kwargs=start_kwargs,
            declared_output_specs=invocation.declared_output_specs,
            requested_input_binding=invocation.requested_input_binding,
            declared_input_roles=frozenset(declared_input_role_set),
            manifest_bindings=partitioned_inputs.manifest_bindings,
            manifest_entries_by_key=partitioned_inputs.manifest_entries_by_key,
            source_manifest=partitioned_inputs.source_manifest,
        )

    @staticmethod
    def _apply_missing_output_policy(
        label: str,
        missing: List[str],
        *,
        policy: Literal["warn", "error", "ignore"],
    ) -> None:
        if not missing:
            return
        msg = f"{label} missing outputs: {missing}"
        if policy == "error":
            raise RuntimeError(msg)
        if policy == "warn":
            logging.warning("[Consist] %s", msg)

    @staticmethod
    def _apply_output_mismatch_policy(
        msg: str,
        *,
        policy: Literal["warn", "error", "ignore"],
    ) -> bool:
        if policy == "error":
            raise RuntimeError(msg)
        if policy == "warn":
            logging.warning("[Consist] %s", msg)
        return False

    @staticmethod
    def _verified_completion_archive_destinations(
        *,
        tracker: "Tracker",
        all_outputs: Mapping[str, Artifact],
        resolved_archive_root: Path,
        archive_root_str: str,
    ) -> Optional[Dict[str, Path]]:
        """Return ``{key: dest}`` if all non-virtual outputs are already verified in the archive root."""
        archive_service = tracker._archive_service
        non_virtual = [
            (key, art)
            for key, art in all_outputs.items()
            if not archive_service.is_virtual_unbacked_artifact(art)
            and manages_artifact_bytes(art)
        ]
        if not non_virtual:
            return {}

        archive_root_path = Path(resolved_archive_root).expanduser().absolute()
        try:
            if (
                not archive_root_path.exists()
                or archive_service._has_symlink_component(archive_root_path)
                or not archive_root_path.is_dir()
            ):
                return None
        except OSError:
            return None

        artifact_ids = [art.id for _, art in non_virtual if art.id is not None]
        recovery_locs_by_id = (
            tracker.db.get_artifacts_recovery_locations_bulk(artifact_ids)
            if tracker.db is not None and artifact_ids
            else {}
        )

        resolver = tracker.location_resolver
        resolved_archive_root_path = archive_root_path.resolve()
        destinations: Dict[str, Path] = {}
        for key, art in non_virtual:
            locs = recovery_locs_by_id.get(art.id, ()) if art.id is not None else ()
            extracted_roots = [
                extracted
                for row in locs
                if (
                    extracted := resolver.extract_recovery_root(
                        art.uri, row, resolve=True
                    )
                )
                is not None
            ]
            roots = tracker.fs.normalize_recovery_roots(extracted_roots)
            if archive_root_str not in roots:
                return None
            relative_path = tracker.fs.get_remappable_relative_path(art.uri)
            if relative_path is None:
                return None
            raw_dest = archive_root_path / relative_path
            try:
                rel_parts = raw_dest.relative_to(archive_root_path).parts
            except ValueError:
                return None
            cur = archive_root_path
            for part in rel_parts:
                cur = cur / part
                if cur.is_symlink():
                    return None
            dest = raw_dest.resolve()
            if not dest.is_relative_to(resolved_archive_root_path):
                return None

            expected_coord = tracker.fs.archive_coordinate_for_root(
                art.uri, archive_root_str
            )[:3]
            archive_row = None
            for loc in locs:
                if (
                    loc.mount_name,
                    loc.mount_instance_id,
                    loc.uri,
                ) == expected_coord:
                    archive_row = loc
                    break

            is_valid, _ = verify_and_settle_candidate(
                tracker.db,
                dest,
                art,
                row=archive_row,
                verify_digest=False,
            )
            if not is_valid:
                return None
            destinations[key] = dest
        return destinations

    def _apply_run_completion_archive_policy(
        self,
        *,
        tracker: "Tracker",
        current_consist: Any,
        outputs_map: Dict[str, Artifact],
        policy: Optional[Union[RunCompletionArchivePolicy, Literal[False]]],
        cache_hit: bool = False,
    ) -> Dict[str, Artifact]:
        pending_override = (
            current_consist._pending_archive_policy
            if current_consist is not None
            else None
        )
        effective_policy = pending_override if pending_override is not None else policy
        if effective_policy is None or effective_policy is False:
            return outputs_map

        resolved_archive_root = effective_policy.resolve_archive_root()
        if resolved_archive_root is None:
            return outputs_map

        archive_root_str = tracker.fs.normalize_recovery_roots(resolved_archive_root)[0]

        all_outputs: Dict[str, Artifact] = {
            art.key: art for art in current_consist.outputs
        }
        all_outputs.update(outputs_map)
        if not all_outputs:
            return outputs_map

        for key, art in outputs_map.items():
            if art.abs_path is not None:
                current_consist.sync_output_artifact(
                    key=key,
                    abs_path=art.abs_path,
                    preserve_existing_abs_path=True,
                )

        def _finalize_refreshed_outputs(
            resolve_updated: Callable[[str, Artifact], Artifact],
        ) -> Dict[str, Artifact]:
            refreshed: Dict[str, Artifact] = {}
            for key, art in outputs_map.items():
                updated = resolve_updated(key, art).with_resolver(tracker)
                refreshed[key] = updated
                if current_consist is not None:
                    current_consist.replace_artifact(updated, direction="output")
                if (
                    tracker._active_coupler is not None
                    and key in tracker._active_coupler
                ):
                    tracker._active_coupler.set(key, updated)
            return refreshed

        if cache_hit:
            verified_destinations = self._verified_completion_archive_destinations(
                tracker=tracker,
                all_outputs=all_outputs,
                resolved_archive_root=resolved_archive_root,
                archive_root_str=archive_root_str,
            )
            if verified_destinations is not None:

                def _resolve_verified(key: str, art: Artifact) -> Artifact:
                    dest = verified_destinations.get(key)
                    if dest is not None and (
                        effective_policy.mode == "move" or art.abs_path is None
                    ):
                        return art.with_abs_path(resolve_artifact_entry_path(art, dest))
                    return art

                return _finalize_refreshed_outputs(_resolve_verified)

        from consist.core.tracker_archive import ArchiveSourceMissingError

        try:
            archived = tracker._archive_service.archive_current_run_outputs_for_completion_policy(
                resolved_archive_root,
                mode=effective_policy.mode,
                prepend_source_mount_root=effective_policy.prepend_source_mount_root,
            )
        except ArchiveSourceMissingError as exc:
            if not cache_hit or not exc.safe_to_skip:
                raise
            logging.warning(
                "[Consist Warning] Skipping completion archival for cache-hit run %s: "
                "%s. Returning cached outputs as-is; bytes may be unavailable.",
                current_consist.run.id,
                exc,
            )
            return _finalize_refreshed_outputs(lambda _key, art: art)

        synced_by_key: Dict[str, Artifact] = {
            art.key: art for art in current_consist.outputs
        }
        synced_by_key.update(archived.outputs)

        missing_recovery_keys: list[str] = []
        for key, art in all_outputs.items():
            if tracker._archive_service.is_virtual_unbacked_artifact(art) or (
                not manages_artifact_bytes(art)
            ):
                continue
            updated_art = synced_by_key.get(key, art)
            roots = tracker.fs.normalize_recovery_roots(
                tracker.artifact_recovery_roots(updated_art)
            )
            if archive_root_str not in roots:
                missing_recovery_keys.append(key)

        if missing_recovery_keys:
            raise RuntimeError(
                f"RunCompletionArchivePolicy failed to record recovery_roots "
                f"under {archive_root_str!r} for outputs: "
                f"{sorted(missing_recovery_keys)}"
            )

        def _resolve_archived(key: str, art: Artifact) -> Artifact:
            synced = synced_by_key.get(key)
            if synced is None:
                return art
            updated = art.with_meta(dict(synced.meta), merge=False)
            if (
                effective_policy.mode == "move" or updated.abs_path is None
            ) and synced.abs_path is not None:
                updated = updated.with_abs_path(synced.abs_path)
            return updated

        refreshed_outputs = _finalize_refreshed_outputs(_resolve_archived)
        tracker._flush_json()
        return refreshed_outputs

    @staticmethod
    def _log_output_value(
        tracker: "Tracker",
        output_key: str,
        output_value: Optional[ArtifactRef],
    ) -> Optional[Artifact]:
        if output_value is None:
            return None
        return tracker.log_artifact(
            output_value,
            key=output_key,
            direction="output",
        )

    @staticmethod
    def _default_output_key(
        *,
        fn: Optional[Callable[..., Any]],
        resolved_name: str,
    ) -> str:
        fn_name = getattr(fn, "__name__", None) if fn is not None else None
        if isinstance(fn_name, str) and fn_name and fn_name != "<lambda>":
            return fn_name
        return resolved_name

    @staticmethod
    def _try_infer_artifact_outputs(
        *,
        tracker: "Tracker",
        fn: Optional[Callable[..., Any]],
        resolved_name: str,
        result: Any,
    ) -> Optional[Dict[str, Artifact]]:
        if isinstance(result, (Artifact, Path, HasConsistArtifact)):
            output_key = RunTraceCoordinator._default_output_key(
                fn=fn,
                resolved_name=resolved_name,
            )
            logged = RunTraceCoordinator._log_output_value(
                tracker,
                output_key,
                cast(Optional[ArtifactRef], result),
            )
            if logged is None:
                return {}
            return {output_key: logged}

        if isinstance(result, dict):
            if not all(
                isinstance(output_key, str)
                and isinstance(output_value, (Artifact, Path, HasConsistArtifact))
                for output_key, output_value in result.items()
            ):
                return None
            inferred: Dict[str, Artifact] = {}
            with tracker.persistence.batch_artifact_writes():
                for output_key, output_value in result.items():
                    logged = RunTraceCoordinator._log_output_value(
                        tracker,
                        output_key,
                        cast(Optional[ArtifactRef], output_value),
                    )
                    if logged is not None:
                        inferred[output_key] = logged
            return inferred

        return None

    def _apply_pending_output_meta(
        self,
        *,
        tracker: "Tracker",
        current_consist: Any,
        outputs_map: Dict[str, Artifact],
    ) -> None:
        if current_consist is None or tracker.is_cached:
            return
        pending_meta_by_key = current_consist._pending_output_meta
        if not pending_meta_by_key:
            return

        updated_any = False
        for key, entry in list(pending_meta_by_key.items()):
            candidates: list[Artifact] = [
                recorded for recorded in current_consist.outputs if recorded.key == key
            ]
            mapped_art = outputs_map.get(key)
            if mapped_art is not None and all(
                id(mapped_art) != id(c) for c in candidates
            ):
                candidates.append(mapped_art)
            if not candidates:
                continue

            unapplied = [c for c in candidates if id(c) not in entry.applied_object_ids]
            if not unapplied:
                pending_meta_by_key.pop(key, None)
                continue

            primary_art = unapplied[-1]
            existing_meta = (
                dict(primary_art.meta)
                if isinstance(primary_art.meta, MappingABC)
                else {}
            )
            from consist.models.artifact import merge_artifact_output_meta

            merged_meta = merge_artifact_output_meta(
                existing_meta,
                entry.meta,
                merge=entry.merge,
            )

            updated_primary = primary_art.with_meta(
                dict(merged_meta), merge=False
            ).with_resolver(tracker)
            current_consist.outputs = [
                c.with_meta(dict(merged_meta), merge=False).with_resolver(tracker)
                if c.key == key
                else c
                for c in current_consist.outputs
            ]
            if key in outputs_map:
                outputs_map[key] = (
                    outputs_map[key]
                    .with_meta(dict(merged_meta), merge=False)
                    .with_resolver(tracker)
                )
            if tracker._active_coupler is not None and key in tracker._active_coupler:
                tracker._active_coupler.set(key, updated_primary)
            if tracker.db is not None:
                tracker.db.update_artifact_meta(updated_primary, dict(merged_meta))
            pending_meta_by_key.pop(key, None)
            updated_any = True

        if updated_any:
            tracker._flush_json()

    def _log_declared_output_specs(
        self,
        *,
        tracker: "Tracker",
        resolved_name: str,
        declared_output_specs: Optional[Mapping[str, DeclaredOutputSpec]] = None,
        output_paths: Optional[Mapping[str, OutputPathRef]] = None,
        output_base_dir: Path,
        profile_file_schema: bool | Literal["if_changed"] | None,
        output_missing: Literal["warn", "error", "ignore"] = "warn",
        on_missing_outputs: Callable[[str, List[str]], None],
    ) -> Dict[str, Artifact]:
        outputs_map: Dict[str, Artifact] = {}
        if not declared_output_specs and not output_paths:
            return outputs_map
        if declared_output_specs and tracker.is_cached:
            return outputs_map

        # Unify legacy output_paths={k: ref} and outputs={k: path_or_spec} into one loop.
        entries: list[
            tuple[str, ArtifactRef, Optional[OutputArtifactSpec], bool, bool]
        ] = []
        if declared_output_specs:
            for role, spec in declared_output_specs.items():
                entries.append(
                    (role, spec.raw_value, spec.artifact_spec, spec.is_dir, True)
                )
        if output_paths:
            for output_key, ref in output_paths.items():
                artifact_spec = ref if isinstance(ref, OutputArtifactSpec) else None
                entries.append(
                    (
                        str(output_key),
                        _output_spec_path(ref),
                        artifact_spec,
                        False,
                        False,
                    )
                )

        with tracker.persistence.batch_artifact_writes():
            for role, raw_ref, artifact_spec, is_dir, strict_missing_error in entries:
                ref_path = self._helpers.resolve_output_path(
                    tracker, raw_ref, output_base_dir
                )
                if not ref_path.exists():
                    if (
                        tracker.is_cached
                        and tracker.current_consist is not None
                        and any(
                            art.key == role for art in tracker.current_consist.outputs
                        )
                    ):
                        continue
                    if strict_missing_error:
                        if output_missing == "error":
                            raise MissingOutputError(role=role, path=ref_path)
                        if output_missing == "warn":
                            logging.warning(
                                "[Consist] Run %r missing output %r at %s",
                                resolved_name,
                                role,
                                ref_path,
                            )
                    else:
                        on_missing_outputs(f"Run {resolved_name!r}", [role])
                    continue

                spec_or_ref: OutputPathRef = (
                    artifact_spec if artifact_spec is not None else raw_ref
                )
                log_kwargs = _output_spec_log_kwargs(
                    spec_or_ref,
                    default_profile_file_schema=profile_file_schema,
                )
                if (
                    strict_missing_error
                    and (is_dir or ref_path.is_dir())
                    and (
                        artifact_spec is None
                        or not is_store_driver(artifact_spec.driver)
                    )
                ):
                    log_kwargs["directory_artifact"] = True
                if (
                    tracker.current_consist is not None
                    and not tracker.is_cached
                    and role in tracker.current_consist._pending_output_meta
                ):
                    pending_entry = tracker.current_consist._pending_output_meta[role]
                    if (
                        not pending_entry.merge
                        and artifact_spec is not None
                        and artifact_spec.meta
                    ):
                        for meta_key in artifact_spec.meta.keys():
                            if meta_key not in (
                                "directory_artifact",
                                "directory_allow_extra_files",
                            ):
                                log_kwargs.pop(meta_key, None)
                    for dir_flag in (
                        "directory_artifact",
                        "directory_allow_extra_files",
                    ):
                        if dir_flag in pending_entry.meta and isinstance(
                            pending_entry.meta[dir_flag], bool
                        ):
                            log_kwargs[dir_flag] = pending_entry.meta[dir_flag]
                    if "hashing_strategy" in pending_entry.meta and pending_entry.meta[
                        "hashing_strategy"
                    ] in ("full", "fast"):
                        log_kwargs["hashing_strategy"] = pending_entry.meta[
                            "hashing_strategy"
                        ]
                if isinstance(raw_ref, Artifact):
                    outputs_map[role] = tracker.log_artifact(
                        raw_ref,
                        key=role,
                        direction="output",
                        **log_kwargs,
                    )
                else:
                    outputs_map[role] = tracker.log_artifact(
                        ref_path,
                        key=role,
                        direction="output",
                        **log_kwargs,
                    )
        return outputs_map

    def _normalize_run_outputs(
        self,
        *,
        tracker: "Tracker",
        current_consist: Any,
        fn: Optional[Callable[..., Any]],
        resolved_name: str,
        outputs: Optional[List[str]],
        output_paths: Optional[Mapping[str, OutputPathRef]],
        output_sets: Optional[Mapping[str, OutputSet]],
        declared_output_specs: Optional[Mapping[str, DeclaredOutputSpec]] = None,
        output_missing: Literal["warn", "error", "ignore"] = "warn",
        profile_file_schema: bool | Literal["if_changed"] | None,
        result: Any,
        captured_outputs: Mapping[str, Artifact],
        on_missing_outputs: Callable[[str, List[str]], None],
        on_output_mismatch: Callable[[str], bool],
    ) -> Dict[str, Artifact]:
        output_base_dir = tracker.run_artifact_dir()
        outputs_map = self._log_declared_output_specs(
            tracker=tracker,
            resolved_name=resolved_name,
            declared_output_specs=declared_output_specs,
            output_paths=output_paths,
            output_base_dir=output_base_dir,
            profile_file_schema=profile_file_schema,
            output_missing=output_missing,
            on_missing_outputs=on_missing_outputs,
        )

        if outputs:
            if result is None:
                pass
            elif isinstance(result, dict):
                with tracker.persistence.batch_artifact_writes():
                    for output_key, output_value in result.items():
                        logged = self._log_output_value(
                            tracker,
                            str(output_key),
                            cast(Optional[ArtifactRef], output_value),
                        )
                        if logged is not None:
                            outputs_map[str(output_key)] = logged
            elif isinstance(result, (list, tuple)):
                if len(result) != len(outputs):
                    on_output_mismatch(
                        "Output list length does not match declared outputs."
                    )
                else:
                    with tracker.persistence.batch_artifact_writes():
                        for output_key, output_value in zip(outputs, result):
                            logged = self._log_output_value(
                                tracker,
                                output_key,
                                cast(Optional[ArtifactRef], output_value),
                            )
                            if logged is not None:
                                outputs_map[output_key] = logged
            elif isinstance(result, pd.DataFrame):
                if len(outputs) != 1:
                    on_output_mismatch(
                        "Single return value does not match declared outputs."
                    )
                else:
                    # Tabular return values are the primary inputs for typed and
                    # grouped analysis, so capture a lightweight schema by
                    # default. This lets downstream grouped views select these
                    # artifacts without extra notebook-side plumbing.
                    outputs_map[outputs[0]] = tracker.log_dataframe(
                        result,
                        key=outputs[0],
                        profile_file_schema=True,
                    )
            elif isinstance(result, pd.Series):
                if len(outputs) != 1:
                    on_output_mismatch(
                        "Single return value does not match declared outputs."
                    )
                else:
                    # Keep Series output behavior aligned with DataFrames: the
                    # one-column frame should be queryable by grouped views.
                    outputs_map[outputs[0]] = tracker.log_dataframe(
                        result.to_frame(name=outputs[0]),
                        key=outputs[0],
                        profile_file_schema=True,
                    )
            elif _is_pyarrow_table(result):
                if len(outputs) != 1:
                    on_output_mismatch(
                        "Single return value does not match declared outputs."
                    )
                else:
                    import pyarrow.parquet as pq

                    key_name = outputs[0]
                    if (
                        declared_output_specs is not None
                        and key_name in declared_output_specs
                    ):
                        target_path = self._helpers.resolve_output_path(
                            tracker,
                            declared_output_specs[key_name].raw_value,
                            output_base_dir,
                        )
                    elif output_paths is not None and key_name in output_paths:
                        target_path = self._helpers.resolve_output_path(
                            tracker,
                            _output_spec_path(output_paths[key_name]),
                            output_base_dir,
                        )
                    else:
                        target_path = output_base_dir / f"{key_name}.parquet"
                    target_path.parent.mkdir(parents=True, exist_ok=True)
                    pq.write_table(result, target_path)
                    outputs_map[key_name] = tracker.log_artifact(
                        target_path,
                        key=key_name,
                        direction="output",
                        driver="parquet",
                        profile_file_schema=True,
                    )
            elif self._helpers.is_xarray_dataset(result):
                if len(outputs) != 1:
                    on_output_mismatch(
                        "Single return value does not match declared outputs."
                    )
                else:
                    key_name = outputs[0]
                    output_path = output_base_dir / f"{key_name}.zarr"
                    self._helpers.write_xarray_dataset(result, output_path)
                    outputs_map[key_name] = tracker.log_artifact(
                        output_path,
                        key=key_name,
                        direction="output",
                        driver="zarr",
                    )
            elif isinstance(result, (Artifact, str, Path, HasConsistArtifact)):
                if len(outputs) != 1:
                    on_output_mismatch(
                        "Single return value does not match declared outputs."
                    )
                else:
                    logged = self._log_output_value(
                        tracker,
                        outputs[0],
                        cast(Optional[ArtifactRef], result),
                    )
                    if logged is not None:
                        outputs_map[outputs[0]] = logged
            else:
                raise TypeError(f"Run returned unsupported type {type(result)}")
        elif result is not None:
            inferred_outputs = None
            if output_paths is None:
                inferred_outputs = self._try_infer_artifact_outputs(
                    tracker=tracker,
                    fn=fn,
                    resolved_name=resolved_name,
                    result=result,
                )
            if inferred_outputs is not None:
                outputs_map.update(inferred_outputs)
            else:
                logging.warning(
                    "[Consist] Run %r returned a value but no outputs were declared; ignoring return value.",
                    resolved_name,
                )

        if captured_outputs:
            for output_key, artifact in captured_outputs.items():
                outputs_map.setdefault(output_key, artifact)

        logged_outputs = {
            artifact.key: artifact for artifact in current_consist.outputs
        }
        if outputs:
            missing_keys = [
                output_key
                for output_key in outputs
                if output_key not in outputs_map and output_key not in logged_outputs
            ]
            on_missing_outputs(f"Run {resolved_name!r}", missing_keys)
            for output_key in outputs:
                if output_key not in outputs_map and output_key in logged_outputs:
                    outputs_map[output_key] = logged_outputs[output_key]
        elif outputs is None and logged_outputs:
            for output_key, artifact in logged_outputs.items():
                outputs_map.setdefault(output_key, artifact)

        if output_sets:
            output_base_dir = tracker.run_artifact_dir()
            try:
                registered_sets = register_output_sets(
                    tracker=tracker,
                    output_sets=output_sets,
                    config=(
                        current_consist.config
                        if isinstance(current_consist.config, Mapping)
                        else None
                    ),
                    output_base_dir=output_base_dir,
                    profile_file_schema=profile_file_schema,
                )
            except ValueError:
                raise
            outputs_map.update(registered_sets)

        self._apply_pending_output_meta(
            tracker=tracker,
            current_consist=current_consist,
            outputs_map=outputs_map,
        )

        return outputs_map

    def _execute_container_run(
        self,
        *,
        tracker: "Tracker",
        run_id: str,
        run: Any,
        resolved_name: str,
        output_paths: Optional[Mapping[str, OutputPathRef]],
        container: Any,
        input_binding: InputBindingMode,
        resolved_inputs: List[ArtifactRef],
        on_missing_outputs: Callable[[str, List[str]], None],
    ) -> RunResult:
        if container is None or output_paths is None:
            raise RuntimeError(
                "Container execution requires container and output_paths."
            )
        if input_binding != "none":
            raise ValueError(
                format_problem_cause_fix(
                    problem=(
                        "executor='container' does not support automatic input binding."
                    ),
                    cause=(
                        "Input binding is only supported for Python callable execution."
                    ),
                    fix=(
                        "Use input_binding='none' (or legacy load_inputs=False) for "
                        "container runs and pass inputs through inputs=... only for "
                        "identity and lineage."
                    ),
                )
            )
        if not isinstance(container, MappingABC):
            raise TypeError(
                format_problem_cause_fix(
                    problem="container must be a mapping of run_container arguments.",
                    cause="The provided container spec is not a mapping object.",
                    fix=(
                        "Pass execution_options=ExecutionOptions(container={...}) "
                        "with key/value options."
                    ),
                )
            )

        from consist.integrations.containers import run_container

        container_args = dict(container)
        image = container_args.pop("image", None)
        command = container_args.pop("command", None)
        backend_type = container_args.pop("backend", None) or container_args.pop(
            "backend_type", None
        )
        backend_type = backend_type or "docker"
        environment = container_args.pop("environment", None) or {}
        working_dir = container_args.pop("working_dir", None)
        volumes = container_args.pop("volumes", None) or {}
        pull_latest = bool(container_args.pop("pull_latest", False))
        lineage_mode = container_args.pop("lineage_mode", "full")

        if container_args:
            raise ValueError(
                format_problem_cause_fix(
                    problem=(
                        "Unknown container options were provided: "
                        f"{sorted(container_args.keys())}."
                    ),
                    cause=(
                        "The container spec includes keys that are not accepted "
                        "by the run_container integration."
                    ),
                    fix=(
                        "Remove unknown keys and keep only supported fields "
                        "(for example image, command, backend, environment, "
                        "volumes, working_dir, pull_latest, lineage_mode)."
                    ),
                )
            )
        if image is None or command is None:
            raise ValueError(
                format_problem_cause_fix(
                    problem="container spec must include image and command.",
                    cause=(
                        "Container execution cannot start without an image and command."
                    ),
                    fix=(
                        "Set container={'image': '...', 'command': [...]} in "
                        "ExecutionOptions."
                    ),
                )
            )

        output_base_dir = tracker.run_artifact_dir()
        resolved_output_paths: Dict[str, Union[str, Path]] = {
            str(key): self._helpers.resolve_output_path(
                tracker, _output_spec_path(ref), output_base_dir
            )
            for key, ref in output_paths.items()
        }
        output_log_kwargs = {
            str(key): _output_spec_log_kwargs(
                ref,
                default_profile_file_schema=None,
            )
            for key, ref in output_paths.items()
        }

        result = run_container(
            tracker=tracker,
            run_id=run_id,
            image=image,
            command=command,
            volumes=volumes,
            inputs=resolved_inputs,
            outputs=resolved_output_paths,
            environment=environment,
            working_dir=working_dir,
            backend_type=backend_type,
            pull_latest=pull_latest,
            lineage_mode=lineage_mode,
            output_log_kwargs=output_log_kwargs,
        )

        outputs_map = dict(result.artifacts)
        missing = [key for key in output_paths.keys() if key not in outputs_map]
        on_missing_outputs(f"Run {resolved_name!r}", missing)

        return RunResult(
            run=run,
            outputs=outputs_map,
            cache_hit=result.cache_hit,
        )

    def _execute_python_run(
        self,
        *,
        tracker: "Tracker",
        active_tracker: "Tracker",
        fn: Optional[Callable[..., Any]],
        resolved_name: str,
        config: Optional[Union[Dict[str, Any], BaseModel]],
        inputs: Optional[Union[Mapping[str, RunInputRef], Iterable[RunInputRef]]],
        runtime_kwargs_dict: Optional[Mapping[str, Any]],
        inject_context: Optional[Union[bool, str]],
        input_binding: InputBindingMode,
        requested_input_binding: Optional[InputBindingMode] = None,
        input_artifacts_by_key: Dict[str, Artifact],
        requested_input_paths: Optional[Mapping[str, Path]],
        declared_output_specs: Optional[Mapping[str, DeclaredOutputSpec]] = None,
        output_paths: Optional[Mapping[str, OutputPathRef]] = None,
        capture_dir: Optional[Path],
        capture_pattern: str,
        canonicalization: Optional["CanonicalizationSnapshot"] = None,
        declared_input_roles: frozenset[str] = frozenset(),
        manifest_entries_by_key: Optional[
            Mapping[str, Union[ManifestEntry, RealizationManifest]]
        ] = None,
        source_manifest: Optional[RealizationManifest] = None,
    ) -> tuple[Any, Dict[str, Artifact]]:
        """
        Execute one Python callable inside prepared run context.

        Parameters
        ----------
        tracker, active_tracker : Tracker
            Run tracker and tracker currently installed for the callable.
        fn : callable, optional
            Python function selected by the run invocation. It must be present
            for this executor.
        resolved_name : str
            Resolved run name used in diagnostics and output handling.
        config, inputs, runtime_kwargs_dict, inject_context, input_binding,
        input_artifacts_by_key, requested_input_paths, capture_dir,
        capture_pattern
            Resolved invocation settings, inputs, and output-capture controls.
        canonicalization : CanonicalizationSnapshot, optional
            Immutable facts from the config plan to expose only through an
            injected ``RunContext``.

        Returns
        -------
        tuple[Any, dict[str, Artifact]]
            Callable return value and artifacts logged from captured outputs.

        Raises
        ------
        ValueError
            If no callable is supplied or required runtime arguments are absent.

        Notes
        -----
        Canonicalization observations are injected into Python context only;
        they are not serialized into container commands, environment variables,
        or mounts.
        """
        runtime_kwargs = dict(runtime_kwargs_dict or {})
        required_runtime = getattr(fn, "__consist_runtime_required__", ())
        if required_runtime:
            missing = [
                required_name
                for required_name in required_runtime
                if required_name not in runtime_kwargs
            ]
            if missing:
                missing_list = ", ".join(sorted(missing))
                raise ValueError(
                    format_problem_cause_fix(
                        problem=(
                            f"Missing runtime_kwargs for {resolved_name!r}: "
                            f"{missing_list}."
                        ),
                        cause=(
                            "The step requires runtime-only parameters declared via "
                            "@consist.require_runtime_kwargs."
                        ),
                        fix=(
                            "Provide runtime_kwargs={...} (or "
                            "execution_options=ExecutionOptions("
                            "runtime_kwargs={...})) with those keys, or remove "
                            "@consist.require_runtime_kwargs."
                        ),
                    )
                )
        config_dict: Dict[str, Any] = {}
        if config is None:
            config_dict = {}
        elif isinstance(config, BaseModel):
            config_dict = config.model_dump()
        else:
            config_dict = dict(config)

        if fn is None:
            raise ValueError(
                format_problem_cause_fix(
                    problem="run() requires a callable `fn` to execute.",
                    cause="The Python executor was selected without a function.",
                    fix=(
                        "Provide fn=callable, or use "
                        "ExecutionOptions(executor='container') with container "
                        "settings."
                    ),
                )
            )
        fn_callable = fn
        sig = inspect.signature(fn_callable)
        params = sig.parameters
        has_var_kw = any(
            p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values()
        )
        param_binding_kinds = infer_parameter_binding_kinds(fn_callable)
        param_target_types = infer_parameter_target_types(fn_callable)
        call_kwargs: Dict[str, Any] = {}

        declared_target_paths: Dict[str, Path] = {}
        if declared_output_specs:
            output_base_dir = tracker.run_artifact_dir()
            declared_target_paths = prepare_declared_output_targets(
                declared_output_specs,
                default_base_dir=output_base_dir,
                resolve_path_fn=lambda raw_ref: self._helpers.resolve_output_path(
                    tracker, raw_ref, output_base_dir
                ),
            )

        if "config" in params and "config" not in runtime_kwargs and config is not None:
            call_kwargs["config"] = (
                config if isinstance(config, BaseModel) else config_dict
            )

        for param_name, param in params.items():
            if param.kind in (
                inspect.Parameter.VAR_POSITIONAL,
                inspect.Parameter.VAR_KEYWORD,
            ):
                continue
            if param_name in call_kwargs:
                continue
            if param_name in runtime_kwargs:
                call_kwargs[param_name] = runtime_kwargs[param_name]
                continue
            if input_binding != "none" and (
                isinstance(inputs, Mapping)
                or bool(manifest_entries_by_key)
                or source_manifest is not None
            ):
                if param_name in input_artifacts_by_key:
                    if param_name in config_dict:
                        logging.warning(
                            "[Consist] Ambiguous param %r present in inputs and config; preferring inputs.",
                            param_name,
                        )
                    artifact = input_artifacts_by_key[param_name]
                    if artifact.resolver is None:
                        artifact = artifact.with_resolver(tracker)
                        input_artifacts_by_key[param_name] = artifact
                    effective_kind = param_binding_kinds.get(param_name) or {
                        "paths": "path",
                        "loaded": "loaded",
                    }.get(requested_input_binding, "artifact")

                    if effective_kind == "path":
                        if (
                            requested_input_paths
                            and param_name in requested_input_paths
                        ):
                            artifact_path: Optional[Path] = Path(
                                requested_input_paths[param_name]
                            )
                        else:
                            artifact_path = resolve_verified_local_path(
                                tracker, artifact
                            )
                            if artifact_path is None:
                                fallback_path = artifact.path
                                if fallback_path.exists():
                                    artifact_path = fallback_path
                        if artifact_path is None or not artifact_path.exists():
                            raise ValueError(
                                format_problem_cause_fix(
                                    problem=(
                                        "input_binding='paths' requires a materialized "
                                        f"local path for input {param_name!r}."
                                    ),
                                    cause=(
                                        "The bound input artifact does not currently "
                                        "exist at a local filesystem path."
                                    ),
                                    fix=(
                                        "Use cache_hydration='inputs-missing', ensure "
                                        "the source path is accessible on this host, or "
                                        "switch to input_binding='loaded'."
                                    ),
                                )
                            )
                        call_kwargs[param_name] = artifact_path
                    elif effective_kind == "loaded":
                        target_type = param_target_types.get(param_name)
                        if (
                            target_type is None
                            and get_object_driver(artifact.driver) is None
                            and artifact.driver in DriverType.tabular_drivers()
                        ):
                            from consist.api import load_df

                            loaded_val: Any = load_df(artifact, tracker=tracker)
                        else:
                            if target_type is not None:
                                if get_object_driver(artifact.driver) is None:
                                    raise TypeError(
                                        f"Cannot hydrate parameter {param_name!r} of type "
                                        f"{target_type.__name__!r} from artifact {artifact.key!r} "
                                        f"with driver {artifact.driver!r}."
                                    )
                                loaded_val = tracker.load(
                                    artifact, target_type=target_type
                                )
                            else:
                                loaded_val = tracker.load(artifact)
                        if is_pyarrow_table_annotation(
                            fn_callable, param_name
                        ) and isinstance(loaded_val, pd.DataFrame):
                            import pyarrow as pa

                            loaded_val = pa.Table.from_pandas(loaded_val)
                        call_kwargs[param_name] = loaded_val
                    else:
                        call_kwargs[param_name] = artifact
                    continue
                if (
                    source_manifest is not None
                    and param_binding_kinds.get(param_name) == "manifest"
                ):
                    call_kwargs[param_name] = source_manifest
                    continue
                if manifest_entries_by_key and param_name in manifest_entries_by_key:
                    manifest_item = manifest_entries_by_key[param_name]
                    param_kind = param_binding_kinds.get(param_name)
                    if param_kind in {"path", "loaded"} or (
                        param_kind is None
                        and requested_input_binding in {"paths", "loaded"}
                    ):
                        effective_kind = param_kind or (
                            "path" if requested_input_binding == "paths" else "loaded"
                        )
                        raise ValueError(
                            format_problem_cause_fix(
                                problem=(
                                    f"input_binding={effective_kind!r} cannot bind "
                                    f"manifest input {param_name!r}."
                                ),
                                cause=(
                                    "ManifestEntry and RealizationManifest inputs do "
                                    "not carry a materialized local path or Artifact."
                                ),
                                fix=(
                                    "Annotate the parameter as ManifestEntry / "
                                    "RealizationManifest, or use default input binding."
                                ),
                            )
                        )
                    call_kwargs[param_name] = manifest_item
                    continue
                if (
                    source_manifest is not None
                    and param_name == "manifest"
                    and param_binding_kinds.get(param_name) != "manifest_entry"
                ):
                    call_kwargs[param_name] = source_manifest
                    continue
            if (
                param_name in declared_target_paths
                and param_name not in declared_input_roles
            ):
                call_kwargs[param_name] = declared_target_paths[param_name]
                continue
            if param_name in config_dict:
                call_kwargs[param_name] = config_dict[param_name]

        for runtime_key, runtime_value in runtime_kwargs.items():
            if runtime_key not in call_kwargs:
                call_kwargs[runtime_key] = runtime_value

        if has_var_kw and declared_target_paths:
            for role, target_path in declared_target_paths.items():
                if role not in call_kwargs and role not in declared_input_roles:
                    call_kwargs[role] = target_path

        if inject_context:
            ctx_name = (
                inject_context if isinstance(inject_context, str) else "_consist_ctx"
            )
            if ctx_name not in call_kwargs:
                if ctx_name in params or has_var_kw:
                    call_kwargs[ctx_name] = RunContext(
                        tracker,
                        canonicalization=canonicalization,
                    )
                else:
                    raise ValueError(
                        format_problem_cause_fix(
                            problem=(
                                f"inject_context requested '{ctx_name}', but fn does "
                                "not accept it."
                            ),
                            cause=(
                                "Context injection was enabled, but the function "
                                "signature has no matching parameter."
                            ),
                            fix=(
                                f"Add a '{ctx_name}' parameter to fn, set "
                                "inject_context to a parameter name that exists, "
                                "or disable inject_context."
                            ),
                        )
                    )

        try:
            sig.bind_partial(**call_kwargs)
        except TypeError as exc:
            raise TypeError(
                f"Tracker.run could not bind arguments for {resolved_name!r}: {exc}"
            ) from exc

        pre_step_snapshots = (
            _snapshot_pre_step_outputs(
                declared_target_paths,
                declared_output_specs,
                skip_pre_hash=tracker.is_ephemeral,
            )
            if declared_target_paths and declared_output_specs
            else {}
        )

        captured_outputs: Dict[str, Artifact] = {}
        if capture_dir is not None:
            with active_tracker.capture_outputs(
                capture_dir, pattern=capture_pattern
            ) as cap:
                result = fn_callable(**call_kwargs)
            if result is not None:
                raise ValueError(
                    "capture_dir requires the run function to return None. "
                    "Use inject_context to log outputs manually if you need a return value."
                )
            captured_outputs = {a.key: a for a in cap.artifacts}
        else:
            result = fn_callable(**call_kwargs)
            if declared_output_specs is not None and result is not None:
                raise ValueError(
                    f"Run {resolved_name!r} declared outputs={{role: path}} mapping and must return None, "
                    f"got {type(result).__name__}."
                )

        if pre_step_snapshots and declared_output_specs:
            _verify_outputs_not_stale(
                pre_step_snapshots, declared_target_paths, declared_output_specs
            )

        return result, captured_outputs

    def run(
        self,
        fn: Optional[Callable[..., Any]] = None,
        name: Optional[str] = None,
        *,
        run_id: Optional[str] = None,
        model: Optional[str] = None,
        description: Optional[str] = None,
        config: Optional[Dict[str, Any]] = None,
        adapter: Optional["ConfigAdapter"] = None,
        config_plan_ingest: bool = True,
        config_plan_profile_schema: bool = False,
        inputs: Optional[
            Union[Mapping[str, RunInputRef], Iterable[RunInputRef]]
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
    ) -> RunResult:
        """Execute function/container run flow with tracker-level orchestration.

        Parameters
        ----------
        fn : Callable[..., Any] | None, optional
            Python callable for executor='python'. May be ``None`` for
            executor='container' when ``name`` is provided.
        name : str | None, optional
            Run name override.
        run_id : str | None, optional
            Explicit run id override.
        model : str | None, optional
            Model/component namespace.
        description : str | None, optional
            Human-readable run description.
        config : dict[str, Any] | None, optional
            Run config payload.
        adapter : ConfigAdapter | None, optional
            Config adapter used to derive a config plan before execution.
        config_plan_ingest : bool, default True
            Whether config-plan ingestables are ingested.
        config_plan_profile_schema : bool, default False
            Whether config-plan ingestables profile schema.
        inputs : Mapping[str, RunInputRef] | Iterable[RunInputRef] | None, optional
            Inputs and/or input mapping.
        input_keys : Iterable[str] | str | None, optional
            Deprecated key-based input API.
        optional_input_keys : Iterable[str] | str | None, optional
            Deprecated key-based optional input API.
        depends_on : list[RunInputRef] | None, optional
            Extra hash-only dependencies.
        tags : list[str] | None, optional
            Run tags.
        facet : FacetLike | None, optional
            Optional run facet payload.
        facet_from : list[str] | None, optional
            Optional config keys projected into facet payload.
        facet_schema_version : str | int | None, optional
            Optional run facet schema version.
        facet_index : bool | None, optional
            Whether run facet key/values are indexed.
        identity_inputs : IdentityInputs, optional
            Additional identity hash inputs.
        year : int | None, optional
            Run year metadata.
        iteration : int | None, optional
            Run iteration metadata.
        phase : str | None, optional
            Run phase metadata.
        stage : str | None, optional
            Run stage metadata.
        parent_run_id : str | None, optional
            Parent run id for lineage/scenario linkage.
        outputs : list[str] | None, optional
            Declared output keys.
        output_paths : Mapping[str, ArtifactRef] | None, optional
            Explicit output path mapping.
        output_sets : Mapping[str, OutputSet] | None, optional
            Declared logical outputs whose roots contain multiple member files.
            Each set requires ``root`` and ``include``. Expected members/counts
            are optional validation checks.
        capture_dir : Path | None, optional
            Output-capture directory.
        capture_pattern : str, default "*"
            Capture glob for capture mode.
        cache_options : CacheOptions | None, optional
            Grouped cache controls.
        output_policy : OutputPolicyOptions | None, optional
            Grouped output mismatch/missing policy controls.
        execution_options : ExecutionOptions | None, optional
            Grouped execution controls.
        runtime_kwargs : Mapping[str, Any] | None, optional
            Top-level alias for ``execution_options.runtime_kwargs``.
            This is mutually exclusive with
            ``execution_options=ExecutionOptions(runtime_kwargs=...)``.

        Returns
        -------
        RunResult
            Run metadata plus resolved output artifacts.

        Notes
        -----
        This method currently performs both metadata resolution and execution-time
        validation. Future cleanup should split those responsibilities into
        independent phases/components.

        """
        tracker = self._tracker
        context = self._prepare_run_invocation_context(
            fn=fn,
            name=name,
            run_id=run_id,
            model=model,
            description=description,
            config=config,
            adapter=adapter,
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
            cache_options=cache_options,
            output_policy=output_policy,
            execution_options=execution_options,
            runtime_kwargs=runtime_kwargs,
            apply_step_defaults=_apply_step_defaults,
        )
        resolved_name = context.resolved_name
        config_plan = context.config_plan
        outputs = context.outputs
        output_paths = context.output_paths
        output_sets = context.output_sets
        inputs = context.inputs
        output_mismatch = context.output_mismatch
        output_missing = context.output_missing
        executor = context.executor
        container = context.container
        runtime_kwargs_dict = context.runtime_kwargs
        inject_context = context.inject_context
        input_binding = context.input_binding
        resolved_inputs = context.resolved_inputs
        input_artifacts_by_key = context.input_artifacts_by_key
        requested_input_paths = context.requested_input_paths
        run_id = context.run_id
        start_kwargs = context.start_kwargs

        def _handle_missing_outputs(label: str, missing: List[str]) -> None:
            self._apply_missing_output_policy(
                label,
                missing,
                policy=output_missing,
            )

        def _handle_output_mismatch(msg: str) -> bool:
            return self._apply_output_mismatch_policy(
                msg,
                policy=output_mismatch,
            )

        with (
            tracker._input_binding_roles_context(context.input_binding_roles),
            tracker._manifest_input_bindings_context(context.manifest_bindings or None),
            tracker.start_run(**start_kwargs) as active_tracker,
        ):
            current_consist = active_tracker.current_consist
            if current_consist is None:
                raise RuntimeError("No active run context is available.")

            if active_tracker.is_cached:
                cached_outputs = {a.key: a for a in current_consist.outputs}
                validate_cached_output_sets(
                    outputs=cached_outputs,
                    output_sets=output_sets,
                    config=(
                        current_consist.config
                        if isinstance(current_consist.config, Mapping)
                        else None
                    ),
                )
                expected_keys = set(outputs or [])
                if output_paths:
                    expected_keys.update(output_paths.keys())
                if output_sets:
                    expected_keys.update(output_sets.keys())
                missing = [k for k in expected_keys if k not in cached_outputs]
                _handle_missing_outputs(f"Cache hit for run {resolved_name!r}", missing)
                outputs_map = {
                    k: art
                    for k, art in cached_outputs.items()
                    if k in expected_keys
                    or (
                        outputs is None
                        and not (
                            isinstance(art.meta, Mapping)
                            and (
                                art.meta.get("output_set_member") is True
                                or art.meta.get("output_set_manifest") is True
                            )
                        )
                    )
                }
                run_result = RunResult(
                    run=current_consist.run,
                    outputs=outputs_map,
                    cache_hit=True,
                )
            else:
                canonicalization = None
                if config_plan is not None:
                    contribution = tracker.apply_config_plan(
                        config_plan,
                        run=current_consist.run,
                        ingest=config_plan_ingest,
                        profile_schema=config_plan_profile_schema,
                    )
                    canonicalization = contribution.canonicalization

                if executor == "container":
                    run_result = self._execute_container_run(
                        tracker=tracker,
                        run_id=run_id,
                        run=current_consist.run,
                        resolved_name=resolved_name,
                        output_paths=output_paths,
                        container=container,
                        input_binding=input_binding,
                        resolved_inputs=resolved_inputs,
                        on_missing_outputs=_handle_missing_outputs,
                    )
                else:
                    result, captured_outputs = self._execute_python_run(
                        tracker=tracker,
                        active_tracker=active_tracker,
                        fn=fn,
                        resolved_name=resolved_name,
                        config=context.config,
                        inputs=inputs,
                        runtime_kwargs_dict=runtime_kwargs_dict,
                        inject_context=inject_context,
                        canonicalization=canonicalization,
                        input_binding=input_binding,
                        requested_input_binding=context.requested_input_binding,
                        input_artifacts_by_key=input_artifacts_by_key,
                        requested_input_paths=requested_input_paths,
                        declared_output_specs=context.declared_output_specs,
                        output_paths=output_paths,
                        capture_dir=capture_dir,
                        capture_pattern=capture_pattern,
                        declared_input_roles=context.declared_input_roles,
                        manifest_entries_by_key=context.manifest_entries_by_key,
                        source_manifest=context.source_manifest,
                    )

                    outputs_map = self._normalize_run_outputs(
                        tracker=tracker,
                        current_consist=current_consist,
                        fn=fn,
                        resolved_name=resolved_name,
                        outputs=context.outputs,
                        output_paths=output_paths,
                        output_sets=output_sets,
                        declared_output_specs=context.declared_output_specs,
                        output_missing=output_missing,
                        profile_file_schema=context.profile_file_schema,
                        result=result,
                        captured_outputs=captured_outputs,
                        on_missing_outputs=_handle_missing_outputs,
                        on_output_mismatch=_handle_output_mismatch,
                    )

                    run_result = RunResult(
                        run=current_consist.run,
                        outputs=outputs_map,
                        cache_hit=False,
                    )

            archived_outputs = self._apply_run_completion_archive_policy(
                tracker=tracker,
                current_consist=current_consist,
                outputs_map=run_result.outputs,
                policy=context.run_completion_archive,
                cache_hit=run_result.cache_hit,
            )
            return RunResult(
                run=run_result.run,
                outputs=archived_outputs,
                cache_hit=run_result.cache_hit,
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
        adapter: Optional["ConfigAdapter"] = None,
        config_plan_ingest: bool = True,
        config_plan_profile_schema: bool = False,
        inputs: Optional[
            Union[Mapping[str, RunInputRef], Iterable[RunInputRef]]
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
        """Execute context-managed trace flow with tracker-level orchestration.

        Parameters
        ----------
        name : str
            Trace/run name.
        run_id : str | None, optional
            Explicit run id override.
        model : str | None, optional
            Model/component namespace.
        description : str | None, optional
            Human-readable run description.
        config : dict[str, Any] | None, optional
            Run config payload.
        adapter : ConfigAdapter | None, optional
            Config adapter used to derive a config plan before execution.
        config_plan_ingest : bool, default True
            Whether config-plan ingestables are ingested.
        config_plan_profile_schema : bool, default False
            Whether config-plan ingestables profile schema.
        inputs : Mapping[str, RunInputRef] | Iterable[RunInputRef] | None, optional
            Inputs and/or input mapping.
        input_keys : Iterable[str] | str | None, optional
            Deprecated key-based input API.
        optional_input_keys : Iterable[str] | str | None, optional
            Deprecated key-based optional input API.
        depends_on : list[RunInputRef] | None, optional
            Extra hash-only dependencies.
        tags : list[str] | None, optional
            Run tags.
        facet : FacetLike | None, optional
            Optional run facet payload.
        facet_from : list[str] | None, optional
            Optional config keys projected into facet payload.
        facet_schema_version : str | int | None, optional
            Optional run facet schema version.
        facet_index : bool | None, optional
            Whether run facet key/values are indexed.
        identity_inputs : IdentityInputs, optional
            Additional identity hash inputs.
        year : int | None, optional
            Run year metadata.
        iteration : int | None, optional
            Run iteration metadata.
        parent_run_id : str | None, optional
            Parent run id for lineage/scenario linkage.
        outputs : list[str] | None, optional
            Declared output keys validated at scope exit.
        output_paths : Mapping[str, ArtifactRef] | None, optional
            Explicit output path mapping validated/logged at scope exit.
        capture_dir : Path | None, optional
            Output-capture directory.
        capture_pattern : str, default "*"
            Capture glob for capture mode.
        cache_mode : str, default "reuse"
            Cache mode for the trace run.
        cache_hydration : str | None, optional
            Cache materialization policy.
        cache_version : int | None, optional
            Cache-version discriminator folded into run identity.
        cache_epoch : int | None, optional
            Cache-epoch discriminator folded into run identity.
        validate_cached_outputs : str, default "lazy"
            Cached-output validation policy.
        validate_materialized_inputs : bool or None, optional
            Opt-in stale-input validation for ``inputs-missing`` cache hydration.
        code_identity : CodeIdentityMode | None, optional
            Code identity mode override for hash computation.
        code_identity_extra_deps : list[str] | None, optional
            Extra dependency paths included in code identity hashing.
        output_mismatch : str, default "warn"
            Output mismatch policy.
        output_missing : str, default "warn"
            Missing-output policy.

        Yields
        ------
        Tracker
            Active tracker within trace run scope.

        """
        tracker = self._tracker
        resolved_output_policy = resolve_trace_output_policy(
            output_policy=output_policy,
            output_mismatch=output_mismatch,
            output_missing=output_missing,
            run_completion_archive=run_completion_archive,
        )

        resolved_invocation = resolve_run_invocation(
            fn=None,
            name=name,
            model=model,
            description=description,
            config=config,
            adapter=adapter,
            identity_inputs=identity_inputs,
            inputs=inputs,
            input_keys=input_keys,
            optional_input_keys=optional_input_keys,
            tags=tags,
            facet=facet,
            facet_from=facet_from,
            facet_schema_version=facet_schema_version,
            facet_index=facet_index,
            year=year,
            iteration=iteration,
            phase=None,
            stage=None,
            outputs=outputs,
            output_paths=output_paths,
            output_sets=None,
            cache_options=CacheOptions(
                cache_mode=cache_mode,
                cache_hydration=cache_hydration,
                cache_version=cache_version,
                cache_epoch=cache_epoch,
                validate_cached_outputs=validate_cached_outputs,
                validate_materialized_inputs=validate_materialized_inputs,
                code_identity=code_identity,
                code_identity_extra_deps=code_identity_extra_deps,
            ),
            output_policy=resolved_output_policy,
            execution_options=None,
            default_name_template=None,
            allow_template=None,
            apply_step_defaults=None,
            consist_settings=tracker.settings,
            consist_workspace=tracker.run_dir,
            consist_state=tracker.current_consist,
            missing_name_error="Tracker.trace requires a run name.",
            python_missing_fn_error="Tracker.trace does not execute callable functions.",
            allow_python_without_fn=True,
        )

        resolved_name = resolved_invocation.name
        config_plan = self._prepare_config_plan(
            adapter=resolved_invocation.adapter,
        )
        cache_hydration = resolved_invocation.cache_hydration
        output_missing = resolved_invocation.output_missing

        if (
            resolved_invocation.input_keys is not None
            or resolved_invocation.optional_input_keys is not None
        ):
            warnings.warn(
                "Tracker.trace ignores input_keys/optional_input_keys; use inputs mapping instead.",
                DeprecationWarning,
                stacklevel=2,
            )

        partitioned_inputs = partition_manifest_inputs(
            resolved_invocation.inputs,
            depends_on,
        )
        inputs_for_resolution = partitioned_inputs.ordinary_inputs
        input_binding_roles = partitioned_inputs.input_binding_roles
        resolved_inputs, _ = self._helpers.resolve_input_refs(
            tracker,
            inputs_for_resolution,
            partitioned_inputs.ordinary_depends_on,
            include_keyed_artifacts=False,
        )

        if run_id is None:
            run_id = f"{resolved_name}_{uuid.uuid4().hex[:8]}"

        (
            materialize_cached_output_paths,
            materialize_cached_output_set_roots,
            materialize_cached_outputs_dir,
        ) = self._resolve_cache_hydration_targets(
            tracker=tracker,
            cache_hydration=cache_hydration,
            output_paths=resolved_invocation.output_paths,
            output_sets=resolved_invocation.output_sets,
            declared_output_specs=resolved_invocation.declared_output_specs,
            run_id=run_id,
            model=resolved_invocation.model,
            description=resolved_invocation.description,
            year=year,
            iteration=iteration,
            parent_run_id=parent_run_id,
            tags=resolved_invocation.tags,
        )

        resolved_cache_epoch = (
            tracker._cache_epoch
            if resolved_invocation.cache_epoch is None
            else resolved_invocation.cache_epoch
        )
        config_for_run = self._build_config_for_run(
            config=resolved_invocation.config,
            config_plan=config_plan,
            run_id=run_id,
        )
        start_kwargs = self._build_start_kwargs(
            invocation=resolved_invocation,
            run_id=run_id,
            config_for_run=config_for_run,
            resolved_inputs=resolved_inputs,
            input_binding_roles=input_binding_roles,
            cache_mode=resolved_invocation.cache_mode,
            cache_hydration=cache_hydration,
            resolved_cache_epoch=resolved_cache_epoch,
            year=year,
            iteration=iteration,
            parent_run_id=parent_run_id,
            materialize_cached_output_paths=materialize_cached_output_paths,
            materialize_cached_output_set_roots=materialize_cached_output_set_roots,
            materialize_cached_outputs_dir=materialize_cached_outputs_dir,
            materialize_cached_outputs_source_root=(
                Path(resolved_invocation.materialize_cached_outputs_source_root)
                if resolved_invocation.materialize_cached_outputs_source_root
                is not None
                else None
            ),
            output_sets=resolved_invocation.output_sets,
        )

        def _handle_missing_outputs(label: str, missing: List[str]) -> None:
            self._apply_missing_output_policy(
                label,
                missing,
                policy=output_missing,
            )

        with (
            tracker._input_binding_roles_context(input_binding_roles),
            tracker._manifest_input_bindings_context(
                partitioned_inputs.manifest_bindings or None
            ),
            tracker.start_run(**start_kwargs) as active_tracker,
        ):
            current_consist = active_tracker.current_consist
            if current_consist is None:
                raise RuntimeError("No active run context is available.")

            output_base_dir = tracker.run_artifact_dir()
            try:
                if config_plan is not None and not active_tracker.is_cached:
                    tracker.apply_config_plan(
                        config_plan,
                        run=current_consist.run,
                        ingest=config_plan_ingest,
                        profile_schema=config_plan_profile_schema,
                    )
                if capture_dir is not None:
                    with active_tracker.capture_outputs(
                        capture_dir,
                        pattern=capture_pattern,
                    ):
                        yield active_tracker
                else:
                    yield active_tracker
            finally:
                self._log_declared_output_specs(
                    tracker=tracker,
                    resolved_name=resolved_name,
                    declared_output_specs=resolved_invocation.declared_output_specs,
                    output_paths=resolved_invocation.output_paths,
                    output_base_dir=output_base_dir,
                    profile_file_schema=None,
                    output_missing=output_missing,
                    on_missing_outputs=_handle_missing_outputs,
                )

                if (
                    resolved_invocation.outputs
                    and not resolved_invocation.declared_output_specs
                ):
                    logged_outputs = {
                        artifact.key: artifact for artifact in current_consist.outputs
                    }
                    missing_keys = [
                        output_key
                        for output_key in resolved_invocation.outputs
                        if output_key not in logged_outputs
                    ]
                    _handle_missing_outputs(f"Run {resolved_name!r}", missing_keys)

            trace_outputs_map = {
                artifact.key: artifact
                for artifact in current_consist.outputs
                if artifact.key
            }
            if not active_tracker.is_cached:
                self._apply_pending_output_meta(
                    tracker=tracker,
                    current_consist=current_consist,
                    outputs_map=trace_outputs_map,
                )
            self._apply_run_completion_archive_policy(
                tracker=tracker,
                current_consist=current_consist,
                outputs_map=trace_outputs_map,
                policy=resolved_invocation.run_completion_archive,
                cache_hit=active_tracker.is_cached,
            )
