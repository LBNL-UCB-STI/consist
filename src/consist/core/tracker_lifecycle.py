"""Internal run lifecycle coordination for :class:`consist.core.tracker.Tracker`.

This module owns imperative run lifecycle sequencing (`begin_run` / `end_run`) and
its ordering-sensitive side effects (identity derivation, cache hydration decisions,
state mutation, and persistence/event boundaries). It is intentionally internal and
keeps public API behavior in ``Tracker`` stable.
"""

from __future__ import annotations

import logging
import os
import re
import time
import uuid
from collections.abc import Iterable as IterableABC, Mapping as MappingABC
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any, Dict, List, Literal, Optional, Union, cast

from pydantic import BaseModel

from consist.core._performance_attribution import _track_begin_run_phase
from consist.core.artifacts import _infer_driver_from_path
from consist.core.cache import (
    ActiveRunCacheOptions,
    CacheHydrationContext,
    CacheMaterializationContext,
    CacheValidationContext,
    hydrate_cache_hit_outputs,
    materialize_missing_inputs,
    materialize_requested_inputs,
    parse_materialize_cached_outputs_kwargs,
    validate_cached_run_outputs,
)
from consist.core.cache_miss_explainer import (
    CacheMissExplainer,
    CacheMissExplainerContext,
)
from consist.core.context import pop_tracker, push_tracker
from consist.core.error_messages import format_problem_cause_fix
from consist.core.resolved_binding import _validate_strict_binding_invocation_context
from consist.core.run_resolution import (
    format_input_link_role,
    partition_manifest_inputs,
)
from consist.core.validation import (
    validate_config_structure,
    validate_run_meta,
    validate_run_strings,
)
from consist.digest import normalize_json
from consist.models.artifact import Artifact
from consist.models.run import ConsistRecord, Run, RunBindingInvocation
from consist.types import (
    ArtifactRef,
    CodeIdentityMode,
    FacetLike,
    HasConsistArtifact,
    HasFacetSchemaVersion,
    HashInputs,
)

if TYPE_CHECKING:
    from consist.core.tracker import Tracker

UTC = timezone.utc


class _CachedArtifactDescriptor:
    """Wrap a pre-extracted descriptor so ``create_artifact`` does not re-invoke ``to_consist_artifact()``."""

    def __init__(self, descriptor: MappingABC[str, Any]) -> None:
        self._descriptor = descriptor

    def to_consist_artifact(self) -> MappingABC[str, Any]:
        return self._descriptor


def _sanitize_fallback_key_part(raw: str, *, default: str) -> str:
    cleaned = re.sub(r"[^a-zA-Z0-9_.-]+", "_", raw)
    cleaned = re.sub(r"\.\.+", "_", cleaned)
    cleaned = cleaned.lstrip(".-")
    return cleaned or default


def _derive_descriptor_fallback_key(descriptor: MappingABC[str, Any]) -> Optional[str]:
    base_key: Optional[str] = None
    if descriptor.get("path") is not None:
        raw_path = Path(descriptor["path"])
        raw_name = raw_path.stem or raw_path.name
        base_key = _sanitize_fallback_key_part(raw_name, default="artifact")
    elif isinstance(descriptor.get("uri"), str) and descriptor["uri"]:
        uri_str = descriptor["uri"]
        if "://" in uri_str:
            scheme, _, uri_tail = uri_str.partition("://")
        else:
            scheme, uri_tail = "", uri_str
        tail_stem = Path(uri_tail).stem
        if tail_stem and tail_stem not in {".", ".."}:
            raw_base = tail_stem
        elif scheme:
            raw_base = scheme
        else:
            raw_base = "artifact"
        base_key = _sanitize_fallback_key_part(raw_base, default="artifact")

    if base_key is None:
        return None
    raw_member = descriptor.get("member")
    if isinstance(raw_member, str) and raw_member:
        member_part = _sanitize_fallback_key_part(raw_member, default="member")
        return f"{base_key}_{member_part}"
    return base_key


def _normalize_identity_inputs(hash_inputs: HashInputs) -> Optional[list[Any]]:
    if hash_inputs is None:
        return None
    if isinstance(hash_inputs, (str, Path)):
        raise ValueError(
            format_problem_cause_fix(
                problem="identity_inputs/hash_inputs must be a list of paths.",
                cause=(
                    "A single string/path was provided, which is ambiguous for "
                    "identity input parsing."
                ),
                fix=(
                    "Use the recommended path: identity_inputs=[Path(...)] or "
                    "identity_inputs=[('label', Path(...))]."
                ),
            )
        )
    try:
        items = list(hash_inputs)
    except TypeError as exc:
        raise TypeError(
            format_problem_cause_fix(
                problem="identity_inputs/hash_inputs must be iterable.",
                cause="The provided value cannot be iterated as identity input items.",
                fix=(
                    "Pass a list of paths or (label, path) tuples, for example "
                    "identity_inputs=[Path('config.yaml')]."
                ),
            )
        ) from exc

    for item in items:
        if isinstance(item, tuple):
            if len(item) != 2:
                raise TypeError(
                    format_problem_cause_fix(
                        problem=(
                            "identity_inputs tuple items must be (label, path) pairs."
                        ),
                        cause=f"Received tuple with {len(item)} elements: {item!r}.",
                        fix=(
                            "Use ('my_label', Path('file_or_dir')) for tuple-style "
                            "identity inputs."
                        ),
                    )
                )
            label, path_value = item
            if not isinstance(label, str) or not isinstance(path_value, (str, Path)):
                raise TypeError(
                    format_problem_cause_fix(
                        problem=(
                            "identity_inputs tuple items must be (str, path-like)."
                        ),
                        cause=f"Received tuple item with invalid types: {item!r}.",
                        fix=(
                            "Ensure tuple values are ('label', str|Path) when using "
                            "identity_inputs."
                        ),
                    )
                )
            continue
        if not isinstance(item, (str, Path)):
            raise TypeError(
                format_problem_cause_fix(
                    problem=(
                        "identity_inputs entries must be paths or (label, path) tuples."
                    ),
                    cause=f"Received unsupported identity input item: {item!r}.",
                    fix=(
                        "Pass each identity input as str/Path, or as a "
                        "(label, str|Path) tuple."
                    ),
                )
            )
    return items


class RunLifecycleCoordinator:
    """Coordinate imperative run lifecycle sequencing for ``Tracker``."""

    def __init__(self, tracker: "Tracker") -> None:
        self._tracker = tracker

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
        """Start an imperative run and initialize cache/lifecycle state.

        Parameters
        ----------
        run_id : str
            Unique run identifier.
        model : str
            Model/component name.
        config : dict[str, Any] | BaseModel | None, optional
            Run configuration used for config hashing and snapshot persistence.
        inputs : list[ArtifactRef] | None, optional
            Inputs to log immediately as run inputs.
        tags : list[str] | None, optional
            Run tags.
        description : str | None, optional
            Human-readable run description.
        cache_mode : str, default "reuse"
            Cache operation mode for this run.
        artifact_dir : str | Path | None, optional
            Per-run artifact directory override.
        allow_external_paths : bool | None, optional
            Override external-path policy for this run.
        facet : FacetLike | None, optional
            Optional run facet payload.
        facet_from : list[str] | None, optional
            Config keys to derive into run facet payload.
        hash_inputs : HashInputs, optional
            Additional hash-only identity inputs.
        code_identity : CodeIdentityMode | None, optional
            Code identity mode override for cache signatures.
        code_identity_extra_deps : list[str] | None, optional
            Extra dependency paths folded into code identity hashing.
        facet_schema_version : str | int | None, optional
            Optional facet schema version.
        facet_index : bool, default True
            Whether to index persisted facet key/value pairs.
        **kwargs : Any
            Remaining run metadata and cache-related keyword options.

        Returns
        -------
        Run
            Initialized run record.

        Notes
        -----
        Ordering in this method is intentional:
        1. Normalize and validate identity-relevant inputs.
        2. Create and bind active run state.
        3. Perform cache lookup/hydration side effects.
        4. Persist and emit run-start hooks.
        """
        tracker = self._tracker
        tracker._ensure_write_provenance()
        timing_enabled = os.getenv("CONSIST_CACHE_TIMING", "").lower() in {
            "1",
            "true",
            "yes",
        }
        debug_cache = os.getenv("CONSIST_CACHE_DEBUG", "").lower() in {
            "1",
            "true",
            "yes",
        }

        def _log_timing(label: str, start: float) -> None:
            elapsed = time.perf_counter() - start
            if timing_enabled:
                logging.info("[Consist][timing] %s %.3fs", label, elapsed)
            if debug_cache:
                logging.info("[Consist][cache] %s %.3fs", label, elapsed)

        with _track_begin_run_phase("lifecycle.validate_and_parse"):
            if tracker.current_consist is not None:
                raise RuntimeError(
                    f"Cannot begin_run: A run is already active (id={tracker.current_consist.run.id}). "
                    "Call end_run() first."
                )

            validate_run_strings(model_name=model, description=description, tags=tags)

            if "_consist_input_binding_roles" in kwargs:
                raise ValueError(
                    "raw input binding role controls are not supported on public "
                    "Tracker APIs"
                )

            raw_strict_controls = {
                key
                for key in (
                    "_consist_strict_binding_json",
                    "_strict_binding_context",
                    "requested_input_strict_snapshot",
                    "strict_binding_identity",
                    "strict_binding_json",
                )
                if key in kwargs
            }
            raw_identity_overrides = kwargs.get("_consist_identity_config_overrides")
            if isinstance(raw_identity_overrides, MappingABC) and (
                "__consist_resolved_binding__" in raw_identity_overrides
            ):
                raw_strict_controls.add("_consist_identity_config_overrides")
            if raw_strict_controls:
                raise ValueError(
                    "raw strict binding controls are not supported on public Tracker APIs: "
                    + ", ".join(sorted(raw_strict_controls))
                )
            strict_binding_context = tracker._strict_binding_context.get()
            if strict_binding_context is not None:
                strict_binding_context = _validate_strict_binding_invocation_context(
                    strict_binding_context
                )

            (
                cache_hydration,
                cache_hydration_failure,
                materialize_cached_output_paths,
                materialize_cached_output_set_roots,
                materialize_cached_outputs_dir,
                materialize_cached_outputs_source_root,
                validate_cached_outputs,
                validate_materialized_inputs,
                materialize_copy_mode,
            ) = parse_materialize_cached_outputs_kwargs(kwargs)
            requested_input_paths_raw = kwargs.pop("requested_input_paths", None)
            requested_input_materialization = kwargs.pop(
                "requested_input_materialization", None
            )
            requested_input_materialization_mode = kwargs.pop(
                "requested_input_materialization_mode", None
            )
            requested_input_artifact_ids_raw = kwargs.pop(
                "requested_input_artifact_ids", None
            )
            input_binding_roles = tracker._input_binding_roles.get()
            manifest_input_bindings = tracker._manifest_input_bindings.get()
            if (
                input_binding_roles is None
                and manifest_input_bindings is None
                and inputs is not None
            ):
                from consist.manifest import ManifestEntry, RealizationManifest

                if isinstance(inputs, RealizationManifest):
                    has_manifest_inputs = True
                else:
                    if isinstance(inputs, IterableABC) and not isinstance(
                        inputs, (str, bytes, MappingABC, list, tuple)
                    ):
                        inputs = list(inputs)
                    seq_values = (
                        inputs.values()
                        if isinstance(inputs, MappingABC)
                        else inputs
                        if isinstance(inputs, (list, tuple))
                        else ()
                    )
                    has_manifest_inputs = any(
                        isinstance(v, (RealizationManifest, ManifestEntry))
                        for v in seq_values
                    )
                if has_manifest_inputs:
                    partitioned_inputs = partition_manifest_inputs(inputs, None)
                    ordinary_inputs = partitioned_inputs.ordinary_inputs
                    inputs = (
                        list(ordinary_inputs.values())
                        if isinstance(ordinary_inputs, MappingABC)
                        else (ordinary_inputs or None)
                    )
                    input_binding_roles = partitioned_inputs.input_binding_roles
                    manifest_input_bindings = partitioned_inputs.manifest_bindings
            requested_input_strict_snapshot = strict_binding_context is not None
            strict_binding_json = (
                strict_binding_context.evidence_json
                if strict_binding_context is not None
                else None
            )
            identity_config_overrides = kwargs.pop(
                "_consist_identity_config_overrides", None
            )
            if strict_binding_context is not None:
                identity_config_overrides = dict(identity_config_overrides or {})
                identity_config_overrides["__consist_resolved_binding__"] = (
                    strict_binding_context.identity_digest
                )

            requested_input_paths: Optional[Dict[str, Path]] = None
            if requested_input_paths_raw is not None:
                requested_input_paths = {
                    str(key): Path(value)
                    for key, value in dict(requested_input_paths_raw).items()
                }
            requested_input_artifact_ids: Optional[Dict[str, str]] = None
            if requested_input_artifact_ids_raw is not None:
                requested_input_artifact_ids = {
                    str(key): str(value)
                    for key, value in dict(requested_input_artifact_ids_raw).items()
                }
            if (
                requested_input_materialization_mode is not None
                and requested_input_materialization_mode != "copy"
            ):
                raise ValueError(
                    format_problem_cause_fix(
                        problem=(
                            "requested_input_materialization_mode must be 'copy'. "
                            f"Received {requested_input_materialization_mode!r}."
                        ),
                        cause="Only copy-based requested input staging is supported.",
                        fix=(
                            "Use execution_options=ExecutionOptions("
                            "input_materialization_mode='copy')."
                        ),
                    )
                )

            raw_config_model: Optional[BaseModel] = (
                config if isinstance(config, BaseModel) else None
            )
            if facet_from:
                if isinstance(facet_from, str):
                    raise ValueError("facet_from must be a list of config keys.")
                config_dict_for_facet = tracker._coerce_facet_mapping(config, "config")
                missing = [
                    key for key in facet_from if key not in config_dict_for_facet
                ]
                if missing:
                    raise KeyError(f"facet_from keys not found in config: {missing}")
                derived = {key: config_dict_for_facet[key] for key in facet_from}
                if facet is not None:
                    facet_dict = tracker._coerce_facet_mapping(facet, "facet")
                    merged = dict(derived)
                    merged.update(facet_dict)
                    facet = normalize_json(merged)
                else:
                    facet = normalize_json(derived)

            year = kwargs.pop("year", None)
            iteration = kwargs.pop("iteration", None)
            cache_epoch = kwargs.pop("cache_epoch", None)
            cache_version = kwargs.pop("cache_version", None)
            parent_run_id = kwargs.pop("parent_run_id", None)
            code_identity_callable = kwargs.pop("_consist_code_identity_callable", None)
            command_identity = kwargs.pop("_consist_command_identity", None)
            profile_file_schema: bool | Literal["if_changed"] | None = kwargs.pop(
                "profile_file_schema", None
            )

            if artifact_dir is not None:
                kwargs["artifact_dir"] = str(artifact_dir)
            if allow_external_paths is not None:
                kwargs["allow_external_paths"] = bool(allow_external_paths)

        with _track_begin_run_phase("lifecycle.config_normalize_and_hash"):
            if config is None:
                config_dict: Dict[str, Any] = {}
            elif isinstance(config, BaseModel):
                config_dict = config.model_dump()
            else:
                config_dict = config

            if identity_config_overrides is not None:
                if not isinstance(identity_config_overrides, MappingABC):
                    raise TypeError(
                        "_consist_identity_config_overrides must be a mapping."
                    )
                config_dict = dict(config_dict)
                for key, value in identity_config_overrides.items():
                    if key in config_dict:
                        logging.warning(
                            "[Consist] Overwriting user-provided %r in config for run %s.",
                            key,
                            run_id,
                        )
                    config_dict[key] = value

            normalized_hash_inputs = _normalize_identity_inputs(hash_inputs)
            if normalized_hash_inputs:
                config_dict = dict(config_dict)
                digest_map = tracker.identity.compute_hash_inputs_digests(
                    normalized_hash_inputs
                )
                failed_digests = {
                    label: digest
                    for label, digest in digest_map.items()
                    if isinstance(digest, str) and digest.startswith("ERROR:")
                }
                if failed_digests:
                    failed_labels = ", ".join(sorted(failed_digests.keys()))
                    raise ValueError(
                        format_problem_cause_fix(
                            problem=(
                                "Failed to compute identity input digests for: "
                                f"{failed_labels}."
                            ),
                            cause=(
                                "One or more identity_inputs/hash_inputs paths are missing "
                                "or unreadable."
                            ),
                            fix=(
                                "Use the recommended path and pass existing files/directories "
                                "in identity_inputs=[...], then retry."
                            ),
                        )
                    )
                if "__consist_hash_inputs__" in config_dict:
                    logging.warning(
                        "[Consist] Overwriting user-provided '__consist_hash_inputs__' in config for run %s.",
                        run_id,
                    )
                config_dict["__consist_hash_inputs__"] = digest_map
                kwargs["consist_hash_inputs"] = digest_map

            config_dict = normalize_json(config_dict)
            if not isinstance(config_dict, MappingABC):
                raise TypeError("config must be a mapping after normalization.")
            validate_config_structure(config_dict)

            config_hash = tracker.identity.compute_run_config_hash(
                config=config_dict,
                model=model,
                year=year,
                iteration=iteration,
                cache_epoch=cache_epoch,
                cache_version=cache_version,
            )

        identity_mode = code_identity or "repo_git"
        with _track_begin_run_phase("lifecycle.resolve_code_identity"):
            from consist.core.identity import (
                CodeIdentityResolution,
                CodeIdentityUnavailableError,
                _get_git,
                normalize_command_identity,
            )

            if (
                tracker.is_ephemeral
                and identity_mode == "repo_git"
                and not code_identity_extra_deps
            ):
                code_identity_resolution = CodeIdentityResolution(
                    mode="repo_git",
                    digest="ephemeral",
                )
            else:
                try:
                    code_identity_resolution = tracker.identity.resolve_code_identity(
                        mode=identity_mode,
                        func=code_identity_callable,
                        extra_deps=code_identity_extra_deps,
                        command_identity=command_identity,
                    )
                except CodeIdentityUnavailableError:
                    if (
                        code_identity is None
                        and code_identity_callable is None
                        and _get_git() is None
                    ):
                        code_identity_resolution = tracker.identity.resolve_fallback_code_identity_without_gitpython(
                            extra_deps=code_identity_extra_deps
                        )
                    else:
                        raise
            git_hash = code_identity_resolution.digest

        with _track_begin_run_phase("lifecycle.create_run_and_bind_state"):
            kwargs["code_identity"] = code_identity_resolution.mode
            if code_identity_extra_deps:
                kwargs["code_identity_extra_deps"] = list(code_identity_extra_deps)
            if (
                code_identity_resolution.mode == "command"
                and command_identity is not None
            ):
                kwargs["code_identity_command"] = normalize_command_identity(
                    command_identity
                )

            kwargs["_physical_run_dir"] = str(tracker.run_dir)
            if cache_epoch is not None:
                kwargs["cache_epoch"] = cache_epoch
            if cache_version is not None:
                kwargs["cache_version"] = cache_version
            if kwargs:
                validate_run_meta(kwargs)

            now = datetime.now(UTC)
            run_stage = kwargs.get("stage")
            run_phase = kwargs.get("phase")
            run = Run(
                id=run_id,
                model_name=model,
                description=description,
                year=year,
                iteration=iteration,
                stage=run_stage if isinstance(run_stage, str) else None,
                phase=run_phase if isinstance(run_phase, str) else None,
                parent_run_id=parent_run_id,
                tags=tags or [],
                status="running",
                config_hash=config_hash,
                git_hash=git_hash,
                meta=kwargs,
                started_at=now,
                created_at=now,
            )
            tracker._runs_by_id[run.id] = run

            if run.meta is None:
                run.meta = {}
            run.meta.setdefault("mounts", dict(tracker.mounts))
            if tracker.archive_mounts:
                run.meta.setdefault("archive_mounts", dict(tracker.archive_mounts))
            if requested_input_materialization == "requested" and requested_input_paths:
                run.meta["requested_input_staging"] = {
                    "materialization": requested_input_materialization,
                    "mode": requested_input_materialization_mode or "copy",
                    "input_paths": {
                        key: str(Path(value).resolve())
                        for key, value in requested_input_paths.items()
                    },
                }

            push_tracker(tracker)
            stored_config = {
                key: value
                for key, value in config_dict.items()
                if key != "__consist_declared_outputs__"
            }
            tracker.current_consist = ConsistRecord(run=run, config=stored_config)
            tracker._active_run_cache_options = ActiveRunCacheOptions(
                cache_mode=cache_mode,
                cache_hydration=cache_hydration,
                cache_hydration_failure=cache_hydration_failure,
                materialize_cached_output_paths=materialize_cached_output_paths,
                materialize_cached_output_set_roots=(
                    materialize_cached_output_set_roots
                ),
                materialize_cached_outputs_dir=materialize_cached_outputs_dir,
                materialize_cached_outputs_source_root=(
                    materialize_cached_outputs_source_root
                ),
                validate_cached_outputs=validate_cached_outputs,
                validate_materialized_inputs=validate_materialized_inputs,
                materialize_copy_mode=materialize_copy_mode,
                requested_input_paths=requested_input_paths,
                requested_input_materialization=requested_input_materialization,
                requested_input_materialization_mode=(
                    requested_input_materialization_mode
                    or (
                        "copy"
                        if requested_input_materialization == "requested"
                        else None
                    )
                ),
                requested_input_artifact_ids=requested_input_artifact_ids,
                requested_input_strict_snapshot=requested_input_strict_snapshot,
            )

        with _track_begin_run_phase("lifecycle.persist_config_facet"):
            facet_dict = tracker.config_facets.resolve_facet_dict(
                model=model,
                raw_config_model=raw_config_model,
                facet=facet,
                run_id=run.id,
            )
            if facet_dict is not None:
                tracker.current_consist.facet = facet_dict
                schema_version = facet_schema_version
                if (
                    schema_version is None
                    and raw_config_model is not None
                    and isinstance(raw_config_model, HasFacetSchemaVersion)
                ):
                    schema_version = raw_config_model.facet_schema_version
                tracker.config_facets.persist_facet(
                    run=run,
                    model=model,
                    facet_dict=facet_dict,
                    schema_name=tracker.config_facets.infer_schema_name(
                        raw_config_model, facet
                    ),
                    schema_version=schema_version,
                    index_kv=facet_index,
                )

        current_consist = tracker.current_consist
        if current_consist is None:
            raise RuntimeError("Cannot start run: no active consist record.")

        with _track_begin_run_phase("input_binding.total"):
            if inputs:
                role_by_input_index = (
                    {
                        r.input_index: format_input_link_role(r.kind, r.role)
                        for r in input_binding_roles
                    }
                    if input_binding_roles is not None
                    else {}
                )
                known_latest_by_index: Dict[int, Optional[Artifact]] = {}
                if tracker.db:
                    lookup_by_index: Dict[
                        int, tuple[str, Optional[str], Optional[str]]
                    ] = {}
                    for index, item in enumerate(inputs):
                        if isinstance(item, (Artifact, HasConsistArtifact)):
                            continue
                        path_item = Path(item)
                        lookup = (
                            tracker.fs.virtualize_path(str(path_item.resolve())),
                            _infer_driver_from_path(path_item),
                            None,
                        )
                        lookup_by_index[index] = lookup
                    if lookup_by_index:
                        bulk_latest = tracker.db.find_latest_artifacts_at_uris(
                            list(lookup_by_index.values())
                        )
                        known_latest_by_index = {
                            index: bulk_latest.get(lookup)
                            for index, lookup in lookup_by_index.items()
                        }
                with tracker.persistence.batch_artifact_writes():
                    for index, item in enumerate(inputs):
                        item_link_role = role_by_input_index.get(index)
                        if isinstance(item, Artifact):
                            tracker._artifact_logging.log_artifact(
                                item,
                                direction="input",
                                profile_file_schema=profile_file_schema,
                                link_role=item_link_role,
                            )
                        elif isinstance(item, HasConsistArtifact):
                            descriptor = item.to_consist_artifact()
                            if not isinstance(descriptor, MappingABC):
                                raise TypeError(
                                    "to_consist_artifact() must return a Mapping/ArtifactDescriptor."
                                )
                            desc_key = descriptor.get("key")
                            if isinstance(desc_key, str) and desc_key:
                                key: Optional[str] = desc_key
                            else:
                                key = _derive_descriptor_fallback_key(descriptor)
                            tracker._artifact_logging.log_artifact(
                                _CachedArtifactDescriptor(descriptor),
                                key=key,
                                direction="input",
                                profile_file_schema=profile_file_schema,
                                latest_artifact_lookup_done=False,
                                link_role=item_link_role,
                            )
                        else:
                            key = Path(item).stem
                            tracker._artifact_logging.log_artifact(
                                item,
                                key=key,
                                direction="input",
                                profile_file_schema=profile_file_schema,
                                known_latest_artifact_at_uri=known_latest_by_index.get(
                                    index
                                ),
                                latest_artifact_lookup_done=(
                                    index in known_latest_by_index
                                ),
                                link_role=item_link_role,
                            )

        with _track_begin_run_phase("input_binding.parent_run_inference"):
            if not run.parent_run_id:
                parent_candidates = [
                    a.run_id for a in current_consist.inputs if a.run_id is not None
                ]
                if parent_candidates:
                    run.parent_run_id = parent_candidates[-1]

        if input_binding_roles is not None:
            if len(input_binding_roles) != len(current_consist.inputs):
                raise ValueError(
                    "input binding role protocol mismatch: role count does not match "
                    "logged input count"
                )
            run.meta["input_binding"] = {
                "version": "roles-v1",
                "bindings": [
                    {
                        "kind": role.kind,
                        "role": role.role,
                        "artifact_id": str(current_consist.inputs[role.input_index].id),
                    }
                    for role in input_binding_roles
                ],
            }

        if strict_binding_context is not None:
            with _track_begin_run_phase("input_signature.strict"):
                strict_binding_context = _validate_strict_binding_invocation_context(
                    strict_binding_context
                )
                strict_input_count = len(strict_binding_context.input_artifact_ids)
                strict_prefix = current_consist.inputs[:strict_input_count]
                strict_prefix_ids = tuple(
                    str(artifact.id) for artifact in strict_prefix
                )
                if strict_prefix_ids != strict_binding_context.input_artifact_ids:
                    raise ValueError(
                        "strict binding input protocol mismatch: logged input prefix "
                        "does not match the Scenario binding order"
                    )
                ordinary_inputs = current_consist.inputs[strict_input_count:]
                if input_binding_roles is None:
                    raise ValueError(
                        "strict binding runs require internal input binding roles"
                    )
                ordinary_binding_roles = [
                    replace(role, input_index=role.input_index - strict_input_count)
                    for role in input_binding_roles
                    if role.input_index >= strict_input_count
                ]
                tracker._prefetch_run_signatures(ordinary_inputs)
                input_hash = tracker.identity.compute_input_hash(
                    ordinary_inputs,
                    path_resolver=tracker.resolve_uri,
                    signature_lookup=tracker._resolve_run_signature,
                    binding_roles=ordinary_binding_roles,
                    strict_binding_identity=strict_binding_context.identity_digest,
                    manifest_bindings=manifest_input_bindings,
                )
                run.input_hash = input_hash
                run.signature = tracker.identity.calculate_run_signature(
                    code_hash=git_hash,
                    config_hash=config_hash,
                    input_hash=input_hash,
                )
                run.meta["input_identity"] = {
                    "version": 1,
                    "strict_input_count": strict_input_count,
                    "ordinary_input_count": len(ordinary_inputs),
                    "strict_binding_identity": strict_binding_context.identity_digest,
                    "bindings": tracker.identity.describe_input_bindings(
                        ordinary_inputs,
                        binding_roles=ordinary_binding_roles,
                        path_resolver=tracker.resolve_uri,
                        signature_lookup=tracker._resolve_run_signature,
                    ),
                }
        else:
            try:
                with _track_begin_run_phase("input_signature.total"):
                    t0 = time.perf_counter()
                    tracker._prefetch_run_signatures(current_consist.inputs)
                    _log_timing("prefetch_run_signatures", t0)
                    t0 = time.perf_counter()
                    input_hash = tracker.identity.compute_input_hash(
                        current_consist.inputs,
                        path_resolver=tracker.resolve_uri,
                        signature_lookup=tracker._resolve_run_signature,
                        binding_roles=input_binding_roles,
                        manifest_bindings=manifest_input_bindings,
                    )
                    if input_binding_roles is not None or manifest_input_bindings:
                        described_bindings = (
                            tracker.identity.describe_input_bindings(
                                current_consist.inputs,
                                binding_roles=input_binding_roles,
                                path_resolver=tracker.resolve_uri,
                                signature_lookup=tracker._resolve_run_signature,
                            )
                            if input_binding_roles is not None
                            else []
                        )
                        if manifest_input_bindings:
                            for b in manifest_input_bindings:
                                described_bindings.append(
                                    {
                                        "kind": b.kind,
                                        "role": b.role,
                                        "mode": f"manifest:{b.entry_kind}",
                                        "value": b.token,
                                    }
                                )
                        run.meta["input_identity"] = {
                            "version": 1,
                            "bindings": described_bindings,
                        }
                    run.input_hash = input_hash
                    if input_hash in (None, "", "error"):
                        run.signature = None
                        run.cacheable = False
                    else:
                        run.signature = tracker.identity.calculate_run_signature(
                            code_hash=git_hash,
                            config_hash=config_hash,
                            input_hash=input_hash,
                        )
                    _log_timing("compute_input_hash", t0)
            except Exception as exc:
                logging.warning(
                    "[Consist Warning] Failed to compute inputs hash for run %s: %s",
                    run_id,
                    exc,
                )
                run.input_hash = "error"
                run.signature = None
                run.cacheable = False

        entry_manifest_bindings = [
            b
            for b in (manifest_input_bindings or ())
            if b.kind != "manifest_meta"
            or (b.role == "__empty__" and b.source_manifest_digest is not None)
        ]
        if entry_manifest_bindings:
            run.meta["manifest_inputs"] = [
                {
                    "kind": b.kind,
                    "role": b.role,
                    "entry_kind": b.entry_kind,
                    "digest": b.digest,
                    "token": b.token,
                    **(
                        {"source_manifest_digest": b.source_manifest_digest}
                        if b.source_manifest_digest is not None
                        else {}
                    ),
                }
                for b in entry_manifest_bindings
            ]

        cached_output_ids: Optional[List[uuid.UUID]] = None

        if cache_mode == "reuse":
            with _track_begin_run_phase("cache.lookup"):
                cache_key = (
                    (run.config_hash, run.input_hash, run.git_hash)
                    if (
                        run.config_hash not in (None, "", "error")
                        and run.input_hash not in (None, "", "error")
                        and run.git_hash not in (None, "", "error")
                    )
                    else None
                )
                lookup_signature = (
                    run.signature if run.signature not in (None, "", "error") else None
                )
                if debug_cache:
                    logging.info(
                        "[Consist][cache] lookup key config=%s input=%s code=%s",
                        run.config_hash,
                        run.input_hash,
                        run.git_hash,
                    )

                cached_candidates: list[Run] = []
                requested_output_hydration = (
                    tracker._active_run_cache_options.cache_hydration
                    == "outputs-requested"
                    or (
                        tracker._active_run_cache_options.cache_hydration
                        == "outputs-all"
                        and tracker._active_run_cache_options.cache_hydration_failure
                        == "miss"
                    )
                )
                cached_run = None
                if cache_key and requested_output_hydration:
                    t0 = time.perf_counter()
                    config_h, input_h, git_h = cache_key
                    cached_candidates = tracker._find_matching_cached_runs(
                        config_h,
                        input_h,
                        git_h,
                        signature=lookup_signature,
                    )
                    _log_timing("find_matching_run", t0)
                    local_candidate = (
                        tracker._local_cache_index.get(cache_key)
                        if tracker.db is not None
                        else None
                    )
                    if local_candidate and all(
                        candidate.id != local_candidate.id
                        for candidate in cached_candidates
                    ):
                        cached_candidates.append(local_candidate)
                else:
                    cached_run = (
                        tracker._local_cache_index.get(cache_key)
                        if cache_key and tracker.db is not None
                        else None
                    )
                    if cached_run is None:
                        t0 = time.perf_counter()
                        if cache_key:
                            config_h, input_h, git_h = cache_key
                            cached_run = tracker.find_matching_run(
                                config_hash=config_h,
                                input_hash=input_h,
                                git_hash=git_h,
                                signature=lookup_signature,
                            )
                        _log_timing("find_matching_run", t0)

            cache_admitted = False
            cached_items = None
            cache_valid = False
            with _track_begin_run_phase("cache.validate"):
                if requested_output_hydration:
                    for candidate in cached_candidates:
                        cached_run = candidate
                        t0 = time.perf_counter()
                        candidate_valid = validate_cached_run_outputs(
                            tracker=cast(CacheValidationContext, tracker),
                            run=candidate,
                            options=tracker._active_run_cache_options,
                        )
                        _log_timing("validate_cached_outputs", t0)
                        if not candidate_valid:
                            continue

                        with _track_begin_run_phase("cache.hydrate_outputs"):
                            t0 = time.perf_counter()
                            cached_items = hydrate_cache_hit_outputs(
                                tracker=cast(CacheHydrationContext, tracker),
                                run=run,
                                cached_run=candidate,
                                options=replace(
                                    tracker._active_run_cache_options,
                                    cache_hydration_failure="miss",
                                ),
                                link_outputs=False,
                            )
                            _log_timing("hydrate_cache_hit_outputs", t0)
                        if cached_items is not None:
                            cache_valid = True
                            cached_output_ids = [
                                art.id for art in cached_items.outputs.values()
                            ]
                            cache_admitted = True
                            break
                    if not cached_candidates and debug_cache:
                        logging.info(
                            "[Consist][cache] miss: no matching completed run."
                        )
                elif cached_run:
                    t0 = time.perf_counter()
                    cache_valid = validate_cached_run_outputs(
                        tracker=cast(CacheValidationContext, tracker),
                        run=cached_run,
                        options=tracker._active_run_cache_options,
                    )
                    _log_timing("validate_cached_outputs", t0)
                elif debug_cache:
                    logging.info("[Consist][cache] miss: no matching completed run.")

            if cached_run and cache_valid and not requested_output_hydration:
                with _track_begin_run_phase("cache.hydrate_outputs"):
                    t0 = time.perf_counter()
                    cached_items = hydrate_cache_hit_outputs(
                        tracker=cast(CacheHydrationContext, tracker),
                        run=run,
                        cached_run=cached_run,
                        options=tracker._active_run_cache_options,
                        link_outputs=False,
                    )
                    if cached_items is not None:
                        cached_output_ids = [
                            art.id for art in cached_items.outputs.values()
                        ]
                        cache_admitted = True
                    _log_timing("hydrate_cache_hit_outputs", t0)
            if cached_items is not None and cached_run is not None and debug_cache:
                logging.info(
                    "[Consist][cache] hit: cached_run=%s outputs=%d hydration=%s",
                    cached_run.id,
                    len(cached_items.outputs),
                    tracker._active_run_cache_options.cache_hydration,
                )
            if not cache_admitted:
                with _track_begin_run_phase("cache.explain_miss"):
                    explanation = CacheMissExplainer(
                        cast(CacheMissExplainerContext, tracker)
                    ).explain(
                        run,
                        cached_run=cached_run,
                        cache_valid=cache_valid if cached_run else None,
                    )
                    run.meta["cache_miss_explanation"] = explanation.as_dict()
                    logging.info(
                        "[Consist][cache] miss explanation: reason=%s candidate=%s",
                        explanation.reason,
                        explanation.candidate_run_id,
                    )
                    if cached_run and not cache_valid and debug_cache:
                        logging.info(
                            "[Consist][cache] miss: cached run %s failed validation.",
                            cached_run.id,
                        )
                logging.debug("🔄 [Consist] Cache Miss. Running...")
        elif cache_mode == "overwrite":
            logging.debug("⚠️ [Consist] Cache lookup skipped (Mode: Overwrite).")
        elif cache_mode == "readonly":
            logging.debug("👁️ [Consist] Read-only mode.")

        with _track_begin_run_phase("input.materialize_missing_inputs"):
            if not tracker.current_consist.cached_run:
                materialize_missing_inputs(
                    tracker=cast(CacheMaterializationContext, tracker),
                    options=tracker._active_run_cache_options,
                )

        with _track_begin_run_phase("input.materialize_requested_inputs"):
            if (
                not tracker.current_consist.cached_run
                and requested_input_materialization == "requested"
                and requested_input_paths
            ):
                staged_inputs = materialize_requested_inputs(
                    tracker=cast(CacheMaterializationContext, tracker),
                    options=tracker._active_run_cache_options,
                )
                if staged_inputs:
                    run.meta["staged_inputs"] = staged_inputs

        with _track_begin_run_phase("lifecycle.final_persist_and_emit"):
            binding_invocation = None
            if strict_binding_json is not None:
                if not isinstance(strict_binding_json, str):
                    raise TypeError("_consist_strict_binding_json must be a string.")
                binding_invocation = RunBindingInvocation(
                    requested_run_id=run.id,
                    execution_run_id=(
                        run.meta["cache_source"]
                        if isinstance(run.meta, dict)
                        and isinstance(run.meta.get("cache_source"), str)
                        else run.id
                    ),
                    cache_source_run_id=(
                        run.meta.get("cache_source")
                        if isinstance(run.meta, dict)
                        and isinstance(run.meta.get("cache_source"), str)
                        else None
                    ),
                    cache_outcome=(
                        "hit"
                        if isinstance(run.meta, dict)
                        and run.meta.get("cache_hit") is True
                        else "miss"
                    ),
                    binding_json=strict_binding_json,
                )
            tracker._flush_json()
            try:
                if cached_output_ids and tracker.db:
                    tracker.persistence.sync_run_with_links(
                        run,
                        artifact_ids=cached_output_ids,
                        direction="output",
                        binding_invocation=binding_invocation,
                        require_success=binding_invocation is not None,
                    )
                else:
                    tracker._sync_run_to_db(
                        run,
                        binding_invocation=binding_invocation,
                        require_success=binding_invocation is not None,
                    )
            except Exception:
                pop_tracker()
                tracker._last_consist = tracker.current_consist
                tracker.current_consist = None
                tracker._active_run_cache_options = ActiveRunCacheOptions()
                raise
            tracker._emit_run_start(run)

        return run

    def end_run(
        self,
        status: str = "completed",
        error: Optional[Exception] = None,
    ) -> Run:
        """Finalize the active run and clear lifecycle state.

        Parameters
        ----------
        status : str, default "completed"
            Final run status to persist.
        error : Exception | None, optional
            Failure exception to persist and emit on failed runs.

        Returns
        -------
        Run
            Finalized run record.

        Notes
        -----
        This method intentionally performs teardown in strict order:
        update run status/meta, persist snapshots, sync DB/cache index, emit
        lifecycle hooks, and finally clear active tracker state.
        """
        tracker = self._tracker
        if not tracker.current_consist:
            raise RuntimeError("No active run to end. Call begin_run() first.")

        run = tracker.current_consist.run
        cache_mode = tracker._active_run_cache_options.cache_mode or "reuse"

        if cache_mode != "readonly":
            run.status = status
        else:
            run.status = "skipped_save" if status == "completed" else status

        if error:
            run.meta["error"] = str(error)

        pop_tracker()

        tracker._last_consist = tracker.current_consist

        end_time = datetime.now(UTC)
        run.ended_at = end_time
        run.updated_at = end_time

        tracker._flush_json()
        if cache_mode != "readonly":
            tracker._sync_run_to_db(run)

        if (
            cache_mode != "readonly"
            and run.status == "completed"
            and tracker.db is not None
        ):
            cache_key = (
                run.config_hash or "",
                run.input_hash or "",
                run.git_hash or "",
            )
            cache_hit = bool(run.meta.get("cache_hit")) if run.meta else False
            if not cache_hit:
                tracker._local_cache_index[cache_key] = run
            if len(tracker._local_cache_index) > tracker._local_cache_max_entries:
                tracker._local_cache_index.pop(next(iter(tracker._local_cache_index)))

        if error is not None:
            tracker._emit_run_failed(run, error)
        elif run.status == "completed":
            outputs = tracker.current_consist.outputs if tracker.current_consist else []
            tracker._emit_run_complete(run, outputs)

        tracker.current_consist = None
        tracker._active_run_cache_options = ActiveRunCacheOptions()

        return run
