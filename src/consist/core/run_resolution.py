"""Internal helpers for run/trace input and output resolution."""

from __future__ import annotations

from collections.abc import Mapping as MappingABC
from dataclasses import dataclass
from datetime import datetime, timezone
import importlib
from pathlib import Path
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    Iterable,
    List,
    Mapping,
    Optional,
    Union,
    cast,
)

from consist.core.error_messages import format_problem_cause_fix
from consist.manifest import ManifestEntry, RealizationManifest, manifest_entry_token
from consist.models.artifact import Artifact
from consist.models.run import Run, RunResult, resolve_run_result_output
from consist.types import ArtifactRef, RunInputRef

if TYPE_CHECKING:
    from consist.core.tracker import Tracker


UTC = timezone.utc


@dataclass(frozen=True, slots=True)
class InputBindingRole:
    """Caller-visible role for one resolved ordinary input."""

    kind: str
    role: str | int
    input_index: int


@dataclass(frozen=True, slots=True)
class ManifestInputBinding:
    """Caller-visible role and identity token for one bound manifest or entry."""

    kind: str
    role: str | int
    token: str
    entry_kind: str
    digest: str
    source_manifest_digest: Optional[str] = None


@dataclass(frozen=True, slots=True)
class PartitionedRunInputs:
    """Ordinary artifact inputs separated from manifest/entry bindings."""

    ordinary_inputs: Optional[Union[Mapping[str, RunInputRef], List[RunInputRef]]]
    ordinary_depends_on: Optional[List[RunInputRef]]
    input_binding_roles: list[InputBindingRole]
    manifest_bindings: list[ManifestInputBinding]
    manifest_entries_by_key: Dict[str, Union[ManifestEntry, RealizationManifest]]
    source_manifest: Optional[RealizationManifest] = None


def _manifest_binding_from_value(
    value: Union[ManifestEntry, RealizationManifest],
    *,
    kind: str,
    role: str | int,
    source_manifest_digest: Optional[str] = None,
) -> ManifestInputBinding:
    if isinstance(value, ManifestEntry):
        return ManifestInputBinding(
            kind=kind,
            role=role,
            token=manifest_entry_token(value),
            entry_kind=value.kind,
            digest=value.digest,
            source_manifest_digest=source_manifest_digest,
        )
    digest = value.digest
    return ManifestInputBinding(
        kind=kind,
        role=role,
        token=digest,
        entry_kind="manifest",
        digest=digest,
        source_manifest_digest=digest,
    )


def partition_manifest_inputs(
    inputs: Optional[Union[Mapping[str, Any], Iterable[Any], RealizationManifest]],
    depends_on: Optional[List[Any]],
) -> PartitionedRunInputs:
    """Separate manifest/entry inputs from ordinary filesystem/Artifact inputs."""
    ordinary_binding_roles: list[InputBindingRole] = []
    manifest_bindings: list[ManifestInputBinding] = []
    manifest_entries_by_key: Dict[str, Union[ManifestEntry, RealizationManifest]] = {}
    source_manifest: Optional[RealizationManifest] = None
    ordinary_inputs: Optional[Union[Dict[str, RunInputRef], List[RunInputRef]]] = None
    input_index = 0

    def _partition_seq(
        items: Iterable[Any], *, kind: str
    ) -> Optional[List[RunInputRef]]:
        nonlocal input_index
        ordinary: List[RunInputRef] = []
        for ordinal, value in enumerate(items):
            if isinstance(value, (ManifestEntry, RealizationManifest)):
                manifest_bindings.append(
                    _manifest_binding_from_value(value, kind=kind, role=ordinal)
                )
            else:
                ordinary.append(value)
                ordinary_binding_roles.append(
                    InputBindingRole(kind=kind, role=ordinal, input_index=input_index)
                )
                input_index += 1
        return ordinary or None

    if isinstance(inputs, RealizationManifest):
        source_manifest = inputs
        source_digest = inputs.digest
        manifest_entries_by_key.update(inputs.entries)
        for role, entry in sorted(inputs.entries.items()):
            manifest_bindings.append(
                _manifest_binding_from_value(
                    entry,
                    kind="manifest",
                    role=role,
                    source_manifest_digest=source_digest,
                )
            )
        if inputs.schema_ref is not None:
            manifest_bindings.append(
                ManifestInputBinding(
                    kind="manifest_meta",
                    role="__schema_ref__",
                    token=f"manifest_schema_ref_v1:{inputs.schema_ref}",
                    entry_kind="schema_ref",
                    digest=source_digest,
                    source_manifest_digest=source_digest,
                )
            )
        if not inputs.entries:
            manifest_bindings.append(
                ManifestInputBinding(
                    kind="manifest_meta",
                    role="__empty__",
                    token=f"manifest_empty_v1:{source_digest}",
                    entry_kind="manifest",
                    digest=source_digest,
                    source_manifest_digest=source_digest,
                )
            )
    elif inputs is not None:
        if isinstance(inputs, MappingABC):
            ordinary_map: Dict[str, RunInputRef] = {}
            named_roles: list[InputBindingRole] = []
            for key, value in inputs.items():
                if not isinstance(key, str):
                    raise TypeError(
                        f"inputs mapping keys must be str (got {type(key)})."
                    )
                if isinstance(value, (ManifestEntry, RealizationManifest)):
                    manifest_entries_by_key[key] = value
                    manifest_bindings.append(
                        _manifest_binding_from_value(value, kind="named", role=key)
                    )
                else:
                    ordinary_map[key] = value
                    named_roles.append(
                        InputBindingRole(
                            kind="named", role=key, input_index=input_index
                        )
                    )
                    input_index += 1
            ordinary_inputs = ordinary_map or None
            ordinary_binding_roles.extend(
                sorted(named_roles, key=lambda entry: str(entry.role))
            )
        else:
            ordinary_inputs = _partition_seq(inputs, kind="positional")

    ordinary_depends_on = (
        _partition_seq(depends_on, kind="dependency") if depends_on else None
    )

    if not isinstance(inputs, RealizationManifest):
        seen_schema_refs: list[str] = []
        for binding_val in manifest_entries_by_key.values():
            if (
                isinstance(binding_val, ManifestEntry)
                and binding_val._manifest_schema_ref is not None
                and binding_val._manifest_schema_ref not in seen_schema_refs
            ):
                seen_schema_refs.append(binding_val._manifest_schema_ref)
        if len(seen_schema_refs) == 1:
            sref = seen_schema_refs[0]
            manifest_bindings.append(
                ManifestInputBinding(
                    kind="manifest_meta",
                    role="__schema_ref__",
                    token=f"manifest_schema_ref_v1:{sref}",
                    entry_kind="schema_ref",
                    digest=sref,
                    source_manifest_digest=None,
                )
            )
        elif len(seen_schema_refs) > 1:
            for idx, sref in enumerate(sorted(seen_schema_refs)):
                manifest_bindings.append(
                    ManifestInputBinding(
                        kind="manifest_meta",
                        role=f"__schema_ref__{idx}",
                        token=f"manifest_schema_ref_v1:{sref}",
                        entry_kind="schema_ref",
                        digest=sref,
                        source_manifest_digest=None,
                    )
                )

    manifest_bindings.sort(key=lambda b: (b.kind, str(b.role)))
    return PartitionedRunInputs(
        ordinary_inputs=ordinary_inputs,
        ordinary_depends_on=ordinary_depends_on,
        input_binding_roles=ordinary_binding_roles,
        manifest_bindings=manifest_bindings,
        manifest_entries_by_key=manifest_entries_by_key,
        source_manifest=source_manifest,
    )


def format_input_link_role(
    kind: Optional[str],
    role: Any,
    *,
    fallback: str = "",
) -> str:
    """Format canonical ``run_artifact_link.role`` for a bound or unbound input."""
    if role is None:
        return fallback
    if kind in ("positional", "dependency"):
        return f"{kind}:{role}"
    role_str = str(role)
    if kind == "named":
        return role_str if role_str != "" else "named:"
    if kind:
        return f"{kind}:{role_str}"
    return role_str if role_str != "" else fallback


def build_input_binding_roles(
    inputs: Optional[Union[Mapping[str, RunInputRef], Iterable[RunInputRef]]],
    depends_on: Optional[List[RunInputRef]],
) -> list[InputBindingRole]:
    """Build canonical non-hashing role evidence for invocation inputs."""
    return partition_manifest_inputs(inputs, depends_on).input_binding_roles


def resolve_input_reference(
    tracker: "Tracker", ref: RunInputRef, key: Optional[str]
) -> ArtifactRef:
    return resolve_input_reference_configured(
        tracker,
        ref,
        key,
        type_label="inputs",
        missing_path_error=format_problem_cause_fix(
            problem="Input path does not exist: {path!s}",
            cause="The provided input path is missing or not accessible.",
            fix=(
                "Pass an existing file/directory path or a valid Artifact/RunResult "
                "reference."
            ),
        ),
    )


def resolve_input_reference_configured(
    tracker: "Tracker",
    ref: RunInputRef,
    key: Optional[str],
    *,
    type_label: str,
    missing_path_error: str,
    missing_string_error: Optional[str] = None,
    string_ref_resolver: Optional[Callable[[str], Optional[ArtifactRef]]] = None,
) -> ArtifactRef:
    if isinstance(ref, Artifact):
        return ref
    if isinstance(ref, RunResult):
        return resolve_run_result_output(ref)

    if isinstance(ref, str):
        if string_ref_resolver is not None:
            resolved_ref = string_ref_resolver(ref)
            if resolved_ref is not None:
                return resolved_ref
        ref_str = ref
    elif isinstance(ref, Path):
        ref_str = str(ref)
    else:
        raise TypeError(
            format_problem_cause_fix(
                problem=(
                    f"{type_label} must be Artifact, RunResult, Path, or str "
                    f"(got {type(ref)})."
                ),
                cause="An unsupported input reference type was provided.",
                fix=(
                    "Pass Artifact/RunResult references, or filesystem paths as str/Path."
                ),
            )
        )

    resolved = (
        Path(tracker.resolve_uri(ref_str))
        if isinstance(ref, str) and "://" in ref_str
        else Path(ref_str)
    )
    if not resolved.exists():
        if isinstance(ref, str) and missing_string_error is not None:
            raise ValueError(missing_string_error.format(value=ref, path=resolved))
        raise ValueError(missing_path_error.format(path=resolved))
    if key is None:
        return resolved
    return tracker.artifacts.create_artifact(
        resolved, run_id=None, key=key, direction="input"
    )


def resolve_input_ref(
    tracker: "Tracker", ref: RunInputRef, key: Optional[str]
) -> ArtifactRef:
    return resolve_input_reference(tracker, ref, key)


def is_xarray_dataset(value: Any) -> bool:
    try:
        xr = importlib.import_module("xarray")
    except ImportError:
        return False
    return isinstance(value, xr.Dataset)


def write_xarray_dataset(dataset: Any, path: Path) -> None:
    try:
        xr = importlib.import_module("xarray")
    except ImportError as exc:
        raise ImportError("xarray is required to log xarray.Dataset outputs.") from exc
    if not isinstance(dataset, xr.Dataset):
        raise TypeError(f"Expected xarray.Dataset, got {type(dataset)}")
    path.parent.mkdir(parents=True, exist_ok=True)
    dataset.to_zarr(path, mode="w")


def resolve_input_refs(
    tracker: "Tracker",
    inputs: Optional[Union[Mapping[str, RunInputRef], Iterable[RunInputRef]]],
    depends_on: Optional[List[RunInputRef]],
    *,
    include_keyed_artifacts: bool,
) -> tuple[List[ArtifactRef], Dict[str, Artifact]]:
    resolved_inputs: List[ArtifactRef] = []
    input_artifacts_by_key: Dict[str, Artifact] = {}
    if inputs is not None:
        if isinstance(inputs, MappingABC):
            typed_inputs = cast(Mapping[str, RunInputRef], inputs)
            for key, ref in typed_inputs.items():
                if not isinstance(key, str):
                    raise TypeError(
                        f"inputs mapping keys must be str (got {type(key)})."
                    )
                resolved = resolve_input_ref(tracker, ref, key)
                resolved_inputs.append(resolved)
                if include_keyed_artifacts and isinstance(resolved, Artifact):
                    input_artifacts_by_key[key] = resolved
        else:
            for ref in list(inputs):
                resolved_inputs.append(resolve_input_ref(tracker, ref, None))

    if depends_on:
        for dep in depends_on:
            resolved_inputs.append(resolve_input_ref(tracker, dep, None))

    return resolved_inputs, input_artifacts_by_key


def preview_run_artifact_dir(
    tracker: "Tracker",
    *,
    run_id: str,
    model: str,
    description: Optional[str],
    year: Optional[int],
    iteration: Optional[int],
    parent_run_id: Optional[str],
    tags: Optional[List[str]],
) -> Path:
    preview = Run(
        id=run_id,
        model_name=model,
        description=description,
        year=year,
        iteration=iteration,
        parent_run_id=parent_run_id,
        tags=tags or [],
        status="running",
        config_hash=None,
        git_hash=None,
        meta={},
        started_at=datetime.now(UTC),
        created_at=datetime.now(UTC),
    )
    return tracker.run_artifact_dir(preview)


def resolve_output_path(tracker: "Tracker", ref: ArtifactRef, base_dir: Path) -> Path:
    if isinstance(ref, Artifact):
        raw = ref.path or tracker.resolve_uri(ref.uri)
        return Path(raw)
    ref_str = str(ref)
    if isinstance(ref, str) and "://" in ref_str:
        return Path(tracker.resolve_uri(ref_str))
    ref_path = Path(ref_str)
    if not ref_path.is_absolute():
        return base_dir / ref_path
    return ref_path
