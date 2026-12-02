from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any, Literal, Optional, Sequence
from typing_extensions import Protocol, runtime_checkable

from consist.models.artifact import Artifact
from consist.models.run import Run, RunArtifacts


@runtime_checkable
class CacheMissExplainerDb(Protocol):
    """Database-facing surface required by the cache-miss explainer.

    The Phase 1 explainer only needs a lightweight historical lookup: recent
    completed runs for the same model. The concrete tracker/database layer can
    provide richer helpers later without changing this protocol.
    """

    def find_recent_completed_runs_for_model(
        self, model_name: str, *, limit: int = 20
    ) -> list[Run]: ...


@runtime_checkable
class CacheMissExplainerContext(Protocol):
    """Tracker-like context required by :class:`CacheMissExplainer`.

    The explainer intentionally depends on a very small interface so it can stay
    decoupled from the full tracker lifecycle implementation and remain easy to
    test in isolation.
    """

    db: Optional[CacheMissExplainerDb]
    current_consist: Any

    def find_recent_completed_runs_for_model(
        self, model_name: str, *, limit: int = 20
    ) -> list[Run]: ...

    def get_config_values(
        self,
        run_id: str,
        *,
        namespace: Optional[str] = None,
        prefix: Optional[str] = None,
        keys: Optional[Sequence[str]] = None,
        limit: int = 10_000,
    ) -> dict[str, Any]: ...

    def get_run_config(
        self, run_id: str, *, allow_missing: bool = False
    ) -> Optional[dict[str, Any]]: ...

    def get_artifacts_for_run(self, run_id: str) -> RunArtifacts: ...


@dataclass(frozen=True, slots=True)
class CacheMissExplanation:
    """Structured Phase 1 explanation payload for a cache miss.

    This model captures only top-level miss classification: which identity
    components matched, which differed, which prior run was used for comparison,
    and a coarse confidence value. Rich config/input/code detail is intentionally
    deferred to later phases.
    """

    status: Literal["miss"] = "miss"
    reason: str = "no_similar_prior_run"
    candidate_run_id: str | None = None
    matched_components: list[str] = field(default_factory=list)
    mismatched_components: list[str] = field(default_factory=list)
    details: dict[str, Any] = field(default_factory=dict)
    confidence: Literal["low", "medium", "high"] = "medium"

    def as_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable representation for ``run.meta`` storage."""

        return {
            "status": self.status,
            "reason": self.reason,
            "candidate_run_id": self.candidate_run_id,
            "matched_components": list(self.matched_components),
            "mismatched_components": list(self.mismatched_components),
            "details": dict(self.details),
            "confidence": self.confidence,
        }


_COMPONENT_FIELDS: tuple[str, ...] = ("config_hash", "input_hash", "git_hash")


def _component_names(run: Run) -> dict[str, Optional[str]]:
    return {
        "config_hash": run.config_hash,
        "input_hash": run.input_hash,
        "git_hash": run.git_hash,
    }


def _meta_dict(run: Run) -> dict[str, Any]:
    meta = run.meta
    if isinstance(meta, dict):
        return meta
    return {}


def _get_run_meta_value(run: Run, key: str) -> Any:
    return _meta_dict(run).get(key)


def _identity_input_map(run: Run) -> dict[str, Any]:
    value = _get_run_meta_value(run, "consist_hash_inputs")
    if isinstance(value, dict):
        return value
    return {}


def _changed_keys(
    left: Mapping[str, Any], right: Mapping[str, Any]
) -> dict[str, list[str]]:
    left_keys = set(left)
    right_keys = set(right)
    changed = sorted(key for key in left_keys & right_keys if left[key] != right[key])
    # The explainer treats ``left`` as the current run and ``right`` as the
    # comparison candidate, so added/removed are oriented relative to the
    # current run's config.
    added = sorted(left_keys - right_keys)
    removed = sorted(right_keys - left_keys)
    result: dict[str, list[str]] = {}
    if changed:
        result["changed"] = changed
    if added:
        result["added"] = added
    if removed:
        result["removed"] = removed
    return result


def _changed_identity_inputs(run: Run, candidate: Run) -> list[str]:
    diff = _changed_keys(_identity_input_map(run), _identity_input_map(candidate))
    labels = set()
    for value in diff.values():
        labels.update(value)
    return sorted(labels)


def _changed_adapter_identity(run: Run, candidate: Run) -> list[str]:
    fields = ("config_adapter", "config_adapter_version", "config_bundle_hash")
    return [
        field
        for field in fields
        if _get_run_meta_value(run, field) != _get_run_meta_value(candidate, field)
    ]


def _code_identity_summary(run: Run) -> dict[str, Any]:
    summary = run.identity_summary
    if isinstance(summary, dict):
        code_identity = summary.get("code_identity")
        if isinstance(code_identity, dict):
            return code_identity
    return {}


def _code_identity_inputs(run: Run) -> dict[str, Any]:
    code_identity = _get_run_meta_value(run, "code_identity")
    extra_deps = _get_run_meta_value(run, "code_identity_extra_deps")
    summary = _code_identity_summary(run)
    payload: dict[str, Any] = {}

    if isinstance(code_identity, str) and code_identity:
        payload["mode"] = code_identity
    elif isinstance(summary.get("mode"), str) and summary["mode"]:
        payload["mode"] = summary["mode"]

    if isinstance(extra_deps, list) and all(isinstance(dep, str) for dep in extra_deps):
        payload["extra_deps"] = list(extra_deps)
    elif isinstance(summary.get("extra_deps"), list) and all(
        isinstance(dep, str) for dep in summary["extra_deps"]
    ):
        payload["extra_deps"] = list(summary["extra_deps"])

    command_payload = _get_run_meta_value(run, "code_identity_command")
    if isinstance(command_payload, Mapping):
        payload["command"] = dict(command_payload)
    elif isinstance(summary.get("command"), Mapping):
        payload["command"] = dict(summary["command"])

    return payload


def _changed_code_identity_inputs(run: Run, candidate: Run) -> list[str]:
    current = _code_identity_inputs(run)
    prior = _code_identity_inputs(candidate)
    diff = _changed_keys(current, prior)
    labels = set()
    for value in diff.values():
        labels.update(value)
    return sorted(labels)


def _build_code_details(run: Run, candidate: Run) -> dict[str, Any]:
    details: dict[str, Any] = {}

    changed_code_identity_inputs = _changed_code_identity_inputs(run, candidate)
    if changed_code_identity_inputs:
        details["code_identity_changed"] = changed_code_identity_inputs

    current_code_identity = _code_identity_inputs(run)
    prior_code_identity = _code_identity_inputs(candidate)
    current_mode = current_code_identity.get("mode")
    prior_mode = prior_code_identity.get("mode")
    if (
        current_mode != prior_mode
        and current_mode is not None
        and prior_mode is not None
    ):
        details["code_identity_mode_changed"] = [prior_mode, current_mode]

    current_extra_deps = current_code_identity.get("extra_deps")
    prior_extra_deps = prior_code_identity.get("extra_deps")
    if current_extra_deps != prior_extra_deps and (
        current_extra_deps is not None or prior_extra_deps is not None
    ):
        details["code_identity_extra_deps_changed"] = {
            "current": current_extra_deps,
            "candidate": prior_extra_deps,
        }

    current_command = current_code_identity.get("command")
    prior_command = prior_code_identity.get("command")
    if isinstance(current_command, Mapping) and isinstance(prior_command, Mapping):
        if current_command.get("canonical_argv") != prior_command.get("canonical_argv"):
            details["command_argv_changed"] = {
                "current": current_command.get("canonical_argv"),
                "candidate": prior_command.get("canonical_argv"),
            }
        if current_command.get("env_hashes") != prior_command.get("env_hashes"):
            details["command_env_changed"] = {
                "current": current_command.get("env_hashes"),
                "candidate": prior_command.get("env_hashes"),
            }

    if run.git_hash != candidate.git_hash:
        if current_mode == "repo_git" and prior_mode == "repo_git":
            details["repo_git_identity_changed"] = True
        if (
            "code_identity_changed" not in details
            and "code_identity_mode_changed" not in details
            and "code_identity_extra_deps_changed" not in details
            and "command_argv_changed" not in details
            and "command_env_changed" not in details
        ):
            details["code_hash_changed"] = True

    return details


def _strip_internal_config_keys(payload: Any) -> Any:
    if isinstance(payload, dict):
        return {
            key: _strip_internal_config_keys(value)
            for key, value in payload.items()
            if not str(key).startswith("__consist_")
        }
    if isinstance(payload, list):
        return [_strip_internal_config_keys(value) for value in payload]
    if isinstance(payload, tuple):
        return tuple(_strip_internal_config_keys(value) for value in payload)
    return payload


def _flatten_config_payload(
    payload: Any,
    *,
    prefix: str = "",
    flattened: Optional[dict[str, Any]] = None,
) -> dict[str, Any]:
    if flattened is None:
        flattened = {}

    if not isinstance(payload, Mapping):
        if prefix:
            flattened[prefix] = payload
        return flattened

    for raw_key, value in payload.items():
        key = str(raw_key).replace(".", r"\.")
        flattened_key = f"{prefix}.{key}" if prefix else key
        if isinstance(value, Mapping):
            _flatten_config_payload(value, prefix=flattened_key, flattened=flattened)
        else:
            flattened[flattened_key] = value
    return flattened


def _diff_flattened_payloads(
    left: Mapping[str, Any], right: Mapping[str, Any]
) -> dict[str, list[str]]:
    diff = _changed_keys(left, right)
    return {
        key: value
        for key, value in (
            ("config_keys_changed", diff.get("changed", [])),
            ("config_keys_added", diff.get("added", [])),
            ("config_keys_removed", diff.get("removed", [])),
        )
        if value
    }


def _normalize_config_source(payload: Any) -> dict[str, Any]:
    if payload is None:
        return {}
    stripped = _strip_internal_config_keys(payload)
    if isinstance(stripped, dict):
        return stripped
    return {}


def _safe_get_config_values(
    tracker: CacheMissExplainerContext, run_id: str
) -> dict[str, Any]:
    try:
        values = tracker.get_config_values(run_id)
    except Exception:
        return {}
    if isinstance(values, dict):
        return values
    return {}


def _safe_get_run_config(
    tracker: CacheMissExplainerContext, run_id: str
) -> Optional[dict[str, Any]]:
    try:
        config = tracker.get_run_config(run_id, allow_missing=True)
    except Exception:
        return None
    if isinstance(config, dict):
        return config
    return None


def _safe_get_run_artifacts(
    tracker: CacheMissExplainerContext, run_id: str
) -> Optional[Any]:
    try:
        artifacts = tracker.get_artifacts_for_run(run_id)
        inputs = artifacts.inputs
    except Exception:
        return None
    if inputs is not None:
        return artifacts
    return None


def _artifact_map_from_inputs(
    inputs: Any,
) -> dict[str, Artifact]:
    if isinstance(inputs, dict):
        return {
            key: artifact
            for key, artifact in inputs.items()
            if isinstance(key, str) and isinstance(artifact, Artifact)
        }
    if isinstance(inputs, list):
        return {
            artifact.key: artifact
            for artifact in inputs
            if isinstance(artifact, Artifact) and isinstance(artifact.key, str)
        }
    return {}


def _current_input_artifacts(tracker: CacheMissExplainerContext) -> dict[str, Artifact]:
    current_consist = tracker.current_consist
    if current_consist is None:
        return {}
    return _artifact_map_from_inputs(current_consist.inputs)


def _resolve_run_signature(tracker: Any, run_id: Optional[str]) -> Optional[str]:
    if not run_id:
        return None
    try:
        signature = tracker._resolve_run_signature(run_id)
    except Exception:
        return None
    if isinstance(signature, str):
        return signature
    return None


def _artifact_content_id(artifact: Artifact) -> Optional[str]:
    meta = artifact.meta if isinstance(artifact.meta, Mapping) else {}
    content_identity = meta.get("content_identity")
    if isinstance(content_identity, str) and content_identity:
        return content_identity
    return None


def _artifact_change_labels(
    tracker: CacheMissExplainerContext,
    current: Artifact,
    candidate: Artifact,
) -> list[str]:
    labels: list[str] = []

    current_run_id = current.run_id
    candidate_run_id = candidate.run_id
    if current_run_id and candidate_run_id and current_run_id != candidate_run_id:
        current_signature = _resolve_run_signature(tracker, current_run_id)
        candidate_signature = _resolve_run_signature(tracker, candidate_run_id)
        if current_signature is None or candidate_signature is None:
            labels.append("upstream_run_changed")
        elif current_signature != candidate_signature:
            labels.append("upstream_run_changed")

    if current.digest != candidate.digest:
        labels.append("artifact_digest_changed")

    if _artifact_content_id(current) != _artifact_content_id(candidate):
        labels.append("artifact_content_id_changed")

    if current.uri != candidate.uri:
        labels.append("input_location_changed")

    if current.member != candidate.member:
        labels.append("container_member_changed")

    return labels


def _build_input_details(
    tracker: CacheMissExplainerContext,
    run: Run,
    candidate: Run,
) -> dict[str, Any]:
    del run
    details: dict[str, Any] = {}
    current_inputs = _current_input_artifacts(tracker)
    candidate_artifacts = _safe_get_run_artifacts(tracker, candidate.id)
    if candidate_artifacts is None:
        details["fallbacks_used"] = ["candidate_input_artifacts_unavailable"]
        return details
    candidate_inputs = _artifact_map_from_inputs(candidate_artifacts.inputs)

    if not current_inputs and not candidate_inputs:
        return details

    current_keys = set(current_inputs)
    candidate_keys = set(candidate_inputs)

    added_keys = sorted(current_keys - candidate_keys)
    removed_keys = sorted(candidate_keys - current_keys)
    if added_keys:
        details["input_keys_added"] = added_keys
    if removed_keys:
        details["input_keys_removed"] = removed_keys

    shared_keys = sorted(current_keys & candidate_keys)
    input_changes: list[dict[str, Any]] = []
    for key in shared_keys:
        current_artifact = current_inputs[key]
        candidate_artifact = candidate_inputs[key]
        labels = _artifact_change_labels(tracker, current_artifact, candidate_artifact)
        if not labels:
            continue
        change_entry: dict[str, Any] = {"key": key, "changes": labels}
        current_signature = _resolve_run_signature(tracker, current_artifact.run_id)
        candidate_signature = _resolve_run_signature(tracker, candidate_artifact.run_id)
        if "upstream_run_changed" in labels:
            change_entry["current_run_id"] = current_artifact.run_id
            change_entry["candidate_run_id"] = candidate_artifact.run_id
            if current_signature is not None:
                change_entry["current_run_signature"] = current_signature
            if candidate_signature is not None:
                change_entry["candidate_run_signature"] = candidate_signature
        if "artifact_digest_changed" in labels:
            change_entry["current_digest"] = (
                str(current_artifact.digest) if current_artifact.digest else None
            )
            change_entry["candidate_digest"] = (
                str(candidate_artifact.digest) if candidate_artifact.digest else None
            )
        if "artifact_content_id_changed" in labels:
            change_entry["current_content_id"] = _artifact_content_id(current_artifact)
            change_entry["candidate_content_id"] = _artifact_content_id(
                candidate_artifact
            )
        if "input_location_changed" in labels:
            change_entry["current_uri"] = current_artifact.uri
            change_entry["candidate_uri"] = candidate_artifact.uri
        if "container_member_changed" in labels:
            change_entry["current_member"] = current_artifact.member
            change_entry["candidate_member"] = candidate_artifact.member
        input_changes.append(change_entry)

    if input_changes:
        details["input_artifact_changes"] = input_changes

    return details


def _has_code_details(details: dict[str, Any]) -> bool:
    return any(
        key in details
        for key in (
            "repo_git_identity_changed",
            "code_identity_changed",
            "code_identity_mode_changed",
            "code_identity_extra_deps_changed",
            "command_argv_changed",
            "command_env_changed",
            "code_hash_changed",
        )
    )


def _has_code_changes(code_details: dict[str, Any]) -> bool:
    return _has_code_details(code_details)


def _classify_reason(
    mismatched_components: Sequence[str],
    *,
    code_changed: bool = False,
) -> str:
    """Map identity mismatches to a best-effort miss reason."""

    mismatched = set(mismatched_components)
    if code_changed:
        if not mismatched:
            return "code_changed"
        if mismatched == {"config_hash"}:
            return "config_and_code_changed"
        if mismatched == {"input_hash"}:
            return "inputs_and_code_changed"
        if mismatched == {"config_hash", "input_hash"}:
            return "all_components_changed"
        if mismatched == {"git_hash"}:
            return "code_changed"
        if mismatched == {"config_hash", "git_hash"}:
            return "config_and_code_changed"
        if mismatched == {"input_hash", "git_hash"}:
            return "inputs_and_code_changed"
        if mismatched == {"config_hash", "input_hash", "git_hash"}:
            return "all_components_changed"
        return "code_changed"

    if not mismatched:
        return "exact_match_lookup_inconclusive"
    if mismatched == {"config_hash"}:
        return "config_changed"
    if mismatched == {"input_hash"}:
        return "inputs_changed"
    if mismatched == {"git_hash"}:
        return "code_changed"
    if mismatched == {"config_hash", "input_hash"}:
        return "config_and_inputs_changed"
    if mismatched == {"config_hash", "git_hash"}:
        return "config_and_code_changed"
    if mismatched == {"input_hash", "git_hash"}:
        return "inputs_and_code_changed"
    if mismatched == {"config_hash", "input_hash", "git_hash"}:
        return "all_components_changed"
    return "no_similar_prior_run"


def _merge_detail_payloads(*payloads: dict[str, Any]) -> dict[str, Any]:
    merged: dict[str, Any] = {}
    fallbacks: list[str] = []
    for payload in payloads:
        if not payload:
            continue
        for key, value in payload.items():
            if key == "fallbacks_used":
                if isinstance(value, list):
                    for item in value:
                        if isinstance(item, str) and item not in fallbacks:
                            fallbacks.append(item)
                continue
            merged[key] = value
    if fallbacks:
        merged["fallbacks_used"] = fallbacks
    return merged


def _should_include_input_details(
    *,
    reason: str,
    mismatched_components: Sequence[str],
) -> bool:
    """Return whether input-side detail can plausibly explain this miss.

    Input hints are useful only when inputs actually contributed to the miss. For
    config-only misses and cache-validation failures, including input drift or
    fallback noise would contradict the top-level explanation.
    """

    if reason in {
        "inputs_changed",
        "config_and_inputs_changed",
        "inputs_and_code_changed",
        "all_components_changed",
    }:
        return True
    return "input_hash" in set(mismatched_components)


def _input_binding_map(
    run: Run,
) -> dict[tuple[str, str | int], Mapping[str, Any]] | None:
    """Return well-formed persisted input bindings keyed by their role."""
    identity = _get_run_meta_value(run, "input_identity")
    if not isinstance(identity, Mapping):
        return None
    bindings = identity.get("bindings")
    if not isinstance(bindings, list):
        return None

    result: dict[tuple[str, str | int], Mapping[str, Any]] = {}
    for binding in bindings:
        if not isinstance(binding, Mapping):
            return None
        kind = binding.get("kind")
        role = binding.get("role")
        mode = binding.get("mode")
        value = binding.get("value")
        if (
            not isinstance(kind, str)
            or not isinstance(role, (str, int))
            or not isinstance(mode, str)
            or not isinstance(value, str)
        ):
            return None
        role_key = (kind, role)
        if role_key in result:
            return None
        result[role_key] = binding
    return result


def _binding_selector(binding: Mapping[str, Any]) -> Mapping[str, Any] | None:
    selector = binding.get("selector")
    if not isinstance(selector, Mapping):
        return None
    if not all(key in selector for key in ("driver", "member")):
        return None
    return selector


def _ordered_role_pairs(
    pairs: Iterable[tuple[str, str | int]],
) -> list[tuple[str, str | int]]:
    """Order persisted role pairs without comparing unlike role value types."""
    return sorted(pairs, key=lambda item: (item[0], str(item[1])))


def _input_binding_details(run: Run, candidate: Run) -> dict[str, Any]:
    """Summarize role-aware input differences without raw identities."""
    current_bindings = _input_binding_map(run)
    candidate_bindings = _input_binding_map(candidate)
    if current_bindings is None or candidate_bindings is None:
        return {}

    fallback_bindings: list[dict[str, Any]] = []
    for (kind, role), binding in sorted(
        current_bindings.items(), key=lambda item: (item[0][0], str(item[0][1]))
    ):
        evidence = binding.get("evidence")
        if not isinstance(evidence, Mapping):
            continue
        fallback_reason = evidence.get("fallback_reason")
        if isinstance(fallback_reason, str):
            fallback_bindings.append(
                {
                    "kind": kind,
                    "role": role,
                    "fallback_reason": fallback_reason,
                }
            )

    changed_bindings: list[dict[str, Any]] = []
    current_roles = set(current_bindings)
    candidate_roles = set(candidate_bindings)
    for kind, role in _ordered_role_pairs(current_roles - candidate_roles):
        changed_bindings.append({"kind": kind, "role": role, "change": "binding_added"})
    for kind, role in _ordered_role_pairs(candidate_roles - current_roles):
        changed_bindings.append(
            {"kind": kind, "role": role, "change": "binding_removed"}
        )
    for kind, role in _ordered_role_pairs(current_roles & candidate_roles):
        current_binding = current_bindings[(kind, role)]
        candidate_binding = candidate_bindings[(kind, role)]
        if current_binding["mode"] != candidate_binding["mode"]:
            change = "identity_mode_changed"
        elif current_binding["value"] != candidate_binding["value"]:
            change = "identity_value_changed"
        elif _binding_selector(current_binding) != _binding_selector(candidate_binding):
            change = "selector_changed"
        else:
            continue
        changed_bindings.append({"kind": kind, "role": role, "change": change})

    details: dict[str, Any] = {}
    if fallback_bindings:
        details["fallback_bindings"] = fallback_bindings
    if changed_bindings:
        details["changed_bindings"] = changed_bindings
    return details


def _config_snapshot_diff(left: Any, right: Any) -> tuple[dict[str, list[str]], bool]:
    left_payload = _flatten_config_payload(_normalize_config_source(left))
    right_payload = _flatten_config_payload(_normalize_config_source(right))
    return _diff_flattened_payloads(left_payload, right_payload), bool(
        left_payload or right_payload
    )


def _config_facet_diff(
    tracker: CacheMissExplainerContext,
    run: Run,
    candidate: Run,
) -> tuple[dict[str, list[str]], bool]:
    current_consist = tracker.current_consist
    left_facet = {}
    if current_consist is not None:
        try:
            facet = current_consist.facet
        except AttributeError:
            facet = None
        if isinstance(facet, dict):
            left_facet = facet
    right_facet = _safe_get_config_values(tracker, candidate.id)
    if not left_facet or not right_facet:
        return {}, False
    diff, has_payload = _config_snapshot_diff(left_facet, right_facet)
    return diff, has_payload


def _config_identity_manifest(run: Run) -> dict[str, Any]:
    value = _get_run_meta_value(run, "config_identity_manifest")
    if isinstance(value, dict):
        return value
    return {}


def _manifest_list_entries(value: Any) -> list[dict[str, Any]]:
    if not isinstance(value, list):
        return []
    entries: list[dict[str, Any]] = []
    for item in value:
        if isinstance(item, Mapping):
            entries.append(dict(item))
        elif isinstance(item, str):
            entries.append({"path": item})
    return entries


def _manifest_entry_label(
    entry: Mapping[str, Any],
    fields: Sequence[str],
) -> Optional[str]:
    for field_name in fields:
        value = entry.get(field_name)
        if value is None:
            continue
        label = str(value)
        if label:
            return label
    return None


def _manifest_entry_map(
    entries: Sequence[Mapping[str, Any]],
    *,
    label_fields: Sequence[str],
) -> dict[str, dict[str, Any]]:
    mapped: dict[str, dict[str, Any]] = {}
    for index, entry in enumerate(entries):
        label = _manifest_entry_label(entry, label_fields)
        if label is None:
            label = f"entry_{index}"
        mapped[label] = dict(entry)
    return mapped


def _without_keys(payload: Mapping[str, Any], keys: set[str]) -> dict[str, Any]:
    return {key: value for key, value in payload.items() if key not in keys}


def _manifest_entry_diff(
    current: Mapping[str, Mapping[str, Any]],
    prior: Mapping[str, Mapping[str, Any]],
    *,
    ignore_changed_fields: set[str] | None = None,
) -> dict[str, list[str]]:
    ignored = ignore_changed_fields or set()
    current_keys = set(current)
    prior_keys = set(prior)
    changed = sorted(
        key
        for key in current_keys & prior_keys
        if _without_keys(current[key], ignored) != _without_keys(prior[key], ignored)
    )
    added = sorted(current_keys - prior_keys)
    removed = sorted(prior_keys - current_keys)
    diff: dict[str, list[str]] = {}
    if changed:
        diff["changed"] = changed
    if added:
        diff["added"] = added
    if removed:
        diff["removed"] = removed
    return diff


def _manifest_reference_map(manifest: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    return _manifest_entry_map(
        _manifest_list_entries(manifest.get("references")),
        label_fields=("config_key", "key", "canonical_value", "raw_value", "role"),
    )


def _manifest_config_file_entries(manifest: Mapping[str, Any]) -> list[dict[str, Any]]:
    entries: list[dict[str, Any]] = []
    primary_config = manifest.get("primary_config")
    if isinstance(primary_config, str) and primary_config:
        entries.append({"path": primary_config, "role": "primary_config"})

    explicit_entries: list[dict[str, Any]] = []
    for key in ("config_files", "files"):
        explicit_entries.extend(_manifest_list_entries(manifest.get(key)))
    scalars = manifest.get("scalars")
    if isinstance(scalars, Mapping):
        explicit_entries.extend(_manifest_list_entries(scalars.get("files")))

    if explicit_entries:
        entries.extend(explicit_entries)
        return entries

    entries.extend(_manifest_list_entries(manifest.get("directories")))
    return entries


def _manifest_config_file_map(
    manifest: Mapping[str, Any],
) -> dict[str, dict[str, Any]]:
    return _manifest_entry_map(
        _manifest_config_file_entries(manifest),
        label_fields=("path", "canonical_value", "config_key", "key", "raw_value"),
    )


def _manifest_option_map(manifest: Mapping[str, Any]) -> dict[str, Any]:
    for key in (
        "config_identity_options",
        "identity_options",
        "adapter_options",
        "options",
    ):
        options = manifest.get(key)
        if isinstance(options, Mapping):
            return _flatten_config_payload(options)
    scalars = manifest.get("scalars")
    if isinstance(scalars, Mapping):
        for key in ("options", "config_identity_options", "identity_options"):
            options = scalars.get(key)
            if isinstance(options, Mapping):
                return _flatten_config_payload(options)
    return {}


def _changed_manifest_option_labels(
    current: Mapping[str, Any],
    prior: Mapping[str, Any],
) -> list[str]:
    diff = _changed_keys(current, prior)
    labels = set()
    for values in diff.values():
        labels.update(values)
    return sorted(labels)


def _reference_status_changes(
    current: Mapping[str, Mapping[str, Any]],
    prior: Mapping[str, Mapping[str, Any]],
) -> list[dict[str, Any]]:
    changes: list[dict[str, Any]] = []
    for key in sorted(set(current) & set(prior)):
        current_status = current[key].get("status")
        prior_status = prior[key].get("status")
        if current_status == prior_status:
            continue
        if current_status is None and prior_status is None:
            continue
        changes.append(
            {
                "reference": key,
                "candidate": prior_status,
                "current": current_status,
            }
        )
    return changes


def _config_manifest_diff(run: Run, candidate: Run) -> dict[str, Any]:
    current_manifest = _config_identity_manifest(run)
    prior_manifest = _config_identity_manifest(candidate)
    if not current_manifest or not prior_manifest:
        return {}

    details: dict[str, Any] = {}

    current_references = _manifest_reference_map(current_manifest)
    prior_references = _manifest_reference_map(prior_manifest)
    reference_diff = _manifest_entry_diff(
        current_references,
        prior_references,
        ignore_changed_fields={"status"},
    )
    for output_key, diff_key in (
        ("config_references_changed", "changed"),
        ("config_references_added", "added"),
        ("config_references_removed", "removed"),
    ):
        values = reference_diff.get(diff_key)
        if values:
            details[output_key] = values

    status_changes = _reference_status_changes(current_references, prior_references)
    if status_changes:
        details["reference_status_changed"] = status_changes

    current_files = _manifest_config_file_map(current_manifest)
    prior_files = _manifest_config_file_map(prior_manifest)
    file_diff = _manifest_entry_diff(current_files, prior_files)
    for output_key, diff_key in (
        ("config_files_changed", "changed"),
        ("config_files_added", "added"),
        ("config_files_removed", "removed"),
    ):
        values = file_diff.get(diff_key)
        if values:
            details[output_key] = values

    option_changes = _changed_manifest_option_labels(
        _manifest_option_map(current_manifest),
        _manifest_option_map(prior_manifest),
    )
    if option_changes:
        details["config_identity_options_changed"] = option_changes

    return details


def _build_config_details(
    tracker: CacheMissExplainerContext,
    run: Run,
    candidate: Run,
) -> dict[str, Any]:
    details: dict[str, Any] = {}

    changed_identity_inputs = _changed_identity_inputs(run, candidate)
    if changed_identity_inputs:
        details["identity_inputs_changed"] = changed_identity_inputs

    changed_adapter_identity = _changed_adapter_identity(run, candidate)
    if changed_adapter_identity:
        details["adapter_identity_changed"] = changed_adapter_identity

    manifest_diff = _config_manifest_diff(run, candidate)
    if manifest_diff:
        details.update(manifest_diff)
        return details

    facet_diff, has_facet_payload = _config_facet_diff(tracker, run, candidate)
    if facet_diff:
        details.update(facet_diff)
        details["fallbacks_used"] = ["config_facet"]
        return details

    current_consist = tracker.current_consist
    current_config = current_consist.config if current_consist else None
    candidate_config = _safe_get_run_config(tracker, candidate.id)
    snapshot_diff, has_snapshot_payload = _config_snapshot_diff(
        current_config, candidate_config
    )
    if snapshot_diff:
        details.update(snapshot_diff)
        if has_facet_payload:
            details["fallbacks_used"] = ["config_facet", "json_snapshot"]
        elif has_snapshot_payload:
            details["fallbacks_used"] = ["json_snapshot"]

    return details


def _match_components(run: Run, candidate: Run) -> tuple[list[str], list[str]]:
    matched: list[str] = []
    mismatched: list[str] = []
    current = _component_names(run)
    prior = _component_names(candidate)

    for component in _COMPONENT_FIELDS:
        if current[component] == prior[component]:
            matched.append(component)
        else:
            mismatched.append(component)
    return matched, mismatched


def _best_candidate(run: Run, candidates: Sequence[Run]) -> tuple[Run | None, int]:
    """Select the closest prior run using Phase 1 scoring rules.

    Candidates are ranked first by the number of matching top-level identity
    components and then by recency. This keeps the query logic simple while
    producing a useful comparison target for miss explanations.
    """

    best_run: Run | None = None
    best_score = -1
    best_created_at = None

    current_components = _component_names(run)

    for candidate in candidates:
        candidate_components = _component_names(candidate)
        score = sum(
            1
            for field_name in _COMPONENT_FIELDS
            if current_components[field_name] == candidate_components[field_name]
        )
        created_at = candidate.created_at
        if score > best_score:
            best_run = candidate
            best_score = score
            best_created_at = created_at
            continue
        if score == best_score and best_run is not None:
            if best_created_at is None or created_at > best_created_at:
                best_run = candidate
                best_created_at = created_at

    return best_run, best_score


class CacheMissExplainer:
    """Best-effort classifier for cache misses after lookup or validation failure.

    The explainer does not participate in cache correctness. It runs only after
    the lifecycle has already decided that the current run is not a reusable
    cache hit, and it produces metadata/logging intended for debugging.
    """

    def __init__(self, tracker: CacheMissExplainerContext) -> None:
        """Bind the tracker-like context used for historical candidate lookup."""

        self._tracker = tracker

    def explain(
        self,
        run: Run,
        *,
        cached_run: Run | None = None,
        cache_valid: bool | None = None,
    ) -> CacheMissExplanation:
        """Build a Phase 1 explanation for the current cache miss.

        Parameters
        ----------
        run : Run
            The in-progress run that just missed the cache.
        cached_run : Run | None, optional
            Exact-match candidate returned by cache lookup, if any.
        cache_valid : bool | None, optional
            Output-validation result for ``cached_run``. When this is ``False``,
            the miss is classified as ``candidate_outputs_invalid``.

        Returns
        -------
        CacheMissExplanation
            Structured top-level miss metadata suitable for persistence in
            ``run.meta["cache_miss_explanation"]``.
        """

        if cached_run is not None and cache_valid is False:
            matched, mismatched = _match_components(run, cached_run)
            details = {"candidate_output_validation_failure": True}
            details = _merge_detail_payloads(
                details,
                _build_config_details(self._tracker, run, cached_run),
            )
            return CacheMissExplanation(
                reason="candidate_outputs_invalid",
                candidate_run_id=cached_run.id,
                matched_components=matched,
                mismatched_components=mismatched,
                details=details,
                confidence="high",
            )

        candidate = self._select_candidate(run)
        if candidate is None:
            return CacheMissExplanation(
                reason="no_similar_prior_run",
                confidence="low",
            )

        matched, mismatched = _match_components(run, candidate)
        code_details = _build_code_details(run, candidate)
        reason = _classify_reason(
            mismatched, code_changed=_has_code_changes(code_details)
        )
        if reason == "exact_match_lookup_inconclusive":
            confidence = "low"
        elif reason == "code_changed" and "code_hash_changed" in code_details:
            confidence = "medium"
        else:
            confidence = "high" if len(matched) >= 2 else "medium" if matched else "low"
        detail_payloads = [_build_config_details(self._tracker, run, candidate)]
        if _should_include_input_details(
            reason=reason,
            mismatched_components=mismatched,
        ):
            detail_payloads.append(_build_input_details(self._tracker, run, candidate))
            binding_details = _input_binding_details(run, candidate)
            if binding_details:
                detail_payloads.append({"input_bindings": binding_details})
        if code_details:
            detail_payloads.append(code_details)
        details = _merge_detail_payloads(*detail_payloads)
        return CacheMissExplanation(
            reason=reason,
            candidate_run_id=candidate.id,
            matched_components=matched,
            mismatched_components=mismatched,
            details=details,
            confidence=confidence,
        )

    def _select_candidate(self, run: Run) -> Run | None:
        """Return the most relevant same-model completed run for comparison."""

        candidates = self._tracker.find_recent_completed_runs_for_model(
            run.model_name, limit=20
        )
        candidate, _score = _best_candidate(run, candidates)
        return candidate
