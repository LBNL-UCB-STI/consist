"""Layer-1 realization manifest model, canonical digest, serialization, and diffing.

This module is a strict Layer-1 leaf alongside ``consist.digest``:
- Zero imports from ``consist.models.*``, ``consist.core.*``, ``duckdb``,
  ``pyarrow``, ``pandas``, ``sqlalchemy``, ``sqlmodel``, or ``pydantic``.
"""

from __future__ import annotations

from collections import deque
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
import json
import math
import os
from pathlib import Path
import re
import tempfile
from types import MappingProxyType
from typing import Any

from consist.digest import Digest, digest_bytes

MANIFEST_VERSION: str = "1"
MANIFEST_DIGEST_SCHEME: str = "manifest_v1:sha256"

NON_PORTABLE_DIGEST_PREFIXES: tuple[str, ...] = (
    "stat_file_v1:",
    "stat_dir_v1:",
    "caller_supplied_v1:",
)

_NAMESPACE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
_ROLE_OR_ALIAS_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._/-]*$")

_ALLOWED_TOP_LEVEL_KEYS = frozenset(
    {"manifest_version", "entries", "scenario", "schema_ref", "meta"}
)
_ALLOWED_ENTRY_KEYS = frozenset(
    {"kind", "digest", "role_class", "parameters", "derived_from", "meta"}
)

_EMPTY_MAPPING: Mapping[str, Any] = MappingProxyType({})


def validate_namespace(namespace: str) -> str:
    """Validate a registry namespace against ``^[A-Za-z0-9][A-Za-z0-9._-]*$``."""
    if not isinstance(namespace, str) or not _NAMESPACE_RE.fullmatch(namespace):
        raise ValueError(
            f"Invalid namespace {namespace!r}: must match ^[A-Za-z0-9][A-Za-z0-9._-]*$"
        )
    return namespace


def validate_role_name(role: str) -> str:
    """Validate a manifest role or alias name against §2 grammar rules."""
    if (
        not isinstance(role, str)
        or not _ROLE_OR_ALIAS_RE.fullmatch(role)
        or role.endswith("/")
        or any(segment in ("", ".", "..") for segment in role.split("/"))
    ):
        raise ValueError(
            f"Invalid role name {role!r}: must match ^[A-Za-z0-9][A-Za-z0-9._/-]*$ without empty, '.', or '..' segments or trailing '/'"
        )
    return role


def _validate_utf8_str(value: str, *, field_name: str) -> str:
    try:
        value.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise ValueError(
            f"Lone surrogate or non-UTF-8 string is not JSON compliant in {field_name}"
        ) from exc
    return value


def _freeze_json_value(value: Any, *, field_name: str) -> Any:
    """Recursively validate JSON-safety (str keys, UTF-8 strings, finite floats) and return an immutable copy."""
    if value is None or isinstance(value, (bool, int)):
        return value
    if isinstance(value, str):
        return _validate_utf8_str(value, field_name=field_name)
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError(
                f"Out of range float values are not JSON compliant in {field_name}: {value!r}"
            )
        return value
    if isinstance(value, Mapping):
        frozen: dict[str, Any] = {}
        for k, v in value.items():
            if not isinstance(k, str):
                raise ValueError(
                    f"JSON object keys in {field_name} must be strings, got {type(k).__name__}"
                )
            _validate_utf8_str(k, field_name=field_name)
            frozen[k] = _freeze_json_value(v, field_name=field_name)
        return MappingProxyType(frozen)
    if isinstance(value, (list, tuple)):
        return tuple(_freeze_json_value(item, field_name=field_name) for item in value)
    raise ValueError(
        f"Non-JSON-serializable value of type {type(value).__name__} in {field_name}"
    )


def _freeze_json_mapping(
    mapping: Mapping[str, Any] | None, *, field_name: str
) -> Mapping[str, Any]:
    """Validate and freeze a JSON-safe mapping."""
    if mapping is None:
        raise ValueError(f"{field_name} must be a mapping, got None")
    if not isinstance(mapping, Mapping):
        raise ValueError(
            f"{field_name} must be a mapping, got {type(mapping).__name__}"
        )
    if not mapping:
        return _EMPTY_MAPPING
    return _freeze_json_value(mapping, field_name=field_name)


def _to_plain_json(value: Any) -> Any:
    """Convert frozen immutable structures back to plain JSON-serializable Python types."""
    if isinstance(value, Mapping):
        return {k: _to_plain_json(v) for k, v in value.items()}
    if isinstance(value, (tuple, list)):
        return [_to_plain_json(item) for item in value]
    return value


def _canonicalize_entry_digest(raw_digest: str | Digest) -> str:
    """Parse and validate a manifest entry digest, rejecting non-portable schemes."""
    parsed = Digest.parse(raw_digest)
    if parsed.scheme == "sha256:manifest-v1":
        parsed = Digest(scheme="dir_manifest_v1:sha256", hex=parsed.hex)
    canonical = str(parsed)
    if canonical.startswith(NON_PORTABLE_DIGEST_PREFIXES):
        raise ValueError(
            f"Non-portable local digest scheme is not allowed in manifests: {canonical!r}"
        )
    return canonical


def _reject_non_finite_constant(token: str) -> Any:
    raise ValueError(f"Out of range float values are not JSON compliant: {token!r}")


def _reject_duplicate_json_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    obj: dict[str, Any] = {}
    for key, value in pairs:
        if key in obj:
            raise ValueError(f"Duplicate JSON object key: {key!r}")
        obj[key] = value
    return obj


@dataclass(frozen=True, slots=True)
class ManifestEntry:
    """A single role entry in a :class:`RealizationManifest`."""

    kind: str
    digest: str
    role_class: str | None = None
    parameters: Mapping[str, Any] = field(default_factory=lambda: _EMPTY_MAPPING)
    derived_from: tuple[str, ...] = ()
    meta: Mapping[str, Any] = field(default_factory=lambda: _EMPTY_MAPPING)

    def __post_init__(self) -> None:
        if (
            not isinstance(self.kind, str)
            or not self.kind
            or self.kind != self.kind.strip()
        ):
            raise ValueError(
                f"ManifestEntry.kind must be a non-empty string without leading/trailing whitespace, got {self.kind!r}"
            )

        canonical_digest = _canonicalize_entry_digest(self.digest)
        object.__setattr__(self, "digest", canonical_digest)

        if self.role_class is not None:
            if not isinstance(self.role_class, str) or not self.role_class.strip():
                raise ValueError(
                    f"ManifestEntry.role_class must be a non-empty string or None, got {self.role_class!r}"
                )

        frozen_params = _freeze_json_mapping(self.parameters, field_name="parameters")
        object.__setattr__(self, "parameters", frozen_params)

        if isinstance(self.derived_from, (str, bytes)) or not isinstance(
            self.derived_from, Iterable
        ):
            raise ValueError(
                f"ManifestEntry.derived_from must be a sequence of role names, got {type(self.derived_from).__name__}"
            )
        normalized_deps = tuple(
            sorted({validate_role_name(dep) for dep in self.derived_from})
        )
        object.__setattr__(self, "derived_from", normalized_deps)

        frozen_meta = _freeze_json_mapping(self.meta, field_name="meta")
        object.__setattr__(self, "meta", frozen_meta)

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, ManifestEntry):
            return NotImplemented
        return (
            self.kind == other.kind
            and self.digest == other.digest
            and self.role_class == other.role_class
            and self.derived_from == other.derived_from
            and _frozen_json_equal(self.parameters, other.parameters)
            and _frozen_json_equal(self.meta, other.meta)
        )

    def __reduce__(self) -> tuple[Any, ...]:
        return (ManifestEntry.from_dict, (self.to_dict(),))

    def to_dict(self, *, identity_only: bool = False) -> dict[str, Any]:
        """Serialize this entry to a plain JSON-compatible dictionary."""
        out: dict[str, Any] = {
            "kind": self.kind,
            "digest": self.digest,
        }
        if not identity_only and self.role_class is not None:
            out["role_class"] = self.role_class
        if self.parameters:
            out["parameters"] = _to_plain_json(self.parameters)
        if self.derived_from:
            out["derived_from"] = list(self.derived_from)
        if not identity_only and self.meta:
            out["meta"] = _to_plain_json(self.meta)
        return out

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "ManifestEntry":
        """Parse and strictly validate a :class:`ManifestEntry` from a mapping."""
        if not isinstance(data, Mapping):
            raise ValueError(
                f"ManifestEntry must be a mapping, got {type(data).__name__}"
            )
        unknown_keys = set(data.keys()) - _ALLOWED_ENTRY_KEYS
        if unknown_keys:
            raise ValueError(f"Unknown ManifestEntry field(s): {sorted(unknown_keys)}")
        if "kind" not in data:
            raise ValueError("ManifestEntry missing required field 'kind'")
        if "digest" not in data:
            raise ValueError("ManifestEntry missing required field 'digest'")

        raw_derived_from = data.get("derived_from", ())
        if (
            raw_derived_from is None
            or isinstance(raw_derived_from, (str, bytes))
            or not isinstance(raw_derived_from, Sequence)
        ):
            raise ValueError(
                f"ManifestEntry.derived_from must be a sequence of strings, got {type(raw_derived_from).__name__}"
            )

        return cls(
            kind=data["kind"],
            digest=data["digest"],
            role_class=data.get("role_class"),
            parameters=data.get("parameters", _EMPTY_MAPPING),
            derived_from=tuple(raw_derived_from),
            meta=data.get("meta", _EMPTY_MAPPING),
        )


def _validate_entries_dag(entries: Mapping[str, ManifestEntry]) -> None:
    """Verify all ``derived_from`` references exist and form a DAG (iterative DFS)."""
    for role, entry in entries.items():
        for dep in entry.derived_from:
            if dep not in entries:
                raise ValueError(
                    f"Role {role!r} references unknown derived_from role {dep!r}"
                )

    # 0 = unvisited, 1 = visiting, 2 = visited
    state: dict[str, int] = {}
    for start_role in entries:
        if state.get(start_role, 0) != 0:
            continue
        stack: list[tuple[str, int]] = [(start_role, 0)]
        state[start_role] = 1
        while stack:
            node, idx = stack[-1]
            deps = entries[node].derived_from
            if idx < len(deps):
                stack[-1] = (node, idx + 1)
                dep = deps[idx]
                dep_state = state.get(dep, 0)
                if dep_state == 1:
                    raise ValueError(
                        f"Cycle detected in manifest derived_from graph involving role {dep!r}"
                    )
                if dep_state == 0:
                    state[dep] = 1
                    stack.append((dep, 0))
            else:
                state[node] = 2
                stack.pop()


@dataclass(frozen=True, slots=True)
class RealizationManifest:
    """Immutable, self-describing manifest of realized artifacts and their lineage."""

    entries: Mapping[str, ManifestEntry]
    manifest_version: str = MANIFEST_VERSION
    scenario: str | None = None
    schema_ref: str | None = None
    meta: Mapping[str, Any] = field(default_factory=lambda: _EMPTY_MAPPING)
    _canonical_digest_cache: str | None = field(
        default=None, init=False, repr=False, compare=False
    )

    def __post_init__(self) -> None:
        if self.manifest_version != MANIFEST_VERSION:
            raise ValueError(
                f"Unsupported manifest_version {self.manifest_version!r}; expected {MANIFEST_VERSION!r}"
            )
        if self.scenario is not None and not isinstance(self.scenario, str):
            raise ValueError(
                f"RealizationManifest.scenario must be a string or None, got {type(self.scenario).__name__}"
            )
        if self.schema_ref is not None and (
            not isinstance(self.schema_ref, str) or not self.schema_ref.strip()
        ):
            raise ValueError(
                f"RealizationManifest.schema_ref must be a non-empty string or None, got {self.schema_ref!r}"
            )
        if not isinstance(self.entries, Mapping):
            raise ValueError(
                f"RealizationManifest.entries must be a mapping, got {type(self.entries).__name__}"
            )

        for role in self.entries:
            validate_role_name(role)

        validated_entries: dict[str, ManifestEntry] = {}
        for role in sorted(self.entries):
            entry = self.entries[role]
            if not isinstance(entry, ManifestEntry):
                raise ValueError(
                    f"Entry for role {role!r} must be a ManifestEntry, got {type(entry).__name__}"
                )
            validated_entries[role] = entry

        _validate_entries_dag(validated_entries)
        object.__setattr__(self, "entries", MappingProxyType(validated_entries))

        frozen_meta = _freeze_json_mapping(self.meta, field_name="meta")
        object.__setattr__(self, "meta", frozen_meta)

    def canonical_payload(self) -> dict[str, Any]:
        """Return the identity-bearing dictionary hashed for :attr:`canonical_digest`."""
        return self.to_dict(identity_only=True)

    @property
    def canonical_digest(self) -> str:
        """Compute ``manifest_v1:sha256:<hex>`` from identity-bearing fields only."""
        if self._canonical_digest_cache is None:
            payload_json = json.dumps(
                self.canonical_payload(),
                sort_keys=True,
                ensure_ascii=True,
                separators=(",", ":"),
                allow_nan=False,
            ).encode("utf-8")
            digest_value = f"{MANIFEST_DIGEST_SCHEME}:{digest_bytes(payload_json)}"
            object.__setattr__(self, "_canonical_digest_cache", digest_value)
        assert self._canonical_digest_cache is not None
        return self._canonical_digest_cache

    @property
    def digest(self) -> str:
        """Alias for :attr:`canonical_digest`."""
        return self.canonical_digest

    def to_dict(self, *, identity_only: bool = False) -> dict[str, Any]:
        """Serialize this manifest to a plain JSON-compatible dictionary."""
        out: dict[str, Any] = {
            "manifest_version": self.manifest_version,
            "entries": {
                role: entry.to_dict(identity_only=identity_only)
                for role, entry in self.entries.items()
            },
        }
        if self.schema_ref is not None:
            out["schema_ref"] = self.schema_ref
        if not identity_only:
            if self.scenario is not None:
                out["scenario"] = self.scenario
            if self.meta:
                out["meta"] = _to_plain_json(self.meta)
        return out

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "RealizationManifest":
        """Parse and strictly validate a :class:`RealizationManifest` from a mapping."""
        if not isinstance(data, Mapping):
            raise ValueError(
                f"RealizationManifest must be a mapping, got {type(data).__name__}"
            )
        unknown_keys = set(data.keys()) - _ALLOWED_TOP_LEVEL_KEYS
        if unknown_keys:
            raise ValueError(
                f"Unknown RealizationManifest field(s): {sorted(unknown_keys)}"
            )
        if "manifest_version" not in data:
            raise ValueError(
                "RealizationManifest missing required field 'manifest_version'"
            )
        if "entries" not in data:
            raise ValueError("RealizationManifest missing required field 'entries'")

        raw_entries = data["entries"]
        if not isinstance(raw_entries, Mapping):
            raise ValueError(
                f"RealizationManifest.entries must be a mapping, got {type(raw_entries).__name__}"
            )

        parsed_entries = {
            role: ManifestEntry.from_dict(raw_entry)
            for role, raw_entry in raw_entries.items()
        }

        return cls(
            manifest_version=data["manifest_version"],
            entries=parsed_entries,
            scenario=data.get("scenario"),
            schema_ref=data.get("schema_ref"),
            meta=data.get("meta", _EMPTY_MAPPING),
        )

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, RealizationManifest):
            return NotImplemented
        return (
            self.manifest_version == other.manifest_version
            and self.scenario == other.scenario
            and self.schema_ref == other.schema_ref
            and dict(self.entries) == dict(other.entries)
            and _frozen_json_equal(self.meta, other.meta)
        )

    def __hash__(self) -> int:
        return hash(self.canonical_digest)

    def __reduce__(self) -> tuple[Any, ...]:
        return (RealizationManifest.from_dict, (self.to_dict(),))

    @classmethod
    def load(cls, path: str | Path) -> "RealizationManifest":
        """Load and validate a :class:`RealizationManifest` from a JSON file."""
        raw_text = Path(path).read_text(encoding="utf-8")
        data = json.loads(
            raw_text,
            parse_constant=_reject_non_finite_constant,
            object_pairs_hook=_reject_duplicate_json_keys,
        )
        return cls.from_dict(data)

    def save(self, path: str | Path, *, indent: int | None = 2) -> Path:
        """Write this manifest atomically as deterministic UTF-8 JSON to ``path``."""
        target = Path(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        serialized = json.dumps(
            self.to_dict(),
            sort_keys=True,
            ensure_ascii=True,
            indent=indent,
            allow_nan=False,
        )
        fd, tmp_name = tempfile.mkstemp(
            dir=target.parent, prefix=f".{target.name}.", suffix=".tmp"
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                handle.write(f"{serialized}\n")
            os.replace(tmp_name, target)
        except BaseException:
            try:
                os.unlink(tmp_name)
            except OSError:
                pass
            raise
        return target

    def select(
        self, roles: Iterable[str], *, include_dependencies: bool = False
    ) -> "RealizationManifest":
        """Return a filtered manifest containing ``roles`` (and optionally transitive dependencies)."""
        if isinstance(roles, (str, bytes)):
            raise ValueError("roles must be an iterable of role names, not a string")

        requested = [validate_role_name(role) for role in roles]
        missing = [role for role in requested if role not in self.entries]
        if missing:
            raise ValueError(f"Unknown role(s) in select(): {sorted(set(missing))}")

        retained: set[str] = set(requested)
        if include_dependencies:
            queue: deque[str] = deque(retained)
            while queue:
                current = queue.popleft()
                for dep in self.entries[current].derived_from:
                    if dep not in retained:
                        retained.add(dep)
                        queue.append(dep)

        filtered_entries: dict[str, ManifestEntry] = {}
        for role in retained:
            entry = self.entries[role]
            pruned_deps = tuple(dep for dep in entry.derived_from if dep in retained)
            filtered_entries[role] = (
                entry
                if pruned_deps == entry.derived_from
                else replace(entry, derived_from=pruned_deps)
            )

        return RealizationManifest(
            manifest_version=self.manifest_version,
            entries=filtered_entries,
            scenario=self.scenario,
            schema_ref=self.schema_ref,
            meta=self.meta,
        )


@dataclass(frozen=True, slots=True)
class ManifestDiff:
    """Structured comparison between two :class:`RealizationManifest` instances.

    ``impacted`` contains all roles in ``b`` that were added or changed, plus all
    roles in ``b`` transitively reachable from them along downstream ``derived_from``
    edges.
    """

    added: tuple[str, ...]
    removed: tuple[str, ...]
    changed: tuple[str, ...]
    metadata_changed: tuple[str, ...]
    impacted: tuple[str, ...]
    schema_ref_changed: bool = False
    manifest_metadata_changed: bool = False

    @property
    def has_identity_changes(self) -> bool:
        return bool(
            self.added or self.removed or self.changed or self.schema_ref_changed
        )

    @property
    def has_metadata_changes(self) -> bool:
        return bool(self.metadata_changed or self.manifest_metadata_changed)


def _frozen_json_equal(a: Any, b: Any) -> bool:
    """Type-strict equality for already-frozen JSON values (1 != True != 1.0)."""
    if a is b:
        return True
    if type(a) is not type(b):
        return False
    if isinstance(a, Mapping):
        return (
            len(a) == len(b)
            and a.keys() == b.keys()
            and all(_frozen_json_equal(a[k], b[k]) for k in a)
        )
    if isinstance(a, tuple):
        return len(a) == len(b) and all(_frozen_json_equal(x, y) for x, y in zip(a, b))
    if isinstance(a, float):
        return a == b and math.copysign(1.0, a) == math.copysign(1.0, b)
    return a == b


def diff_manifests(a: RealizationManifest, b: RealizationManifest) -> ManifestDiff:
    """Compare two manifests and compute identity, metadata, and transitive impact sets."""
    a_roles = set(a.entries.keys())
    b_roles = set(b.entries.keys())

    added = tuple(sorted(b_roles - a_roles))
    removed = tuple(sorted(a_roles - b_roles))
    common_roles = sorted(a_roles & b_roles)

    schema_ref_changed = a.schema_ref != b.schema_ref
    manifest_metadata_changed = a.scenario != b.scenario or not _frozen_json_equal(
        a.meta, b.meta
    )

    changed = tuple(
        role
        for role in common_roles
        if (
            a.entries[role].kind != b.entries[role].kind
            or a.entries[role].digest != b.entries[role].digest
            or a.entries[role].derived_from != b.entries[role].derived_from
            or not _frozen_json_equal(
                a.entries[role].parameters, b.entries[role].parameters
            )
        )
    )

    metadata_changed = tuple(
        role
        for role in common_roles
        if (
            a.entries[role].role_class != b.entries[role].role_class
            or not _frozen_json_equal(a.entries[role].meta, b.entries[role].meta)
        )
    )

    if schema_ref_changed:
        impacted = tuple(sorted(b_roles))
    else:
        # Build reverse dependency adjacency (parent -> downstream dependents) in b.
        dependents: dict[str, list[str]] = {role: [] for role in b.entries}
        for role, entry in b.entries.items():
            for dep in entry.derived_from:
                dependents[dep].append(role)

        impacted_set: set[str] = set(added) | set(changed)
        queue: deque[str] = deque(impacted_set)
        while queue:
            current = queue.popleft()
            for child in dependents.get(current, ()):
                if child not in impacted_set:
                    impacted_set.add(child)
                    queue.append(child)
        impacted = tuple(sorted(impacted_set))

    return ManifestDiff(
        added=added,
        removed=removed,
        changed=changed,
        metadata_changed=metadata_changed,
        impacted=impacted,
        schema_ref_changed=schema_ref_changed,
        manifest_metadata_changed=manifest_metadata_changed,
    )


__all__ = [
    "MANIFEST_DIGEST_SCHEME",
    "MANIFEST_VERSION",
    "NON_PORTABLE_DIGEST_PREFIXES",
    "ManifestDiff",
    "ManifestEntry",
    "RealizationManifest",
    "diff_manifests",
    "validate_namespace",
    "validate_role_name",
]
