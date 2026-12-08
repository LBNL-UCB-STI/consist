"""Layer-1 realization manifest model, canonical digest, serialization, and diffing.

This module is a strict Layer-1 leaf alongside ``consist.digest``:
- Zero imports from ``consist.models.*``, ``consist.core.*``, ``duckdb``,
  ``pyarrow``, ``pandas``, ``sqlalchemy``, ``sqlmodel``, or ``pydantic``.
"""

from __future__ import annotations

from collections import deque
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
import functools
import importlib.metadata
import json
import math
import os
from pathlib import Path
import re
import tempfile
from types import MappingProxyType
from typing import Any, Literal
from urllib.parse import unquote, urlsplit
from urllib.request import url2pathname

import consist.digest as consist_digest
from consist.digest import (
    DIGEST_DRIVERS,
    Digest,
    canonical_json_str,
    digest_bytes,
    verify_digest,
)

MANIFEST_VERSION: str = "1"
MANIFEST_DIGEST_SCHEME: str = "manifest_v1:sha256"
LOCATIONS_VERSION: str = "1"
RECEIPTS_VERSION: str = "1"
VERIFIER_ENTRY_POINT_GROUP: str = "consist.verifiers"

LocationStatus = Literal[
    "active", "archived", "pending_transfer", "evicted", "failed_transfer"
]
VALID_LOCATION_STATUSES: frozenset[str] = frozenset(
    {"active", "archived", "pending_transfer", "evicted", "failed_transfer"}
)

ReceiptLineage = Literal["tracked", "declared"]
VALID_RECEIPT_LINEAGES: frozenset[str] = frozenset({"tracked", "declared"})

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
_ALLOWED_LOCATIONS_TOP_LEVEL_KEYS = frozenset({"locations_version", "locations"})
_ALLOWED_LOCATION_RECORD_KEYS = frozenset(
    {
        "uri",
        "site",
        "status",
        "container_identity",
        "member",
        "transfer_ref",
        "size_bytes",
        "observed_at",
    }
)
_ALLOWED_RECEIPTS_TOP_LEVEL_KEYS = frozenset(
    {"receipts_version", "manifest_digest", "receipts"}
)
_ALLOWED_RECEIPT_KEYS = frozenset(
    {
        "role",
        "kind",
        "digest",
        "lineage",
        "ok",
        "verifier",
        "verifier_version",
        "checked_at",
        "location_checked",
        "details",
    }
)
_URI_SCHEME_RE = re.compile(r"^[A-Za-z][A-Za-z0-9+.-]*$")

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


def _load_strict_json(path: str | Path) -> Any:
    """Read and parse a JSON file while rejecting NaN/Infinity and duplicate object keys."""
    raw_text = Path(path).read_text(encoding="utf-8")
    return json.loads(
        raw_text,
        parse_constant=_reject_non_finite_constant,
        object_pairs_hook=_reject_duplicate_json_keys,
    )


def _atomic_write_json(
    path: str | Path, payload: Mapping[str, Any], *, indent: int | None = 2
) -> Path:
    """Write ``payload`` atomically as deterministic UTF-8 JSON to ``path``."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    serialized = json.dumps(
        payload,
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


def _validate_non_empty_str(value: Any, *, field_name: str) -> str:
    if not isinstance(value, str) or not value or value != value.strip():
        raise ValueError(
            f"{field_name} must be a non-empty string without leading/trailing whitespace, got {value!r}"
        )
    return _validate_utf8_str(value, field_name=field_name)


def _parse_iso_timestamp(value: str, *, field_name: str) -> datetime:
    if not isinstance(value, str) or not value.strip() or value != value.strip():
        raise ValueError(f"{field_name} must be a non-empty ISO-8601 timestamp string")
    _validate_utf8_str(value, field_name=field_name)
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise ValueError(
            f"Invalid ISO-8601 timestamp in {field_name}: {value!r}"
        ) from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError(
            f"{field_name} must be a timezone-aware UTC/offset ISO-8601 timestamp, got {value!r}"
        )
    return parsed.astimezone(timezone.utc)


def _format_utc_iso(dt: datetime) -> str:
    utc_dt = dt.astimezone(timezone.utc)
    if utc_dt.microsecond == 0:
        return utc_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    return utc_dt.isoformat().replace("+00:00", "Z")


def _utc_now_iso() -> str:
    return (
        datetime.now(timezone.utc)
        .replace(microsecond=0)
        .isoformat()
        .replace("+00:00", "Z")
    )


@functools.lru_cache(maxsize=1)
def _consist_version() -> str:
    try:
        return importlib.metadata.version("consist")
    except importlib.metadata.PackageNotFoundError:
        return "unknown"


def _validate_mapping_keys(
    data: Any,
    *,
    name: str,
    allowed: frozenset[str],
    required: Sequence[str],
) -> None:
    if not isinstance(data, Mapping):
        raise ValueError(f"{name} must be a mapping, got {type(data).__name__}")
    unknown_keys = set(data.keys()) - allowed
    if unknown_keys:
        raise ValueError(f"Unknown {name} field(s): {sorted(unknown_keys)}")
    for required_key in required:
        if required_key not in data:
            raise ValueError(f"{name} missing required field {required_key!r}")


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
        return cls.from_dict(_load_strict_json(path))

    def save(self, path: str | Path, *, indent: int | None = 2) -> Path:
        """Write this manifest atomically as deterministic UTF-8 JSON to ``path``."""
        return _atomic_write_json(path, self.to_dict(), indent=indent)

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


def _validate_location_uri(uri: str) -> str:
    """Validate a portable location URI or bundle-relative POSIX path (§3.1)."""
    if not isinstance(uri, str) or not uri:
        raise ValueError(
            f"ByteLocationRecord.uri must be a non-empty string, got {uri!r}"
        )
    _validate_utf8_str(uri, field_name="ByteLocationRecord.uri")
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in uri):
        raise ValueError(
            f"ByteLocationRecord.uri contains invalid control characters: {uri!r}"
        )

    if "://" in uri:
        parsed = urlsplit(uri)
        if not parsed.scheme or not _URI_SCHEME_RE.fullmatch(parsed.scheme):
            raise ValueError(f"Invalid URI scheme in ByteLocationRecord.uri: {uri!r}")
        if parsed.scheme.lower() == "file":
            if not parsed.path:
                raise ValueError(
                    f"Empty path in file:// ByteLocationRecord.uri: {uri!r}"
                )
            if parsed.query or parsed.fragment:
                raise ValueError(
                    f"file:// ByteLocationRecord.uri must not contain query or fragment: {uri!r}"
                )
        if not parsed.netloc and not parsed.path:
            raise ValueError(f"Empty URI target in ByteLocationRecord.uri: {uri!r}")
        return uri

    if uri != uri.strip():
        raise ValueError(
            f"Relative ByteLocationRecord.uri must not have leading/trailing whitespace: {uri!r}"
        )
    if "\\" in uri:
        raise ValueError(
            f"Relative ByteLocationRecord.uri must use POSIX '/' separators, got {uri!r}"
        )
    if uri.startswith("/"):
        raise ValueError(
            f"Absolute filesystem paths must use a file:// URI, got {uri!r}"
        )
    if uri.startswith("~"):
        raise ValueError(
            f"Relative ByteLocationRecord.uri must not start with '~': {uri!r}"
        )
    if ":" in uri:
        raise ValueError(
            f"Relative ByteLocationRecord.uri must not contain ':': {uri!r}"
        )
    if any(segment in ("", ".", "..") for segment in uri.split("/")):
        raise ValueError(
            f"Relative ByteLocationRecord.uri must not contain empty, '.', or '..' segments: {uri!r}"
        )
    return uri


def _resolve_file_uri(uri: str) -> Path:
    parsed = urlsplit(uri)
    path_part = unquote(parsed.path)
    if parsed.netloc and parsed.netloc.lower() != "localhost":
        return Path(f"//{parsed.netloc}{path_part}")
    return Path(url2pathname(path_part))


def _resolve_location_path(
    record: "ByteLocationRecord",
    *,
    bundle_root: Path | None,
    current_site: str | None,
    bundle_root_resolved: bool = False,
) -> Path | None:
    """Resolve ``record`` to a local :class:`Path` if eligible under §3.1 rules."""
    if "://" not in record.uri:
        if bundle_root is None:
            return None
        resolved_root = bundle_root if bundle_root_resolved else bundle_root.resolve()
        candidate = (resolved_root / record.uri).resolve()
        if not candidate.is_relative_to(resolved_root):
            raise ValueError(
                f"Bundle-relative location {record.uri!r} escapes bundle_root {resolved_root}"
            )
        return candidate

    if urlsplit(record.uri).scheme.lower() == "file":
        if current_site is None or record.site != current_site:
            return None
        return _resolve_file_uri(record.uri)

    return None


def _observed_at_sort_key(observed_at: str | None) -> datetime:
    if observed_at is None:
        return datetime.min.replace(tzinfo=timezone.utc)
    return _parse_iso_timestamp(observed_at, field_name="observed_at")


@dataclass(frozen=True, slots=True)
class ByteLocationRecord:
    """A physical or remote byte location for a content-addressed artifact."""

    digest: str
    uri: str
    site: str
    status: LocationStatus = "active"
    container_identity: str | None = None
    member: str | None = None
    transfer_ref: str | None = None
    size_bytes: int | None = None
    observed_at: str | None = None

    def __post_init__(self) -> None:
        canonical_digest = _canonicalize_entry_digest(self.digest)
        object.__setattr__(self, "digest", canonical_digest)

        validated_uri = _validate_location_uri(self.uri)
        object.__setattr__(self, "uri", validated_uri)

        validated_site = _validate_non_empty_str(
            self.site, field_name="ByteLocationRecord.site"
        )
        object.__setattr__(self, "site", validated_site)

        if self.status not in VALID_LOCATION_STATUSES:
            raise ValueError(
                f"Invalid ByteLocationRecord.status {self.status!r}; expected one of {sorted(VALID_LOCATION_STATUSES)}"
            )

        if self.container_identity is not None:
            object.__setattr__(
                self,
                "container_identity",
                _canonicalize_entry_digest(self.container_identity),
            )

        if self.member is not None:
            object.__setattr__(
                self,
                "member",
                _validate_non_empty_str(
                    self.member, field_name="ByteLocationRecord.member"
                ),
            )

        if self.transfer_ref is not None:
            object.__setattr__(
                self,
                "transfer_ref",
                _validate_non_empty_str(
                    self.transfer_ref, field_name="ByteLocationRecord.transfer_ref"
                ),
            )

        if self.size_bytes is not None:
            if (
                isinstance(self.size_bytes, bool)
                or not isinstance(self.size_bytes, int)
                or self.size_bytes < 0
            ):
                raise ValueError(
                    f"ByteLocationRecord.size_bytes must be a non-negative integer or None, got {self.size_bytes!r}"
                )

        if self.observed_at is not None:
            parsed_observed = _parse_iso_timestamp(
                self.observed_at, field_name="ByteLocationRecord.observed_at"
            )
            object.__setattr__(self, "observed_at", _format_utc_iso(parsed_observed))

    @property
    def merge_key(self) -> tuple[str, str, str, str]:
        return (self.digest, self.uri, self.site, self.member or "")

    @property
    def sort_key(self) -> tuple[str, str, str]:
        return (self.uri, self.site, self.member or "")

    def to_dict(self, *, include_digest: bool = False) -> dict[str, Any]:
        """Serialize this record to a plain JSON-compatible dict (omitting ``digest`` by default)."""
        out: dict[str, Any] = {}
        if include_digest:
            out["digest"] = self.digest
        out["uri"] = self.uri
        out["site"] = self.site
        out["status"] = self.status
        if self.container_identity is not None:
            out["container_identity"] = self.container_identity
        if self.member is not None:
            out["member"] = self.member
        if self.transfer_ref is not None:
            out["transfer_ref"] = self.transfer_ref
        if self.size_bytes is not None:
            out["size_bytes"] = self.size_bytes
        if self.observed_at is not None:
            out["observed_at"] = self.observed_at
        return out

    @classmethod
    def from_dict(
        cls, data: Mapping[str, Any], *, digest: str | Digest | None = None
    ) -> "ByteLocationRecord":
        """Parse and strictly validate a :class:`ByteLocationRecord` from a mapping."""
        allowed_keys = (
            _ALLOWED_LOCATION_RECORD_KEYS
            if digest is not None
            else (_ALLOWED_LOCATION_RECORD_KEYS | {"digest"})
        )
        _validate_mapping_keys(
            data,
            name="ByteLocationRecord",
            allowed=allowed_keys,
            required=("uri", "site", "status"),
        )

        resolved_digest = digest if digest is not None else data.get("digest")
        if resolved_digest is None:
            raise ValueError("ByteLocationRecord missing required field 'digest'")

        return cls(
            digest=str(resolved_digest),
            uri=data["uri"],
            site=data["site"],
            status=data["status"],
            container_identity=data.get("container_identity"),
            member=data.get("member"),
            transfer_ref=data.get("transfer_ref"),
            size_bytes=data.get("size_bytes"),
            observed_at=data.get("observed_at"),
        )


_LOCATION_STATUS_ORDER: Mapping[str, int] = {
    "active": 5,
    "pending_transfer": 4,
    "archived": 3,
    "failed_transfer": 2,
    "evicted": 1,
}


def _merge_location_records(
    records: Iterable[ByteLocationRecord],
) -> dict[str, tuple[ByteLocationRecord, ...]]:
    """Deterministically merge records by ``(digest, uri, site, member or '')``."""
    merged: dict[tuple[str, str, str, str], ByteLocationRecord] = {}
    merged_tie: dict[tuple[str, str, str, str], tuple[datetime, int, str]] = {}
    for rec in records:
        if not isinstance(rec, ByteLocationRecord):
            raise ValueError(f"Expected ByteLocationRecord, got {type(rec).__name__}")
        key = rec.merge_key
        rec_tie = (
            _observed_at_sort_key(rec.observed_at),
            _LOCATION_STATUS_ORDER[rec.status],
            canonical_json_str(rec.to_dict()),
        )
        existing_tie = merged_tie.get(key)
        if existing_tie is None or rec_tie > existing_tie:
            merged[key] = rec
            merged_tie[key] = rec_tie

    grouped: dict[str, list[ByteLocationRecord]] = {}
    for rec in merged.values():
        grouped.setdefault(rec.digest, []).append(rec)

    return {
        digest_key: tuple(sorted(grouped[digest_key], key=lambda r: r.sort_key))
        for digest_key in sorted(grouped)
    }


@dataclass(frozen=True, slots=True)
class LocationIndex:
    """Sidecar index mapping artifact digests to :class:`ByteLocationRecord` tuples."""

    locations: Mapping[str, tuple[ByteLocationRecord, ...]] = field(
        default_factory=lambda: _EMPTY_MAPPING
    )
    locations_version: str = LOCATIONS_VERSION

    def __post_init__(self) -> None:
        if self.locations_version != LOCATIONS_VERSION:
            raise ValueError(
                f"Unsupported locations_version {self.locations_version!r}; expected {LOCATIONS_VERSION!r}"
            )
        if not isinstance(self.locations, Mapping):
            raise ValueError(
                f"LocationIndex.locations must be a mapping, got {type(self.locations).__name__}"
            )

        collected: list[ByteLocationRecord] = []
        for raw_digest, recs in self.locations.items():
            canonical_digest = _canonicalize_entry_digest(raw_digest)
            if isinstance(recs, (str, bytes)) or not isinstance(recs, Iterable):
                raise ValueError(
                    f"LocationIndex.locations[{raw_digest!r}] must be an iterable of ByteLocationRecord"
                )
            for rec in recs:
                if not isinstance(rec, ByteLocationRecord):
                    raise ValueError(
                        f"Expected ByteLocationRecord in LocationIndex, got {type(rec).__name__}"
                    )
                if rec.digest != canonical_digest:
                    raise ValueError(
                        f"ByteLocationRecord.digest {rec.digest!r} does not match map key {canonical_digest!r}"
                    )
                collected.append(rec)

        normalized = _merge_location_records(collected)
        object.__setattr__(self, "locations", MappingProxyType(normalized))

    @classmethod
    def from_records(
        cls,
        records: Iterable[ByteLocationRecord],
        *,
        locations_version: str = LOCATIONS_VERSION,
    ) -> "LocationIndex":
        """Build a :class:`LocationIndex` from a flat iterable of :class:`ByteLocationRecord`."""
        if locations_version != LOCATIONS_VERSION:
            raise ValueError(
                f"Unsupported locations_version {locations_version!r}; expected {LOCATIONS_VERSION!r}"
            )
        grouped = _merge_location_records(records)
        instance = object.__new__(cls)
        object.__setattr__(instance, "locations", MappingProxyType(grouped))
        object.__setattr__(instance, "locations_version", locations_version)
        return instance

    def records(self) -> tuple[ByteLocationRecord, ...]:
        """Return all records in deterministic sorted order."""
        return tuple(rec for recs in self.locations.values() for rec in recs)

    def lookup(
        self,
        digest: str | Digest,
        *,
        site: str | None = None,
        status: str | None = None,
    ) -> tuple[ByteLocationRecord, ...]:
        """Return matching location records for ``digest``, optionally filtered by ``site`` and ``status``."""
        canonical_digest = _canonicalize_entry_digest(digest)
        recs = self.locations.get(canonical_digest, ())
        return tuple(
            rec
            for rec in recs
            if (site is None or rec.site == site)
            and (status is None or rec.status == status)
        )

    def merge(
        self, *others: "LocationIndex | Iterable[ByteLocationRecord]"
    ) -> "LocationIndex":
        """Deterministically merge ``others`` into a new :class:`LocationIndex`."""
        combined: list[ByteLocationRecord] = list(self.records())
        for other in others:
            if isinstance(other, LocationIndex):
                combined.extend(other.records())
            elif isinstance(other, Iterable) and not isinstance(other, (str, bytes)):
                combined.extend(other)
            else:
                raise ValueError(
                    f"LocationIndex.merge expects LocationIndex or iterable of ByteLocationRecord, got {type(other).__name__}"
                )
        return LocationIndex.from_records(
            combined, locations_version=self.locations_version
        )

    def to_dict(self) -> dict[str, Any]:
        """Serialize this location index to a plain JSON-compatible dictionary."""
        return {
            "locations_version": self.locations_version,
            "locations": {
                digest_key: [rec.to_dict() for rec in recs]
                for digest_key, recs in self.locations.items()
            },
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "LocationIndex":
        """Parse and strictly validate a :class:`LocationIndex` from a mapping."""
        _validate_mapping_keys(
            data,
            name="LocationIndex",
            allowed=_ALLOWED_LOCATIONS_TOP_LEVEL_KEYS,
            required=("locations_version", "locations"),
        )

        raw_locations = data["locations"]
        if not isinstance(raw_locations, Mapping):
            raise ValueError(
                f"LocationIndex.locations must be a mapping, got {type(raw_locations).__name__}"
            )

        parsed_records: list[ByteLocationRecord] = []
        for raw_digest, raw_list in raw_locations.items():
            canonical_digest = _canonicalize_entry_digest(raw_digest)
            if isinstance(raw_list, (str, bytes)) or not isinstance(raw_list, Sequence):
                raise ValueError(
                    f"LocationIndex.locations[{raw_digest!r}] must be a sequence, got {type(raw_list).__name__}"
                )
            for item in raw_list:
                parsed_records.append(
                    ByteLocationRecord.from_dict(item, digest=canonical_digest)
                )

        return cls.from_records(
            parsed_records, locations_version=data["locations_version"]
        )

    @classmethod
    def load(cls, path: str | Path) -> "LocationIndex":
        """Load and validate a :class:`LocationIndex` from a ``*.locations.json`` file."""
        return cls.from_dict(_load_strict_json(path))

    def save(self, path: str | Path, *, indent: int | None = 2) -> Path:
        """Write this location index atomically as deterministic UTF-8 JSON to ``path``."""
        return _atomic_write_json(path, self.to_dict(), indent=indent)

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, LocationIndex):
            return NotImplemented
        return self.locations_version == other.locations_version and dict(
            self.locations
        ) == dict(other.locations)

    def __reduce__(self) -> tuple[Any, ...]:
        return (LocationIndex.from_dict, (self.to_dict(),))


@dataclass(frozen=True, slots=True)
class ValidationReceipt:
    """Structured verification outcome for a single manifest role."""

    role: str
    kind: str
    digest: str
    lineage: ReceiptLineage = "declared"
    ok: bool = True
    verifier: str = "consist.builtin"
    verifier_version: str = field(default_factory=_consist_version)
    checked_at: str = field(default_factory=_utc_now_iso)
    location_checked: str | None = None
    details: Mapping[str, Any] = field(default_factory=lambda: _EMPTY_MAPPING)

    def __post_init__(self) -> None:
        object.__setattr__(self, "role", validate_role_name(self.role))
        object.__setattr__(
            self,
            "kind",
            _validate_non_empty_str(self.kind, field_name="ValidationReceipt.kind"),
        )
        object.__setattr__(self, "digest", _canonicalize_entry_digest(self.digest))
        if self.lineage not in VALID_RECEIPT_LINEAGES:
            raise ValueError(
                f"Invalid ValidationReceipt.lineage {self.lineage!r}; expected 'tracked' or 'declared'"
            )
        if not isinstance(self.ok, bool):
            raise ValueError(
                f"ValidationReceipt.ok must be a bool, got {type(self.ok).__name__}"
            )
        object.__setattr__(
            self,
            "verifier",
            _validate_non_empty_str(
                self.verifier, field_name="ValidationReceipt.verifier"
            ),
        )
        object.__setattr__(
            self,
            "verifier_version",
            _validate_non_empty_str(
                self.verifier_version, field_name="ValidationReceipt.verifier_version"
            ),
        )
        parsed_checked = _parse_iso_timestamp(
            self.checked_at, field_name="ValidationReceipt.checked_at"
        )
        object.__setattr__(self, "checked_at", _format_utc_iso(parsed_checked))
        if self.location_checked is not None:
            object.__setattr__(
                self,
                "location_checked",
                _validate_non_empty_str(
                    self.location_checked,
                    field_name="ValidationReceipt.location_checked",
                ),
            )
        object.__setattr__(
            self,
            "details",
            _freeze_json_mapping(self.details, field_name="details"),
        )

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, ValidationReceipt):
            return NotImplemented
        return (
            self.role == other.role
            and self.kind == other.kind
            and self.digest == other.digest
            and self.lineage == other.lineage
            and self.ok is other.ok
            and self.verifier == other.verifier
            and self.verifier_version == other.verifier_version
            and self.checked_at == other.checked_at
            and self.location_checked == other.location_checked
            and _frozen_json_equal(self.details, other.details)
        )

    def __hash__(self) -> int:
        return hash(
            (
                self.role,
                self.kind,
                self.digest,
                self.lineage,
                self.ok,
                self.verifier,
                self.verifier_version,
                self.checked_at,
                self.location_checked,
                canonical_json_str(_to_plain_json(self.details))
                if self.details
                else "",
            )
        )

    def __reduce__(self) -> tuple[Any, ...]:
        return (ValidationReceipt.from_dict, (self.to_dict(),))

    def to_dict(self) -> dict[str, Any]:
        """Serialize this receipt to a plain JSON-compatible dictionary."""
        out: dict[str, Any] = {
            "role": self.role,
            "kind": self.kind,
            "digest": self.digest,
            "lineage": self.lineage,
            "ok": self.ok,
            "verifier": self.verifier,
            "verifier_version": self.verifier_version,
            "checked_at": self.checked_at,
        }
        if self.location_checked is not None:
            out["location_checked"] = self.location_checked
        if self.details:
            out["details"] = _to_plain_json(self.details)
        return out

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "ValidationReceipt":
        """Parse and strictly validate a :class:`ValidationReceipt` from a mapping."""
        _validate_mapping_keys(
            data,
            name="ValidationReceipt",
            allowed=_ALLOWED_RECEIPT_KEYS,
            required=(
                "role",
                "kind",
                "digest",
                "lineage",
                "ok",
                "verifier",
                "verifier_version",
                "checked_at",
            ),
        )

        return cls(
            role=data["role"],
            kind=data["kind"],
            digest=data["digest"],
            lineage=data["lineage"],
            ok=data["ok"],
            verifier=data["verifier"],
            verifier_version=data["verifier_version"],
            checked_at=data["checked_at"],
            location_checked=data.get("location_checked"),
            details=data.get("details", _EMPTY_MAPPING),
        )


def _merge_receipts(
    receipts: Iterable[ValidationReceipt],
) -> tuple[ValidationReceipt, ...]:
    """Merge receipts by ``(role, digest, verifier, checked_at)`` with total tie-breaking."""
    merged: dict[tuple[str, str, str, str], ValidationReceipt] = {}
    merged_tie: dict[tuple[str, str, str, str], tuple[int, str]] = {}
    for receipt in receipts:
        if not isinstance(receipt, ValidationReceipt):
            raise ValueError(
                f"Expected ValidationReceipt, got {type(receipt).__name__}"
            )
        key = (
            receipt.role,
            receipt.digest,
            receipt.verifier,
            receipt.checked_at,
        )
        rec_tie = (
            1 if receipt.ok else 0,
            canonical_json_str(receipt.to_dict()),
        )
        existing_tie = merged_tie.get(key)
        if existing_tie is None or rec_tie > existing_tie:
            merged[key] = receipt
            merged_tie[key] = rec_tie

    return tuple(
        sorted(
            merged.values(),
            key=lambda r: (r.role, r.digest, r.verifier, r.checked_at),
        )
    )


@dataclass(frozen=True, slots=True)
class ReceiptSet:
    """Sidecar collection of :class:`ValidationReceipt` records for a manifest."""

    manifest_digest: str
    receipts: tuple[ValidationReceipt, ...] = ()
    receipts_version: str = RECEIPTS_VERSION

    def __post_init__(self) -> None:
        if self.receipts_version != RECEIPTS_VERSION:
            raise ValueError(
                f"Unsupported receipts_version {self.receipts_version!r}; expected {RECEIPTS_VERSION!r}"
            )
        canonical_manifest_digest = _canonicalize_entry_digest(self.manifest_digest)
        if Digest.parse(canonical_manifest_digest).scheme != MANIFEST_DIGEST_SCHEME:
            raise ValueError(
                f"ReceiptSet.manifest_digest must use scheme {MANIFEST_DIGEST_SCHEME!r}, got {canonical_manifest_digest!r}"
            )
        object.__setattr__(self, "manifest_digest", canonical_manifest_digest)

        if isinstance(self.receipts, (str, bytes)) or not isinstance(
            self.receipts, Iterable
        ):
            raise ValueError(
                f"ReceiptSet.receipts must be an iterable of ValidationReceipt, got {type(self.receipts).__name__}"
            )
        normalized = _merge_receipts(self.receipts)
        object.__setattr__(self, "receipts", normalized)

    def merge(
        self, *others: "ReceiptSet | Iterable[ValidationReceipt]"
    ) -> "ReceiptSet":
        """Deterministically merge ``others`` into a new :class:`ReceiptSet`."""
        combined: list[ValidationReceipt] = list(self.receipts)
        for other in others:
            if isinstance(other, ReceiptSet):
                if other.manifest_digest != self.manifest_digest:
                    raise ValueError(
                        f"Cannot merge ReceiptSet for {other.manifest_digest!r} into {self.manifest_digest!r}"
                    )
                combined.extend(other.receipts)
            elif isinstance(other, Iterable) and not isinstance(other, (str, bytes)):
                combined.extend(other)
            else:
                raise ValueError(
                    f"ReceiptSet.merge expects ReceiptSet or iterable of ValidationReceipt, got {type(other).__name__}"
                )
        return ReceiptSet(
            manifest_digest=self.manifest_digest,
            receipts=tuple(combined),
            receipts_version=self.receipts_version,
        )

    def to_dict(self) -> dict[str, Any]:
        """Serialize this receipt set to a plain JSON-compatible dictionary."""
        return {
            "receipts_version": self.receipts_version,
            "manifest_digest": self.manifest_digest,
            "receipts": [receipt.to_dict() for receipt in self.receipts],
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "ReceiptSet":
        """Parse and strictly validate a :class:`ReceiptSet` from a mapping."""
        _validate_mapping_keys(
            data,
            name="ReceiptSet",
            allowed=_ALLOWED_RECEIPTS_TOP_LEVEL_KEYS,
            required=("receipts_version", "manifest_digest", "receipts"),
        )

        raw_receipts = data["receipts"]
        if isinstance(raw_receipts, (str, bytes)) or not isinstance(
            raw_receipts, Sequence
        ):
            raise ValueError(
                f"ReceiptSet.receipts must be a sequence, got {type(raw_receipts).__name__}"
            )

        return cls(
            receipts_version=data["receipts_version"],
            manifest_digest=data["manifest_digest"],
            receipts=tuple(ValidationReceipt.from_dict(item) for item in raw_receipts),
        )

    @classmethod
    def load(cls, path: str | Path) -> "ReceiptSet":
        """Load and validate a :class:`ReceiptSet` from a ``*.receipts.json`` file."""
        return cls.from_dict(_load_strict_json(path))

    def save(self, path: str | Path, *, indent: int | None = 2) -> Path:
        """Write this receipt set atomically as deterministic UTF-8 JSON to ``path``."""
        return _atomic_write_json(path, self.to_dict(), indent=indent)

    def __reduce__(self) -> tuple[Any, ...]:
        return (ReceiptSet.from_dict, (self.to_dict(),))


@dataclass(frozen=True, slots=True)
class VerificationContext:
    """Context passed to :data:`VerifierFn` implementations during manifest verification."""

    bundle_root: Path | None = None
    location_checked: str | None = None
    digest_helper: Any = consist_digest
    lineage: ReceiptLineage = "declared"
    trust_container_identity: bool = False
    record: ByteLocationRecord | None = None
    current_site: str | None = None
    role: str = ""


VerifierFn = Callable[
    [ManifestEntry, Path | None, VerificationContext], ValidationReceipt
]

_REGISTERED_VERIFIERS: dict[str, VerifierFn] = {}

_BUILTIN_KIND_SCHEMES: Mapping[str, frozenset[str]] = {
    "file": frozenset({"sha256:file"}),
    "directory": frozenset({"dir_manifest_v1:sha256"}),
    "shapefile": frozenset({"dir_manifest_v1:sha256", "sha256:file"}),
    "table": frozenset({"ctd2:sha256", "ctd1:sha256"}),
    "h5_table": frozenset({"h5_fixed_v1:sha256"}),
    "h5_dataset": frozenset({"h5_dataset_v1:sha256"}),
    "logical_matrices": frozenset(
        {
            "logical_matrices_canonical_v1:sha256",
            "logical_matrices_f32_v1:sha256",
        }
    ),
    "output_set": frozenset({"output_set_v1:sha256"}),
}
_BYTE_LEVEL_SCHEMES: frozenset[str] = frozenset(
    {"sha256:file", "dir_manifest_v1:sha256"}
)
_BUILTIN_KINDS: frozenset[str] = frozenset(_BUILTIN_KIND_SCHEMES.keys())


def register_verifier(kind: str, fn: VerifierFn) -> None:
    """Register a custom verifier callable for ``kind``."""
    validated_kind = _validate_non_empty_str(kind, field_name="kind")
    if not callable(fn):
        raise ValueError(f"Verifier for {validated_kind!r} must be callable")
    _REGISTERED_VERIFIERS[validated_kind] = fn


_DISALLOWED_VERIFIER_OPTIONS: frozenset[str] = frozenset(
    {"source", "dataset", "members", "manifest", "shapefile_bundle"}
)


def _discover_entry_point_verifiers() -> dict[str, importlib.metadata.EntryPoint]:
    """Return entry points declared under ``consist.verifiers`` keyed by kind."""
    discovered: dict[str, importlib.metadata.EntryPoint] = {}
    eps = importlib.metadata.entry_points(group=VERIFIER_ENTRY_POINT_GROUP)
    for ep in sorted(eps, key=lambda item: item.name):
        discovered.setdefault(ep.name, ep)
    return discovered


def _resolve_builtin_verifier(
    role: str,
    entry: ManifestEntry,
    *,
    container_cache: dict[tuple[Path, str], tuple[bool, str | None]] | None = None,
) -> VerifierFn | None:
    """Return the Layer-1 built-in verifier if ``(entry.kind, scheme)`` is supported."""
    parsed_scheme = Digest.parse(entry.digest).scheme
    allowed_schemes = _BUILTIN_KIND_SCHEMES.get(entry.kind)
    if (
        allowed_schemes is None
        or parsed_scheme not in allowed_schemes
        or parsed_scheme not in DIGEST_DRIVERS
    ):
        return None

    def _verify_builtin(
        target_entry: ManifestEntry,
        path: Path | None,
        ctx: VerificationContext,
    ) -> ValidationReceipt:
        def _build_receipt(ok: bool, details: dict[str, Any]) -> ValidationReceipt:
            return ValidationReceipt(
                role=role,
                kind=target_entry.kind,
                digest=target_entry.digest,
                lineage=ctx.lineage,
                ok=ok,
                verifier="consist.builtin",
                location_checked=ctx.location_checked,
                details=details,
            )

        def _run_verify(
            verified_via: str,
            base_details: dict[str, Any],
            mismatch_reason: str,
            check_fn: Callable[[], bool],
        ) -> ValidationReceipt:
            try:
                ok = check_fn()
            except Exception as exc:
                return _build_receipt(
                    False,
                    {**base_details, "verified_via": verified_via, "error": str(exc)},
                )
            details = {**base_details, "verified_via": verified_via}
            if not ok:
                details["reason"] = mismatch_reason
            return _build_receipt(ok, details)

        if path is None:
            return _build_receipt(False, {"reason": "missing_path"})

        if (
            ctx.trust_container_identity
            and ctx.record is not None
            and ctx.record.container_identity is not None
        ):
            container_id = ctx.record.container_identity
            if (
                parsed_scheme in _BYTE_LEVEL_SCHEMES
                and container_id != target_entry.digest
            ):
                return _build_receipt(
                    False,
                    {
                        "verified_via": "container_identity",
                        "container_identity": container_id,
                        "reason": "container_identity_contradicts_entry",
                    },
                )
            cache_key = (path, container_id)
            if container_cache is not None and cache_key in container_cache:
                cached_ok, cached_err = container_cache[cache_key]
                base = {"container_identity": container_id}
                if cached_err is not None:
                    return _build_receipt(
                        False,
                        {
                            **base,
                            "verified_via": "container_identity",
                            "error": cached_err,
                        },
                    )
                details: dict[str, Any] = {**base, "verified_via": "container_identity"}
                if not cached_ok:
                    details["reason"] = "container_identity_mismatch"
                return _build_receipt(cached_ok, details)

            receipt = _run_verify(
                "container_identity",
                {"container_identity": container_id},
                "container_identity_mismatch",
                lambda: verify_digest(path, container_id),
            )
            if container_cache is not None:
                err_val = receipt.details.get("error")
                container_cache[cache_key] = (
                    receipt.ok,
                    str(err_val) if err_val is not None else None,
                )
            return receipt

        driver = (
            target_entry.kind
            if target_entry.kind in {"shapefile", "directory", "h5_table"}
            else None
        )
        raw_member = target_entry.parameters.get("member")
        member = (
            ctx.record.member
            if (ctx.record is not None and ctx.record.member is not None)
            else (raw_member if isinstance(raw_member, str) else None)
        )

        options: dict[str, Any] | None = None
        if target_entry.parameters:
            plain_params = _to_plain_json(target_entry.parameters)
            if isinstance(plain_params, dict):
                options = {
                    k: v
                    for k, v in plain_params.items()
                    if k not in _DISALLOWED_VERIFIER_OPTIONS
                } or None

        return _run_verify(
            "logical_digest",
            {},
            "digest_mismatch",
            lambda: verify_digest(
                path,
                target_entry.digest,
                driver=driver,
                member=member,
                options=options,
            ),
        )

    return _verify_builtin


@dataclass(frozen=True, slots=True)
class ManifestVerificationReport:
    """Summary and per-role receipts produced by :func:`verify_manifest`."""

    manifest_digest: str
    checked_roles: tuple[str, ...]
    missing_roles: tuple[str, ...]
    failed_roles: tuple[str, ...]
    skipped_roles: tuple[str, ...]
    unverified_roles: tuple[str, ...]
    receipts: tuple[ValidationReceipt, ...]
    allow_unverified: bool = False

    @property
    def ok(self) -> bool:
        if self.missing_roles or self.failed_roles:
            return False
        if self.unverified_roles and not self.allow_unverified:
            return False
        return True

    def to_receipt_set(self) -> ReceiptSet:
        """Convert this report's receipts into a :class:`ReceiptSet`."""
        return ReceiptSet(
            manifest_digest=self.manifest_digest,
            receipts=self.receipts,
        )


def verify_manifest(
    manifest: RealizationManifest,
    locations: LocationIndex | Path | str,
    *,
    roles: Sequence[str] | None = None,
    role_classes: Sequence[str] | None = None,
    current_site: str | None = None,
    bundle_root: Path | str | None = None,
    allow_unverified: bool = False,
    trust_container_identity: bool = False,
    lineage: ReceiptLineage = "declared",
) -> ManifestVerificationReport:
    """Verify realized artifacts in ``manifest`` against ``locations``."""
    if not isinstance(manifest, RealizationManifest):
        raise ValueError(
            f"manifest must be a RealizationManifest, got {type(manifest).__name__}"
        )

    if isinstance(locations, (str, Path)):
        loc_path = Path(locations)
        location_index = LocationIndex.load(loc_path)
        resolved_bundle_root = (
            Path(bundle_root) if bundle_root is not None else loc_path.parent
        )
    elif isinstance(locations, LocationIndex):
        location_index = locations
        resolved_bundle_root = Path(bundle_root) if bundle_root is not None else None
    else:
        raise ValueError(
            f"locations must be a LocationIndex or path to *.locations.json, got {type(locations).__name__}"
        )

    role_filter: set[str] | None = None
    if roles is not None:
        if isinstance(roles, (str, bytes)):
            raise ValueError("roles must be a sequence of role names, not a string")
        requested = [validate_role_name(role) for role in roles]
        unknown = [role for role in requested if role not in manifest.entries]
        if unknown:
            raise ValueError(
                f"Unknown role(s) in verify_manifest(): {sorted(set(unknown))}"
            )
        role_filter = set(requested)

    role_class_filter: set[str] | None = None
    if role_classes is not None:
        if isinstance(role_classes, (str, bytes)):
            raise ValueError(
                "role_classes must be a sequence of role classes, not a string"
            )
        role_class_filter = set(role_classes)

    if resolved_bundle_root is not None:
        resolved_bundle_root = resolved_bundle_root.resolve()

    entry_point_map = _discover_entry_point_verifiers()
    loaded_entry_points: dict[str, VerifierFn | None] = {}
    entry_point_errors: dict[str, str] = {}
    container_cache: dict[tuple[Path, str], tuple[bool, str | None]] = {}

    checked_roles: list[str] = []
    missing_roles: list[str] = []
    failed_roles: list[str] = []
    skipped_roles: list[str] = []
    unverified_roles: list[str] = []
    receipts: list[ValidationReceipt] = []

    for role, entry in sorted(manifest.entries.items()):
        if (role_filter is not None and role not in role_filter) or (
            role_class_filter is not None and entry.role_class not in role_class_filter
        ):
            skipped_roles.append(role)
            continue

        verifier_fn: VerifierFn | None = _REGISTERED_VERIFIERS.get(entry.kind)
        if verifier_fn is None:
            verifier_fn = _resolve_builtin_verifier(
                role, entry, container_cache=container_cache
            )
        if verifier_fn is None and entry.kind in entry_point_map:
            if (
                entry.kind not in loaded_entry_points
                and entry.kind not in entry_point_errors
            ):
                try:
                    loaded = entry_point_map[entry.kind].load()
                    loaded_entry_points[entry.kind] = (
                        loaded if callable(loaded) else None
                    )
                except Exception as exc:
                    entry_point_errors[entry.kind] = str(exc)
            if entry.kind in entry_point_errors:
                receipts.append(
                    ValidationReceipt(
                        role=role,
                        kind=entry.kind,
                        digest=entry.digest,
                        lineage=lineage,
                        ok=False,
                        verifier=f"entrypoint:{entry.kind}",
                        location_checked=None,
                        details={
                            "reason": "verifier_load_error",
                            "error": entry_point_errors[entry.kind],
                        },
                    )
                )
                failed_roles.append(role)
                continue
            verifier_fn = loaded_entry_points.get(entry.kind)
        if verifier_fn is None:
            unverified_roles.append(role)
            continue

        candidates = location_index.lookup(entry.digest, status="active")
        # Prefer bundle-relative records first, then site-scoped file:// records.
        ordered_candidates = sorted(
            candidates,
            key=lambda rec: (0 if "://" not in rec.uri else 1, rec.sort_key),
        )

        last_failure_receipt: ValidationReceipt | None = None
        verified_receipt: ValidationReceipt | None = None
        for rec in ordered_candidates:
            try:
                resolved = _resolve_location_path(
                    rec,
                    bundle_root=resolved_bundle_root,
                    current_site=current_site,
                    bundle_root_resolved=True,
                )
            except ValueError as exc:
                last_failure_receipt = ValidationReceipt(
                    role=role,
                    kind=entry.kind,
                    digest=entry.digest,
                    lineage=lineage,
                    ok=False,
                    verifier="consist.manifest",
                    location_checked=rec.uri,
                    details={"reason": "path_escape", "error": str(exc)},
                )
                continue

            if resolved is None or not resolved.exists():
                continue

            ctx = VerificationContext(
                bundle_root=resolved_bundle_root,
                location_checked=rec.uri,
                digest_helper=consist_digest,
                lineage=lineage,
                trust_container_identity=trust_container_identity,
                record=rec,
                current_site=current_site,
                role=role,
            )
            try:
                receipt = verifier_fn(entry, resolved, ctx)
            except Exception as exc:
                last_failure_receipt = ValidationReceipt(
                    role=role,
                    kind=entry.kind,
                    digest=entry.digest,
                    lineage=lineage,
                    ok=False,
                    verifier="custom.verifier",
                    location_checked=rec.uri,
                    details={"reason": "verifier_exception", "error": str(exc)},
                )
                continue

            if not isinstance(receipt, ValidationReceipt):
                raise ValueError(
                    f"Verifier for {entry.kind!r} must return ValidationReceipt, got {type(receipt).__name__}"
                )
            if receipt.role != role or receipt.digest != entry.digest:
                raise ValueError(
                    f"Verifier for {role!r} returned mismatched receipt (role={receipt.role!r}, digest={receipt.digest!r})"
                )

            if receipt.ok:
                verified_receipt = receipt
                break
            last_failure_receipt = receipt

        if verified_receipt is not None:
            receipts.append(verified_receipt)
            checked_roles.append(role)
        elif last_failure_receipt is not None:
            receipts.append(last_failure_receipt)
            failed_roles.append(role)
        else:
            missing_roles.append(role)

    return ManifestVerificationReport(
        manifest_digest=manifest.canonical_digest,
        checked_roles=tuple(checked_roles),
        missing_roles=tuple(missing_roles),
        failed_roles=tuple(failed_roles),
        skipped_roles=tuple(skipped_roles),
        unverified_roles=tuple(unverified_roles),
        receipts=tuple(receipts),
        allow_unverified=allow_unverified,
    )


__all__ = [
    "LOCATIONS_VERSION",
    "MANIFEST_DIGEST_SCHEME",
    "MANIFEST_VERSION",
    "NON_PORTABLE_DIGEST_PREFIXES",
    "RECEIPTS_VERSION",
    "VALID_LOCATION_STATUSES",
    "VALID_RECEIPT_LINEAGES",
    "VERIFIER_ENTRY_POINT_GROUP",
    "ByteLocationRecord",
    "LocationIndex",
    "LocationStatus",
    "ManifestDiff",
    "ManifestEntry",
    "ManifestVerificationReport",
    "RealizationManifest",
    "ReceiptLineage",
    "ReceiptSet",
    "ValidationReceipt",
    "VerificationContext",
    "VerifierFn",
    "diff_manifests",
    "register_verifier",
    "validate_namespace",
    "validate_role_name",
    "verify_manifest",
]
