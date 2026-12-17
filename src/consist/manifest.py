"""Layer-1 realization manifest model, canonical digest, serialization, and diffing.

This module is a strict Layer-1 leaf alongside ``consist.digest``:
- Zero imports from ``consist.models.*``, ``consist.core.*``, ``duckdb``,
  ``pyarrow``, ``pandas``, ``sqlalchemy``, ``sqlmodel``, or ``pydantic``.
"""

from __future__ import annotations

from collections import deque
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
import functools
import importlib.metadata
import json
import logging
import math
import os
from pathlib import Path
import re
import shutil
import socket
import tempfile
import time
from types import MappingProxyType
from typing import Any, Literal
from urllib.parse import unquote, urlsplit
from urllib.request import url2pathname
import uuid

from typing_extensions import Protocol, runtime_checkable

import consist.digest as consist_digest
from consist.digest import (
    DIGEST_DRIVERS,
    Digest,
    canonical_json_str,
    digest_bytes,
    get_digest_driver,
    is_non_portable_digest_scheme,
    is_shapefile_sidecar_filename,
    verify_digest,
)

from consist.location import _NON_PORTABLE_DIGEST_PREFIXES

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

NON_PORTABLE_DIGEST_PREFIXES: tuple[str, ...] = _NON_PORTABLE_DIGEST_PREFIXES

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
    if is_non_portable_digest_scheme(parsed.scheme):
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


def _atomic_write_text(path: str | Path, content: str) -> Path:
    """Write UTF-8 text atomically to ``path`` via a sibling temp file."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        dir=target.parent, prefix=f".{target.name}.", suffix=".tmp"
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(content)
        os.replace(tmp_name, target)
    except BaseException:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise
    return target


def _atomic_write_json(
    path: str | Path, payload: Mapping[str, Any], *, indent: int | None = 2
) -> Path:
    """Write ``payload`` atomically as deterministic UTF-8 JSON to ``path``."""
    serialized = json.dumps(
        payload,
        sort_keys=True,
        ensure_ascii=True,
        indent=indent,
        allow_nan=False,
    )
    return _atomic_write_text(path, f"{serialized}\n")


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
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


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
    _manifest_schema_ref: str | None = field(default=None, repr=False, compare=False)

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

    def __hash__(self) -> int:
        return hash(
            (
                self.kind,
                self.digest,
                self.role_class,
                self.derived_from,
                canonical_json_str(self.parameters, allow_nan=False),
                canonical_json_str(self.meta, allow_nan=False),
            )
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
            if entry._manifest_schema_ref != self.schema_ref:
                entry = replace(entry, _manifest_schema_ref=self.schema_ref)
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
            payload_json = canonical_json_str(
                self.canonical_payload(),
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
    if parsed.netloc and parsed.netloc.lower() != "localhost":
        return Path(f"//{parsed.netloc}{unquote(parsed.path)}")
    return Path(url2pathname(parsed.path))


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

    def __hash__(self) -> int:
        return hash(
            (
                self.locations_version,
                tuple((k, v) for k, v in sorted(self.locations.items())),
            )
        )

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


def _entry_expected_member(entry: ManifestEntry) -> str | None:
    """Return the expected container member/table declared on ``entry.parameters``, if any."""
    raw_member = entry.parameters.get("member")
    if isinstance(raw_member, str) and raw_member:
        return raw_member
    raw_sqlite = entry.parameters.get("sqlite_table")
    if isinstance(raw_sqlite, str) and raw_sqlite:
        return raw_sqlite
    return None


def _is_sqlite_file(path: Path) -> bool:
    """Return True if ``path`` exists as a regular file with a SQLite 3 header."""
    if not path.is_file():
        return False
    try:
        with path.open("rb") as fh:
            return fh.read(16) == b"SQLite format 3\x00"
    except OSError:
        return False


def _lookup_ordered_candidates(
    entry: ManifestEntry,
    *,
    location_index: LocationIndex | None,
    registry_client: RegistryClient | None,
    status: LocationStatus | Literal["all"] | None = "active",
) -> list[ByteLocationRecord]:
    if registry_client is not None:
        effective_status: LocationStatus | Literal["all"] | None = (
            "all" if status is None else status
        )
        candidates = registry_client.lookup_locations(
            entry.digest, status=effective_status
        )
    else:
        assert location_index is not None
        effective_loc_status = None if status == "all" else status
        candidates = location_index.lookup(entry.digest, status=effective_loc_status)
    return _filter_and_order_candidates(
        candidates, expected_member=_entry_expected_member(entry)
    )


def _filter_and_order_candidates(
    candidates: Iterable[ByteLocationRecord],
    *,
    expected_member: str | None,
) -> list[ByteLocationRecord]:
    """Filter candidate locations by expected member and prefer bundle-relative records."""
    eligible: list[ByteLocationRecord] = []
    for rec in candidates:
        if expected_member is not None and rec.member is not None:
            if rec.member != expected_member:
                continue
        eligible.append(rec)
    return sorted(
        eligible,
        key=lambda rec: (
            0 if (expected_member is not None and rec.member == expected_member) else 1,
            0 if "://" not in rec.uri else 1,
            rec.sort_key,
        ),
    )


def _resolve_builtin_verifier(
    role: str,
    entry: ManifestEntry,
    *,
    container_cache: dict[tuple[Path, str], tuple[bool, str | None]] | None = None,
) -> VerifierFn | None:
    """Return the Layer-1 built-in verifier if ``(entry.kind, scheme)`` is supported."""
    parsed_scheme = Digest.parse(entry.digest).scheme
    allowed_schemes = _BUILTIN_KIND_SCHEMES.get(entry.kind)
    is_store_scheme = False
    if allowed_schemes is None:
        from consist.object_drivers import get_object_driver

        obj_driver = get_object_driver(entry.kind)
        is_store_scheme = (
            obj_driver is not None
            and parsed_scheme in obj_driver.digest_schemes
            and get_digest_driver(parsed_scheme) is not None
        )
        if not is_store_scheme:
            return None
    elif parsed_scheme not in allowed_schemes or parsed_scheme not in DIGEST_DRIVERS:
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
                parsed_scheme not in _BYTE_LEVEL_SCHEMES
                or container_id == target_entry.digest
            ):
                cache_key = (path, container_id)
                if container_cache is not None and cache_key in container_cache:
                    cached_ok, _ = container_cache[cache_key]
                    if cached_ok:
                        return _build_receipt(
                            True,
                            {
                                "container_identity": container_id,
                                "verified_via": "container_identity",
                            },
                        )
                else:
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
                    if receipt.ok:
                        return receipt

        driver = (
            target_entry.kind
            if target_entry.kind in {"shapefile", "directory", "h5_table"}
            or is_store_scheme
            else None
        )
        expected_member = _entry_expected_member(target_entry)
        record_member = ctx.record.member if ctx.record is not None else None
        if (
            expected_member is not None
            and record_member is not None
            and record_member != expected_member
        ):
            return _build_receipt(
                False,
                {
                    "verified_via": "logical_digest",
                    "reason": "member_mismatch",
                    "expected_member": expected_member,
                    "actual_member": record_member,
                },
            )

        member = expected_member if expected_member is not None else record_member

        options: dict[str, Any] | None = None
        if target_entry.parameters:
            plain_params = _to_plain_json(target_entry.parameters)
            if isinstance(plain_params, dict):
                options = {
                    k: v
                    for k, v in plain_params.items()
                    if k not in _DISALLOWED_VERIFIER_OPTIONS
                } or None

        if (
            record_member is None
            and (
                target_entry.kind == "table"
                or (options is not None and "sqlite_table" in options)
            )
            and not _is_sqlite_file(path)
        ):
            if options is not None and "sqlite_table" in options:
                options.pop("sqlite_table", None)
                options = options or None
            if target_entry.kind == "table":
                member = None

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
    non_local_roles: tuple[str, ...] = ()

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


def _resolve_locations_source(
    locations: LocationIndex | Path | str | "RegistryClient",
    *,
    bundle_root: Path | str | None,
) -> tuple[LocationIndex | None, "RegistryClient | None", Path | None]:
    if isinstance(locations, (str, Path)):
        loc_path = Path(locations)
        location_index: LocationIndex | None = LocationIndex.load(loc_path)
        registry_client: RegistryClient | None = None
        resolved_root = (
            Path(bundle_root) if bundle_root is not None else loc_path.parent
        )
    elif isinstance(locations, LocationIndex):
        location_index = locations
        registry_client = None
        resolved_root = Path(bundle_root) if bundle_root is not None else None
    elif isinstance(locations, RegistryClient):
        location_index = None
        registry_client = locations
        resolved_root = Path(bundle_root) if bundle_root is not None else None
    else:
        raise ValueError(
            f"locations must be a LocationIndex, RegistryClient, or path to *.locations.json, got {type(locations).__name__}"
        )
    return (
        location_index,
        registry_client,
        resolved_root.resolve() if resolved_root is not None else None,
    )


def _resolve_role_filter(
    manifest: RealizationManifest,
    roles: Sequence[str] | None,
    *,
    caller: str,
) -> set[str] | None:
    if roles is None:
        return None
    if isinstance(roles, (str, bytes)):
        raise ValueError("roles must be a sequence of role names, not a string")
    requested = [validate_role_name(role) for role in roles]
    unknown = [role for role in requested if role not in manifest.entries]
    if unknown:
        raise ValueError(f"Unknown role(s) in {caller}(): {sorted(set(unknown))}")
    return set(requested)


def verify_manifest(
    manifest: RealizationManifest,
    locations: LocationIndex | Path | str | "RegistryClient",
    *,
    roles: Sequence[str] | None = None,
    role_classes: Sequence[str] | None = None,
    current_site: str | None = "local",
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

    location_index, registry_client, resolved_bundle_root = _resolve_locations_source(
        locations, bundle_root=bundle_root
    )
    role_filter = _resolve_role_filter(manifest, roles, caller="verify_manifest")

    role_class_filter: set[str] | None = None
    if role_classes is not None:
        if isinstance(role_classes, (str, bytes)):
            raise ValueError(
                "role_classes must be a sequence of role classes, not a string"
            )
        role_class_filter = set(role_classes)
        matched_any = any(
            (role_filter is None or role in role_filter)
            and entry.role_class in role_class_filter
            for role, entry in manifest.entries.items()
        )
        if not matched_any:
            raise ValueError(
                f"role_classes {sorted(role_class_filter)!r} matched 0 roles in manifest"
            )

    entry_point_map = _discover_entry_point_verifiers()
    loaded_entry_points: dict[str, VerifierFn | None] = {}
    entry_point_errors: dict[str, str] = {}
    container_cache: dict[tuple[Path, str], tuple[bool, str | None]] = {}

    checked_roles: list[str] = []
    missing_roles: list[str] = []
    non_local_roles: list[str] = []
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

        # Prefer member-matching and bundle-relative records first, then site-scoped file:// records.
        ordered_candidates = _lookup_ordered_candidates(
            entry,
            location_index=location_index,
            registry_client=registry_client,
            status="active",
        )

        last_failure_receipt: ValidationReceipt | None = None
        verified_receipt: ValidationReceipt | None = None
        saw_non_local_candidate = False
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

            if resolved is None:
                saw_non_local_candidate = True
                continue
            if not resolved.exists():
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
                last_failure_receipt = ValidationReceipt(
                    role=role,
                    kind=entry.kind,
                    digest=entry.digest,
                    lineage=lineage,
                    ok=False,
                    verifier="custom.verifier",
                    location_checked=rec.uri,
                    details={
                        "reason": "verifier_invalid_return",
                        "error": f"Verifier for {entry.kind!r} must return ValidationReceipt, got {type(receipt).__name__}",
                    },
                )
                continue
            if receipt.role != role or receipt.digest != entry.digest:
                last_failure_receipt = ValidationReceipt(
                    role=role,
                    kind=entry.kind,
                    digest=entry.digest,
                    lineage=lineage,
                    ok=False,
                    verifier=receipt.verifier,
                    location_checked=rec.uri,
                    details={
                        "reason": "verifier_mismatched_receipt",
                        "returned_role": receipt.role,
                        "returned_digest": receipt.digest,
                    },
                )
                continue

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
            if saw_non_local_candidate:
                non_local_roles.append(role)

    return ManifestVerificationReport(
        manifest_digest=manifest.canonical_digest,
        checked_roles=tuple(checked_roles),
        missing_roles=tuple(missing_roles),
        failed_roles=tuple(failed_roles),
        skipped_roles=tuple(skipped_roles),
        unverified_roles=tuple(unverified_roles),
        receipts=tuple(receipts),
        allow_unverified=allow_unverified,
        non_local_roles=tuple(non_local_roles),
    )


_ALLOWED_ALIAS_KEYS = frozenset(
    {
        "namespace",
        "alias",
        "target_digest",
        "reason",
        "assigned_by",
        "assigned_at",
        "revision",
        "previous_digest",
        "scenario",
        "meta",
        "role_classes",
        "entry_meta",
    }
)

_DEFAULT_EXPORT_ROLE_CLASSES: frozenset[str] = frozenset({"checkpoint", "summary"})


def encode_scheme_slug(scheme: str) -> str:
    """Encode a :class:`Digest` scheme into a reversible single-segment path slug (§5).

    Maps ``:`` -> ``~~``, ``/`` -> ``~s``, ``.`` -> ``~d``, and ``+`` -> ``~p``.
    """
    validated = Digest(scheme=scheme, hex="0" * 64).scheme
    return (
        validated.replace(":", "~~")
        .replace("/", "~s")
        .replace(".", "~d")
        .replace("+", "~p")
    )


_SLUG_UNESCAPE: dict[str, str] = {"~": ":", "s": "/", "d": ".", "p": "+"}
_SLUG_ESCAPE_RE = re.compile(r"~(.?)", re.DOTALL)


def decode_scheme_slug(slug: str) -> str:
    """Decode a scheme slug produced by :func:`encode_scheme_slug` back to a scheme."""
    if not isinstance(slug, str) or not slug:
        raise ValueError(f"Invalid scheme slug: {slug!r}")

    def _replace(match: re.Match[str]) -> str:
        code = match.group(1)
        if not code:
            raise ValueError(f"Truncated escape sequence in scheme slug: {slug!r}")
        decoded_char = _SLUG_UNESCAPE.get(code)
        if decoded_char is None:
            raise ValueError(f"Unknown escape '~{code}' in scheme slug: {slug!r}")
        return decoded_char

    decoded = _SLUG_ESCAPE_RE.sub(_replace, slug)
    validated = Digest(scheme=decoded, hex="0" * 64).scheme
    if encode_scheme_slug(validated) != slug:
        raise ValueError(f"Non-canonical scheme slug: {slug!r}")
    return validated


class AliasConflictError(ValueError):
    """Raised when a compare-and-swap alias promotion sees an unexpected digest."""


def _freeze_role_classes(
    role_classes: Mapping[str, str] | None,
) -> Mapping[str, str]:
    if role_classes is None:
        return _EMPTY_MAPPING
    if not isinstance(role_classes, Mapping):
        raise ValueError(
            f"role_classes must be a mapping or None, got {type(role_classes).__name__}"
        )
    validated: dict[str, str] = {}
    for role in sorted(role_classes):
        validated_role = validate_role_name(role)
        validated_class = _validate_non_empty_str(
            role_classes[role], field_name=f"role_classes[{role!r}]"
        )
        validated[validated_role] = validated_class
    return MappingProxyType(validated) if validated else _EMPTY_MAPPING


def _freeze_entry_meta(
    entry_meta: Mapping[str, Mapping[str, Any]] | None,
) -> Mapping[str, Mapping[str, Any]]:
    if entry_meta is None:
        return _EMPTY_MAPPING
    if not isinstance(entry_meta, Mapping):
        raise ValueError(
            f"entry_meta must be a mapping or None, got {type(entry_meta).__name__}"
        )
    validated: dict[str, Mapping[str, Any]] = {}
    for role, raw_meta in entry_meta.items():
        validated_role = validate_role_name(role)
        frozen = _freeze_json_mapping(raw_meta, field_name=f"entry_meta[{role!r}]")
        if frozen:
            validated[validated_role] = frozen
    return MappingProxyType(validated) if validated else _EMPTY_MAPPING


@dataclass(frozen=True, slots=True)
class AliasResolution:
    """Resolved registry alias pointer with promotion provenance and annotations."""

    namespace: str
    alias: str
    target_digest: str
    reason: str
    assigned_by: str | None = None
    assigned_at: str = field(default_factory=_utc_now_iso)
    revision: int = 1
    previous_digest: str | None = None
    scenario: str | None = None
    meta: Mapping[str, Any] = field(default_factory=lambda: _EMPTY_MAPPING)
    role_classes: Mapping[str, str] = field(default_factory=lambda: _EMPTY_MAPPING)
    entry_meta: Mapping[str, Mapping[str, Any]] = field(
        default_factory=lambda: _EMPTY_MAPPING
    )

    def __post_init__(self) -> None:
        object.__setattr__(self, "namespace", validate_namespace(self.namespace))
        object.__setattr__(self, "alias", validate_role_name(self.alias))
        object.__setattr__(
            self, "target_digest", _canonicalize_entry_digest(self.target_digest)
        )
        object.__setattr__(
            self,
            "reason",
            _validate_non_empty_str(self.reason, field_name="AliasResolution.reason"),
        )
        if self.assigned_by is not None:
            object.__setattr__(
                self,
                "assigned_by",
                _validate_non_empty_str(
                    self.assigned_by, field_name="AliasResolution.assigned_by"
                ),
            )
        parsed_assigned = _parse_iso_timestamp(
            self.assigned_at, field_name="AliasResolution.assigned_at"
        )
        object.__setattr__(self, "assigned_at", _format_utc_iso(parsed_assigned))
        if (
            isinstance(self.revision, bool)
            or not isinstance(self.revision, int)
            or self.revision < 1
        ):
            raise ValueError(
                f"AliasResolution.revision must be a positive integer, got {self.revision!r}"
            )
        if self.previous_digest is not None:
            object.__setattr__(
                self,
                "previous_digest",
                _canonicalize_entry_digest(self.previous_digest),
            )
        if self.scenario is not None and not isinstance(self.scenario, str):
            raise ValueError(
                f"AliasResolution.scenario must be a string or None, got {type(self.scenario).__name__}"
            )
        object.__setattr__(
            self, "meta", _freeze_json_mapping(self.meta, field_name="meta")
        )
        object.__setattr__(
            self, "role_classes", _freeze_role_classes(self.role_classes)
        )
        object.__setattr__(self, "entry_meta", _freeze_entry_meta(self.entry_meta))

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, AliasResolution):
            return NotImplemented
        return (
            self.namespace == other.namespace
            and self.alias == other.alias
            and self.target_digest == other.target_digest
            and self.reason == other.reason
            and self.assigned_by == other.assigned_by
            and self.assigned_at == other.assigned_at
            and self.revision == other.revision
            and self.previous_digest == other.previous_digest
            and self.scenario == other.scenario
            and _frozen_json_equal(self.meta, other.meta)
            and dict(self.role_classes) == dict(other.role_classes)
            and _frozen_json_equal(self.entry_meta, other.entry_meta)
        )

    def __hash__(self) -> int:
        return hash(
            (
                self.namespace,
                self.alias,
                self.target_digest,
                self.reason,
                self.assigned_by,
                self.assigned_at,
                self.revision,
                self.previous_digest,
                self.scenario,
                canonical_json_str(self.meta, allow_nan=False),
                tuple(sorted(self.role_classes.items())),
                canonical_json_str(self.entry_meta, allow_nan=False),
            )
        )

    def __reduce__(self) -> tuple[Any, ...]:
        return (AliasResolution.from_dict, (self.to_dict(),))

    def to_dict(self) -> dict[str, Any]:
        """Serialize this alias resolution to a plain JSON-compatible dictionary."""
        out: dict[str, Any] = {
            "namespace": self.namespace,
            "alias": self.alias,
            "target_digest": self.target_digest,
            "reason": self.reason,
            "assigned_at": self.assigned_at,
            "revision": self.revision,
        }
        if self.assigned_by is not None:
            out["assigned_by"] = self.assigned_by
        if self.previous_digest is not None:
            out["previous_digest"] = self.previous_digest
        if self.scenario is not None:
            out["scenario"] = self.scenario
        if self.meta:
            out["meta"] = _to_plain_json(self.meta)
        if self.role_classes:
            out["role_classes"] = dict(self.role_classes)
        if self.entry_meta:
            out["entry_meta"] = _to_plain_json(self.entry_meta)
        return out

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "AliasResolution":
        """Parse and strictly validate an :class:`AliasResolution` from a mapping."""
        _validate_mapping_keys(
            data,
            name="AliasResolution",
            allowed=_ALLOWED_ALIAS_KEYS,
            required=(
                "namespace",
                "alias",
                "target_digest",
                "reason",
                "assigned_at",
                "revision",
            ),
        )
        return cls(
            namespace=data["namespace"],
            alias=data["alias"],
            target_digest=data["target_digest"],
            reason=data["reason"],
            assigned_by=data.get("assigned_by"),
            assigned_at=data["assigned_at"],
            revision=data["revision"],
            previous_digest=data.get("previous_digest"),
            scenario=data.get("scenario"),
            meta=data.get("meta", _EMPTY_MAPPING),
            role_classes=data.get("role_classes", _EMPTY_MAPPING),
            entry_meta=data.get("entry_meta", _EMPTY_MAPPING),
        )


@runtime_checkable
class RegistryClient(Protocol):
    """Protocol for manifest, alias, byte-location, and validation-receipt registries."""

    def resolve_alias(
        self, namespace: str, alias: str, *, as_of: datetime | None = None
    ) -> AliasResolution | None: ...

    def promote_alias(
        self,
        namespace: str,
        alias: str,
        target_digest: str,
        *,
        reason: str,
        assigned_by: str | None = None,
        expected_current_digest: str | None = None,
        scenario: str | None = None,
        meta: Mapping[str, Any] | None = None,
        role_classes: Mapping[str, str] | None = None,
        entry_meta: Mapping[str, Mapping[str, Any]] | None = None,
    ) -> AliasResolution: ...

    def lookup_locations(
        self,
        identity: str,
        *,
        site: str | None = None,
        status: LocationStatus | Literal["all"] | None = "active",
    ) -> tuple[ByteLocationRecord, ...]: ...

    def register_location(self, record: ByteLocationRecord) -> None: ...

    def update_location_status(
        self,
        *,
        transfer_ref: str | None = None,
        identity: str | None = None,
        location_uri: str | None = None,
        site: str | None = None,
        new_status: LocationStatus,
    ) -> tuple[ByteLocationRecord, ...]: ...

    def get_manifest(self, manifest_digest: str) -> RealizationManifest | None: ...

    @staticmethod
    def _validate_receipts_against_manifest(
        receipts: Sequence[ValidationReceipt],
        manifest: RealizationManifest,
        manifest_digest: str,
    ) -> None:
        for rec_receipt in receipts:
            expected_entry = manifest.entries.get(rec_receipt.role)
            if expected_entry is None:
                raise ValueError(
                    f"Receipt role {rec_receipt.role!r} does not exist in manifest {manifest_digest!r}"
                )
            if rec_receipt.digest != expected_entry.digest:
                raise ValueError(
                    f"Receipt digest {rec_receipt.digest!r} for role {rec_receipt.role!r} does not match manifest entry digest {expected_entry.digest!r}"
                )

    def publish_manifest(
        self,
        manifest: RealizationManifest,
        *,
        locations: Sequence[ByteLocationRecord] = (),
        receipts: Sequence[ValidationReceipt] = (),
        alias: str | None = None,
        namespace: str | None = None,
        reason: str = "publish_manifest",
        assigned_by: str | None = None,
        expected_current_digest: str | None = None,
    ) -> str: ...

    def get_receipts(self, manifest_digest: str) -> tuple[ValidationReceipt, ...]: ...

    def publish_receipts(
        self,
        manifest_digest: str,
        receipts: Sequence[ValidationReceipt] | ReceiptSet,
    ) -> None: ...


def resolve_manifest(
    client: RegistryClient,
    namespace: str,
    alias: str,
    *,
    as_of: str | datetime | None = None,
) -> RealizationManifest | None:
    """Resolve ``namespace/alias`` and re-apply alias annotations onto the manifest."""
    if not isinstance(client, RegistryClient):
        raise ValueError(
            f"client must implement RegistryClient, got {type(client).__name__}"
        )
    parsed_as_of: datetime | None
    if as_of is None:
        parsed_as_of = None
    elif isinstance(as_of, str):
        parsed_as_of = _parse_iso_timestamp(as_of, field_name="resolve_manifest.as_of")
    elif isinstance(as_of, datetime):
        parsed_as_of = as_of
    else:
        raise ValueError(
            f"resolve_manifest.as_of must be an ISO-8601 string, datetime, or None, got {type(as_of).__name__}"
        )

    resolution = client.resolve_alias(namespace, alias, as_of=parsed_as_of)
    if resolution is None:
        return None
    manifest = client.get_manifest(resolution.target_digest)
    if manifest is None:
        return None

    annotated_entries = {
        role: (
            replace(
                entry,
                role_class=resolution.role_classes.get(role, entry.role_class),
                meta=resolution.entry_meta.get(role, entry.meta),
            )
            if role in resolution.role_classes or role in resolution.entry_meta
            else entry
        )
        for role, entry in manifest.entries.items()
    }
    return RealizationManifest(
        entries=annotated_entries,
        manifest_version=manifest.manifest_version,
        scenario=resolution.scenario
        if resolution.scenario is not None
        else manifest.scenario,
        schema_ref=manifest.schema_ref,
        meta=resolution.meta if resolution.meta else manifest.meta,
    )


def resolve_location_path(
    manifest: RealizationManifest,
    locations: LocationIndex | Path | str | RegistryClient,
    role: str,
    *,
    bundle_root: Path | str | None = None,
    current_site: str | None = None,
    status: LocationStatus | Literal["all"] | None = "active",
    must_exist: bool = True,
) -> Path | None:
    """Resolve ``role`` in ``manifest`` to a local :class:`Path` from ``locations``.

    Applies the same candidate filtering (matching ``member`` / ``sqlite_table``
    when declared, preferring bundle-relative records over ``file://`` records)
    and site/bundle-root resolution rules as :func:`verify_manifest` and
    :func:`export_bundle`.
    """
    if not isinstance(manifest, RealizationManifest):
        raise ValueError(
            f"manifest must be a RealizationManifest, got {type(manifest).__name__}"
        )
    if role not in manifest.entries:
        raise ValueError(f"Role {role!r} not found in manifest")

    entry = manifest.entries[role]
    location_index, registry_client, resolved_bundle_root = _resolve_locations_source(
        locations, bundle_root=bundle_root
    )
    ordered = _lookup_ordered_candidates(
        entry,
        location_index=location_index,
        registry_client=registry_client,
        status=status,
    )
    for rec in ordered:
        try:
            resolved = _resolve_location_path(
                rec,
                bundle_root=resolved_bundle_root,
                current_site=current_site,
                bundle_root_resolved=True,
            )
        except ValueError:
            continue
        if resolved is not None and (not must_exist or resolved.exists()):
            return resolved
    return None


def _read_lock_metadata(
    lock_path: Path,
) -> tuple[float | None, str | None, str | None]:
    content = lock_path.read_text(encoding="utf-8")
    ts: float | None = None
    token: str | None = None
    host: str | None = None
    for line in content.splitlines():
        if line.startswith("timestamp="):
            try:
                ts = float(line.split("=", 1)[1])
            except ValueError:
                pass
        elif line.startswith("token="):
            val = line.split("=", 1)[1].strip()
            if val:
                token = val
        elif line.startswith("host="):
            val = line.split("=", 1)[1].strip()
            if val:
                host = val
    return ts, token, host


def _inspect_stale_lock(
    lock_path: Path, *, stale_after_seconds: float
) -> tuple[bool, tuple[int, int] | None, str | None]:
    try:
        stat_result = lock_path.stat()
    except FileNotFoundError:
        return False, None, None
    key = (stat_result.st_dev, stat_result.st_ino)
    now = time.time()
    try:
        ts, token, host = _read_lock_metadata(lock_path)
    except OSError:
        return (now - stat_result.st_mtime) >= stale_after_seconds, key, None
    # Only compare the recorded wall-clock timestamp when written on this host;
    # across hosts, rely on filesystem mtime to avoid cross-host clock skew.
    if ts is not None and (host is None or host == socket.gethostname()):
        return (now - ts) >= stale_after_seconds, key, token
    return (now - stat_result.st_mtime) >= stale_after_seconds, key, token


@contextmanager
def _acquire_shard_lock(
    target_path: Path,
    *,
    timeout_seconds: float = 10.0,
    stale_after_seconds: float = 60.0,
) -> Iterator[None]:
    """Acquire a per-shard ``*.lock`` file atomically via ``O_CREAT | O_EXCL``."""
    lock_path = target_path.with_name(f"{target_path.name}.lock")
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    deadline = time.monotonic() + timeout_seconds
    token = uuid.uuid4().hex
    payload = (
        f"host={socket.gethostname()}\n"
        f"pid={os.getpid()}\n"
        f"timestamp={time.time():.6f}\n"
        f"token={token}\n"
    ).encode("utf-8")

    while True:
        try:
            fd = os.open(lock_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            try:
                os.write(fd, payload)
            finally:
                os.close(fd)
            break
        except FileExistsError:
            is_stale, observed_key, observed_token = _inspect_stale_lock(
                lock_path, stale_after_seconds=stale_after_seconds
            )
            if is_stale and observed_key is not None:
                try:
                    current_stat = os.stat(lock_path)
                    current_key = (current_stat.st_dev, current_stat.st_ino)
                    _, current_token, _ = _read_lock_metadata(lock_path)
                except FileNotFoundError:
                    continue
                except OSError:
                    current_key = None
                    current_token = None
                if current_key == observed_key and current_token == observed_token:
                    try:
                        lock_path.unlink()
                    except FileNotFoundError:
                        pass
                if time.monotonic() >= deadline:
                    raise TimeoutError(f"Timed out waiting for shard lock: {lock_path}")
                continue
            if time.monotonic() >= deadline:
                raise TimeoutError(f"Timed out waiting for shard lock: {lock_path}")
            time.sleep(0.01)

    try:
        yield
    finally:
        try:
            _, current_token, _ = _read_lock_metadata(lock_path)
            if current_token == token:
                lock_path.unlink()
        except (FileNotFoundError, OSError):
            pass


def _ensure_newer_observed_at(
    prev_observed_at: str | None, next_observed_at: str | None
) -> str | None:
    if prev_observed_at is None:
        return next_observed_at
    prev_dt = _observed_at_sort_key(prev_observed_at)
    if _observed_at_sort_key(next_observed_at) <= prev_dt:
        return _format_utc_iso(prev_dt + timedelta(microseconds=1))
    return next_observed_at


def _can_prefilter_json_str(value: str | None) -> bool:
    return (
        value is not None and value.isascii() and '"' not in value and "\\" not in value
    )


class DirectoryRegistryClient:
    """Filesystem-backed :class:`RegistryClient` using deterministic digest sharding.

    Layout under ``root``:
        - ``manifests/<scheme_slug>/<hex[:2]>/<hex>.manifest.json``
        - ``locations/<scheme_slug>/<hex[:2]>/<hex>.locations.json``
        - ``receipts/<scheme_slug>/<hex[:2]>/<hex>.receipts.json``
        - ``aliases/<namespace>/<alias>.json``

    Concurrency uses per-shard ``*.lock`` files created with ``O_CREAT | O_EXCL``
    and atomic ``os.replace`` writes. Note that on some legacy NFSv2/v3 mounts
    without reliable exclusive file creation semantics, ``O_EXCL`` locks are
    best-effort advisory locks only; shared-registry writes on those filesystems
    should be serialized or routed through a Git-backed client.
    """

    def __init__(
        self,
        root: Path | str,
        *,
        lock_timeout_seconds: float = 10.0,
        stale_lock_seconds: float = 60.0,
    ) -> None:
        self.root = Path(root)
        self.lock_timeout_seconds = float(lock_timeout_seconds)
        self.stale_lock_seconds = float(stale_lock_seconds)
        self._gitignore_ensured = False

    def _ensure_gitignore(self) -> None:
        if self._gitignore_ensured:
            return
        self.root.mkdir(parents=True, exist_ok=True)
        gitignore = self.root / ".gitignore"
        try:
            lines = gitignore.read_text(encoding="utf-8").splitlines()
        except FileNotFoundError:
            lines = []
        if "*.lock" not in lines:
            _atomic_write_text(gitignore, "\n".join([*lines, "*.lock"]) + "\n")
        self._gitignore_ensured = True

    def _shard_path(
        self,
        category: Literal["manifests", "locations", "receipts"],
        digest_value: str | Digest,
        *,
        require_manifest_scheme: bool = False,
    ) -> tuple[str, Path]:
        canonical = _canonicalize_entry_digest(digest_value)
        parsed = Digest.parse(canonical)
        if require_manifest_scheme and parsed.scheme != MANIFEST_DIGEST_SCHEME:
            raise ValueError(
                f"Expected manifest digest with scheme {MANIFEST_DIGEST_SCHEME!r}, got {canonical!r}"
            )
        slug = encode_scheme_slug(parsed.scheme)
        ext_map = {
            "manifests": "manifest.json",
            "locations": "locations.json",
            "receipts": "receipts.json",
        }
        path = (
            self.root
            / category
            / slug
            / parsed.hex[:2]
            / f"{parsed.hex}.{ext_map[category]}"
        )
        return canonical, path

    def _alias_path(self, namespace: str, alias: str) -> tuple[str, str, Path]:
        ns = validate_namespace(namespace)
        al = validate_role_name(alias)
        aliases_root = (self.root / "aliases").resolve()
        candidate = (aliases_root / ns / f"{al}.json").resolve()
        if not candidate.is_relative_to(aliases_root):
            raise ValueError(f"Alias path escapes registry aliases root: {ns}/{al}")
        return ns, al, self.root / "aliases" / ns / f"{al}.json"

    def resolve_alias(
        self, namespace: str, alias: str, *, as_of: datetime | None = None
    ) -> AliasResolution | None:
        if as_of is not None:
            raise NotImplementedError(
                "DirectoryRegistryClient stores only current alias pointers; as_of is not supported"
            )
        _, _, alias_path = self._alias_path(namespace, alias)
        if not alias_path.exists():
            return None
        return AliasResolution.from_dict(_load_strict_json(alias_path))

    def promote_alias(
        self,
        namespace: str,
        alias: str,
        target_digest: str,
        *,
        reason: str,
        assigned_by: str | None = None,
        expected_current_digest: str | None = None,
        scenario: str | None = None,
        meta: Mapping[str, Any] | None = None,
        role_classes: Mapping[str, str] | None = None,
        entry_meta: Mapping[str, Mapping[str, Any]] | None = None,
    ) -> AliasResolution:
        ns, al, alias_path = self._alias_path(namespace, alias)
        canonical_target = _canonicalize_entry_digest(target_digest)
        if Digest.parse(canonical_target).scheme != MANIFEST_DIGEST_SCHEME:
            raise ValueError(
                f"Alias target_digest must use scheme {MANIFEST_DIGEST_SCHEME!r}, got {canonical_target!r}"
            )
        validated_reason = _validate_non_empty_str(
            reason, field_name="promote_alias.reason"
        )
        canonical_expected = (
            _canonicalize_entry_digest(expected_current_digest)
            if expected_current_digest is not None
            else None
        )
        frozen_role_classes = _freeze_role_classes(role_classes)
        frozen_entry_meta = _freeze_entry_meta(entry_meta)
        if frozen_role_classes or frozen_entry_meta:
            target_manifest = self.get_manifest(canonical_target)
            if target_manifest is not None:
                for field_name, role_map in (
                    ("role_classes", frozen_role_classes),
                    ("entry_meta", frozen_entry_meta),
                ):
                    unknown_roles = [
                        role for role in role_map if role not in target_manifest.entries
                    ]
                    if unknown_roles:
                        raise ValueError(
                            f"{field_name} contains unknown role(s) not in manifest {canonical_target!r}: {sorted(unknown_roles)}"
                        )
        self._ensure_gitignore()

        with _acquire_shard_lock(
            alias_path,
            timeout_seconds=self.lock_timeout_seconds,
            stale_after_seconds=self.stale_lock_seconds,
        ):
            existing = (
                AliasResolution.from_dict(_load_strict_json(alias_path))
                if alias_path.exists()
                else None
            )
            if canonical_expected is not None:
                actual = existing.target_digest if existing is not None else None
                if actual != canonical_expected:
                    raise AliasConflictError(
                        f"Alias CAS mismatch for {ns}/{al}: expected {canonical_expected!r}, found {actual!r}"
                    )

            effective_scenario = scenario
            effective_meta: Mapping[str, Any] = _EMPTY_MAPPING if meta is None else meta
            effective_role_classes = frozen_role_classes
            effective_entry_meta = frozen_entry_meta
            if existing is not None and existing.target_digest == canonical_target:
                if scenario is None:
                    effective_scenario = existing.scenario
                if meta is None:
                    effective_meta = existing.meta
                if role_classes is None:
                    effective_role_classes = existing.role_classes
                if entry_meta is None:
                    effective_entry_meta = existing.entry_meta

            resolution = AliasResolution(
                namespace=ns,
                alias=al,
                target_digest=canonical_target,
                reason=validated_reason,
                assigned_by=assigned_by,
                revision=(existing.revision + 1) if existing is not None else 1,
                previous_digest=existing.target_digest
                if existing is not None
                else None,
                scenario=effective_scenario,
                meta=effective_meta,
                role_classes=effective_role_classes,
                entry_meta=effective_entry_meta,
            )
            _atomic_write_json(alias_path, resolution.to_dict())
            return resolution

    def lookup_locations(
        self,
        identity: str,
        *,
        site: str | None = None,
        status: LocationStatus | Literal["all"] | None = "active",
    ) -> tuple[ByteLocationRecord, ...]:
        if (
            status is not None
            and status != "all"
            and status not in VALID_LOCATION_STATUSES
        ):
            raise ValueError(
                f"Invalid location status {status!r}; expected one of {sorted(VALID_LOCATION_STATUSES)} or 'all'"
            )
        canonical_identity, loc_path = self._shard_path("locations", identity)
        if not loc_path.exists():
            return ()
        effective_status: str | None = None if status in (None, "all") else status
        return LocationIndex.load(loc_path).lookup(
            canonical_identity, site=site, status=effective_status
        )

    def _merge_locations_for_digest(
        self,
        digest_value: str,
        records: Sequence[ByteLocationRecord],
        *,
        ensure_newer_observed_at: bool = False,
        reactivate_evicted: bool = False,
    ) -> None:
        _, loc_path = self._shard_path("locations", digest_value)
        self._ensure_gitignore()

        with _acquire_shard_lock(
            loc_path,
            timeout_seconds=self.lock_timeout_seconds,
            stale_after_seconds=self.stale_lock_seconds,
        ):
            if loc_path.exists():
                existing_index = LocationIndex.load(loc_path)
                adjusted_records: list[ByteLocationRecord] = []
                if ensure_newer_observed_at or reactivate_evicted:
                    existing_by_key = {
                        rec.merge_key: rec for rec in existing_index.records()
                    }
                    now_iso = _utc_now_iso()
                    for rec in records:
                        prev = existing_by_key.get(rec.merge_key)
                        if prev is not None and (
                            ensure_newer_observed_at
                            or (
                                reactivate_evicted
                                and rec.status == "active"
                                and prev.status != "active"
                            )
                        ):
                            base_obs = (
                                now_iso
                                if (reactivate_evicted and prev.status != "active")
                                else rec.observed_at
                            )
                            bumped = _ensure_newer_observed_at(
                                prev.observed_at, base_obs
                            )
                            if bumped != rec.observed_at:
                                rec = replace(rec, observed_at=bumped)
                        adjusted_records.append(rec)
                else:
                    adjusted_records = list(records)
                updated = existing_index.merge(adjusted_records)
            else:
                updated = LocationIndex.from_records(records)
            updated.save(loc_path)

    @staticmethod
    def _validate_registry_location(record: ByteLocationRecord) -> None:
        if not isinstance(record, ByteLocationRecord):
            raise ValueError(
                f"Expected ByteLocationRecord, got {type(record).__name__}"
            )
        if "://" not in record.uri:
            raise ValueError(
                f"Shared registry ByteLocationRecord.uri must have a URI scheme, got bundle-relative path {record.uri!r}"
            )
        if record.site in ("local", "bundle"):
            raise ValueError(
                f"ByteLocationRecord with site={record.site!r} must not be written to a shared registry"
            )

    def register_location(self, record: ByteLocationRecord) -> None:
        self._validate_registry_location(record)
        implicit_ts = record.observed_at is None
        stamped = replace(record, observed_at=_utc_now_iso()) if implicit_ts else record
        self._merge_locations_for_digest(
            stamped.digest, (stamped,), ensure_newer_observed_at=implicit_ts
        )

    def update_location_status(
        self,
        *,
        transfer_ref: str | None = None,
        identity: str | None = None,
        location_uri: str | None = None,
        site: str | None = None,
        new_status: LocationStatus,
    ) -> tuple[ByteLocationRecord, ...]:
        if new_status not in VALID_LOCATION_STATUSES:
            raise ValueError(
                f"Invalid new_status {new_status!r}; expected one of {sorted(VALID_LOCATION_STATUSES)}"
            )
        validated_site = (
            _validate_non_empty_str(site, field_name="update_location_status.site")
            if site is not None
            else None
        )
        if (
            transfer_ref is None
            and identity is None
            and location_uri is None
            and validated_site is None
        ):
            raise ValueError(
                "update_location_status requires at least one of transfer_ref, identity, location_uri, or site"
            )

        canonical_identity: str | None = None
        shard_paths: list[Path]
        if identity is not None:
            canonical_identity, shard_path = self._shard_path("locations", identity)
            shard_paths = [shard_path] if shard_path.exists() else []
        else:
            locations_root = self.root / "locations"
            shard_paths = (
                sorted(locations_root.rglob("*.locations.json"))
                if locations_root.exists()
                else []
            )

        updated_records: list[ByteLocationRecord] = []
        now_iso = _utc_now_iso()

        for shard_path in shard_paths:
            if canonical_identity is None:
                try:
                    raw_text = shard_path.read_text(encoding="utf-8")
                except FileNotFoundError:
                    continue
                if (
                    transfer_ref is not None
                    and _can_prefilter_json_str(transfer_ref)
                    and transfer_ref not in raw_text
                ):
                    continue
                if (
                    location_uri is not None
                    and _can_prefilter_json_str(location_uri)
                    and location_uri not in raw_text
                ):
                    continue
                if (
                    validated_site is not None
                    and _can_prefilter_json_str(validated_site)
                    and validated_site not in raw_text
                ):
                    continue
            with _acquire_shard_lock(
                shard_path,
                timeout_seconds=self.lock_timeout_seconds,
                stale_after_seconds=self.stale_lock_seconds,
            ):
                if not shard_path.exists():
                    continue
                index = LocationIndex.load(shard_path)
                new_list: list[ByteLocationRecord] = []
                shard_changed = False
                for rec in index.records():
                    matches = (
                        (transfer_ref is None or rec.transfer_ref == transfer_ref)
                        and (location_uri is None or rec.uri == location_uri)
                        and (
                            canonical_identity is None
                            or rec.digest == canonical_identity
                        )
                        and (validated_site is None or rec.site == validated_site)
                    )
                    if matches:
                        next_obs = _ensure_newer_observed_at(rec.observed_at, now_iso)
                        updated_rec = replace(
                            rec, status=new_status, observed_at=next_obs
                        )
                        new_list.append(updated_rec)
                        updated_records.append(updated_rec)
                        shard_changed = True
                    else:
                        new_list.append(rec)
                if shard_changed:
                    LocationIndex.from_records(new_list).save(shard_path)

        return tuple(updated_records)

    def get_manifest(self, manifest_digest: str) -> RealizationManifest | None:
        canonical_digest, manifest_path = self._shard_path(
            "manifests", manifest_digest, require_manifest_scheme=True
        )
        if not manifest_path.exists():
            return None
        loaded = RealizationManifest.load(manifest_path)
        if loaded.canonical_digest != canonical_digest:
            raise ValueError(
                f"Corrupted manifest at {manifest_path}: expected digest {canonical_digest!r}, got {loaded.canonical_digest!r}"
            )
        return loaded

    @staticmethod
    def _validate_receipts_against_manifest(
        receipts: Sequence[ValidationReceipt],
        manifest: RealizationManifest,
        manifest_digest: str,
    ) -> None:
        for rec_receipt in receipts:
            expected_entry = manifest.entries.get(rec_receipt.role)
            if expected_entry is None:
                raise ValueError(
                    f"Receipt role {rec_receipt.role!r} does not exist in manifest {manifest_digest!r}"
                )
            if rec_receipt.digest != expected_entry.digest:
                raise ValueError(
                    f"Receipt digest {rec_receipt.digest!r} for role {rec_receipt.role!r} does not match manifest entry digest {expected_entry.digest!r}"
                )

    def publish_manifest(
        self,
        manifest: RealizationManifest,
        *,
        locations: Sequence[ByteLocationRecord] = (),
        receipts: Sequence[ValidationReceipt] = (),
        alias: str | None = None,
        namespace: str | None = None,
        reason: str = "publish_manifest",
        assigned_by: str | None = None,
        expected_current_digest: str | None = None,
    ) -> str:
        if not isinstance(manifest, RealizationManifest):
            raise ValueError(
                f"manifest must be a RealizationManifest, got {type(manifest).__name__}"
            )
        if (alias is None) != (namespace is None):
            raise ValueError("Both 'namespace' and 'alias' must be provided together")
        canonical_expected: str | None = None
        if alias is not None and namespace is not None:
            self._alias_path(namespace, alias)
            _validate_non_empty_str(reason, field_name="publish_manifest.reason")
            if expected_current_digest is not None:
                canonical_expected = _canonicalize_entry_digest(expected_current_digest)
                existing_alias = self.resolve_alias(namespace, alias)
                actual = (
                    existing_alias.target_digest if existing_alias is not None else None
                )
                if actual != canonical_expected:
                    raise AliasConflictError(
                        f"Alias CAS mismatch for {namespace}/{alias}: expected {canonical_expected!r}, found {actual!r}"
                    )

        validated_locations = tuple(locations)
        entry_digests = {entry.digest for entry in manifest.entries.values()}
        for rec in validated_locations:
            self._validate_registry_location(rec)
            if rec.digest not in entry_digests:
                raise ValueError(
                    f"Location digest {rec.digest!r} does not match any entry in manifest {manifest.canonical_digest!r}"
                )

        manifest_digest, manifest_path = self._shard_path(
            "manifests", manifest.canonical_digest, require_manifest_scheme=True
        )
        if isinstance(receipts, ReceiptSet):
            if receipts.manifest_digest != manifest_digest:
                raise ValueError(
                    f"ReceiptSet.manifest_digest {receipts.manifest_digest!r} does not match {manifest_digest!r}"
                )
            validated_receipt_set = receipts
        elif isinstance(receipts, Sequence) and not isinstance(receipts, (str, bytes)):
            validated_receipt_set = ReceiptSet(
                manifest_digest=manifest_digest, receipts=tuple(receipts)
            )
        else:
            raise ValueError(
                f"receipts must be a sequence of ValidationReceipt or ReceiptSet, got {type(receipts).__name__}"
            )
        self._validate_receipts_against_manifest(
            validated_receipt_set.receipts, manifest, manifest_digest
        )

        self._ensure_gitignore()

        with _acquire_shard_lock(
            manifest_path,
            timeout_seconds=self.lock_timeout_seconds,
            stale_after_seconds=self.stale_lock_seconds,
        ):
            if manifest_path.exists():
                existing = RealizationManifest.load(manifest_path)
                if existing.canonical_digest != manifest_digest:
                    raise ValueError(
                        f"Existing manifest at {manifest_path} has mismatched digest {existing.canonical_digest!r} != {manifest_digest!r}"
                    )
            else:
                _atomic_write_json(manifest_path, manifest.to_dict(identity_only=True))

        now_iso = _utc_now_iso()
        locations_by_digest: dict[str, list[ByteLocationRecord]] = {}
        needs_newer_digests: set[str] = set()
        for rec in validated_locations:
            if rec.observed_at is None:
                needs_newer_digests.add(rec.digest)
                stamped = replace(rec, observed_at=now_iso)
            else:
                stamped = rec
            locations_by_digest.setdefault(stamped.digest, []).append(stamped)
        for digest_value, recs in locations_by_digest.items():
            self._merge_locations_for_digest(
                digest_value,
                recs,
                ensure_newer_observed_at=digest_value in needs_newer_digests,
                reactivate_evicted=True,
            )

        if validated_receipt_set.receipts:
            self.publish_receipts(manifest_digest, validated_receipt_set)

        if alias is not None and namespace is not None:
            role_classes = {
                role: entry.role_class
                for role, entry in manifest.entries.items()
                if entry.role_class is not None
            }
            entry_meta = {
                role: entry.meta
                for role, entry in manifest.entries.items()
                if entry.meta
            }
            existing_alias = self.resolve_alias(namespace, alias)
            is_identical_alias = (
                existing_alias is not None
                and existing_alias.target_digest == manifest_digest
                and existing_alias.scenario == manifest.scenario
                and dict(existing_alias.meta) == dict(manifest.meta)
                and dict(existing_alias.role_classes) == role_classes
                and dict(existing_alias.entry_meta) == entry_meta
            )
            if not is_identical_alias:
                self.promote_alias(
                    namespace,
                    alias,
                    manifest_digest,
                    reason=reason,
                    assigned_by=assigned_by,
                    expected_current_digest=canonical_expected,
                    scenario=manifest.scenario,
                    meta=manifest.meta,
                    role_classes=role_classes or None,
                    entry_meta=entry_meta or None,
                )

        return manifest_digest

    def get_receipts(self, manifest_digest: str) -> tuple[ValidationReceipt, ...]:
        _, receipts_path = self._shard_path(
            "receipts", manifest_digest, require_manifest_scheme=True
        )
        if not receipts_path.exists():
            return ()
        return ReceiptSet.load(receipts_path).receipts

    def publish_receipts(
        self,
        manifest_digest: str,
        receipts: Sequence[ValidationReceipt] | ReceiptSet,
    ) -> None:
        canonical_digest, receipts_path = self._shard_path(
            "receipts", manifest_digest, require_manifest_scheme=True
        )
        if isinstance(receipts, ReceiptSet):
            if receipts.manifest_digest != canonical_digest:
                raise ValueError(
                    f"ReceiptSet.manifest_digest {receipts.manifest_digest!r} does not match {canonical_digest!r}"
                )
            incoming = receipts.receipts
        else:
            incoming = tuple(receipts)

        target_manifest = self.get_manifest(canonical_digest)
        if target_manifest is not None:
            self._validate_receipts_against_manifest(
                incoming, target_manifest, canonical_digest
            )

        self._ensure_gitignore()
        with _acquire_shard_lock(
            receipts_path,
            timeout_seconds=self.lock_timeout_seconds,
            stale_after_seconds=self.stale_lock_seconds,
        ):
            if receipts_path.exists():
                updated = ReceiptSet.load(receipts_path).merge(incoming)
            else:
                updated = ReceiptSet(
                    manifest_digest=canonical_digest, receipts=incoming
                )
            updated.save(receipts_path)


@dataclass(frozen=True, slots=True)
class ExportBundleResult:
    """Summary of files and sidecars written by :func:`export_bundle`."""

    bundle_root: Path
    manifest_path: Path
    locations_path: Path
    receipts_path: Path | None
    copied_roles: tuple[str, ...]
    retained_roles: tuple[str, ...]
    missing_roles: tuple[str, ...]
    verification_report: ManifestVerificationReport | None = None


_RESERVED_BUNDLE_SIDECARS: frozenset[str] = frozenset(
    {"manifest.json", "locations.json", "receipts.json"}
)


def _validate_bundle_rel_path(rel_path: str | Path, *, bundle_root: Path) -> Path:
    """Validate a bundle-relative destination path and guard against traversal."""
    raw = rel_path.as_posix() if isinstance(rel_path, Path) else str(rel_path)
    _validate_location_uri(raw)
    if "://" in raw:
        raise ValueError(
            f"export_bundle destination must be a bundle-relative path, got URI {raw!r}"
        )
    resolved_root = bundle_root.resolve()
    candidate = (resolved_root / raw).resolve()
    if not candidate.is_relative_to(resolved_root):
        raise ValueError(
            f"export_bundle destination {raw!r} escapes bundle_root {resolved_root}"
        )
    rel_norm = candidate.relative_to(resolved_root)
    if not rel_norm.parts or rel_norm.parts[0].lower() in _RESERVED_BUNDLE_SIDECARS:
        raise ValueError(
            f"export_bundle destination {raw!r} collides with reserved bundle sidecar or bundle root"
        )
    return rel_norm


def _default_bundle_rel_path(role: str, entry: ManifestEntry, src_name: str) -> Path:
    if entry.role_class == "checkpoint":
        return Path("checkpoints") / role / src_name
    if entry.role_class == "summary":
        return Path("outputs") / "summaries" / role / src_name
    return Path(role) / src_name


def _copy_or_hardlink_file(
    src: Path,
    dst: Path,
    *,
    copy_mode: Literal["hardlink_or_copy", "copy"],
    ensure_parent: bool = True,
) -> None:
    if ensure_parent:
        dst.parent.mkdir(parents=True, exist_ok=True)
    if dst.is_dir() and not dst.is_symlink():
        shutil.rmtree(dst)
    elif dst.exists() or dst.is_symlink():
        if not dst.is_symlink() and dst.resolve() == src.resolve():
            return
        dst.unlink()
    if copy_mode == "hardlink_or_copy":
        try:
            os.link(src, dst)
            return
        except OSError:
            pass
    shutil.copy2(src, dst)


def _stage_bundle_path(
    src: Path,
    dst: Path,
    *,
    copy_mode: Literal["hardlink_or_copy", "copy"],
    is_shapefile: bool = False,
) -> tuple[int, list[Path]]:
    """Stage ``src`` (file, shapefile bundle, or directory) to ``dst`` without symlinks."""
    if src.is_dir():
        dst.parent.mkdir(parents=True, exist_ok=True)
        stage_dir = Path(
            tempfile.mkdtemp(prefix=f".{dst.name}.staging-", dir=dst.parent)
        )
        total_bytes = 0
        try:
            visited_dirs: set[tuple[int, int]] = set()
            for root_dir, _, filenames in os.walk(src, followlinks=True):
                st = os.stat(root_dir)
                dir_key = (st.st_dev, st.st_ino)
                if dir_key in visited_dirs:
                    raise ValueError(
                        f"Cyclic directory symlink detected while staging {src}: {root_dir}"
                    )
                visited_dirs.add(dir_key)
                rel_dir = Path(root_dir).relative_to(src)
                dst_dir = stage_dir / rel_dir
                dst_dir.mkdir(parents=True, exist_ok=True)
                for filename in filenames:
                    src_file = Path(root_dir) / filename
                    dst_file = dst_dir / filename
                    _copy_or_hardlink_file(
                        src_file, dst_file, copy_mode=copy_mode, ensure_parent=False
                    )
                    total_bytes += dst_file.stat().st_size

            if dst.is_symlink() or dst.is_file():
                dst.unlink()
            elif dst.is_dir():
                shutil.rmtree(dst)
            stage_dir.rename(dst)
        except Exception:
            shutil.rmtree(stage_dir, ignore_errors=True)
            raise
        return total_bytes, [dst]

    if is_shapefile and src.is_file() and src.suffix.lower() == ".shp":
        _copy_or_hardlink_file(src, dst, copy_mode=copy_mode)
        total_bytes = dst.stat().st_size
        created_paths = [dst]
        stem = src.stem
        with os.scandir(src.parent) as scan:
            for entry in sorted(scan, key=lambda item: item.name):
                if entry.name == src.name or not is_shapefile_sidecar_filename(
                    entry.name, stem
                ):
                    continue
                if entry.is_file():
                    sidecar_src = Path(entry.path)
                    sidecar_dst = dst.parent / entry.name
                    _copy_or_hardlink_file(
                        sidecar_src,
                        sidecar_dst,
                        copy_mode=copy_mode,
                        ensure_parent=False,
                    )
                    total_bytes += sidecar_dst.stat().st_size
                    created_paths.append(sidecar_dst)
        return total_bytes, created_paths

    _copy_or_hardlink_file(src, dst, copy_mode=copy_mode)
    return dst.stat().st_size, [dst]


def export_bundle(
    manifest: RealizationManifest,
    locations: LocationIndex | Path | str | RegistryClient,
    bundle_root: Path | str,
    *,
    roles: Sequence[str] | None = None,
    include_role_classes: Sequence[str] | None = None,
    role_layout: Mapping[str, str | Path]
    | Callable[[str, ManifestEntry], str | Path]
    | None = None,
    copy_mode: Literal["hardlink_or_copy", "copy"] = "hardlink_or_copy",
    current_site: str | None = None,
    source_bundle_root: Path | str | None = None,
    receipts: ReceiptSet | Sequence[ValidationReceipt] | Path | str | None = None,
    strict: bool = True,
    verify: bool = True,
    store_policy: Literal["error", "retain_reference", "exclude"] = "error",
) -> ExportBundleResult:
    """Package a portable manifest bundle under ``bundle_root`` with bundle-relative locations.

    Only ``copy_mode="hardlink_or_copy"`` and ``copy_mode="copy"`` are supported
    (symlinks are disallowed).

    Store-backed roles are never copied by ``export_bundle``:
    - ``store_policy="error"`` (default) raises if any selected role is store-backed.
    - ``store_policy="retain_reference"`` retains active store locations without
      copying store bytes into ``bundle_root``. It emits a bundle-relative URI
      (``site="bundle"``) only when the store is already materialized under
      ``bundle_root``; otherwise it retains a ``file://`` (or remote) reference
      pointing to the source store location.
    - ``store_policy="exclude"`` omits local store references while retaining
      non-local URIs.
    """
    if not isinstance(manifest, RealizationManifest):
        raise ValueError(
            f"manifest must be a RealizationManifest, got {type(manifest).__name__}"
        )
    if copy_mode not in ("hardlink_or_copy", "copy"):
        raise ValueError(
            f"Unsupported copy_mode {copy_mode!r}; expected 'hardlink_or_copy' or 'copy'"
        )
    if store_policy not in ("error", "retain_reference", "exclude"):
        raise ValueError(f"Unsupported store_policy {store_policy!r}")
    if (
        role_layout is not None
        and not isinstance(role_layout, Mapping)
        and not callable(role_layout)
    ):
        raise ValueError(
            f"role_layout must be a Mapping, callable, or None, got {type(role_layout).__name__}"
        )

    receipt_set: ReceiptSet | None = None
    if receipts is not None:
        if isinstance(receipts, (str, Path)):
            receipt_set = ReceiptSet.load(receipts)
        elif isinstance(receipts, ReceiptSet):
            receipt_set = receipts
        elif isinstance(receipts, Sequence) and not isinstance(receipts, (str, bytes)):
            receipt_set = ReceiptSet(
                manifest_digest=manifest.canonical_digest, receipts=tuple(receipts)
            )
        else:
            raise ValueError(
                f"receipts must be a ReceiptSet, sequence of ValidationReceipt, path, or None, got {type(receipts).__name__}"
            )
        if receipt_set.manifest_digest != manifest.canonical_digest:
            raise ValueError(
                f"ReceiptSet.manifest_digest {receipt_set.manifest_digest!r} does not match manifest {manifest.canonical_digest!r}"
            )

    location_index, registry_client, resolved_source_root = _resolve_locations_source(
        locations, bundle_root=source_bundle_root
    )
    role_filter = _resolve_role_filter(manifest, roles, caller="export_bundle")
    target_role_set = (
        role_filter if role_filter is not None else set(manifest.entries.keys())
    )

    if include_role_classes is not None:
        if isinstance(include_role_classes, (str, bytes)):
            raise ValueError(
                "include_role_classes must be a sequence of role classes, not a string"
            )
        allowed_classes: set[str] | frozenset[str] | None = set(include_role_classes)
    elif roles is None and any(
        entry.role_class is not None for entry in manifest.entries.values()
    ):
        allowed_classes = _DEFAULT_EXPORT_ROLE_CLASSES
    else:
        allowed_classes = None

    copied_role_set = (
        {
            role
            for role in target_role_set
            if manifest.entries[role].role_class in allowed_classes
        }
        if allowed_classes is not None
        else set(target_role_set)
    )
    from consist.object_drivers import is_store_driver

    store_roles = sorted(
        role for role in copied_role_set if is_store_driver(manifest.entries[role].kind)
    )
    if store_roles and store_policy == "error":
        raise ValueError(
            f"export_bundle cannot copy store-backed role(s) {store_roles!r}; "
            "exclude store roles via roles= or include_role_classes=."
        )
    if include_role_classes is not None and not copied_role_set:
        assert allowed_classes is not None
        raise ValueError(
            f"include_role_classes {sorted(allowed_classes)!r} matched 0 targeted roles"
        )
    if store_policy != "error":
        copied_role_set.difference_update(store_roles)
    if include_role_classes is None and roles is None and allowed_classes is not None:
        unlabeled_roles = sorted(
            role
            for role in target_role_set
            if manifest.entries[role].role_class is None
        )
        if unlabeled_roles:
            if strict:
                raise ValueError(
                    f"Mixed role_class labelling in manifest with strict=True: "
                    f"unlabeled role(s) {unlabeled_roles!r} would be excluded by default "
                    f"role_class filter; assign role_class or pass roles / include_role_classes"
                )
            logging.warning(
                "[Consist Warning] Mixed role_class labelling in export_bundle: "
                "unlabeled role(s) %r excluded by default role_class filter.",
                unlabeled_roles,
            )

    dest_root = Path(bundle_root)
    resolved_dest_root = dest_root.resolve()

    bundle_records: list[ByteLocationRecord] = []
    copied_roles: list[str] = []
    retained_roles: list[str] = []
    missing_roles: list[str] = []
    retained_store_roles: list[str] = []
    local_store_roles: set[str] = set()
    retained_store_paths: list[tuple[str, Path]] = []
    seen_dest_parts: list[tuple[tuple[str, ...], str, Path]] = []
    staged_plan: list[
        tuple[
            str,
            ManifestEntry,
            ByteLocationRecord,
            Path,
            Path,
            list[ByteLocationRecord],
        ]
    ] = []

    def _lookup_all(digest_value: str) -> tuple[ByteLocationRecord, ...]:
        if registry_client is not None:
            return registry_client.lookup_locations(digest_value, status="all")
        assert location_index is not None
        return location_index.lookup(digest_value, status=None)

    for role, entry in sorted(manifest.entries.items()):
        all_records = _lookup_all(entry.digest)
        if role in store_roles and store_policy == "retain_reference":
            retained_roles.append(role)
            retained_store_roles.append(role)
            for rec in all_records:
                if rec.status != "active":
                    continue
                path = _resolve_location_path(
                    rec,
                    bundle_root=resolved_source_root,
                    current_site=current_site,
                    bundle_root_resolved=True,
                )
                if path is not None:
                    expected_member = _entry_expected_member(entry)
                    if (
                        rec.member is None
                        or expected_member is None
                        or rec.member == expected_member
                    ):
                        local_store_roles.add(role)
                    resolved_path = path.resolve()
                    retained_store_paths.append((role, resolved_path))
                    if (
                        resolved_path.is_relative_to(resolved_dest_root)
                        and resolved_path != resolved_dest_root
                    ):
                        rec = replace(
                            rec,
                            uri=resolved_path.relative_to(
                                resolved_dest_root
                            ).as_posix(),
                            site="bundle",
                        )
                    elif "://" not in rec.uri:
                        rec = replace(
                            rec,
                            uri=resolved_path.as_uri(),
                            site=current_site or "local",
                        )
                elif "://" not in rec.uri:
                    raise ValueError(
                        f"Cannot retain relative store location {rec.uri!r} without source_bundle_root"
                    )
                bundle_records.append(rec)
            continue
        retained_uris = [
            rec for rec in all_records if "://" in rec.uri and rec.site != "local"
        ]
        remote_or_archive = [
            rec for rec in retained_uris if urlsplit(rec.uri).scheme.lower() != "file"
        ]

        if role not in copied_role_set:
            retained_roles.append(role)
            bundle_records.extend(retained_uris)
            continue

        active_candidates = _filter_and_order_candidates(
            (rec for rec in all_records if rec.status == "active"),
            expected_member=_entry_expected_member(entry),
        )
        matched_record: ByteLocationRecord | None = None
        matched_path: Path | None = None
        for rec in active_candidates:
            try:
                candidate = _resolve_location_path(
                    rec,
                    bundle_root=resolved_source_root,
                    current_site=current_site,
                    bundle_root_resolved=True,
                )
            except ValueError:
                continue
            if candidate is not None and candidate.exists():
                matched_record = rec
                matched_path = candidate
                break

        if matched_record is None or matched_path is None:
            if strict:
                raise FileNotFoundError(
                    f"No accessible local source found for role {role!r} ({entry.digest})"
                )
            missing_roles.append(role)
            bundle_records.extend(remote_or_archive)
            continue

        raw_rel: str | Path
        if role_layout is None:
            raw_rel = _default_bundle_rel_path(role, entry, matched_path.name)
        elif isinstance(role_layout, Mapping):
            raw_rel = role_layout.get(
                role, _default_bundle_rel_path(role, entry, matched_path.name)
            )
        else:
            raw_rel = role_layout(role, entry)

        rel_dest = _validate_bundle_rel_path(raw_rel, bundle_root=resolved_dest_root)
        norm_parts = tuple(part.lower() for part in rel_dest.parts)
        resolved_matched_path = matched_path.resolve()
        for prev_parts, prev_role, prev_src in seen_dest_parts:
            if norm_parts == prev_parts:
                if resolved_matched_path == prev_src:
                    continue
                raise ValueError(
                    f"Duplicate export_bundle destination {rel_dest.as_posix()!r} for role {role!r} "
                    f"(already assigned to {prev_role!r})"
                )
            min_len = min(len(norm_parts), len(prev_parts))
            if norm_parts[:min_len] == prev_parts[:min_len]:
                raise ValueError(
                    f"Conflicting export_bundle destination {rel_dest.as_posix()!r} for role {role!r}: "
                    f"prefix collision with {prev_role!r}"
                )
        seen_dest_parts.append((norm_parts, role, resolved_matched_path))
        staged_plan.append(
            (role, entry, matched_record, matched_path, rel_dest, remote_or_archive)
        )

    destinations = [
        ("bundle sidecar", (resolved_dest_root / name).resolve())
        for name in _RESERVED_BUNDLE_SIDECARS
    ]
    for role, entry, _, source, rel_dest, _ in staged_plan:
        destination = resolved_dest_root / rel_dest
        destinations.append((f"role {role!r}", destination))
        if (
            entry.kind == "shapefile"
            and source.is_file()
            and source.suffix.lower() == ".shp"
        ):
            with os.scandir(source.parent) as scan:
                destinations.extend(
                    (f"role {role!r}", (destination.parent / item.name).resolve())
                    for item in scan
                    if item.is_file()
                    and item.name != source.name
                    and is_shapefile_sidecar_filename(item.name, source.stem)
                )
    for description, destination in destinations:
        for store_role, store_path in retained_store_paths:
            if destination.is_relative_to(store_path) or store_path.is_relative_to(
                destination
            ):
                raise ValueError(
                    f"export_bundle destination for {description} overlaps retained "
                    f"store role {store_role!r}"
                )

    dest_existed = dest_root.exists()
    dest_root.mkdir(parents=True, exist_ok=True)
    staged_dests: dict[Path, int] = {}
    staged_created_paths: list[Path] = []
    for (
        role,
        entry,
        matched_record,
        matched_path,
        rel_dest,
        remote_or_archive,
    ) in staged_plan:
        dst_path = resolved_dest_root / rel_dest
        if dst_path in staged_dests:
            size_bytes = staged_dests[dst_path]
        else:
            size_bytes, created = _stage_bundle_path(
                matched_path,
                dst_path,
                copy_mode=copy_mode,
                is_shapefile=(entry.kind == "shapefile"),
            )
            staged_dests[dst_path] = size_bytes
            staged_created_paths.extend(created)

        bundle_records.append(
            ByteLocationRecord(
                digest=entry.digest,
                uri=rel_dest.as_posix(),
                site="bundle",
                status="active",
                container_identity=matched_record.container_identity,
                member=matched_record.member,
                size_bytes=size_bytes,
                observed_at=_utc_now_iso(),
            )
        )
        bundle_records.extend(remote_or_archive)
        copied_roles.append(role)

    manifest_path = manifest.save(dest_root / "manifest.json")
    locations_path = LocationIndex.from_records(bundle_records).save(
        dest_root / "locations.json"
    )

    verification_report: ManifestVerificationReport | None = None
    if verify and (copied_roles or retained_store_roles):
        verification_report = verify_manifest(
            manifest,
            locations_path,
            roles=[*copied_roles, *retained_store_roles],
            bundle_root=dest_root,
            current_site=current_site,
            allow_unverified=True,
        )
        remote_stores = (
            set(verification_report.non_local_roles)
            & set(retained_store_roles) - local_store_roles
        )
        if remote_stores:
            verification_report = replace(
                verification_report,
                missing_roles=tuple(
                    role
                    for role in verification_report.missing_roles
                    if role not in remote_stores
                ),
                skipped_roles=tuple(
                    sorted(set(verification_report.skipped_roles) | remote_stores)
                ),
            )
        if not verification_report.ok:
            if not dest_existed:
                shutil.rmtree(dest_root, ignore_errors=True)
            else:
                for created_path in (
                    manifest_path,
                    locations_path,
                    *staged_created_paths,
                ):
                    try:
                        if created_path.is_dir() and not created_path.is_symlink():
                            shutil.rmtree(created_path, ignore_errors=True)
                        else:
                            created_path.unlink(missing_ok=True)
                        parent = created_path.parent
                        while parent != resolved_dest_root and parent.is_relative_to(
                            resolved_dest_root
                        ):
                            try:
                                parent.rmdir()
                            except OSError:
                                break
                            parent = parent.parent
                    except OSError:
                        pass
            raise ValueError(
                f"Exported bundle verification failed for manifest {manifest.canonical_digest!r}: "
                f"failed_roles={list(verification_report.failed_roles)}, missing_roles={list(verification_report.missing_roles)}"
            )

    if verification_report is not None and verification_report.receipts:
        if receipt_set is None:
            receipt_set = verification_report.to_receipt_set()
        else:
            receipt_set = receipt_set.merge(verification_report.receipts)

    receipts_path = (
        receipt_set.save(dest_root / "receipts.json")
        if receipt_set is not None
        else None
    )

    return ExportBundleResult(
        bundle_root=dest_root,
        manifest_path=manifest_path,
        locations_path=locations_path,
        receipts_path=receipts_path,
        copied_roles=tuple(copied_roles),
        retained_roles=tuple(retained_roles),
        missing_roles=tuple(missing_roles),
        verification_report=verification_report,
    )


def manifest_entry_token(entry: ManifestEntry) -> str:
    """Compute the canonical per-role input identity token for a :class:`ManifestEntry`.

    Incorporates ``(entry.kind, entry.digest, entry.parameters)`` while
    intentionally excluding container-only ``sqlite_table`` and manifest-internal
    ``derived_from``, ``role_class``, and ``meta``. When ``entry.kind`` matches
    the canonical kind for ``entry.digest`` and there are no non-container
    parameters, returns ``entry.digest`` directly so ``Artifact`` and
    ``ManifestEntry`` inputs with identical content share a cache hit.
    """
    filtered_params: Any = None
    if entry.parameters:
        plain_params = _to_plain_json(entry.parameters)
        if isinstance(plain_params, dict):
            non_container = {
                k: v for k, v in plain_params.items() if k != "sqlite_table"
            }
            if non_container:
                filtered_params = non_container
        else:
            filtered_params = plain_params

    if filtered_params is None and entry.kind == manifest_entry_kind_for_digest(
        entry.digest
    ):
        return entry.digest

    payload: dict[str, Any] = {
        "kind": entry.kind,
        "digest": entry.digest,
    }
    if filtered_params is not None:
        payload["parameters"] = filtered_params
    return f"manifest_entry_v1:{canonical_json_str(payload, allow_nan=False)}"


_SCHEME_TO_DEFAULT_KIND: Mapping[str, str] = {
    "sha256:file": "file",
    "dir_manifest_v1:sha256": "directory",
    "ctd2:sha256": "table",
    "ctd1:sha256": "table",
    "h5_fixed_v1:sha256": "h5_table",
    "h5_dataset_v1:sha256": "h5_dataset",
    "logical_matrices_canonical_v1:sha256": "logical_matrices",
    "logical_matrices_f32_v1:sha256": "logical_matrices",
    "output_set_v1:sha256": "output_set",
}


def manifest_entry_kind_for_digest(
    digest: str | Digest, *, driver: str | None = None
) -> str:
    """Infer a :class:`ManifestEntry` ``kind`` from a canonical digest and optional driver."""
    parsed = Digest.parse(digest)
    if driver == "shapefile" and parsed.scheme in {
        "sha256:file",
        "dir_manifest_v1:sha256",
    }:
        return "shapefile"
    mapped = _SCHEME_TO_DEFAULT_KIND.get(parsed.scheme)
    if mapped is not None:
        return mapped
    if driver is not None and driver.strip():
        return driver.strip()
    return "file"


__all__ = [
    "LOCATIONS_VERSION",
    "MANIFEST_DIGEST_SCHEME",
    "MANIFEST_VERSION",
    "NON_PORTABLE_DIGEST_PREFIXES",
    "RECEIPTS_VERSION",
    "VALID_LOCATION_STATUSES",
    "VALID_RECEIPT_LINEAGES",
    "VERIFIER_ENTRY_POINT_GROUP",
    "AliasConflictError",
    "AliasResolution",
    "ByteLocationRecord",
    "DirectoryRegistryClient",
    "ExportBundleResult",
    "LocationIndex",
    "LocationStatus",
    "ManifestDiff",
    "ManifestEntry",
    "ManifestVerificationReport",
    "RealizationManifest",
    "ReceiptLineage",
    "ReceiptSet",
    "RegistryClient",
    "ValidationReceipt",
    "VerificationContext",
    "VerifierFn",
    "decode_scheme_slug",
    "diff_manifests",
    "encode_scheme_slug",
    "export_bundle",
    "manifest_entry_kind_for_digest",
    "manifest_entry_token",
    "register_verifier",
    "resolve_location_path",
    "resolve_manifest",
    "validate_namespace",
    "validate_role_name",
    "verify_manifest",
]
