"""Layer-1 object/store driver registry and lazy ``consist.drivers`` entry-point loader."""

from __future__ import annotations

import builtins
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
import importlib.metadata
import inspect
import logging
from pathlib import Path
import threading
from types import MappingProxyType
from typing import Any, Optional
from typing_extensions import Protocol, runtime_checkable

import consist.digest as _digest_mod
from consist.digest import (
    Digest,
    is_digest_cache_bypassed,
    is_digest_scheme_registered,
    register_digest_driver,
    unregister_digest_driver,
    validate_digest_scheme,
)

logger = logging.getLogger(__name__)

OBJECT_DRIVER_PROTOCOL_VERSION = 1
DRIVER_ENTRY_POINT_GROUP = "consist.drivers"

_BUILTIN_NON_STORE_DRIVERS = frozenset(
    {
        "parquet",
        "csv",
        "gtfs",
        "zarr",
        "netcdf",
        "openmatrix",
        "geojson",
        "geoparquet",
        "shapefile",
        "geopackage",
        "json",
        "h5_table",
        "h5",
        "hdf5",
        "other",
        "directory",
        "file",
        "artifact_set",
        "output_set",
        "unknown",
    }
)
_BUILTIN_TYPE_NAMES = frozenset(vars(builtins).keys())


@dataclass(frozen=True, slots=True)
class ArtifactStorageCapabilities:
    """Policy capabilities derived from an artifact's or driver's storage kind."""

    is_store_layout: bool
    uses_directory_layout_heuristics: bool
    supports_byte_copy_lifecycle: bool
    always_validate_on_cache_hit: bool


_DEFAULT_FILE_CAPABILITIES = ArtifactStorageCapabilities(
    is_store_layout=False,
    uses_directory_layout_heuristics=True,
    supports_byte_copy_lifecycle=True,
    always_validate_on_cache_hit=False,
)

_STORE_CAPABILITIES = ArtifactStorageCapabilities(
    is_store_layout=True,
    uses_directory_layout_heuristics=False,
    supports_byte_copy_lifecycle=False,
    always_validate_on_cache_hit=True,
)


@runtime_checkable
class ObjectDriver(Protocol):
    """Protocol implemented by external object/store drivers (e.g. ``PopDeltaDriver``)."""

    name: str
    protocol_version: int
    storage_kind: str
    digest_schemes: tuple[str, ...]
    supported_types: tuple[type[Any], ...]

    def load(
        self,
        path: Path | str,
        *,
        member: str | None = None,
        target_type: Any = None,
        **kwargs: Any,
    ) -> Any: ...

    def digest(
        self,
        path: Path | str,
        *,
        member: str | None = None,
        verify: bool = False,
    ) -> str: ...


_OBJECT_DRIVERS: dict[str, ObjectDriver] = {}
OBJECT_DRIVERS: Mapping[str, ObjectDriver] = MappingProxyType(_OBJECT_DRIVERS)
_SUPPORTED_TYPES_TUPLE: tuple[type[Any], ...] = ()
_LOAD_SIGNATURES: dict[tuple[str, type[Any]], tuple[frozenset[str], bool]] = {}
_REGISTRY_GENERATION = 0
_ENTRY_POINTS_LOADED = False
_REGISTRY_LOCK = threading.RLock()
_PLUGIN_LOAD_LOCK = threading.RLock()


def _rebuild_supported_types() -> None:
    global _SUPPORTED_TYPES_TUPLE
    seen: list[type[Any]] = []
    for drv in _OBJECT_DRIVERS.values():
        for supported in drv.supported_types:
            if isinstance(supported, type) and supported not in seen:
                seen.append(supported)
    _SUPPORTED_TYPES_TUPLE = tuple(seen)


def _inspect_load_signature(driver: ObjectDriver) -> tuple[frozenset[str], bool]:
    sig = inspect.signature(driver.load)
    accepts_var_kw = any(
        p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
    )
    param_names = frozenset(
        name
        for name, p in sig.parameters.items()
        if p.kind
        in (
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
            inspect.Parameter.KEYWORD_ONLY,
        )
    )
    return param_names, accepts_var_kw


def _make_digest_fn(driver: ObjectDriver, scheme: str):
    def _driver_digest(
        path: Path | None,
        member: str | None,
        options: Mapping[str, Any] | None,
    ) -> Digest:
        del options
        if path is None:
            raise ValueError(f"Store digest scheme {scheme!r} requires a store path.")
        raw = driver.digest(
            path,
            member=member,
            verify=is_digest_cache_bypassed(),
        )
        parsed = Digest.parse(raw)
        if parsed.scheme != scheme:
            raise ValueError(
                f"Driver {driver.name!r} returned digest scheme {parsed.scheme!r}, "
                f"expected {scheme!r}."
            )
        return parsed

    return _driver_digest


def register_object_driver(
    driver: ObjectDriver,
    *,
    overwrite: bool = False,
) -> None:
    """Register an ``ObjectDriver`` along with its digest schemes and supported types."""
    if not isinstance(driver, ObjectDriver):
        raise TypeError(
            f"Driver {driver!r} does not satisfy the ObjectDriver protocol."
        )
    if driver.protocol_version != OBJECT_DRIVER_PROTOCOL_VERSION:
        raise ValueError(
            f"Unsupported protocol_version={driver.protocol_version!r} for driver "
            f"{driver.name!r} (expected {OBJECT_DRIVER_PROTOCOL_VERSION})."
        )
    if not isinstance(driver.name, str) or not driver.name:
        raise ValueError(f"Invalid object driver name: {driver.name!r}")

    with _REGISTRY_LOCK:
        existing_driver = _OBJECT_DRIVERS.get(driver.name)
        if existing_driver is not None and not overwrite:
            raise ValueError(f"Object driver already registered: {driver.name!r}")

        schemes = tuple(driver.digest_schemes)
        seen_schemes: set[str] = set()
        for scheme in schemes:
            validate_digest_scheme(scheme)
            if scheme in seen_schemes:
                raise ValueError(
                    f"Duplicate digest scheme {scheme!r} on driver {driver.name!r}."
                )
            seen_schemes.add(scheme)
            if not overwrite and is_digest_scheme_registered(scheme):
                raise ValueError(f"Digest scheme already registered: {scheme!r}")

        sig_info = _inspect_load_signature(driver)
        for scheme in schemes:
            register_digest_driver(
                scheme,
                _make_digest_fn(driver, scheme),
                portable=True,
                overwrite=overwrite,
            )

        if existing_driver is not None:
            _LOAD_SIGNATURES.pop((existing_driver.name, type(existing_driver)), None)
        _OBJECT_DRIVERS[driver.name] = driver
        _LOAD_SIGNATURES[(driver.name, type(driver))] = sig_info
        _rebuild_supported_types()
        global _REGISTRY_GENERATION
        _REGISTRY_GENERATION += 1


def unregister_object_driver(name: str) -> bool:
    """Unregister an ``ObjectDriver`` by name and clean up unshared digest schemes."""
    if not isinstance(name, str) or not name:
        return False
    with _REGISTRY_LOCK:
        driver = _OBJECT_DRIVERS.pop(name, None)
        if driver is None:
            return False
        _LOAD_SIGNATURES.pop((driver.name, type(driver)), None)
        remaining_schemes = {
            scheme
            for remaining in _OBJECT_DRIVERS.values()
            for scheme in remaining.digest_schemes
        }
        for scheme in driver.digest_schemes:
            if scheme not in remaining_schemes:
                unregister_digest_driver(scheme)
        _rebuild_supported_types()
        global _REGISTRY_GENERATION
        _REGISTRY_GENERATION += 1
        return True


def ensure_driver_plugins_loaded(*, force: bool = False) -> None:
    """Lazily discover and register ``consist.drivers`` entry points."""
    global _ENTRY_POINTS_LOADED
    if not force:
        with _REGISTRY_LOCK:
            if _ENTRY_POINTS_LOADED:
                return
    with _PLUGIN_LOAD_LOCK:
        with _REGISTRY_LOCK:
            if _ENTRY_POINTS_LOADED and not force:
                return
            _ENTRY_POINTS_LOADED = True
        try:
            eps = importlib.metadata.entry_points(group=DRIVER_ENTRY_POINT_GROUP)
        except Exception as exc:
            logger.warning(
                "[Consist] Failed to enumerate %r entry points: %s",
                DRIVER_ENTRY_POINT_GROUP,
                exc,
            )
            return

        for ep in eps:
            try:
                loaded = ep.load()
                instance = loaded() if isinstance(loaded, type) else loaded
                if not isinstance(instance, ObjectDriver):
                    logger.warning(
                        "[Consist] Ignoring driver entry point %r: does not implement ObjectDriver.",
                        ep.name,
                    )
                    continue
                with _REGISTRY_LOCK:
                    already_registered = instance.name in _OBJECT_DRIVERS
                if not already_registered:
                    register_object_driver(instance, overwrite=False)
            except Exception as exc:
                logger.warning(
                    "[Consist] Failed to load driver entry point %r: %s",
                    ep.name,
                    exc,
                )


def get_object_driver(name: str) -> Optional[ObjectDriver]:
    """Return a registered ``ObjectDriver`` by name, loading plugins lazily if needed."""
    if not isinstance(name, str) or not name:
        return None
    with _REGISTRY_LOCK:
        driver = _OBJECT_DRIVERS.get(name)
        loaded = _ENTRY_POINTS_LOADED
    if driver is not None:
        return driver
    if not loaded and name not in _BUILTIN_NON_STORE_DRIVERS:
        ensure_driver_plugins_loaded()
        with _REGISTRY_LOCK:
            return _OBJECT_DRIVERS.get(name)
    return None


def get_object_driver_generation() -> int:
    """Return a monotonically increasing counter bumped on every driver registration."""
    with _REGISTRY_LOCK:
        return _REGISTRY_GENERATION


def is_registered_object_driver_type(annotation: Any) -> bool:
    """Return ``True`` if ``annotation`` matches a registered object driver's ``supported_types``."""
    if not isinstance(annotation, type) or annotation.__module__ == "builtins":
        return False
    with _REGISTRY_LOCK:
        supported = _SUPPORTED_TYPES_TUPLE
        loaded = _ENTRY_POINTS_LOADED
    if supported and issubclass(annotation, supported):
        return True
    if not loaded:
        ensure_driver_plugins_loaded()
        with _REGISTRY_LOCK:
            supported = _SUPPORTED_TYPES_TUPLE
        if supported and issubclass(annotation, supported):
            return True
    return False


def _find_supported_type_by_name(
    name: str, supported: tuple[type[Any], ...]
) -> type[Any] | None:
    candidates = [cls for cls in supported if cls.__module__ != "builtins"]
    exact_matches = [
        cls
        for cls in candidates
        if (
            name == cls.__qualname__
            or name == f"{cls.__module__}.{cls.__qualname__}"
            or name == f"{cls.__module__.split('.', 1)[0]}.{cls.__qualname__}"
        )
    ]
    if len(exact_matches) == 1:
        return exact_matches[0]
    if len(exact_matches) > 1:
        return None
    if "." not in name:
        bare_matches = [cls for cls in candidates if name == cls.__name__]
        return bare_matches[0] if len(bare_matches) == 1 else None
    suffix_matches = [
        cls for cls in candidates if name.endswith(f".{cls.__qualname__}")
    ]
    return suffix_matches[0] if len(suffix_matches) == 1 else None


def resolve_object_driver_type_by_name(name: str) -> type[Any] | None:
    """Resolve a stringified type name against registered object driver ``supported_types``."""
    if not isinstance(name, str) or not name:
        return None
    if name in _BUILTIN_TYPE_NAMES or name.startswith("builtins."):
        return None
    with _REGISTRY_LOCK:
        supported = _SUPPORTED_TYPES_TUPLE
        loaded = _ENTRY_POINTS_LOADED
    match = _find_supported_type_by_name(name, supported)
    if match is not None:
        return match
    if not loaded:
        ensure_driver_plugins_loaded()
        with _REGISTRY_LOCK:
            supported = _SUPPORTED_TYPES_TUPLE
        return _find_supported_type_by_name(name, supported)
    return None


def is_store_driver(driver_name: Optional[str]) -> bool:
    """Return ``True`` when ``driver_name`` is a registered ``storage_kind='store'`` driver."""
    if not isinstance(driver_name, str) or not driver_name:
        return False
    driver = get_object_driver(driver_name)
    return driver is not None and driver.storage_kind == "store"


def is_store_artifact(artifact: Any) -> bool:
    """Return ``True`` when ``artifact`` represents a store-backed artifact."""
    if artifact is None:
        return False
    meta = artifact.meta if isinstance(artifact.meta, Mapping) else {}
    if meta.get("storage_kind") == "store":
        return True
    driver = artifact.driver
    return is_store_driver(driver) if isinstance(driver, str) else False


def get_driver_storage_capabilities(
    driver_name: Optional[str],
) -> ArtifactStorageCapabilities:
    """Return centralized storage policy capabilities for ``driver_name``."""
    return (
        _STORE_CAPABILITIES
        if is_store_driver(driver_name)
        else _DEFAULT_FILE_CAPABILITIES
    )


def get_artifact_storage_capabilities(artifact: Any) -> ArtifactStorageCapabilities:
    """Return centralized storage policy capabilities for ``artifact``."""
    return (
        _STORE_CAPABILITIES
        if is_store_artifact(artifact)
        else _DEFAULT_FILE_CAPABILITIES
    )


def load_with_object_driver(
    driver: ObjectDriver,
    path: Path | str,
    *,
    member: str | None = None,
    target_type: Any = None,
    meta: Mapping[str, Any] | None = None,
    **kwargs: Any,
) -> Any:
    """Invoke ``driver.load(...)`` filtering Consist-injected kwargs by signature."""
    sig_key = (driver.name, type(driver))
    with _REGISTRY_LOCK:
        sig_info = _LOAD_SIGNATURES.get(sig_key)
    if sig_info is None:
        sig_info = _inspect_load_signature(driver)
    param_names, accepts_var_kw = sig_info

    injected_kwargs: dict[str, Any] = {"member": member}
    if target_type is not None:
        injected_kwargs["target_type"] = target_type

    if not accepts_var_kw:
        injected_kwargs = {k: v for k, v in injected_kwargs.items() if k in param_names}

    if meta is not None and "meta" in param_names:
        injected_kwargs["meta"] = meta

    call_kwargs = {**injected_kwargs, **kwargs}
    return driver.load(path, **call_kwargs)


@contextmanager
def isolated_driver_registries(*, reset_entry_points: bool = False) -> Iterator[None]:
    """Snapshot and restore digest/object driver registries (for tests)."""
    global _SUPPORTED_TYPES_TUPLE, _REGISTRY_GENERATION, _ENTRY_POINTS_LOADED
    with _PLUGIN_LOAD_LOCK:
        with _REGISTRY_LOCK, _digest_mod._DIGEST_REGISTRY_LOCK:
            orig_digest_drivers = dict(_digest_mod._DIGEST_DRIVERS)
            orig_portable = set(_digest_mod._PORTABLE_DIGEST_SCHEMES)
            orig_non_portable = set(_digest_mod._NON_PORTABLE_DIGEST_SCHEMES)

            orig_obj_drivers = dict(_OBJECT_DRIVERS)
            orig_supported = _SUPPORTED_TYPES_TUPLE
            orig_sigs = dict(_LOAD_SIGNATURES)
            orig_gen = _REGISTRY_GENERATION
            orig_loaded = _ENTRY_POINTS_LOADED
            if reset_entry_points:
                _ENTRY_POINTS_LOADED = False
    try:
        yield
    finally:
        with _PLUGIN_LOAD_LOCK:
            with _REGISTRY_LOCK, _digest_mod._DIGEST_REGISTRY_LOCK:
                _digest_mod._DIGEST_DRIVERS.clear()
                _digest_mod._DIGEST_DRIVERS.update(orig_digest_drivers)
                _digest_mod._PORTABLE_DIGEST_SCHEMES.clear()
                _digest_mod._PORTABLE_DIGEST_SCHEMES.update(orig_portable)
                _digest_mod._NON_PORTABLE_DIGEST_SCHEMES.clear()
                _digest_mod._NON_PORTABLE_DIGEST_SCHEMES.update(orig_non_portable)

                _OBJECT_DRIVERS.clear()
                _OBJECT_DRIVERS.update(orig_obj_drivers)
                _SUPPORTED_TYPES_TUPLE = orig_supported
                _LOAD_SIGNATURES.clear()
                _LOAD_SIGNATURES.update(orig_sigs)
                _REGISTRY_GENERATION = orig_gen
                _ENTRY_POINTS_LOADED = orig_loaded


__all__ = [
    "ArtifactStorageCapabilities",
    "DRIVER_ENTRY_POINT_GROUP",
    "OBJECT_DRIVERS",
    "OBJECT_DRIVER_PROTOCOL_VERSION",
    "ObjectDriver",
    "ensure_driver_plugins_loaded",
    "get_artifact_storage_capabilities",
    "get_driver_storage_capabilities",
    "get_object_driver",
    "get_object_driver_generation",
    "is_registered_object_driver_type",
    "is_store_artifact",
    "is_store_driver",
    "isolated_driver_registries",
    "load_with_object_driver",
    "register_object_driver",
    "resolve_object_driver_type_by_name",
    "unregister_object_driver",
]
