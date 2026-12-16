"""Layer-1 object/store driver registry and lazy ``consist.drivers`` entry-point loader."""

from __future__ import annotations

from collections.abc import Mapping
import importlib.metadata
import logging
from pathlib import Path
import threading
from types import MappingProxyType
from typing import Any, Optional
from typing_extensions import Protocol, runtime_checkable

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
VALID_STORAGE_KINDS = frozenset({"file", "store"})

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
_REGISTRY_GENERATION = 0
_ENTRY_POINTS_LOADED = False
_REGISTRY_LOCK = threading.RLock()


def _rebuild_supported_types() -> None:
    global _SUPPORTED_TYPES_TUPLE
    seen: list[type[Any]] = []
    for drv in _OBJECT_DRIVERS.values():
        for supported in drv.supported_types:
            if isinstance(supported, type) and supported not in seen:
                seen.append(supported)
    _SUPPORTED_TYPES_TUPLE = tuple(seen)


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
    if driver.name in _BUILTIN_NON_STORE_DRIVERS:
        raise ValueError(
            f"Object driver name {driver.name!r} collides with a built-in format."
        )
    if (
        not isinstance(driver.storage_kind, str)
        or driver.storage_kind not in VALID_STORAGE_KINDS
    ):
        raise ValueError(
            f"Unsupported storage_kind={driver.storage_kind!r} for driver "
            f"{driver.name!r} (expected one of {sorted(VALID_STORAGE_KINDS)!r})."
        )
    supported_types = tuple(driver.supported_types)
    for supported in supported_types:
        if not isinstance(supported, type):
            raise TypeError(
                f"Invalid supported_types entry {supported!r} on driver "
                f"{driver.name!r}: expected a class/type."
            )

    with _REGISTRY_LOCK:
        existing_driver = _OBJECT_DRIVERS.get(driver.name)
        if existing_driver is not None and not overwrite:
            raise ValueError(f"Object driver already registered: {driver.name!r}")

        schemes = tuple(driver.digest_schemes)
        if len(schemes) != 1:
            raise ValueError(
                f"ObjectDriver protocol v{OBJECT_DRIVER_PROTOCOL_VERSION} requires "
                f"exactly one digest scheme per driver, got {schemes!r} for {driver.name!r}."
            )
        seen_schemes: set[str] = set()
        other_driver_schemes = {
            s
            for name, drv in _OBJECT_DRIVERS.items()
            if name != driver.name
            for s in drv.digest_schemes
        }
        existing_schemes = (
            set(existing_driver.digest_schemes)
            if existing_driver is not None
            else set()
        )
        for scheme in schemes:
            validate_digest_scheme(scheme)
            if scheme in seen_schemes:
                raise ValueError(
                    f"Duplicate digest scheme {scheme!r} on driver {driver.name!r}."
                )
            seen_schemes.add(scheme)
            if scheme in other_driver_schemes:
                raise ValueError(
                    f"Digest scheme {scheme!r} is already owned by another object driver."
                )
            if is_digest_scheme_registered(scheme) and scheme not in existing_schemes:
                raise ValueError(f"Digest scheme already registered: {scheme!r}")

        for scheme in schemes:
            register_digest_driver(
                scheme,
                _make_digest_fn(driver, scheme),
                portable=True,
                overwrite=overwrite,
            )

        _OBJECT_DRIVERS[driver.name] = driver
        for old_scheme in existing_schemes:
            if old_scheme not in seen_schemes:
                unregister_digest_driver(old_scheme)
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
                if instance.name not in _OBJECT_DRIVERS:
                    register_object_driver(instance, overwrite=False)
                else:
                    logger.warning(
                        "[Consist] Ignoring driver entry point %r: driver %r is already registered.",
                        ep.name,
                        instance.name,
                    )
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
    matches = [
        cls
        for cls in supported
        if cls.__module__ != "builtins" and name in (cls.__name__, cls.__qualname__)
    ]
    return matches[0] if len(matches) == 1 else None


def resolve_object_driver_type_by_name(name: str) -> type[Any] | None:
    """Resolve a stringified type name against registered object driver ``supported_types``."""
    if not isinstance(name, str) or not name:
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
    storage_kind = meta.get("storage_kind")
    if isinstance(storage_kind, str) and storage_kind:
        return storage_kind == "store"
    driver = artifact.driver
    return is_store_driver(driver) if isinstance(driver, str) else False


def manages_artifact_bytes(artifact: Any) -> bool:
    """Return ``True`` when Consist owns and may manage physical bytes for ``artifact``."""
    if artifact is None:
        return False
    meta = artifact.meta if isinstance(artifact.meta, Mapping) else {}
    storage_kind = meta.get("storage_kind")
    if isinstance(storage_kind, str) and storage_kind:
        return storage_kind == "file"
    driver = artifact.driver
    return not (is_store_driver(driver) if isinstance(driver, str) else False)


def load_with_object_driver(
    driver: ObjectDriver,
    path: Path | str,
    *,
    member: str | None = None,
    target_type: Any = None,
    **kwargs: Any,
) -> Any:
    """Invoke ``driver.load(...)`` directly after checking ``target_type`` compatibility."""
    if target_type is not None and isinstance(target_type, type):
        supported = tuple(driver.supported_types)
        if not supported or not issubclass(target_type, supported):
            raise TypeError(
                f"Driver {driver.name!r} cannot hydrate target_type {target_type.__name__!r} "
                f"(supported_types={supported!r})."
            )
    return driver.load(path, member=member, target_type=target_type, **kwargs)


__all__ = [
    "DRIVER_ENTRY_POINT_GROUP",
    "OBJECT_DRIVERS",
    "OBJECT_DRIVER_PROTOCOL_VERSION",
    "ObjectDriver",
    "VALID_STORAGE_KINDS",
    "ensure_driver_plugins_loaded",
    "get_object_driver",
    "get_object_driver_generation",
    "is_registered_object_driver_type",
    "is_store_artifact",
    "is_store_driver",
    "load_with_object_driver",
    "manages_artifact_bytes",
    "register_object_driver",
    "resolve_object_driver_type_by_name",
    "unregister_object_driver",
]
