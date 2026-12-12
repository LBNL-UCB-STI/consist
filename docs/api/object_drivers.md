# Object & Store Drivers (`consist.object_drivers`)

`consist.object_drivers` provides Consist's Layer-1 extensible driver registry for
custom Python object types and store-backed artifacts (`storage_kind="store"`).

Instead of treating every artifact as a single flat file on disk, external
packages (or application code) can register an [`ObjectDriver`](#consist.object_drivers.ObjectDriver)
that teaches Consist how to:

- **Digest** a store or custom container into a portable `<scheme>:<64-hex>` string
- **Load** a stored artifact back into a typed Python object (with optional `member`, `target_type`, and driver-specific keyword arguments)
- **Resolve type-annotated inputs** automatically when a step function annotates a parameter with one of `driver.supported_types`

## Implementing and Registering an `ObjectDriver`

An `ObjectDriver` is a structural protocol (`@runtime_checkable`) with:

- `name: str` — driver identifier (stored on `artifact.driver`)
- `protocol_version: int` — must equal `OBJECT_DRIVER_PROTOCOL_VERSION` (`1`)
- `storage_kind: str` — `"store"` for store-backed artifacts (or another storage kind)
- `digest_schemes: tuple[str, ...]` — one or more `<scheme>:<algo>` identifiers
  (e.g. `("pop_delta_v1:sha256",)`). When registered, each scheme is
  automatically registered in `consist.digest` as a **portable** digest driver.
- `supported_types: tuple[type[Any], ...]` — Python classes that this driver can
  hydrate when used as type annotations on step inputs.
- `load(path, *, member=None, target_type=None, **kwargs) -> Any`
- `digest(path, *, member=None, verify=False) -> str`

```python
from pathlib import Path
from typing import Any
from consist.object_drivers import ObjectDriver, register_object_driver

class MyStoreDriver:
    name = "my_store"
    protocol_version = 1
    storage_kind = "store"
    digest_schemes = ("my_store_v1:sha256",)
    supported_types = ()

    def load(
        self,
        path: Path | str,
        *,
        member: str | None = None,
        target_type: Any = None,
        **kwargs: Any,
    ) -> Any:
        ...

    def digest(
        self,
        path: Path | str,
        *,
        member: str | None = None,
        verify: bool = False,
    ) -> str:
        # Return "<scheme>:<64-lowercase-hex>"
        ...

register_object_driver(MyStoreDriver())
```

### Entry-Point Discovery (`consist.drivers`)

Packages can expose drivers automatically without requiring manual
`register_object_driver(...)` calls at import time by declaring a
`consist.drivers` entry point in `pyproject.toml`:

```toml
[project.entry-points."consist.drivers"]
my_store = "my_pkg.drivers:MyStoreDriver"
```

Consist discovers and loads `consist.drivers` entry points lazily the first time
a non-builtin driver name, unregistered digest scheme, or registered
`supported_types` annotation is resolved.

## API Reference

::: consist.object_drivers.ObjectDriver
    options:
      show_root_heading: true

::: consist.object_drivers.register_object_driver
    options:
      show_root_heading: true

::: consist.object_drivers.unregister_object_driver
    options:
      show_root_heading: true

::: consist.object_drivers.get_object_driver
    options:
      show_root_heading: true

::: consist.object_drivers.ensure_driver_plugins_loaded
    options:
      show_root_heading: true

::: consist.object_drivers.is_store_driver
    options:
      show_root_heading: true

::: consist.object_drivers.is_store_artifact
    options:
      show_root_heading: true

::: consist.object_drivers.is_registered_object_driver_type
    options:
      show_root_heading: true

::: consist.object_drivers.resolve_object_driver_type_by_name
    options:
      show_root_heading: true

::: consist.object_drivers.load_with_object_driver
    options:
      show_root_heading: true
