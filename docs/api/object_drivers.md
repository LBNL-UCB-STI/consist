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
- `storage_kind: str` — `"store"` for externally managed store artifacts, or `"file"` for Consist-managed filesystem artifacts
- `digest_schemes: tuple[str, ...]` — in protocol v1, give exactly one rule for
  fingerprinting content, written as `("<scheme>:<algo>",)` (for example,
  `("pop_delta_v1:sha256",)`). Registering the driver also registers this scheme
  in `consist.digest` as a **portable** digest driver.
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

## What a Driver Must Guarantee

Imagine a simulation that uses one version of a population from a store shared
by many scenarios. The `path` locates the store and `member` selects the
population version. Consist records that reference and a fingerprint of the
content (the **digest**). The driver answers two questions: what counts as the
same population for reuse, and how do we read that population again?

Consist checks the digest format (`<scheme>:<64-hex>`) and that the scheme
belongs to the driver. Only the driver knows which changes matter. For example,
changing the units of a field can change its meaning even if every number stays
the same. The following rules apply to external drivers using protocol v1.

### Digest Requirements

1. **Include everything needed to interpret the data.** Account for the values,
   their structure (schema), and relevant metadata. Equivalent content must
   always produce the same digest.
2. **Keep the digest portable.** Moving the store must not change the digest.
   Exclude absolute paths, file modification times, local row IDs, hashes that
   vary between processes, and the current time.
3. **Identify just the selected member.** Updating another scenario's population
   must not change the digest of an unchanged population.
4. **Leave the store untouched.** `digest()` must never change the store or
   open a write transaction.
5. **Read the version you fingerprinted.** `digest()` and `load()` must see the
   same content for a given `(path, member)`. If the store can change between
   calls, put a fixed version or commit ID in `member`, or use the store's
   snapshot isolation to keep both reads on the same version.
6. **Version the rules.** If you change how you standardize content before
   hashing so that old and new digests are no longer comparable, use a new
   scheme name, such as `my_store_v2:sha256` instead of `my_store_v1:sha256`.
7. **Report missing data.** If a member is missing or unreadable, raise an
   exception. Never invent a digest. Bypassing the digest cache or setting
   `validate_content_hash=True` triggers `verify=True`. In that mode the driver
   should perform deeper integrity checks where available.

### Supplied Digests vs. Computed Digests

If an object already knows the fingerprint of a fixed version, it can supply
`digest` in its `ArtifactDescriptor` to avoid recalculating it. The value must
match what `driver.digest(path, member=...)` would compute for that version.

### Replaying a Past Run

If a run used population version 3 and the store now holds version 4,
`load(path, member=...)` must still return the content identified by the recorded
digest for version 3. If the store has discarded that version, raise an error.
Silently returning version 4 would make a different input look like the original.

### Discovering and Reusing Drivers

Consist can discover a driver without needing to read any data. Importing its
entry-point module and creating the driver (`__init__`) must be quick and have
no side effects. Do not open databases, start pools, or perform other I/O.

The same driver may serve multiple runs. Do not carry an active tracker, an
open database connection from a run, or changing scenario data into the next run.

### Who Keeps the Data?

You cannot tell who manages the data by looking at whether it occupies one
file or a directory. `storage_kind` determines whether Consist manages the
data (`"file"`) or an external store does (`"store"`). Use
`manages_artifact_bytes` to check. In either case the driver interprets the data.

An archive records which store member a run used and its metadata, but does
not include the external store. To replay the run elsewhere, you also need
access to the recorded version of the population.

`ArtifactDescriptor` accepts either `path` or `uri`, never both. To compute a
store digest in v1, the location must resolve to a local or virtual filesystem
path. Remote stores without such a path are not supported.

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

::: consist.object_drivers.manages_artifact_bytes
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
