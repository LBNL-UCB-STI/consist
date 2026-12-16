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
- `digest_schemes: tuple[str, ...]` — a 1-tuple `("<scheme>:<algo>",)` (e.g.
  `("pop_delta_v1:sha256",)`). Protocol v1 requires exactly one digest scheme
  per driver. When registered, that scheme is automatically registered in
  `consist.digest` as a **portable** digest driver.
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

## Normative Driver Contract

Consist validates digest syntax (`<scheme>:<64-hex>`) and scheme ownership, but
it delegates semantic correctness to the driver. External drivers participating
in protocol v1 must uphold the following invariants:

### Digest Requirements

1. **Deterministic & Complete**: Equivalent logical content (data, schema, and
   relevant interpretation metadata) must produce the exact same digest.
2. **Location-Independent (Portable)**: Digests must not depend on absolute
   store paths, filesystem mtimes, local row IDs, process-specific hashes, or
   wall-clock time.
3. **Member-Scoped**: Changes to unrelated members in a shared store must not
   invalidate the digest of an unchanged member.
4. **Read-Only (Pure)**: `digest()` must never mutate store state or open
   write transactions.
5. **Snapshot-Consistent**: `digest()` and `load()` for a given `(path, member)`
   must observe the same logical state. For mutable stores, pin immutable
   version/commit identifiers in `member` or use store-native snapshot isolation.
6. **Versioned**: Breaking changes to canonicalization semantics require a new
   digest scheme identifier (e.g. bumping `my_store_v1:sha256` to
   `my_store_v2:sha256`).
7. **Verification-Aware & Fail-Closed**: `verify=True` (triggered when the
   digest cache is bypassed or `validate_content_hash=True` is set) should
   perform deeper integrity checks where applicable. Missing or unreadable
   members must raise an exception rather than fabricating a fallback identity.

### Supplied Digests vs. Computed Digests

An `ArtifactDescriptor` may supply a `digest` directly (e.g., an immutable
commit state root already known by the domain object). Consist treats a
descriptor-supplied digest as an optimization/assertion of an already-known
identity: it must equal what `driver.digest(path, member=...)` would compute for
the same logical state.

### Mutable vs. Immutable Stores

For replayable store artifacts, `load(path, member=...)` must reconstruct the
logical state represented by the recorded digest, or fail explicitly if that
state is no longer available (e.g., garbage-collected). It must never silently
substitute a newer state under an older historical identity.

### Statelessness & Lightweight Discovery

- Entry-point modules and driver `__init__` constructors must be lightweight,
  side-effect free, and must not open databases, start pools, or perform I/O.
- Drivers should behave like stateless codecs: do not retain an active tracker,
  open run-scoped database connections, or mutable per-scenario state across runs.

### Storage Lifecycle & Archive Semantics

Physical representation (single file vs. directory) determines how bytes are
organized. Storage semantics (`storage_kind="file"` vs. `storage_kind="store"`)
determine who owns those bytes (`manages_artifact_bytes`), and the driver
determines how logical content is interpreted.

- **URI support (v1)**: `ArtifactDescriptor` accepts either `path` or `uri`
  (not both), and v1 store digest computation requires a resolved local or
  virtualized filesystem path; pathless remote stores are not supported in v1.
- **Archives**: Archiving a workflow containing store references preserves
  store metadata and provenance (**portable identity**), not **portable
  availability** or **self-contained replay** of the external store itself.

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
