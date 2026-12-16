# Content & Tabular Digests (consist.digest)

!!! tip "Looking for the big picture?"
    See [Digests and Realization Manifests](../concepts/digests-and-manifests.md)
    for how `consist.digest` pairs with `consist.manifest` for cross-format
    verification, portable bundles, and shared registries.

`consist.digest` is Consist's zero-weight cryptographic hashing library. It
provides deterministic, format-neutral hashing for bytes, files, canonical JSON,
order-invariant tables (`ctd2` / `ctd1`), multi-facet state dictionaries, and
floating-point array/matrix containers.

## Two-Layer Identity Architecture

Consist separates identity into two layers:

| Layer | Module / Surface | Scope | Runtime Dependencies |
|---|---|---|---|
| **Layer 1: Content Digests** | `consist.digest` | Deterministic hashing of bytes, files, canonical JSON, `ctd2` / `ctd1` order-invariant tables, state dictionaries, and logical array/matrix containers. | Python standard library only at module scope (`hashlib`, `json`, `sqlite3`, `struct`). Heavy array/table libraries (`pyarrow`, `numpy`, `h5py`, `zarr`) load lazily when invoked. |
| **Layer 2: Run & Boundary Provenance** | `IdentityManager`, `consist.admission` | Merkle-DAG run signatures (Code + Config + Inputs), cache keys, and boundary admission contracts (`PriorRunExpectation`, `DeclaredDigestExpectation`). | DuckDB, SQLModel, SQLAlchemy, and active Tracker or boundary evaluation context. |

### Design Separation

- **Layer 1 (`consist.digest`)** computes data fingerprints without database state, migrations, or tracker instances. Module import loads only Python standard library modules. This keeps digests usable in worker scripts, data validation hooks, CI quality gates, and container wrappers without tracker overhead.
- **Layer 2 (`IdentityManager` and `consist.admission`)** tracks execution lineage across runs. `IdentityManager` hashes the combination of code state, run configs, and input artifacts to generate cache keys. At pipeline boundaries, `consist.admission` checks physical inputs against expected prior-run outputs or declared fingerprints before step execution.

---

## Capabilities & Usage

### 1. Byte and File Hashing

Compute SHA-256 digests for in-memory bytes or filesystem files:

```python
from pathlib import Path
from consist.digest import digest_bytes, file_sha256, digest_file

# Raw bytes SHA-256 (64 lowercase hex)
raw_hex = digest_bytes(b"hello world\n")

# File SHA-256 using streaming stdlib hashlib.file_digest (fast & memory-efficient)
file_hex = file_sha256("data/sample.csv")

# Self-describing file identity for Consist admission ("sha256:file:<64 hex>")
identity = digest_file("data/sample.csv")
print(identity)
# => "sha256:file:a948904f2f0f479b8f8197694b30184b0d2ed1c1cd2a1ec0fb85d299a192a447"
```

### 2. Canonical JSON Serialization & Hashing

Standard `json.dumps` produces non-deterministic outputs depending on key insertion
order and formatting options. `canonical_json_str` and `canonical_json_sha256` provide
deterministic, RFC 8785-inspired JSON serialization:

```python
from consist.digest import canonical_json_str, canonical_json_sha256

data_a = {"beta": [1, 2, 3], "alpha": "test", "nested": {"b": 2, "a": 1}}
data_b = {"alpha": "test", "nested": {"a": 1, "b": 2}, "beta": [1, 2, 3]}

# Lexicographically sorted keys, compact separators, normalized types
assert canonical_json_str(data_a) == canonical_json_str(data_b)

# Deterministic 64-character SHA-256 digest (pass allow_nan=False to reject NaN/Inf)
digest = canonical_json_sha256(data_a)
```

### 3. Order-Invariant Tabular Digests (`ctd2` & `ctd1`)

Data pipelines often produce tables where row ordering varies across parallel partitions,
or where data is stored in different formats (such as Parquet, PyArrow Table, or SQLite).
`digest_table` implements both the recommended **`ctd2`** (`ctd2:sha256:...`) and
legacy **`ctd1`** (`ctd1:sha256:...`) Canonical Table Digest specifications:

- **Order-invariance**: Row order differences do not affect the digest (`ctd2` sorts by
  all selected `columns` in order, including tie-breakers; `key`/`key_columns` are not
  used in `ctd2`).
- **Cross-format stability**: Equivalent tables in Parquet, CSV, PyArrow, Pandas, or
  SQLite yield identical `ctd2:sha256` digests.
- **Type-tagged, length-prefixed framing (`ctd2`)**: Cells are tagged by logical type
  (`N`, `B`, `I`, `F`, `S`, `X`), floats widen losslessly to IEEE-754 `float64`, and
  strings are normalized to Unicode NFC before sorting.
- **Migration helper**: `rehash_ctd1_to_ctd2` verifies an existing `ctd1:sha256` artifact
  on disk and computes its `ctd2:sha256` digest.
- **Golden fixtures**: Cross-language and cross-repo reference vectors ship as
  package data under `consist.contracts.fixtures.v1` (readable via
  `importlib.resources`).

```python
import pyarrow as pa
from consist.digest import compute_ctd2_digest, digest_table

table_1 = pa.table({"id": [1, 2, 3], "value": ["a", "b", "c"]})
# Reversed row order
table_2 = pa.table({"id": [3, 2, 1], "value": ["c", "b", "a"]})

digest_1 = digest_table(table_1, profile="ctd2")
digest_2 = compute_ctd2_digest(table_2)

assert digest_1 == str(digest_2)
print(digest_1)
# => "ctd2:sha256:..."
```

### 4. Hierarchical State Hashing

`digest_state` calculates a deterministic Merkle digest across multi-facet state
dictionaries, configuration bundles, or structured metadata checkpoints:

```python
from consist.digest import digest_state

state = {
    "parameters": {"learning_rate": 0.01, "epochs": 100},
    "features": ["age", "income", "zone"],
    "version": 1,
}

state_digest = digest_state(state)
```

### 5. Logical Array & Matrix Canonicalization

Transportation and simulation models frequently interchange matrix containers (such as
OMX, HDF5, or Zarr stores) across Python and JVM/C++ pipelines. Slight differences in
file layout, compression chunks, or floating-point IEEE 754 representations (e.g. `NaN`
payload bits or `-0.0` vs `+0.0`) can cause bitwise file hash mismatches even when the
underlying matrices are mathematically equivalent.

`consist.digest` provides array canonicalization policies and format-neutral
`sha256:logical_matrices:<64 hex>` computation:

- **Profiles**:
  - `"preserve_canonical"` (default): Preserves native numeric dtypes (`float64`,
    `float32`, integers) in canonical little-endian form while normalizing non-signaling
    NaNs and `-0.0`. In OMX files, preserves `/lookup` zone mappings.
  - `"float32_matrices_v1"`: Opt-in profile casting float arrays under `/data` to
    canonical little-endian `float32` (`<f4`) with normalized NaNs (`0x7FC00000`) and
    `+0.0` (`0x00000000`), matching JVM/Scala matrix writers.

```python
from consist.digest import (
    compute_omx_logical_matrices_sha256,
    compute_zarr_logical_matrices_sha256,
)

# Compute logical identity of an OMX container
omx_digest = compute_omx_logical_matrices_sha256(
    "models/skims.omx",
    policy="preserve_canonical",
)

# Compute logical identity of an equivalent Zarr store
zarr_digest = compute_zarr_logical_matrices_sha256(
    "models/skims.zarr",
    policy="preserve_canonical",
)

# Cross-format equality verification
if omx_digest == zarr_digest:
    print("OMX and Zarr contain logically identical matrices!")
```

### 5. Custom & Store Digest Drivers

Built-in schemes live in `DIGEST_DRIVERS`, and external store/object drivers can
register additional `<scheme>:<algo>` handlers via `register_digest_driver(...)`
(or automatically when registering an
[`ObjectDriver`](object_drivers.md#consist.object_drivers.ObjectDriver)).
Schemes registered with `portable=True` (the default for `ObjectDriver`
schemes) qualify for content-addressed `location_id` assignment across
workspaces.

---

## API Reference

### File & Byte Hashing

::: consist.digest.digest_bytes
    options:
      show_root_heading: true

::: consist.digest.file_sha256
    options:
      show_root_heading: true

::: consist.digest.digest_file
    options:
      show_root_heading: true

### Canonical JSON

::: consist.digest.normalize_json
    options:
      show_root_heading: true

::: consist.digest.canonical_json_str
    options:
      show_root_heading: true

::: consist.digest.canonical_json_sha256
    options:
      show_root_heading: true

### Tabular & State Hashing

::: consist.digest.normalize_table_scalar
    options:
      show_root_heading: true

::: consist.digest.digest_table
    options:
      show_root_heading: true

::: consist.digest.compute_ctd2_digest
    options:
      show_root_heading: true

::: consist.digest.rehash_ctd1_to_ctd2
    options:
      show_root_heading: true

::: consist.digest.digest_state
    options:
      show_root_heading: true

### Logical Array & Matrix Hashing

::: consist.digest.compute_logical_matrices_sha256
    options:
      show_root_heading: true

::: consist.digest.compute_omx_logical_matrices_sha256
    options:
      show_root_heading: true

::: consist.digest.compute_zarr_logical_matrices_sha256
    options:
      show_root_heading: true

::: consist.digest.ArrayCanonicalizationPolicy
    options:
      show_root_heading: true

### Digest Driver Registry & Portability

::: consist.digest.register_digest_driver
    options:
      show_root_heading: true

::: consist.digest.unregister_digest_driver
    options:
      show_root_heading: true

::: consist.digest.get_digest_driver
    options:
      show_root_heading: true

::: consist.digest.is_digest_scheme_registered
    options:
      show_root_heading: true

::: consist.digest.is_portable_digest_scheme
    options:
      show_root_heading: true

::: consist.digest.is_non_portable_digest_scheme
    options:
      show_root_heading: true

::: consist.digest.is_digest_cache_bypassed
    options:
      show_root_heading: true
