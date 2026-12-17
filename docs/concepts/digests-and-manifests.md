# Digests and Realization Manifests

Scientific workflows outgrow a single machine quickly. You generate inputs on a laptop, run a simulation on an HPC cluster, archive checkpoints to object storage, and hand a completed scenario to a colleague running a different tool or programming language.

Raw file paths and raw file hashes break down at those boundaries:

- **Raw byte hashes disagree on identical data.** Two workers writing the same table to Parquet and SQLite, or in different row orders, produce different SHA-256 file hashes. Matrix containers (OMX, HDF5, Zarr) differ in chunking, compression, or `-0.0` vs `+0.0` bits even when the numbers match.
- **Scenarios are graphs of artifacts, not isolated files.** Handing off a simulation means handing off a named collection of inputs, checkpoints, and derived outputs, plus which outputs depend on which inputs.
- **Files move.** Copying a scenario directory from `/scratch` to an archive, a shared drive, or a cloud bucket changes every path, even though the data stayed the same.
- **Consumers need verification without a database.** A collaborator or compute node should be able to verify a handed-off scenario using plain JSON files, without opening your local `provenance.duckdb` or installing heavy database dependencies.

Consist addresses these problems with two lightweight, standalone modules: **`consist.digest`** (format-neutral content fingerprints) and **`consist.manifest`** (immutable scenario manifests, portable sidecars, offline verification, relocatable bundles, and file-backed registries).

---

## Layer-1 vs. Layer-2 Architecture

Consist splits identity into two layers so you can hash, package, and verify data anywhere:

```mermaid
flowchart TB
    subgraph L1["Layer 1: Stateless Identity & Handoffs (stdlib-only import)"]
        Digest["consist.digest\nctd2 tables, logical matrices,\nfiles, dirs, canonical JSON"]
        Manifest["consist.manifest\nRealizationManifest +\nmanifest_v1:sha256"]
        Sidecars["Sidecars (outside digest)\n*.locations.json & *.receipts.json"]
        Tools["Offline Verification, Bundles & Registry\nverify_manifest · export_bundle · DirectoryRegistryClient"]
        Digest --> Manifest
        Manifest --> Tools
        Sidecars --> Tools
    end

    subgraph L2["Layer 2: Workflow Tracking & Caching (DuckDB + Tracker)"]
        Tracker["Tracker / ScenarioContext\nRun signatures, cache reuse, lineage queries"]
    end

    L1 -->|"inputs=manifest, export_manifest()"| L2
```

- **Layer 1 (`consist.digest` and `consist.manifest`)** imports only the Python standard library at module scope. No DuckDB, Pandas, PyArrow, SQLAlchemy, or Pydantic loads until a specific format reader runs. You can use Layer 1 inside worker scripts, CI checks, air-gapped HPC nodes, and external tools with minimal startup overhead.
- **Layer 2 (`Tracker`, `ScenarioContext`, `IdentityManager`)** manages run history, cache hits, mounts, and SQL queries in `provenance.duckdb`.

---

## 1. Format-Neutral Content Digests (`consist.digest`)

Every digest in Consist is a self-describing string of the form `<scheme>:<64-lowercase-hex>`. Because the scheme travels with the hash, tools know how to recompute and verify it.

| Content type | Canonical scheme | What stays invariant |
| :--- | :--- | :--- |
| Regular file bytes | `sha256:file` | Exact byte content |
| Directory tree | `dir_manifest_v1:sha256` | Relative paths and file bytes (ignores mount roots and mtimes) |
| Tabular data (recommended) | `ctd2:sha256` | Row order, physical container (Parquet, CSV, SQLite, Arrow, Pandas), integer bit-width (`int32` == `int64`), string layout, NFC/NFD Unicode |
| Legacy tabular data | `ctd1:sha256` | Retained for backwards compatibility with `v0.5.x` artifacts |
| Logical numeric matrices | `logical_matrices_canonical_v1:sha256` / `logical_matrices_f32_v1:sha256` | Container format (OMX, HDF5, Zarr), compression, chunking, `NaN` bit payloads, `-0.0` vs `+0.0` |
| Multi-facet state map | `sha256` (`core_state/v1`) | Key ordering across `(facet, digest)` pairs |
| Realization manifest | `manifest_v1:sha256` | JSON formatting, scenario label, `role_class`, and non-identity `meta` |

### Why `ctd2:sha256` matters for tabular data

`ctd2` computes a deterministic, row-order-invariant SHA-256 digest over a PyArrow table (loaded from Parquet, CSV, SQLite, Pandas, or Arrow). It solves three common sources of false cache misses and hash collisions:

1. **Row order independence:** `ctd2` sorts rows across all selected columns using a total order (`null < NaN < -inf < finite < +inf`, bytewise UTF-8 for NFC-normalized strings and binary). Parallel workers emitting rows in different orders produce the same hash.
2. **Logical type tagging:** Each cell carries a 1-byte logical type tag (`N` null, `B` bool, `I` int, `F` float64, `S` UTF-8 string, `X` binary) and explicit length framing. An integer `1` never collides with the string `"1"`, `NULL` never collides with `""`, and binary payloads containing control bytes never forge field boundaries.
3. **Cross-format parity:** Integer widths (`int8` through `uint64`) share one logical integer class, `float16`/`float32` widen losslessly to IEEE-754 `float64`, and non-portable types (such as timestamps or nested structs) fail fast until you cast them explicitly.

```python
import pyarrow as pa
from consist.digest import compute_ctd2_digest, digest_table

table_a = pa.table({"person_id": [1, 2, 3], "trips": [4, 2, 5]})
table_b = pa.table({"person_id": [3, 1, 2], "trips": [5, 4, 2]})

digest_a = compute_ctd2_digest(table_a)
digest_b = digest_table(table_b, profile="ctd2")

assert str(digest_a) == digest_b
print(digest_a)
# => "ctd2:sha256:..."
```

If you have existing local artifacts hashed under the older `ctd1:sha256` scheme, `rehash_ctd1_to_ctd2(path, expected_ctd1=...)` verifies the file against its `ctd1` digest and computes the corresponding `ctd2:sha256` digest.

### Cross-language parity and golden fixtures

Both `ctd2:sha256` and `core_state/v1` follow frozen byte-level wire formats. External tools written in Rust, Go, Java, or separate Python packages can compute identical digests without importing Consist.

To keep independent implementations aligned, Consist ships golden test vectors as package data under `consist.contracts.fixtures.v1` (`ctd2_edge_cases.parquet`, `ctd2_edge_cases.expected.json`, `core_state_v1.expected.json`, and `manifest_v1.json` / `manifest_v1.expected.json`), readable via `importlib.resources`.

---

## 2. Realization Manifests (`RealizationManifest`)

A **`RealizationManifest`** describes a complete, immutable snapshot of a scenario or workflow milestone. It maps semantic **role names** (such as `"population.core"` or `"transportation.skims"`) to **`ManifestEntry`** records:

```python
from pathlib import Path
from consist.manifest import ManifestEntry, RealizationManifest, diff_manifests

manifest = RealizationManifest(
    scenario="austin-baseline/2030",
    schema_ref="scenario-schema:sha256:" + "a" * 64,
    meta={"region": "austin", "year": 2030},
    entries={
        "population.core": ManifestEntry(
            kind="directory",
            digest="dir_manifest_v1:sha256:" + "b" * 64,
            role_class="checkpoint",
        ),
        "transportation.skims": ManifestEntry(
            kind="logical_matrices",
            digest="logical_matrices_canonical_v1:sha256:" + "c" * 64,
            role_class="checkpoint",
        ),
        "transportation.demand": ManifestEntry(
            kind="table",
            digest="ctd2:sha256:" + "d" * 64,
            role_class="checkpoint",
            parameters={"sqlite_table": "Demand", "columns": ["person_id", "trips"]},
            derived_from=("population.core",),
        ),
        "diagnostics.link_volumes": ManifestEntry(
            kind="file",
            digest="sha256:file:" + "e" * 64,
            role_class="detailed_output",
            derived_from=("transportation.skims", "transportation.demand"),
        ),
    },
)

print(manifest.canonical_digest)
# => "manifest_v1:sha256:..."
```

### Identity fields vs. labels

Consist computes `manifest.canonical_digest` (`manifest_v1:sha256:<hex>`) from the parsed model using strict canonical JSON (`allow_nan=False`), never from raw file bytes. It hashes only the fields that affect scientific meaning:

| Included in `canonical_digest` | Excluded from `canonical_digest` |
| :--- | :--- |
| `manifest_version` | `scenario` |
| `schema_ref` (when present) | `role_class` |
| Per-entry `kind`, canonical `digest`, `parameters`, and sorted `derived_from` | Top-level and per-entry `meta` |

Renaming a scenario, updating a note in `meta`, or reclassifying a role from `"detailed_output"` to `"summary"` leaves `canonical_digest` unchanged and preserves downstream cache hits.

At parse time, `RealizationManifest.load(...)` and `from_dict(...)` enforce strict contracts: they reject unknown keys, duplicate JSON keys, `NaN`/`Infinity`, non-portable local digest schemes (`stat_file_v1:`, `stat_dir_v1:`, `caller_supplied_v1:`), invalid path segments in role names, and cycles or missing targets in `derived_from`.

### Slicing and impact-aware diffing

Large scenarios often contain dozens of roles, while an individual downstream step needs only two or three. Two helpers keep workflows focused:

- **`manifest.select(roles, include_dependencies=False)`** returns a valid sub-manifest containing only the requested roles. Set `include_dependencies=True` to pull in transitive `derived_from` ancestors automatically.
- **`diff_manifests(before, after)`** compares two manifests and separates real identity changes (`added`, `removed`, `changed`, `schema_ref_changed`) from label-only edits (`metadata_changed`, `manifest_metadata_changed`). It also computes `diff.impacted`: the transitive closure of downstream roles affected through `derived_from` (or every role in `after` when `schema_ref` changed).

```python
subset = manifest.select(["transportation.demand"], include_dependencies=True)
assert set(subset.entries) == {"population.core", "transportation.demand"}

# Relabeling scenario or meta produces zero identity changes
relabeled = RealizationManifest(
    scenario="austin-baseline/2030-renamed",
    schema_ref=manifest.schema_ref,
    entries=manifest.entries,
)
diff = diff_manifests(manifest, relabeled)
assert not diff.has_identity_changes
assert diff.manifest_metadata_changed
```

---

## 3. Sidecars: Locations and Receipts

Because files move between scratch disks, archives, and cloud buckets, physical storage paths and verification results live in two companion sidecars that never enter `manifest.canonical_digest`:

### `*.locations.json` (`LocationIndex` and `ByteLocationRecord`)

A location index maps each **artifact digest** to one or more physical copies:

```json
{
  "locations_version": "1",
  "locations": {
    "logical_matrices_canonical_v1:sha256:9ac72440...": [
      {
        "uri": "checkpoints/skims.omx",
        "site": "bundle",
        "status": "active",
        "container_identity": "sha256:file:...",
        "size_bytes": 1048576,
        "observed_at": "2026-12-08T12:00:00Z"
      }
    ]
  }
}
```

Each `ByteLocationRecord` tracks:

- **`uri`**: either a **bundle-relative POSIX path** (such as `checkpoints/skims.omx`, with no `..` or drive letters) or a scheme URI (`file:///...`, `s3://...`, `gs://...`, `globus://...`). Windows shared drives and UNC paths use site-scoped `file://` URIs (for example `file:///T:/models/skims.omx` with `site="mpo-shared-t"`).
- **`site`**: where that path is valid (`"bundle"`, `"lbnl-lawrencium"`, `"aws-us-west-2"`, etc.).
- **`status`**: `"active"`, `"archived"`, `"pending_transfer"`, `"evicted"`, or `"failed_transfer"`.
- **`container_identity`** *(optional)*: the physical byte hash (`sha256:file:...` or `dir_manifest_v1:sha256:...`) of the container holding a logical digest.
- **`member`**, **`transfer_ref`**, **`size_bytes`**, **`observed_at`** *(optional)*: sub-member pointer, transfer tracking ID, size, and UTC timestamp.

Two `LocationIndex` files merge deterministically by `(digest, uri, site, member)`. Latest `observed_at` wins, with order-independent status tie-breaking (`active > pending_transfer > archived > failed_transfer > evicted`), and keys serialize sorted for clean Git diffs.

### `*.receipts.json` (`ReceiptSet` and `ValidationReceipt`)

A receipt set records verifiable audit trails tied to a specific `manifest_digest`:

- Which **`role`**, **`kind`**, and **`digest`** were checked.
- Whether the check passed (**`ok`**), which **`verifier`** and **`verifier_version`** ran, **`checked_at`** (UTC), and **`location_checked`**.
- **`lineage`**: `"tracked"` when produced by a verified Consist tracker run, or `"declared"` when asserted and verified from external files.

Like `LocationIndex`, `ReceiptSet` merges deterministically and serializes in sorted order.

---

## 4. Offline Verification and Custom Verifiers (`verify_manifest`)

Before launching an expensive simulation against a handed-off scenario, call `verify_manifest(...)` to check the files on disk against the manifest's declared digests:

```python
from pathlib import Path
from consist.manifest import LocationIndex, RealizationManifest, verify_manifest

manifest = RealizationManifest.load(Path("handoff/manifest.json"))
locations = LocationIndex.load(Path("handoff/locations.json"))

report = verify_manifest(
    manifest,
    locations,
    bundle_root=Path("handoff"),
    role_classes=["checkpoint", "summary"],
)

assert report.ok
report.to_receipt_set().save(Path("handoff/receipts.json"))
```

Key behaviors built into `verify_manifest`:

- **Selective verification:** Pass `roles=[...]` or `role_classes=[...]` to verify only the roles you need. Checkpoint-only handoffs verify cleanly without failing on omitted `"detailed_output"` roles. (Passing an explicit `role_classes` filter that matches zero roles raises `ValueError` so typos never pass silently.)
- **Site safety guard for `file://` URIs:** When `current_site=None`, `verify_manifest` reads only bundle-relative paths. Local `file://` URIs are considered only when `record.site == current_site`. Bundle-relative paths that attempt to escape `bundle_root` are blocked and recorded as failed receipts (`reason: "path_escape"`).
- **Candidate fallback:** If an artifact has multiple eligible locations, Consist tries bundle-relative candidates first and then matching `file://` candidates until one verifies.
- **Full logical verification by default:** Because `locations.json` is excluded from `manifest.canonical_digest`, `verify_manifest` recomputes the full logical digest (for example `ctd2` or `logical_matrices`) by default. Pass `trust_container_identity=True` when verifying against a trusted local cache to accept a matching `container_identity` byte hash instead of re-parsing a multi-gigabyte container; the resulting receipt records `details["verified_via"] = "container_identity"`.
- **Clear report structure:** `ManifestVerificationReport` separates `checked_roles`, `missing_roles`, `failed_roles`, `skipped_roles`, and `unverified_roles` (roles whose `kind` has no registered verifier; set `allow_unverified=True` if you want unknown kinds to pass without failing `report.ok`).

### Extending verification to domain-specific kinds

Built-in verifiers handle standard `(kind, scheme)` pairs (`file`, `directory`, `table`, `logical_matrices`) via `consist.digest.verify_digest`. Domain packages can add their own artifact kinds without modifying Consist:

1. **In-process registration:** Call `register_verifier("my_custom_store", verify_fn)`.
2. **Automatic plugin discovery:** Declare an entry point in your package's `pyproject.toml` under the `consist.verifiers` group so Consist discovers it lazily on demand:

```toml
[project.entry-points."consist.verifiers"]
my_custom_store = "my_pkg.verifiers:verify_custom_store"
```

Precedence is explicit `register_verifier(...)` calls, then built-in verifiers, then `consist.verifiers` entry points. Third-party plugins cannot hijack built-in kinds.

---

## 5. Portable Bundles and Directory Registries

### Relocatable scenario handoffs (`export_bundle`)

When you want to zip up a scenario, transfer it to another cluster, or archive a milestone, `export_bundle(...)` builds a self-contained directory:

```text
austin-2030-bundle/
├── manifest.json
├── locations.json          # bundle-relative POSIX paths for copied roles
├── receipts.json           # optional, when receipts are supplied
├── checkpoints/
│   ├── population.core/...
│   └── transportation.skims/skims.omx
└── outputs/
    └── summaries/...
```

```python
from pathlib import Path
from consist.manifest import export_bundle

result = export_bundle(
    manifest,
    locations,
    bundle_root=Path("./austin-2030-bundle"),
    include_role_classes=["checkpoint", "summary"],
    copy_mode="hardlink_or_copy",
    current_site="lbnl-lawrencium",
    verify=True,
)

print("Copied:", result.copied_roles)
print("Retained remote refs:", result.retained_roles)
```

Notable safeguards in `export_bundle`:

- **Smart role defaults:** If entries carry `role_class` metadata and you do not pass `roles` or `include_role_classes`, Consist copies `"checkpoint"` and `"summary"` entries and leaves heavy `"detailed_output"` entries out of the copy. Non-copied roles stay listed in `manifest.json` and retain any remote URI-scheme locations (`s3://`, `gs://`, `globus://`, `file://`) in `locations.json`.
- **Custom directory layouts:** Pass `role_layout` (a dict or callable `(role, entry) -> relative_path`) to match an existing project folder convention. Consist rejects collisions with reserved sidecar names (`manifest.json`, `locations.json`, `receipts.json`) and overlapping destination prefixes.
- **Store-backed roles:** By default, selected store roles raise an error because Consist does not copy store-managed bytes. Use `store_policy="retain_reference"` to retain active store locations, including local references, without copying store bytes into `bundle_root`; stores already materialized inside `bundle_root` become bundle-relative (`site="bundle"`), whereas external stores retain a `file://` reference to the source path (so for a self-contained cold handoff directory, copy/hardlink the store into `bundle_root` first). Locally resolvable stores are verified when `verify=True`; remote-only stores are reported as skipped. Use `store_policy="exclude"` for the existing non-local-reference-only behavior.
- **Safe staging and verification:** Consist resolves all source paths before creating `bundle_root`, uses `"hardlink_or_copy"` (or `"copy"` for mutable directory stores where hardlinks could be mutated in place), and runs `verify_manifest` on the exported bundle before returning (`verify=True` by default).

### Zero-server shared registries (`DirectoryRegistryClient`)

Teams often need a shared catalog of published manifests, known storage locations, validation receipts, and named aliases (such as `"austin-baseline/latest"`) without running a web service.

`DirectoryRegistryClient` implements Consist's `RegistryClient` protocol over a plain directory, such as a shared HPC filesystem or a Git repository cloned onto an air-gapped compute node:

```text
<registry_root>/
├── manifests/<scheme_slug>/<hex[:2]>/<hex>.manifest.json
├── locations/<scheme_slug>/<hex[:2]>/<hex>.locations.json   # keyed by artifact digest
├── receipts/<scheme_slug>/<hex[:2]>/<hex>.receipts.json     # keyed by manifest digest
└── aliases/<namespace>/<alias>.json                         # current pointer + annotations
```

```python
from pathlib import Path
from consist.manifest import (
    ByteLocationRecord,
    DirectoryRegistryClient,
    resolve_manifest,
)

registry = DirectoryRegistryClient(Path("/shared/scenario-registry"))

# Publish a manifest alongside remote/site-scoped locations and bind an alias
digest = registry.publish_manifest(
    manifest,
    locations=[
        ByteLocationRecord(
            digest=manifest.entries["transportation.skims"].digest,
            uri="s3://my-bucket/austin/2030/skims.omx",
            site="aws-us-west-2",
        )
    ],
    namespace="austin",
    alias="baseline-2030",
    reason="initial calibrated baseline",
    assigned_by="alice",
)

# Later, on another machine or compute node, resolve the alias back to a full manifest
loaded = resolve_manifest(registry, "austin", "baseline-2030")
assert loaded is not None
assert loaded.canonical_digest == digest

# Promote the alias with compare-and-swap protection against concurrent updates
registry.promote_alias(
    "austin",
    "baseline-2030",
    target_digest=digest,
    expected_current_digest=digest,
    reason="verified on cluster",
    assigned_by="bob",
)
```

Design details that keep shared registries reliable:

- **Identity-only manifest storage:** `publish_manifest` stores the canonical identity-only form in `manifests/` (stripping `scenario`, `role_class`, and `meta`) and saves those labels (`scenario`, `meta`, `role_classes`, `entry_meta`) on the alias record. `resolve_manifest(client, namespace, alias)` re-hydrates the labels onto the manifest while preserving `canonical_digest`.
- **Portable locations only:** Shared registries reject non-URI paths and local-only sites (`site="local"`, `site="bundle"`) so machine-local scratch paths never leak into a team catalog.
- **Safe concurrent writes:** Per-shard `.lock` files (with PID/token checks and stale-lock recovery) paired with atomic temp-file `os.replace` writes protect against partial files. `promote_alias` supports `expected_current_digest` compare-and-swap so concurrent promotions raise `AliasConflictError` instead of silently clobbering each other.
- **Cross-platform sharding:** Scheme names are encoded bijectively via `encode_scheme_slug` (for example `ctd2:sha256` becomes `ctd2~~sha256`), keeping paths valid on Linux, macOS, Windows, and Git hosts.

---

## 6. Tracker & Scenario Integration

Layer-2 `Tracker` and `ScenarioContext` integrate directly with `RealizationManifest` and `ManifestEntry`:

- **Consuming manifests as step inputs (`tracker.run(..., inputs=manifest)` / `sc.run(..., inputs=manifest)`):** Bind a `RealizationManifest` (or a role-filtered `manifest.select(...)`) or individual `ManifestEntry` items as tracked run inputs so Consist computes step cache keys from the bound roles' content digests, `parameters`, and `schema_ref`, and records `input_identity` bindings for `CacheMissExplainer`.
- **Exporting tracked runs (`run.export_manifest(...)` / `sc.export_manifest(...)` / `consist.export_manifest(...)`):** Emit a `RealizationManifest` and portable `LocationIndex` directly from a completed run or scenario (preserving step-level `derived_from` lineage on scenario exports), translating Consist mount URIs (`workspace://...`, `inputs://...`) into bundle-relative paths or site-scoped `file://` URIs and re-hashing or rejecting non-portable local digests.
- **Resolving manifest locations (`resolve_location_path(...)`):** Resolve a manifest role to a local `Path` using the same member-matching and site/bundle-root rules as `verify_manifest` and `export_bundle`.

---

## Related Documentation

- **[Realization Manifests API Reference](../api/manifest.md)**: Full class and function reference for `consist.manifest`.
- **[Content & Tabular Digests API Reference](../api/digest.md)**: Full function reference for `consist.digest`, `ctd2`, and logical matrix hashing.
- **[Mounts & Portability](../mounts-and-portability.md)**: How Layer-2 `Tracker` mounts make DuckDB-tracked paths portable across machines.
- **[Artifact Admission API](../api/admission.md)**: Boundary checks for prior-run and declared-digest expectations.
- **[How Consist Works](../architecture.md)**: Mental model for names, fingerprints, locations, and run signatures.
