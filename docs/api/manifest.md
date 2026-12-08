# Realization Manifests (consist.manifest)

`consist.manifest` provides Consist's Layer-1 realization manifest model
(`RealizationManifest`, `ManifestEntry`), canonical `manifest_v1:sha256:...`
digesting, strict JSON serialization (`load` / `save` / `from_dict` / `to_dict`),
dependency-aware role subsetting (`select`), structural diffing (`diff_manifests`),
companion sidecar models (`LocationIndex`, `ByteLocationRecord`, `ReceiptSet`,
`ValidationReceipt`), and offline verification (`verify_manifest`).

## Layer-1 Design

Like `consist.digest`, `consist.manifest` is a strict Layer-1 module:

- **Zero heavy imports at module scope:** Importing `consist.manifest` loads only
  the Python standard library and `consist.digest` (no `duckdb`, `pyarrow`, `pandas`,
  `sqlalchemy`, `sqlmodel`, or `pydantic`).
- **Identity vs. annotation separation:** `canonical_digest` (`manifest_v1:sha256:<hex>`)
  hashes only identity-bearing fields (`manifest_version`, `schema_ref`, and per-entry
  `kind`, canonical `digest`, `parameters`, and `derived_from`). Non-identity metadata
  (`scenario`, `role_class`, and `meta`) is excluded so renaming a scenario or
  retagging an output class never invalidates downstream caches.
- **Strict parse-time validation:** `from_dict` and `load` reject unknown fields,
  duplicate JSON object keys, non-finite floats (`NaN`, `Infinity`, `-Infinity`),
  lone UTF-8 surrogates, non-portable local digest schemes (`stat_file_v1:`,
  `stat_dir_v1:`, `caller_supplied_v1:`), invalid role/namespace path segments, and
  cycles or dangling references in `derived_from`.

---

## Usage

```python
from pathlib import Path
from consist.manifest import ManifestEntry, RealizationManifest, diff_manifests

manifest = RealizationManifest(
    scenario="synergy/austin-baseline/2030",
    schema_ref="synergy-schema:sha256:" + "a" * 64,
    entries={
        "population.core": ManifestEntry(
            kind="popdelta_commit",
            digest="sha256:" + "b" * 64,
            role_class="checkpoint",
            parameters={"upto": "2030_01"},
        ),
        "transportation.polaris_demand": ManifestEntry(
            kind="table",
            digest="ctd2:sha256:" + "c" * 64,
            role_class="checkpoint",
            parameters={"sqlite_table": "Demand", "columns": ["person_id"]},
            derived_from=("population.core",),
        ),
    },
)

# Canonical identity digest (invariant to scenario, role_class, and meta)
print(manifest.canonical_digest)
# => "manifest_v1:sha256:..."

# Filter to a role subset (with or without transitive derived_from dependencies)
demand_with_deps = manifest.select(["transportation.polaris_demand"], include_dependencies=True)

# Atomic UTF-8 JSON round-trip
manifest.save(Path("run.manifest.json"))
reloaded = RealizationManifest.load(Path("run.manifest.json"))
assert reloaded == manifest

# Compare two manifests (per-role changes + transitive impact closure)
diff = diff_manifests(manifest, reloaded)
assert not diff.has_identity_changes
```

### Sidecars & Offline Verification

```python
from pathlib import Path
from consist.manifest import (
    ByteLocationRecord,
    LocationIndex,
    RealizationManifest,
    verify_manifest,
)

manifest = RealizationManifest.load(Path("run.manifest.json"))
locations = LocationIndex.from_records(
    [
        ByteLocationRecord(
            digest=manifest.entries["transportation.polaris_demand"].digest,
            uri="checkpoints/demand.sqlite",
            site="bundle",
            status="active",
        )
    ]
)
locations.save(Path("run.locations.json"))

# Verify only checkpoint roles against bundle-relative paths (or site-scoped file:// URIs)
report = verify_manifest(
    manifest,
    Path("run.locations.json"),
    role_classes=["checkpoint"],
    allow_unverified=True,
)
assert report.ok
report.to_receipt_set().save(Path("run.receipts.json"))
```

---

## API Reference

::: consist.manifest.RealizationManifest
    options:
      show_root_heading: true

::: consist.manifest.ManifestEntry
    options:
      show_root_heading: true

::: consist.manifest.ManifestDiff
    options:
      show_root_heading: true

::: consist.manifest.diff_manifests
    options:
      show_root_heading: true

::: consist.manifest.validate_role_name
    options:
      show_root_heading: true

::: consist.manifest.validate_namespace
    options:
      show_root_heading: true

::: consist.manifest.ByteLocationRecord
    options:
      show_root_heading: true

::: consist.manifest.LocationIndex
    options:
      show_root_heading: true

::: consist.manifest.ValidationReceipt
    options:
      show_root_heading: true

::: consist.manifest.ReceiptSet
    options:
      show_root_heading: true

::: consist.manifest.VerificationContext
    options:
      show_root_heading: true

::: consist.manifest.ManifestVerificationReport
    options:
      show_root_heading: true

::: consist.manifest.register_verifier
    options:
      show_root_heading: true

::: consist.manifest.verify_manifest
    options:
      show_root_heading: true

::: consist.manifest.AliasResolution
    options:
      show_root_heading: true

::: consist.manifest.AliasConflictError
    options:
      show_root_heading: true

::: consist.manifest.RegistryClient
    options:
      show_root_heading: true

::: consist.manifest.DirectoryRegistryClient
    options:
      show_root_heading: true

::: consist.manifest.resolve_manifest
    options:
      show_root_heading: true

::: consist.manifest.ExportBundleResult
    options:
      show_root_heading: true

::: consist.manifest.export_bundle
    options:
      show_root_heading: true

::: consist.manifest.encode_scheme_slug
    options:
      show_root_heading: true

::: consist.manifest.decode_scheme_slug
    options:
      show_root_heading: true
