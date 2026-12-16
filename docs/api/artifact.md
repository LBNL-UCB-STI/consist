# Artifact

`Artifact` represents a tracked input or output file with stable provenance
metadata (`run_id`, `hash`, `container_uri`, driver, and custom metadata).

Container-backed child artifacts, such as HDF5 tables discovered from a parent
file, are still ordinary `Artifact` rows. Consist records their canonical
parent-child relation on `artifact.parent_artifact_id`. Legacy metadata-based
links in `artifact.meta["parent_id"]` remain for compatibility and debugging,
but new code should treat `parent_artifact_id` as the source of truth.

## When to use `Artifact` directly

- You want to pass outputs from one step to another (`inputs={...}` mappings).
- You need a portable path via `artifact.path` rather than hard-coded file paths.
- You need metadata checks (`artifact.get_meta(...)`, `artifact.is_tabular`,
  `artifact.is_matrix`) before loading.
- You need to inspect or traverse container child-artifact relations after
  logging, hydration, or query retrieval.

## Container child artifacts

Use `Tracker.get_child_artifacts(...)` and `Tracker.get_parent_artifact(...)`
to navigate first-class parent-child artifact relations. This is the supported
query surface for HDF5 container artifacts and other container-child patterns.

The parent-child relation describes lineage and container membership; it does
not by itself make a child artifact independently recoverable. For HDF5
containers, recovery authority comes from the parent container policy recorded
by `log_h5_container(...)`. The default restart-safe pattern is parent-file
recovery with descriptive child `h5_table` artifacts.

## Minimal runnable example

```python
from pathlib import Path
import consist
from consist import Tracker

tracker = Tracker(run_dir="./runs", db_path="./provenance.duckdb")

def write_output() -> Path:
    out = consist.output_path("report", ext="txt")
    out.write_text("hello\n")
    return out

with consist.use_tracker(tracker):
    result = consist.run(fn=write_output, outputs=["report"])

artifact = result.outputs["report"]
print(artifact.key)
print(artifact.path)
print(artifact.path.read_text().strip())
```

See [API Helpers](api_helpers.md) for helper functions that return and consume
artifacts (`consist.run`, `consist.ref`, `consist.refs`, `consist.load*`).
For query helpers that traverse child artifacts, see
[Tracker](tracker.md#tracker).

## Store-Backed Artifacts & `HasConsistArtifact`

Artifacts are not limited to single flat files. When a workflow passes around
domain objects backed by a store or custom container (such as a multi-file
delta store or database-backed handle), that object can implement the
[`HasConsistArtifact`](#consist.types.HasConsistArtifact) protocol:

```python
from consist.types import ArtifactDescriptor, HasConsistArtifact

class PopulationStoreHandle:
    def to_consist_artifact(self) -> ArtifactDescriptor:
        return {
            "uri": "inputs://pop_store",
            "driver": "pop_store",
            "storage_kind": "store",
            "member": "2030",
        }
```

Objects implementing `HasConsistArtifact` can be passed directly in `inputs={...}`,
returned from a step's `outputs`, or logged via `log_artifact(...)` /
`log_input(...)` / `log_output(...)`. The object returns an
[`ArtifactDescriptor`](#consist.types.ArtifactDescriptor) that tells Consist
what to record. Consist turns that description into a standard `Artifact`.

Give exactly one location: `path` or `uri`. All other fields are optional:

- `member` selects the data within that location, such as one version of a
  population in a shared store. `driver` tells Consist how to read it.
- `storage_kind` says who manages the data: Consist (`"file"`) or an external
  store (`"store"`). All declarations must agree with each other and with the
  registered driver.
- `digest` is a fingerprint of the content. If the object already knows it,
  it can supply that value, but it must match what the driver would calculate
  for the same content.
- `key` names the artifact and `meta` carries additional information about it.

When `storage_kind="store"` (either in the descriptor's `storage_kind`/`meta`
or via a registered [`ObjectDriver`](object_drivers.md)):

- Consist skips flat-file staging, filesystem materialization, and file archiving
  for the store artifact.
- Cache validation and portable `location_id` assignment use the store driver's
  registered digest scheme rather than raw file hashing.
- `consist.load(...)` and type-annotated step inputs delegate loading to the
  registered `ObjectDriver`.

See [Object & Store Drivers](object_drivers.md) for implementing and registering
custom `ObjectDriver` plugins.

## Archived Outputs

`tracker.archive_run_outputs(...)` and
`tracker.archive_current_run_outputs(...)` return `ArchivedOutputs`, a
dict-like mapping of archived paths. Use `.paths` when you want the explicit
read-only archived-path mapping, and use `.outputs` when you want the refreshed
artifacts with the new recovery root already attached for downstream
`inputs=...` reuse.

::: consist.models.artifact.Artifact
    options:
      show_source: false
      show_root_heading: false
      show_root_toc_entry: false
      members:
        - abs_path
        - path
        - is_matrix
        - is_tabular
        - created_at_iso
        - get_meta

::: consist.types.HasConsistArtifact
    options:
      show_root_heading: true

::: consist.types.ArtifactDescriptor
    options:
      show_root_heading: true
