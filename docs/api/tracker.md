# Tracker

`Tracker` is the core class for provenance persistence, cache lookups, and query
access. If you want explicit control over where state is stored and how runs are
executed, start here.

## When to use `Tracker`

- You are building a reusable library or service and want explicit dependencies.
- You want direct control over lifecycle methods like `start_run`, `run`,
  `scenario`, and query methods (`find_runs`, `run_set`, `get_artifact`,
  lineage helpers).
- You want to avoid relying on global context (`consist.use_tracker(...)`).

Run lookup helpers expose workflow-aware filters such as `stage=` and
`phase=`. Use those when you need to query by lifecycle step or pipeline stage
instead of treating those values as opaque metadata.

Tracker also exposes first-class container child-artifact queries.
`get_child_artifacts(...)` returns children ordered by creation time ascending,
and `get_parent_artifact(...)` resolves the canonical parent relation for a
child artifact. These helpers prefer `Artifact.parent_artifact_id` and fall
back to legacy `artifact.meta["parent_id"]` rows when older databases are
opened.

## Built-in schema packs

Tracker can pre-register Consist-provided schema packs so their tables are
available as typed views without manual schema wiring. Use
`builtin_schemas=["gtfs"]` when you want the standard GTFS tables ready for
querying:

```python
from consist import Tracker

tracker = Tracker(
    run_dir="./runs",
    db_path="./provenance.duckdb",
    builtin_schemas=["gtfs"],
)
```

This opt-in keeps GTFS visible only for projects that need transit data. The
standard GTFS tables are registered for querying, while feed-specific extras
can still flow through the raw tabular path when you need them.

## Archive-aware mounts

Use `mounts` for execution-time host paths and `archive_mounts` for
archive-relative roots that CLI inspection can apply after a run has moved.
This is useful for HPC workflows where artifacts are logged on node-local
scratch and later promoted to durable storage:

```python
tracker = Tracker(
    run_dir="/local/job123/pilates-run",
    db_path="/local/job123/pilates-run/.consist/provenance.duckdb",
    mounts={
        "workspace": "/local/job123/pilates-run",
        "beam_input": "/local/job123/pilates-run/beam/input",
    },
    archive_mounts={
        "workspace": ".",
        "beam_input": "beam/input",
    },
)
```

If an artifact is logged as `beam_input://seattle/lccm-long.csv`, then later
inspection with:

```bash
consist shell \
  --db-path /archive/pilates-run/.consist/provenance.duckdb \
  --run-dir /archive/pilates-run \
  --trust-db
```

resolves it under `/archive/pilates-run/beam/input/seattle/lccm-long.csv`.
Explicit `--mount` values still take precedence over archive mounts.

## GTFS canonicalization

Use `Tracker.canonicalize_gtfs(...)` when a transit feed should contribute
semantic identity, not just a raw file hash. The method runs inside an active
run, logs the source feed artifact, writes a selected-service manifest, records
`gtfs_source_bundle_hash` and `gtfs_service_slice_hash` on run metadata, logs a
logical `selected_service_artifact`, logs selected GTFS tables as child
artifacts, and optionally ingests supported tables into typed views.

```python
from consist.models.gtfs import GtfsRoutes

with tracker.start_run("weekday_transit", "gtfs"):
    weekday = tracker.canonicalize_gtfs(
        ["./inputs/beartransit-ca-us.zip"],
        service_date="2021-09-07",
        feed_keys=["beartransit"],
    )

trips = tracker.load(weekday.table_artifacts["trips"]).df()
children = tracker.get_child_artifacts(weekday.selected_service_artifact)
RouteView = tracker.view(GtfsRoutes)
```

`selected_service_artifact` is the traversal parent for selected tables.
`manifest_artifact` is the JSON diagnostics and identity manifest. Use
`get_child_artifacts(weekday.selected_service_artifact)` to inspect selected
table artifacts and preview the parent artifact for a GTFS service summary.
Rows ingested into typed GTFS views use the selected-service parent as
`consist_artifact_id`, so that field identifies the semantic service slice
rather than an individual physical table artifact. The selected-service parent
is a logical artifact backed by the manifest file; preview it for a summary and
load the child table artifacts for rows.

Raw GTFS driver loads remain source-faithful. Consist-managed columns such as
`feed_key` appear on canonical selected-service tables, not on raw member loads.
For the walkthrough, see [Example Gallery](../examples.md) and
[GTFS Support](../integrations/gtfs.md).

## Minimal runnable example

```python
from pathlib import Path
import consist
from consist import Tracker

tracker = Tracker(run_dir="./runs", db_path="./provenance.duckdb")

def write_summary() -> Path:
    out = consist.output_path("summary", ext="txt")
    out.write_text("summary\n")
    return out

result = tracker.run(fn=write_summary, outputs=["summary"])
latest = tracker.find_latest_run(model=result.run.model_name)

print(result.run.id)
print(latest.id if latest else None)
```

`find_runs(...)` and `find_latest_run(...)` accept `stage=` and `phase=` as
first-class workflow filters, alongside the existing run dimensions such as
`year`, `iteration`, `model`, and `status`. They also accept `facet=` for exact
matches against persisted facet values. Consist mirrors the workflow values
into `run.meta` for backward compatibility, but the canonical fields live on
`Run`.

Use `find_matching_run(...)` when a workflow needs the latest prior run matching
a semantic target rather than a unique database row. It returns `None` when no
run matches, preserves query errors, and supports explicit `cache_epoch=`
matching plus a caller-owned `run_scope=` prefix on `Run.id` or
`Run.description`.

```python
previous = tracker.find_matching_run(
    model="traffic_assignment",
    stage="assignment",
    phase="run",
    status="completed",
    year=2030,
    iteration=2,
    cache_epoch=4,
    run_scope="scenario_2030_base",
)
```

For top-level wrappers around these methods, see [API Helpers](api_helpers.md).
For grouped workflows, see [Workflow Contexts](workflow.md).

## Container child artifacts and HDF5 helpers

Use `log_h5_container(...)` when you want to log an HDF5 file as one container
artifact plus optional child `h5_table` artifacts. The HDF5 logging surface now
supports:

- `child_specs={...}` keyed by HDF5 dataset path for per-child semantic
  customization
- `child_selection="all" | "include_only"` to either customize discovered
  children or restrict logging to the paths named in `child_specs`
- child-spec fields that mirror normal artifact ergonomics: `key`,
  `description`, `facet`, `facet_schema_version`, `facet_index`, and extra
  metadata
- `container_recovery_unit="parent_file"` and
  `child_recovery_policy="descriptive_only"` to make HDF5 recovery semantics
  explicit when the parent file is the authoritative recovery unit

Use `log_h5_table(...)` when you want to register a single child artifact
without scanning the whole container. It accepts the same semantic metadata
surface (`description`, `facet`, `facet_schema_version`, `facet_index`) and can
link the child to a parent container artifact.

For HDF5 containers, a child table artifact is not independently recoverable
unless its parent container policy explicitly allows child recovery. The current
safe policy for restart-critical HDF5 files is to register verified recovery
copies on the parent H5 artifact and keep child `h5_table` artifacts
descriptive-only for schema, lineage, diffing, and diagnostics.

```python
from consist import H5ChildSpec

container, children = tracker.log_h5_container(
    "input_data_for_2019_outputs.h5",
    key="usim_input_archive_2019",
    child_selection="include_only",
    child_specs={
        "/households": H5ChildSpec(key="usim_households"),
        "/persons": H5ChildSpec(key="usim_persons"),
    },
    container_recovery_unit="parent_file",
    child_recovery_policy="descriptive_only",
)
```

## Constructing with `TrackerConfig`

Use `Tracker.from_config(...)` when you want a typed configuration object for
tracker construction.

```python
from consist.core.tracker import Tracker
from consist.core.tracker_config import TrackerConfig

config = TrackerConfig(run_dir="./runs", db_path="./provenance.duckdb")
tracker = Tracker.from_config(config)
```

## Public identity kwargs (`run` / `trace`)

Use `adapter` and `identity_inputs` on `Tracker.run(...)` and
`Tracker.trace(...)`:

```python
result = tracker.run(
    fn=simulate,
    adapter=activitysim_adapter,
    identity_inputs=[("asim_config", asim_config_dir)],
)

with tracker.trace(
    "simulate_trace",
    adapter=activitysim_adapter,
    identity_inputs=[("asim_config", asim_config_dir)],
):
    simulate_inline()
```

`config_plan` and `hash_inputs` are not accepted on `Tracker.run(...)` and
`Tracker.trace(...)`. Use `adapter` and `identity_inputs`.

## Config Override Selectors

`Tracker.run_with_config_overrides(...)` now supports one-of base selectors:

- `base_run_id="existing_run_id"` for historical bundle/config artifacts (automatically resolves cache-hit runs to their canonical producer run)
- `base_config_dirs=[Path("configs"), ...]` for first-run override execution

Use exactly one selector. Passing both raises a `ValueError`.

`base_primary_config=...` is optional and only applies with
`base_config_dirs` (for adapters that require/accept a primary config hint).

`run_with_config_overrides(...)` also accepts:

- `identity_inputs=[...]`: additive hash-only inputs. These are merged with the
  adapter-resolved config identity when enabled.
- `resolved_config_identity="auto" | "off"`:
  - `"auto"` (default) injects the adapter-selected resolved config root into
    identity hashing using `identity_label`.
  - `"off"` disables that auto injection and keeps only user-provided
    `identity_inputs`.

For override runs, Consist persists standardized run metadata:
`run.meta["resolved_config_identity"]` with `mode`, `adapter`, `label`, `path`,
and `digest`.

## Command Execution (`exec`)

Use `Tracker.exec(...)` to supervise and record an external CLI binary, script,
or shell command without creating a Python wrapper callable.

```python
result = tracker.exec(
    name="calibrate_demand",
    argv=["./bin/simulate", "--config", "configs/base.yaml"],
    inputs={"config": "configs/base.yaml"},
    outputs={"summary": "outputs/summary.csv"},
    outputs_dir="outputs/",
    cwd=".",
)
```

`tracker.exec(...)` returns a `CommandExecutionResult` object containing:
- `run`: The created `Run` model instance (or `None` when `dry_run=True`).
- `inputs`: Dictionary of logged input `Artifact` instances keyed by input role.
- `outputs`: Dictionary of verified output `Artifact` instances keyed by output role.
- `exit_code`: Process exit code (or `1` if an expected output was missing).
- `stdout` / `stderr`: In-memory output text (bounded by `max_memory_stream_bytes`, default 4 MB).
- `stdout_path` / `stderr_path`: Paths to the persisted `stdout.log` and `stderr.log` sidecar files in the run directory.
- `duration`: Wall-clock execution duration in seconds.
- `plan`: Inspection dictionary populated when `dry_run=True`.

Pass `cache_mode="reuse"` (with explicit `outputs={...}` and without
`outputs_dir`, `shell=True`, or `accept_suggested=True`) to reuse cached CLI
results using `"command"` code identity (`canonical_argv` + hashed `env`
overrides), `identity_inputs`, `adapter`, `year`, `config`, and
`outputs-requested` hydration.

### Subcommand Execution inside Python Steps (`run_subcommand`)

Use `Tracker.run_subcommand(...)` (or `consist.run_subcommand(...)`) when a
Python step running inside `tracker.run(...)`, `ScenarioContext.run(...)`, or
`tracker.run_with_config_overrides(...)` needs to launch an external CLI binary.
Unlike `Tracker.exec(...)`, `run_subcommand` does not call `begin_run` or
`end_run`: it suspends file-backed DuckDB handles for the child process, tees
live `stdout.log` / `stderr.log` sidecars, records telemetry in
`run.meta["command"]` / `run.meta["commands"]`, and returns a
`SubcommandResult` (raising `CommandExecutionError` on non-zero exit when
`check=True`).

::: consist.core.tracker.Tracker
    options:
      show_source: false
      show_root_heading: false
      show_root_toc_entry: false
      members:
        - from_config
        # Core lifecycle
        - begin_run
        - start_run
        - run
        - exec
        - run_subcommand
        - run_with_config_overrides
        - trace
        - scenario
        - end_run
        - define_step
        - last_run
        - is_cached
        - cached_artifacts
        - cached_output
        - suspend_cache_options
        - restore_cache_options
        - capture_outputs
        - log_meta
        - set_output_meta
        - set_archive_root
        # Logging and loading
        - log_artifact
        - log_artifacts
        - log_input
        - log_output
        - log_dataframe
        - load
        - materialize
        - ingest
        # Querying and history
        - query_df
        - query_rows
        - find_runs
        - run_set
        - find_run
        - find_latest_run
        - find_matching_run
        - find_matching_runs
        - get_latest_run_id
        - find_artifacts
        - get_artifact
        - get_child_artifacts
        - get_parent_artifact
        - get_artifacts_for_run
        - resolve_canonical_run_id
        - get_run
        - get_run_result
        - get_run_config
        - get_run_inputs
        - get_run_outputs
        - get_config_bundle
        - hydrate_run_outputs
        - materialize_run_outputs
        - materialize_artifact
        - stage_artifact
        - stage_inputs
        - set_artifact_recovery_roots
        - register_artifact_recovery_copy
        - register_run_output_recovery_copies
        - archive_artifact
        - archive_run_outputs
        - archive_current_run_outputs
        - get_artifact_lineage
        - print_lineage
        - history
        - diff_runs
        - get_config_facet
        - get_config_facets
        - get_run_config_kv
        - get_config_values
        - get_config_value
        - get_registered_schema
        - registered_schemas
        - find_runs_by_facet_kv
        # Views and matrices
        - view
        - create_view
        - create_grouped_view
        - load_matrix
        - export_schema_sqlmodel
        - netcdf_metadata
        - openmatrix_metadata
        - spatial_metadata
        # Config canonicalization
        - canonicalize_config
        - canonicalize_gtfs
        - prepare_config
        - apply_config_plan
        - identity_from_config_plan
        # Format-specific logging
        - log_h5_container
        - log_h5_table
        - log_netcdf_file
        - log_openmatrix_file
        # Advanced / low-level
        - engine
        - set_run_subdir_fn
        - run_artifact_dir
        - resolve_uri
        - run_query
        - get_run_record
        - resolve_historical_path
        - load_input_bundle
        - get_artifact_by_uri
        - get_run_artifact
        - load_run_output
        - find_matching_run
        - on_run_start
        - on_run_complete
        - on_run_failed
