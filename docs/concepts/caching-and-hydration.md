# Caching and Hydration

Consist's execution loop is:

```text
declare inputs -> compute signature -> check cache -> hydrate or execute
```

This page focuses on the run signature, cache hit/miss behavior, hydration
versus filesystem materialization, and the policy knobs you are likely to use.
For runnable workflow patterns, see the [Usage Guide](../usage-guide.md).

## Which Layer Am I In?

Consist uses a few related mechanisms to make prior work reusable. Keep the
layer straight before choosing an option:

| Layer | Question it answers | Main surface |
|---|---|---|
| Cache reuse | Can this step skip execution? | Run signature and cache lookup |
| Metadata hydration | Which prior artifacts belong to this result? | Default cache-hit behavior |
| Filesystem materialization | Do bytes need to exist at a local path? | `cache_hydration`, requested input staging, `hydrate_run_outputs(...)` |
| DuckDB ingestion | Should tabular bytes be queryable and recoverable from the database? | `tracker.ingest(...)`, `consist.load_df(..., db_fallback=...)` |

This page uses **materialization** to mean filesystem byte recovery or staging.
DuckDB ingestion is a storage/querying choice covered in
[Data Storage and Ingestion](data-materialization.md).

## Core Terms

| Term | Meaning |
|---|---|
| Signature | Deterministic fingerprint built from code identity, config identity, and input identity. Used for cache lookup. |
| Cache hit | A completed prior run has the same signature and reusable outputs. |
| Cache miss | No reusable completed run matches, so Consist executes the step. |
| Hydration | Recover artifact metadata, paths, and provenance records. |
| Filesystem materialization | Ensure artifact bytes exist at a target filesystem path. |
| DuckDB ingestion | Store tabular artifact bytes in DuckDB for SQL analysis and database fallback. |
| Ghost mode | Recovery path when provenance exists but original files are missing. |

Hydration and filesystem materialization are deliberately separate. A cache hit
can return artifact metadata without copying bytes.

## Run Signature

For `Tracker.run(...)`, `Tracker.trace(...)`, `ScenarioContext.run(...)`, and
`ScenarioContext.trace(...)`, the practical signature model is:

```text
signature = code identity + config identity + input identity
```

### Code Identity

By default, Consist uses repository Git state. Consist requires a truthful,
non-empty code identity before it performs reusable cache lookup. For
function-shaped steps outside a Git repository, the default `repo_git` request
falls back to hashing the callable's defining module. The resolved mode is
persisted as `callable_module`; it is never mislabeled as `repo_git`.

For function-shaped steps, you can also select a code identity explicitly with
`CacheOptions`:

```python
from consist import CacheOptions

cache_options = CacheOptions(
    code_identity="callable_module",
    code_identity_extra_deps=["shared/helpers.py"],
)
```

Supported modes are:

| Mode | Use when |
|---|---|
| `repo_git` | Repository state is the right invalidation boundary. |
| `callable_module` | Unrelated repo edits should not invalidate this callable. |
| `callable_source` | Only the function source should drive code identity. |

Use `code_identity_extra_deps` when a callable-scoped mode also depends on
helper files. `callable_module` is the safer non-Git fallback because it also
captures same-file helpers and constants.

If repository identity is unavailable and no callable is present, Consist raises
`CodeIdentityUnavailableError` before creating a reusable cache candidate. The
same fail-closed behavior applies when an explicitly selected callable mode
cannot inspect its callable; Consist never retries that request as `repo_git`
and never uses a constant `unknown_code_version` or a timestamp nonce.

Consequently, unchanged callable-module code outside Git can reuse a completed
run, while editing that module produces a new code digest and a cache miss.

### Config Identity

`config={...}` contributes to the signature. Adapters can also contribute
canonical config identity through `adapter=...`. Query-oriented facets are for
filtering and grouping; do not rely on them as a replacement for identity
inputs or config.

Identity-bearing configurations are canonicalized deterministically across
Python processes. Set members are recursively normalized. Members that remain
mutually comparable retain Consist's legacy natural ordering; heterogeneous
JSON-compatible sets such as `{"alpha", "beta", 1}` use compact, sorted JSON
tokens instead, giving them one stable identity even when their members are not
mutually comparable in Python. Values that cannot be represented in JSON fail
during identity construction; they do not receive a warning and a best-effort
hash. This contract does not perform Unicode normalization or coerce
numerically distinct values.

See [Config Management](config-management.md) for config/facet guidance.

### Input Identity

For the `run(...)`, `trace(...)`, and Scenario orchestration APIs, Consist asks
whether this is the same action applied to the same bound inputs. The
`sha256:action-v2:` input identity therefore includes:

- the resolved code identity mode and digest
- each input's role, such as `baseline`, `candidate`, or dependency position
- selectors such as the artifact driver, table path, or array path
- the strongest safe identity available for the artifact

Roles matter. Swapping two artifacts between `baseline` and `candidate` is a
cache miss even when the set of input artifacts is otherwise unchanged.

When an artifact has an immutable content identity -- a full-file SHA-256 or a
validated directory manifest -- Consist can recognize the same content even
when a different upstream run produced it. Otherwise, Consist falls back to a
provenance-sensitive identity. Fast filesystem observations and legacy hashes
with unclear semantics do not enable content-based cache reuse.

This makes an important workflow sequence possible:

```text
A v1 runs -> produces fully attested bytes X -> B runs on X
A's code changes
A v2 runs -> still produces fully attested bytes X -> unchanged B can hit cache
A v3 runs -> produces bytes Y                  -> B misses and runs
```

Changing A's code always invalidates A itself; Consist does not predict whether
new code will produce the same output. It can skip B only after A runs and B's
own code, config, input role, selector, and attested input content all match a
prior execution.

Strict Scenario execution also includes the frozen binding identity in
`action-v2`. Direct `begin_run(...)` and `start_run(...)` lifecycle calls retain
legacy input hashing. Legacy and `action-v2` cache entries intentionally do not
cross-match.

Use `identity_inputs=[...]` for additional hash-only files or directories that
should affect the signature without being passed as callable inputs.

## Hit and Miss Behavior

On a cache hit, Consist:

- Finds a matching completed prior run.
- Hydrates the prior output artifacts into the current result.
- Preserves lineage to the producing run.
- Skips callable execution for `run(...)`-style function execution.

On a cache hit, Consist does not automatically copy every output file into the
new run directory. That only happens when a filesystem materialization policy
asks for it.

On a cache miss, Consist executes the step, records a new run, logs declared
outputs, and stores enough identity metadata to explain future hits and misses.

`trace(...)` is different from function-shaped `run(...)`: the Python block is
entered so you can perform explicit lifecycle work. Use `run(...)` when
skip-on-hit callable execution is the important behavior.

## Diagnosing Cache Misses

Start with the persisted identity summary:

```python
run = tracker.get_run("run_id")
summary = run.identity_summary

print(summary["signature"])
print(summary["code_version"])
print(summary["config_hash"])
print(summary["input_hash"])
print(summary.get("identity_inputs"))
```

If a run re-executed, inspect the cache miss explanation:

```python
explanation = run.meta.get("cache_miss_explanation")

if explanation:
    print(explanation["reason"])
    print(explanation.get("candidate_run_id"))
    print(explanation.get("matched_components"))
    print(explanation.get("mismatched_components"))
    print(explanation.get("details", {}))
```

Common reasons include config drift, input drift, code drift, invalid cached
outputs, or no similar prior run.

For an `action-v2` run, `summary["input_identity"]["bindings"]` records the
requested binding occurrence. Each binding's `evidence` says whether Consist
used verified content (`identity_strength == "content-v1"`) or conservatively
used provenance (`"legacy-provenance-v1"`), with a stable `fallback_reason`
when the latter applies. The role and selector remain part of action identity;
the evidence is explanatory metadata and does not change cache matching.

On a cache hit, `summary["cache"]["source_run_id"]` identifies the prior run
that supplied the reused outputs. Compare that source run's input links with the
requested run's input links when the same content was supplied by a different
upstream occurrence.

## Hydration vs Filesystem Materialization

Hydration recovers information about an artifact:

- artifact key
- producing run
- logical URI and resolved path
- metadata and format
- canonical fingerprint on `artifact.hash`

Filesystem materialization moves or recreates bytes:

- copy a cached output to a requested path
- stage an input file for a path-bound tool
- export an ingested CSV/Parquet artifact from DuckDB fallback
- restore historical outputs into a restart workspace

Default cache-hit behavior is metadata hydration. This keeps parameter sweeps
and large simulations from duplicating files unnecessarily.

Use `consist.load_df(...)`, `consist.load(...)`, or `consist.load_relation(...)`
when you need to read artifact bytes. See
[Data Storage and Ingestion](data-materialization.md) for ingestion and database
fallback behavior.

### Store-Backed Artifacts & Object Drivers

For artifacts backed by a store rather than a single flat file (`storage_kind="store"`
or a registered [`ObjectDriver`](../api/object_drivers.md)):

- **No flat-file materialization or archiving**: Store artifacts are not copied
  as local files during `cache_hydration`, input staging, or `archive_run_outputs(...)`.
- **Driver-backed cache validation**: Cache verification and digest computation
  delegate to the store driver's registered portable digest scheme.
- **Reusing a result:** On a cache hit, Consist returns the recorded reference
  without loading or copying the store. For example, the reference might point
  to one version of a population, not contain the population itself.
- **Loading the data (hydration):** When a step needs to run on a cache miss,
  it may need the population itself. Use `consist.load(...)` to read it
  explicitly, or request automatic loading with `input_binding="loaded"` or a
  parameter annotated with one of the driver's `supported_types`. Each uses
  `ObjectDriver.load(...)` to turn the reference into a Python object.

A cache hit tells you what the earlier run produced. It does **not** tell you
whether the external store still holds the same data. Consist trusts the
recorded reference by default. That works well when the reference identifies
fixed content, such as a specific commit ID.

If someone can replace the population under the same name, check its current
content when logging the artifact with `validate_content_hash=True` or
`bypass_digest_cache()`. To rerun the computation instead of reusing the cached
result, use `CacheOptions(cache_mode="overwrite")`.

## Cache Hydration Policies

Set byte-availability behavior with `CacheOptions(cache_hydration=...)` on
`run(...)`, or the equivalent lifecycle argument on lower-level APIs. Some
policies apply only after a cache hit; `inputs-missing` applies before
executing a cache miss.

| Policy | Phase | Behavior | Typical use |
|---|---|---|---|
| `metadata` | Cache hit | Hydrate artifact records only. | Default for provenance and most analysis. |
| `inputs-missing` | Cache miss | Materialize missing declared inputs before execution. | Continue workflows across run directories. |
| `outputs-requested` | Cache hit | Materialize selected cached outputs to requested paths. | External tools need known output filenames. |
| `outputs-all` | Cache hit | Materialize all cached outputs under a target directory. | Build a self-contained local copy. |

For `outputs-requested`, provide explicit output paths. For `outputs-all`,
provide a target output directory. `run(...)` accepts the high-level
`output_paths={...}` pattern for requested outputs.

For cache reuse, `outputs-requested` is an all-or-miss contract. Consist stages
and validates every requested output before it reports a cache hit. A candidate
with a missing key, unavailable source, partial materialization, destination
failure, or artifact identity mismatch is ineligible; Consist tries another
same-identity candidate when available, otherwise it executes through the
ordinary cache-miss path. Requested destination paths do not enter cache
identity.

`cache_hydration_failure="miss"` remains available for lower-level direct
hydration calls; cache reuse already uses strict candidate admission for this
policy. It is not a replacement for eager cached-artifact validation,
source-root selection, or restart recovery.

## Input Binding and Hydration

`input_binding` controls what the callable receives. `cache_hydration` controls
which cached bytes are made available. They often work together, but they are
not the same knob.

| Input binding | Callable receives | Hydration concern |
|---|---|---|
| `"paths"` | Local `Path` objects | Inputs must resolve to usable local files or directories. |
| `"loaded"` | Loaded Python objects | Consist can load from files or supported ingested storage. |
| `"none"` | Nothing automatically | Inputs still affect identity and lineage. |

Path-bound workflows often use `cache_hydration="inputs-missing"` when work
moves across run directories. Loaded workflows can often keep
`cache_hydration="metadata"` and load data on demand.

By default, `inputs-missing` restores only destinations that are absent. If a
path-bound legacy workflow reuses the same filename for different logical
artifacts, opt into validation:

```python
from consist import CacheOptions

cache_options = CacheOptions(
    cache_hydration="inputs-missing",
    validate_materialized_inputs=True,
)
```

With validation enabled, Consist preserves an existing destination unless it can
prove from a portable artifact hash that the bytes are stale. Proven stale
inputs are restored from the historical root, artifact `recovery_roots`, or the
ingested DB fallback when available.

Use this for in-place legacy workflows where one live filename can represent
different logical artifacts at different points in the workflow, as long as the
earlier artifact has recoverable bytes and a portable full-content hash.

## Requested Input Staging

Requested input staging is input-side materialization attached to normal run
execution. Use it when a declared input has a canonical provenance identity but
the callable needs it at an exact workspace-local path.

```python
from pathlib import Path

from consist import ExecutionOptions

result = tracker.run(
    fn=run_tool,
    inputs={"config_path": config_artifact},
    outputs=["report"],
    execution_options=ExecutionOptions(
        input_binding="paths",
        input_materialization="requested",
        input_materialization_mode="copy",
        input_paths={
            "config_path": tracker.run_dir / "workspace" / "tool-config.yaml"
        },
    ),
)
```

This staging runs before execution on cache misses and before returning cached
results on cache hits. It keeps `inputs={...}` as the source of identity and
lineage while making fixed-path tools practical.

Use low-level `stage_artifact(...)` or `stage_inputs(...)` only when staging is
needed outside a run lifecycle. See [Materialization](../api/materialize.md).

## Output Recovery and Historical Hydration

For restart or archive workflows, prefer `hydrate_run_outputs(...)` over
manually copying old output paths. It returns keyed hydration records that say
which requested outputs were restored, where they landed, and whether the
resulting detached artifact is resolvable.

When restart code needs to choose the historical run first, use
`find_matching_run(...)` with semantic fields such as `model`, `stage`,
`phase`, `year`, `iteration`, `cache_epoch`, and `run_scope`, then pass the
matched run ID to `hydrate_run_outputs(...)`.

Recovery sources are checked in this order:

1. Per-call `source_root=...`
2. Historical source path or recorded mount root
3. `artifact.meta["recovery_roots"]`
4. DuckDB export fallback for ingested CSV/Parquet artifacts

See [Materialization](../api/materialize.md) for the detailed status meanings
and archive helpers.

### Materialization Copy Mode & Validation

When `cache_hydration` copies cached outputs into a workspace (for example
`outputs-requested` or `outputs-all`), `CacheOptions` exposes two performance
and safety controls:

- **`materialize_copy_mode`** (`"auto"`, `"copy"`, `"reflink"`, `"hardlink"`):
  - `"auto"` *(default)* tries copy-on-write reflinks (`clonefile` on macOS,
    `FICLONE` on Linux) and falls back to `shutil.copy2`. It never silently
    hardlinks an archive source directly into your workspace.
  - `"hardlink"` uses `os.link` when source and destination share a filesystem
    (such as Lustre scratch and archive mounts), falling back to `shutil.copy2`
    across filesystems (`EXDEV`). Consist unlinks destinations before
    overwriting so replacing outputs is safe, **but only use `"hardlink"` when
    downstream steps will not mutate the materialized file in-place** (for
    example, in-place HDF5/Zarr appends would mutate the shared archive inode).
  - `"reflink"` and `"copy"` force CoW-or-copy and full `shutil.copy2`,
    respectively.
- **`validate_cached_outputs`** (`"lazy"`, `"eager"`):
  - `"lazy"` *(default)* verifies destination existence and file-vs-directory
    parity without walking every member of multi-file directory artifacts (such
    as multi-thousand-chunk Zarr stores).
  - `"eager"` runs full directory manifest validation during hydration.

## Policy Summary

| Goal | Prefer |
|---|---|
| Fast reruns without copying large outputs | `cache_hydration="metadata"` |
| Fast multi-GB `outputs-requested` replay on shared Lustre/GPFS (read-only/replace-only) | `CacheOptions(cache_hydration="outputs-requested", materialize_copy_mode="hardlink")` |
| Continue a workflow when cached inputs are missing locally | `cache_hydration="inputs-missing"` |
| Restore stale path-bound cache-miss inputs only when hash-proven wrong | `CacheOptions(cache_hydration="inputs-missing", validate_materialized_inputs=True)` |
| Give a path-bound callable exact input filenames | `ExecutionOptions(input_materialization="requested", input_paths={...})` |
| Give an external consumer selected cached outputs | `cache_hydration="outputs-requested"` plus requested output paths |
| Make all cached outputs local | `cache_hydration="outputs-all"` |
| Find the prior run for restart recovery | `find_matching_run(...)` |
| Rehydrate old run outputs into a new workspace | `hydrate_run_outputs(...)` |
| Query or recover tabular bytes from DuckDB | Ingest artifacts; see [Data Storage and Ingestion](data-materialization.md) |

## Intentional Invalidation

Use explicit version knobs when a schema or semantic change should invalidate
cache even if file hashes did not change:

```python
from consist import CacheOptions, Tracker, define_step

tracker = Tracker(run_dir="runs", cache_epoch=2)


@define_step(cache_version=3)
def simulate(...):
    ...


result = tracker.run(
    fn=simulate,
    cache_options=CacheOptions(cache_version=4),
)
```

Use the narrowest invalidation boundary that matches the change: step version,
scenario epoch, or tracker epoch.

## Related Pages

- [Usage Guide](../usage-guide.md): choosing `run`, `trace`, `scenario`, input
  binding, and step references.
- [Data Storage and Ingestion](data-materialization.md): ingestion, hot/cold data,
  hybrid views, and loader fallback.
- [Materialization](../api/materialize.md): input staging,
  `hydrate_run_outputs(...)`, and recovery status objects.
- [Run API](../api/run.md): accepted options and generated reference.
- [Core Concepts Overview](overview.md): one-line definitions and the mental
  model for runs, artifacts, scenarios, and couplers.
