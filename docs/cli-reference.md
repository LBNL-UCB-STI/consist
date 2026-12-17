# CLI Reference

Consist provides command-line tools to inspect, query, and compare runs and artifacts without writing Python code. Use it to answer “what ran, with what inputs, and what changed?” directly from your provenance database.

This is especially useful when you are SSH’d into a remote server or working in a headless environment: you can quickly explore runs, artifacts, and lineage from the shell without starting a Python session.

Use the one-shot commands for quick inspection and scripts. Use
`consist shell` when you want a persistent `Tracker` object linked to a
database, cached run and artifact shortcuts, and repeated queries without
typing the same paths every time.

## CLI Quick Tour

The examples below use a tiny generated provenance database. The fixture is
rebuilt during docs generation, so the terminal output is produced by the real
CLI instead of copied by hand.

```bash exec="1" result="text"
python docs/fixtures/cli-demo/create_fixture.py # markdown-exec: hide
```

Start with a database summary to orient yourself.

```console exec="1" source="console" width="100" title="Summarize a provenance database"
$ consist summary --db-path docs/fixtures/cli-demo/.generated/provenance.duckdb
```

`summary` gives you the database shape before you pick individual runs: total
runs, artifact count, date range, and model names.

Then list recent runs to find the run ID you want to inspect.

```console exec="1" source="console" width="100" title="List recent runs"
$ consist runs --db-path docs/fixtures/cli-demo/.generated/provenance.duckdb --limit 3
```

Use the `ID` column as the handle for follow-up commands such as `show`,
`artifacts`, `lineage`, and run-scoped schema inspection.

Inspect one run's artifacts to see what it read and wrote. `demo_summarize`
consumes `cleaned` and writes `summary`, so the output shows both `Input` and
`Output` directions.

```console exec="1" source="console" width="100" title="Inspect run artifacts"
$ consist artifacts demo_summarize --db-path docs/fixtures/cli-demo/.generated/provenance.duckdb --run-dir docs/fixtures/cli-demo/.generated/runs
```

`Access: primary` means the stored artifact URI resolves to an existing file
under the supplied `--run-dir`.

For tabular outputs, preview a few rows without opening Python.

```console exec="1" source="console" width="100" title="Preview a tabular artifact"
$ consist preview cleaned --db-path docs/fixtures/cli-demo/.generated/provenance.duckdb --run-dir docs/fixtures/cli-demo/.generated/runs --rows 5
```

`preview` resolves the `cleaned` CSV under `--run-dir` and prints only the
requested rows.

## Common CLI Tasks

| Task | Start with | Notes |
| --- | --- | --- |
| Initialize workspace | `consist init` | Sets up `.consist/provenance.duckdb` and `runs/` in project root. |
| Track external command | `consist exec ...` | Execute any CLI command and record input/output provenance. |
| Find recent runs | `consist runs` | Add `--model`, `--status`, `--tag`, or `--scenario` when the database is busy. |
| Inspect one run's outputs | `consist artifacts <run_id>` | Use `--expand-sets` for logical output sets. |
| Inspect recovered paths | `consist artifacts <run_id> --check-paths` | Reports the resolved local path and source. |
| Summarize recorded storage | `consist storage --group-by model,driver` | Uses database metadata, not a filesystem scan. |
| Preview data | `consist preview <artifact_key>` | Works for tabular artifacts such as CSV and Parquet. |
| Diagnose one input file | `consist admission doctor` | Compare it to one explicit input from a completed baseline run. |
| Script against provenance | `--json` | Supported by common inspection commands for `jq` or Python scripts. |
| Debug moved files | `--run-dir`, `--mount`, `--trust-db` | Keep explicit path settings authoritative; use trusted metadata fallback only when needed. |
| Explore repeatedly | `consist shell` | Caches recent run and artifact shortcuts inside the session. |

## Database Discovery

The CLI discovers the provenance database in this order:

1. Explicit `--db-path` argument
2. `CONSIST_DB` environment variable
3. **Upward directory search**: Consist walks upward from the current working
   directory looking for `.consist/provenance.duckdb`, `provenance.duckdb`, or
   a `.consist/` directory. This allows `consist exec`, `consist runs`, and
   other inspection commands to work from any subdirectory.
4. Common local subdirectories (`./data/`, `./db/`, `./.consist/`)

## Artifact Path Resolution

`Tracker.resolve_uri(uri)` translates a URI lexically and does not check whether
the target exists. Use `tracker.resolve_artifact_path(artifact)` or
`consist.resolve_artifact_path(artifact, tracker=tracker)` for an existing local
path, including recovery locations; missing or invalid artifacts return `None`.
`inspect_artifact_path` also reports the resolution source, lexical URI path,
and digest mismatches. Pass `verify_digest=True` to check content, or use
`tracker.resolve_artifact_paths(artifacts)` for bulk inspection. These inspection
APIs do not update the location ledger.

`Tracker.resolve_artifact_path` previously returned a nominal path for a missing
artifact and could update witnesses. It now returns `None` for missing or invalid
artifacts and never updates witnesses; use `resolve_uri` for the nominal path.

`consist storage --db-path provenance.duckdb --parent-id SCENARIO --json`
summarizes recorded logical and content-deduplicated bytes without traversing
artifact files. Unknown sizes are counted explicitly. `--expand-output-sets`
reports members instead of their logical parent. File counts are unknown when
any included artifact lacks a recorded count; unique bytes are estimates based
on recorded digests or URIs, not physical disk allocation.

Artifacts may be stored with workspace-relative URIs such as
`workspace://outputs/table.parquet` or relative URIs such as `./outputs/...`.
For commands that inspect, load, validate, or profile artifact files
(`artifacts`, `preview`, `validate`, `schema capture-file`, and shell
`artifacts`/`preview`/`schema_profile`), Consist resolves paths with this
precedence:

1. Explicit `--mount NAME=PATH` values
2. Explicit `--run-dir` plus persisted `archive_mounts[NAME]` entries when
   `--trust-db` is enabled
3. Explicit `--run-dir`, used as the default `workspace://` root
4. Parent directory of `--db-path` for relative `./...` artifact URIs
5. `consist_runs/` next to `--db-path` for relative `./...` artifact URIs
6. Current working directory for relative `./...` artifact URIs
7. Stored execution mount snapshots, `_physical_run_dir`, and ordered
   `artifact.meta["recovery_roots"]` (**only** when `--trust-db` is enabled)

This keeps explicit CLI settings authoritative while still supporting
archived or moved run directories. Use `--trust-db` when you intentionally want
the CLI to fall back to recorded archive mounts, run directories, mount
snapshots, or recovery roots from the database. It never overrides an explicit
`--run-dir` or `--mount`.

Examples:

```bash
# Typical case: db and outputs are colocated (auto-discovery via --db-path parent)
consist preview trip_table --db-path examples/runs/beam_core_demo/beam_core_demo_demo.duckdb

# Archived/moved run root: explicitly point to the new location
consist preview trip_table \
  --db-path archives/beam_core_demo.duckdb \
  --run-dir /data/archive/beam_core_demo

# Promoted/merged DB: make the archive run directory authoritative for workspace:// artifacts
consist shell \
  --db-path /data/archive/provenance.duckdb \
  --run-dir /data/archive/beam_core_demo \
  --trust-db

# Allow fallback to metadata from the DB when no explicit path is available
consist preview trip_table --db-path archives/beam_core_demo.duckdb --trust-db

# Mount-backed artifacts can use explicit mounts or trusted DB mount snapshots.
# Explicit mounts override --run-dir and trusted DB metadata for that scheme.
consist preview trips --db-path archive.duckdb --mount inputs=/data/archive/inputs
consist preview trips --db-path archive.duckdb --mount workspace=/data/archive/beam_core_demo
consist validate --db-path archive.duckdb --trust-db
```

Projects that execute on local scratch and later inspect promoted archives can
persist archive-relative mount roots with `Tracker(archive_mounts=...)`. For
example, if execution logged `beam_input://seattle/lccm-long.csv` with
`archive_mounts={"beam_input": "beam/input"}`, then:

```bash
consist preview lccm_long \
  --db-path /data/archive/provenance.duckdb \
  --run-dir /data/archive/pilates-run \
  --trust-db
```

resolves the artifact under `/data/archive/pilates-run/beam/input/...` without
requiring `--mount beam_input=...`.

## Global Help

```console exec="1" source="console" width="100" title="CLI help output"
$ consist --help
```

Shell completion helpers:

```bash
consist --install-completion   # Install for current shell
consist --show-completion      # Print completion script
```

---

## Commands

### consist init

Initialize a standard Consist workspace in the current directory (or a target path). Creates:
- `.consist/` metadata marker directory
- `.consist/provenance.duckdb` analytic database
- `runs/` default execution and sidecar log root

```bash
consist init
# Or initialize in an explicit project directory:
consist init --path /path/to/project
```

### consist exec

Execute any CLI command, script, or binary and record its input/output boundaries, stdout/stderr sidecars, exit status, and baseline diffs directly in DuckDB.

Trailing arguments after `--` represent the exact command line to execute.

```bash
consist exec \
  --name calibrate_model \
  --input config=configs/settings.yaml \
  --input trips=data/trips.parquet \
  --output summary=outputs/summary.csv \
  --outputs-dir outputs/ \
  -- python run_sim.py --config configs/settings.yaml
```

#### Boundary Declarations
- **Explicit Role Mapping**: `--input role=PATH` / `--output role=PATH`. Maps logical names to file paths.
- **Auto-keyed Paths**: `--input PATH` / `--output PATH`. Automatically derives the artifact key from the filename stem.
- **Directory Monitoring**: `--outputs-dir PATH`. Scans the directory before and after execution, registering newly created or modified files as output artifacts.
- **Suggested Inputs**: Consist inspects `argv` tokens for existing file paths.
  - `--dry-run`: Previews resolved paths, calculated digests, and suggested undeclared inputs without executing the command or modifying DuckDB.
  - `--accept-suggested`: Automatically registers any existing files detected in `argv` as input artifacts.

#### Baseline Comparison
When running a command with `--name <NAME>`, Consist searches DuckDB for the most recent completed run with the same name and automatically displays a **Baseline Comparison** panel reporting:
- **Command & Environment drift**: changes to argv, working directory, or environment digest.
- **Input Artifacts**: added, removed, modified, and unchanged inputs.
- **Output Artifacts**: modified vs unchanged outputs, plus duration deltas.

#### Caching & Identity Options
- `--cache` / `--no-cache`: Enable cache reuse (`cache_mode="reuse"` vs default `"overwrite"`). Requires explicit `--output` (`-o`) declarations and cannot be combined with `--outputs-dir`, `--shell`, or `--accept-suggested`.
- `--identity ROLE=PATH`: Repeatable config or auxiliary path included in the cache key without linking it as a data input.
- `--year INT`: Model year associated with the run and its cache identity.
- `--parent-run-id TEXT`: Parent run ID to link this command run under.
- `--allow-external-paths`: Allow cached output hydration to materialize declared `-o` paths outside `--run-dir` or configured mounts (can also be enabled via `CONSIST_ALLOW_EXTERNAL_PATHS=1`).
- Use `--` before the wrapped command whenever the child CLI accepts flags that collide with `consist exec` (such as `--cache`, `--identity`, `--year`, or `--parent-run-id`).

#### Scripting, CI & Shell Modes
- **Clean Pipes (`--quiet` / `-q`)**: Suppresses Consist's Rich formatting, streaming only the child process stdout/stderr so output can be piped cleanly to `jq` or files.
- **Machine-Readable JSON (`--json`)**: Emits structured JSON summarizing the run metadata, artifact hashes, durations, and baseline comparison.
- **Shell Compound Commands (`--shell`)**: Executes through `/bin/sh -c` for pipelines and redirects:
  ```bash
  consist exec --name pipeline --shell -- "python step1.py | grep match > out.txt"
  ```
- **Exit Code Semantics**:
  - `0`: Process exited `0` AND all declared outputs exist on disk and were hashed.
  - `1`: Process failed, OR child exited `0` but a declared `--output` file was missing.
  - `126`: Command found but permission denied.
  - `127`: Command or executable not found.
  - `130`: Interrupted by `SIGINT` (Ctrl+C).
  - `128 + N`: Terminated by signal `N`.

### consist db

Database maintenance and recovery commands.
See the dedicated guide: [DB Maintenance Guide](db-maintenance.md).

```bash
consist db inspect
consist db doctor
consist db snapshot --out snapshot.duckdb
consist db rebuild --json-dir ./consist_runs --mode minimal
consist db compact
consist db export <run_id> --out shard.duckdb
consist db merge shard.duckdb --conflict error
consist db purge <run_id> --dry-run
consist db fix-status <run_id> completed --reason "manual correction"
```

Operational recipes:

```bash
# 1) Health checks (inspect + doctor)
consist db inspect --db-path ./provenance.duckdb
consist db doctor --db-path ./provenance.duckdb

# 2) Safe purge preview + execute (with optional cache pruning)
consist db purge RUN_ID --dry-run --db-path ./provenance.duckdb
consist db purge RUN_ID --delete-ingested-data --prune-cache --yes --db-path ./provenance.duckdb

# 3) Rebuild from JSON snapshots (minimal vs full)
consist db rebuild --json-dir ./consist_runs --mode minimal --db-path ./provenance.duckdb
consist db rebuild --json-dir ./consist_runs --mode full --db-path ./provenance.duckdb

# 4) Merge conflict handling (error|skip)
consist db merge shard.duckdb --conflict error --json --db-path ./provenance.duckdb
consist db merge shard.duckdb --conflict skip --db-path ./provenance.duckdb
```

Notes:
- Merge conflict mode values are `error` and `skip`.
- `--prune-cache` only applies when `--delete-ingested-data` is enabled.

### consist admission doctor

Diagnose whether one resolved regular file matches a unique named artifact on an
explicit, **completed** baseline run. This is a file-admission diagnostic: it
does not change run status, copy files, or apply policy on its own.

```bash
consist admission doctor \
  --db-path ./provenance.duckdb \
  --expected-run BASELINE_RUN_ID \
  --artifact-key gtfs_feed \
  --file ./inputs/gtfs.zip
```

The baseline must have exactly one artifact link with `--artifact-key`. When its
stored identity is an explicitly recorded full-file SHA-256, Consist compares
the supplied `--file` directly to it. Historical hashes and cache fingerprints
without those semantics are deliberately not promoted to admission identities.

For a historical baseline, provide `--expected-file` only when it is a distinct,
immutable copy of the expected bytes:

```bash
consist admission doctor \
  --db-path ./provenance.duckdb \
  --expected-run BASELINE_RUN_ID \
  --artifact-key gtfs_feed \
  --file ./inputs/gtfs.zip \
  --expected-file /archive/baselines/gtfs.zip
```

`--expected-file` must resolve to a different readable regular file than
`--file`. The command never treats the candidate path, a stored artifact URI,
or recovery-root lookup as expected bytes. For a legacy row, its full-file
digest must also equal the stored 64-character historical fingerprint before
Consist treats it as evidence for that prior run; otherwise the result remains
`unverified`. It reports its verdict and digest facts first, then supporting
evidence. `--output report.json` writes the canonical JSON report while leaving
the human diagnostic on stdout.

By default, all structured outcomes (`verified`, `mismatched`, `unverified`,
and `unreadable`) exit successfully so callers can apply their own policy. Add
`--require-verified` when a script should exit 1 unless the result is
`verified`.

### consist runs

List recent runs with optional filters.

```bash
consist runs                          # Last 10 runs
consist runs --limit 20               # Last 20 runs
consist runs --model travel_demand    # Filter by model name
consist runs --status completed       # Filter by status
consist runs --tag simulation         # Filter by tag
consist runs --scenario baseline_2030 # Filter to transitive runs in a scenario
consist runs --json                   # JSON output for scripting
```

### consist show

Display detailed information about a specific run.

```bash
consist show <run_id>
```

Shows run metadata, configuration, status, duration, and any custom metadata fields.

### consist artifacts

Inspect artifacts in two modes:

- **Run mode**: list input/output artifacts for one run.
- **Query mode**: search artifacts by indexed facet predicates.
- Run mode includes an `Access` column that shows whether each artifact is
  reachable via its primary path or a recorded recovery root.

```bash
consist artifacts <run_id>
consist artifacts <run_id> --expand-sets
consist artifacts <run_id> --run-dir /path/to/archive_run_root
consist artifacts <run_id> --mount workspace=/path/to/archive_run_root
consist artifacts <run_id> --trust-db  # Metadata fallback only

# Query by artifact facet params (repeat --param)
consist artifacts --param beam.phys_sim_iteration=2
consist artifacts --param beam.year>=2030 --param beam.year<=2035

# Optional query filters
consist artifacts --param beam.phys_sim_iteration=2 --namespace beam
consist artifacts --param beam.phys_sim_iteration=2 --key-prefix linkstats
consist artifacts --param beam.phys_sim_iteration=2 --family-prefix linkstats_unmodified
consist artifacts --param beam.phys_sim_iteration=2 --limit 500
```

Query-mode options:

- `--param`: facet predicate (`key=value`, `key>=value`, `key<=value`)
- `--namespace`: default namespace when predicates omit one
- `--key-prefix`: prefix filter on artifact key
- `--family-prefix`: prefix filter on indexed `artifact_family` facet
- `--limit`: maximum results (default `100`)
- `--run-dir PATH`: explicit base directory for `workspace://` artifacts and
  relative artifact paths
- `--trust-db`: allow database metadata fallback for missing mounts,
  historical run dirs, and recovery roots; explicit `--run-dir` and `--mount`
  values take precedence
- `--mount NAME=PATH`: explicit mount override; repeat for multiple schemes.
  Explicit mounts override `--run-dir` and trusted DB metadata for that scheme.
- `--expand-sets`: show member artifacts for logical output sets. By default,
  run mode shows the parent output-set artifact and hides member/manifest rows.

### consist schema capture-file

Capture file schema metadata for an already-logged artifact so `schema export`
and shell `schema_stub` can generate SQLModel stubs.

```bash
# Capture by artifact key
consist schema capture-file --artifact-key trip_table

# Capture by UUID
consist schema capture-file --artifact-id 00000000-0000-0000-0000-000000000000

# Run-scoped key lookup + explicit path override
consist schema capture-file \
  --artifact-key trip_table \
  --run-id beam_2025_iter2 \
  --path /data/beam/outputs/trip_table.parquet
```

Options:

- `--sample-rows N`: rows to sample during inference (default `1000`)
- `--if-changed`: reuse a prior schema observation when the artifact hash is unchanged; this affects schema capture only, not artifact-row reuse
- `--run-dir PATH`: explicit base directory for `workspace://` artifacts and
  relative artifact paths
- `--trust-db`: allow database metadata fallback for missing mounts,
  historical run dirs, and recovery roots; explicit `--run-dir` and `--mount`
  values take precedence
- `--mount NAME=PATH`: explicit mount override; repeat for multiple schemes.
  For example, `--mount workspace=/data/archive/run` overrides the workspace
  root supplied by `--run-dir`.
- `--db-path`: explicit DB path

`schema capture-file` attaches an observation to an artifact's producing run. For
exogenous/input artifacts with no producing `run_id`, enable automatic run-time
profiling instead, for example `Tracker.run(..., profile_file_schema=True)`.

### consist schema export

Export a captured artifact schema as an editable SQLModel stub. Select exactly
one schema source by schema id, artifact id, or artifact key.

```bash
# Export by schema id to stdout
consist schema export --schema-id <schema_hash>

# Export the schema associated with an artifact key
consist schema export --artifact-key trip_table --class-name TripTable

# Write a concrete model stub to a file
consist schema export \
  --artifact-id 00000000-0000-0000-0000-000000000000 \
  --out models/trip_table_schema.py \
  --concrete
```

Options:

- `--schema-id`: captured artifact schema id/hash to export
- `--artifact-key` / `--table-key`: artifact key whose captured schema should be exported
- `--artifact-id`: artifact UUID whose captured schema should be exported
- `--out PATH`: write the generated stub to a file instead of stdout
- `--class-name NAME`: override the generated SQLModel class name
- `--table-name NAME`: override the generated `__tablename__`
- `--include-system-cols`: include ingestion/system columns such as `consist_*` and `_dlt_*`
- `--stats-comments` / `--no-stats-comments`: include or suppress profile comments
- `--abstract` / `--concrete`: export an abstract import-safe class or a concrete table model
- `--prefer-source file|duckdb`: prefer file or DuckDB schema profiles when no user-provided schema exists
- `--db-path`: explicit DB path

User-provided schema profiles are always preferred when present. Use
`--prefer-source` only to choose between generated file and DuckDB profiles.

### consist schema apply-fks

Apply physical foreign key constraints to the provenance database on a
best-effort basis.

```bash
consist schema apply-fks --db-path ./provenance.duckdb
```

Options:

- `--db-path`: explicit DB path

### consist views create

Create a grouped hybrid view from schema identity + facet/run filters.

```bash
consist views create v_linkstats_all \
  --schema-id <schema_hash> \
  --namespace beam \
  --param artifact_family=linkstats_unmodified_phys_sim_iter_parquet \
  --param year=2018 \
  --attach-facet artifact_family \
  --attach-facet year \
  --attach-facet phys_sim_iteration \
  --driver parquet
```

Common options:

- `--mode hybrid|hot_only|cold_only`
- `--if-exists replace|error`
- `--missing-files warn|error|skip_silent`
- `--schema-compatible`
- run filters: `--run-id`, `--parent-run-id`, `--model`, `--status`, `--year`, `--iteration`

### consist lineage

Trace the full provenance chain for an artifact.

```bash
consist lineage <artifact_key_or_id>
consist lineage <artifact_key_or_id> --max-depth 4
consist lineage <artifact_key_or_id> --expand-configs
consist lineage <artifact_key_or_id> --expand-sets
```

Displays a tree showing which runs and inputs produced the artifact. By default,
`lineage` collapses multiple leaf `config:*` inputs and output-set manifest/member
artifacts to keep deep provenance trees readable, and stops recursion at
`--max-depth` (`-d`, default `6`) with an explicit `... (max depth reached)`
marker when further upstream provenance exists.

Options:

- `--max-depth` / `-d`: maximum recursion depth (default `6`)
- `--expand-configs`: list every leaf `config:*` input instead of collapsing them
- `--expand-sets`: list individual output-set manifest and member artifacts
- `--run-id`: scope artifact key lookup to a specific run

### consist scenarios

List all root scenarios and their transitive member run counts and timestamps.

```bash
consist scenarios
consist scenarios --limit 50
```

### consist scenario

Show all transitive member runs within a specific scenario in chronological order,
including each step's `Run ID`, model name, status, year, iteration, and duration.

```bash
consist scenario <scenario_id>
```

### consist search

Search runs by ID, model name, or scenario.

```bash
consist search "baseline"
consist search "travel" --limit 50
```

### consist summary

Display database statistics: total runs, artifacts, date range, and runs per model.

```bash
consist summary
```

### consist preview

Preview tabular artifacts (CSV, Parquet) without loading full data. For logical
output sets, `preview` shows a set summary and member list instead of trying to
load the parent artifact as one table.

```bash
consist preview <artifact_key>
consist preview <artifact_key> --rows 10
consist preview --hash a1b2c3d4
consist preview <artifact_key> --run-dir /path/to/archive_run_root
consist preview <artifact_key> --mount workspace=/path/to/archive_run_root
consist preview <artifact_key> --trust-db  # Metadata fallback only
```

Hash lookup searches all artifacts by default. In shell workflows, use
`schema_stub --run-id <run_id> --hash <prefix>` when you want to narrow selection
to one run.

### consist validate

Check that artifacts in the database exist on disk.

```bash
consist validate
consist validate --latest
consist validate --scenario baseline_2030
consist validate --run beam_2025_iter2
consist validate --latest --outputs-only
consist validate --fix  # Mark missing artifacts
consist validate --db-path examples/runs/beam_core_demo/beam_core_demo_demo.duckdb
consist validate --db-path archives/beam_core_demo.duckdb --run-dir /data/archive/beam_core_demo
consist validate --db-path archives/beam_core_demo.duckdb --mount workspace=/data/archive/beam_core_demo
consist validate --db-path archives/beam_core_demo.duckdb --trust-db
```

Scope and filter options:

- `--scenario <scenario_id>`: validate only artifacts linked to the specified scenario and its transitive member runs (shared artifacts across steps are validated once)
- `--run <run_id>` / `--run-id <run_id>`: validate only artifacts linked to the specified run
- `--latest`: validate only artifacts linked to the most recent run or its enclosing scenario
- `--outputs-only`: validate only output artifacts and skip inputs
- `--fix`: mark missing artifacts with `meta["missing_on_disk"] = True`

`--scenario`, `--run`, and `--latest` are mutually exclusive.

### consist shell

Start an interactive session for exploring provenance.

```bash
consist shell
consist shell --db-path examples/runs/beam_core_demo/beam_core_demo_demo.duckdb
consist shell --run-dir /data/archive/beam_core_demo
consist shell --mount workspace=/data/archive/beam_core_demo
consist shell --run-dir /data/archive/beam_core_demo --trust-db
```

In shell mode, `--run-dir` becomes the default `workspace://` root for routed
artifact commands. `--trust-db` may add missing mount or recovery metadata, but
it does not replace the shell's explicit `--run-dir` or `--mount` defaults.

Inside the shell:
```text
(consist) runs --limit 5
(consist) show #1
(consist) artifacts #1
(consist) preview @1
(consist) members @1
(consist) manifest @1
(consist) schema_profile @1
(consist) schema capture-file @1
(consist) schema_stub --run-id abc123 --hash a1b2c3d4
(consist) preview --hash a1b2c3d4
(consist) context
(consist) scenarios
(consist) exit
```

Useful shell shortcuts:

- `#<n>` refers to the nth cached run from the last `runs` output.
- `@<n>` refers to the nth cached artifact from the last `artifacts <run_id>` output.
- `schema capture-file @<n>` and `schema capture-file --artifact-ref @<n>` reuse
  cached shell artifact refs and route them to `--artifact-id`.
- `context` prints the active shell defaults for `db_path`, `run_dir`,
  `trust_db`, and mount overrides.
- Shell defaults are applied to routed `preview`, `validate`, and
  `schema capture-file` commands, so you do not need to repeat `--db-path`,
  `--run-dir`, `--trust-db`, or `--mount` inside the shell.
- `preview --hash <prefix>` and `schema_profile --hash <prefix>` search all
  artifacts by hash prefix.
- `schema_stub --hash <prefix> --run-id <run_id>` narrows hash lookup to one run
  when you want deterministic selection.
- `members @<n>` lists child artifacts for an output set. `manifest @<n>`
  previews its JSON manifest artifact.

Tips:

- Run `runs` first to populate `#<n>` run shortcuts.
- Run `artifacts <run_id>` or `artifacts #<n>` first to populate `@<n>` artifact
  shortcuts.

---

## Scripting with JSON Output

Use `--json` for machine-readable output:

```bash
consist runs --json | jq '.[] | select(.status == "completed")'
```
