# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog], and this project adheres to
[Semantic Versioning].

## [0.5.4] - 2026-12-18

### Added

- Add store artifacts, `ArtifactDescriptor`, `HasConsistArtifact` protocol, and
  the `ObjectDriver` registry (`register_object_driver` and lazy
  `consist.drivers` entry-point loading)
  ([#354](https://github.com/LBNL-UCB-STI/consist/pull/354)).
- Add `store_policy` (`"error"`, `"retain_reference"`, `"exclude"`) to
  `export_bundle` for handling store-backed manifest roles without copying
  store bytes
  ([#355](https://github.com/LBNL-UCB-STI/consist/pull/355),
  [#357](https://github.com/LBNL-UCB-STI/consist/pull/357)).
- Add `resolve_artifact_path`, `inspect_artifact_path`
  (`ArtifactPathResolution`, `ResolutionSource`), and `storage_summary`
  (`StorageSummary`, `StorageGroupSummary`, `StorageGroupBy`) APIs, along with
  the `consist storage` CLI command and `--check-paths` support for artifact
  table rendering
  ([#356](https://github.com/LBNL-UCB-STI/consist/pull/356)).
- Add `artifacts` mapping parameter to `export_run_manifest` to support
  explicit role-to-`Artifact` selection for multi-member store outputs
  ([#357](https://github.com/LBNL-UCB-STI/consist/pull/357)).

### Fixed

- Add `ArchiveSourceMissingError` pre-flight validation in
  `TrackerArchiveService` so missing archive source bytes are detected cleanly
  before archiving
  ([#355](https://github.com/LBNL-UCB-STI/consist/pull/355)).

## [0.5.3] - 2026-12-11

### Added

- Add `ctd2:sha256` canonical tabular digest (`digest_table(..., profile="ctd2")`,
  `compute_ctd2_digest`, `DIGEST_DRIVERS["ctd2:sha256"]`, and `rehash_ctd1_to_ctd2`
  migration helper) with type-tagged, length-prefixed framing, lossless
  `float64` widening, Unicode NFC normalization, and total-order row sorting
  ([#346](https://github.com/LBNL-UCB-STI/consist/pull/346)).
- Add optional `allow_nan: bool = True` parameter to `canonical_json_str` and
  `canonical_json_sha256` to reject non-finite floats when `allow_nan=False`
  ([#346](https://github.com/LBNL-UCB-STI/consist/pull/346)).
- Ship versioned v1 golden contract fixtures under `consist.contracts.fixtures.v1`
  ([#346](https://github.com/LBNL-UCB-STI/consist/pull/346)).
- Add `consist.manifest` (`RealizationManifest`, canonical manifest digest,
  diffing, and API reference)
  ([#347](https://github.com/LBNL-UCB-STI/consist/pull/347)).
- Add manifest location sidecars, validation receipts, `register_verifier`, and
  offline verification APIs
  ([#349](https://github.com/LBNL-UCB-STI/consist/pull/349)).
- Add `DirectoryRegistryClient`, `export_bundle`, and digests/manifests concept
  documentation
  ([#350](https://github.com/LBNL-UCB-STI/consist/pull/350)).
- Integrate `RealizationManifest` input admission and `export_manifest()` with
  `Tracker` and `ScenarioContext`
  ([#351](https://github.com/LBNL-UCB-STI/consist/pull/351)).
- Add DuckDB-backed `stat_digest_cache` (`(st_dev, st_ino, st_size, st_mtime_ns,
  st_ctime_ns)`) input digest reuse across `IdentityManager.compute_file_checksum`,
  `digest_path`, and `_hash_zarr_store_full` with racy-mtime (`now_ns`) and
  post-read stat guards
  ([#352](https://github.com/LBNL-UCB-STI/consist/pull/352)).

### Fixed

- Short-circuit `RunCompletionArchivePolicy` on cache hits in `run()` and
  `trace()` when bulk-verified `artifact_location` recovery destinations
  already exist on disk
  ([#352](https://github.com/LBNL-UCB-STI/consist/pull/352)).
- Eliminate `TemporaryDirectory` two-stage copying during standard cache-hit
  output hydration (`hydrate_cached_run_outputs`, `_materialize_or_reject_cached_run`),
  hydrating directly to requested destinations while preserving per-run
  `ExecutionOptions(allow_external_paths=True)` and `keys` filtering
  ([#352](https://github.com/LBNL-UCB-STI/consist/pull/352)).

## [0.5.2] - 2026-12-07

### Fixed

- Fix OutputSet cache verification and shared-directory staging: ensure
  `output_set_v1:sha256` digests participate in cache policy verification,
  repair partial or corrupted OutputSet members during materialization,
  preserve unrelated sibling files in shared destination directories, and
  guard against path traversal and symlink attacks by @zneedell
  ([#344](https://github.com/LBNL-UCB-STI/consist/pull/344)).
- Skip missing referenced path warnings for blank or whitespace optional BEAM
  configuration paths in `BeamConfigAdapter` by @htmlrb
  ([#345](https://github.com/LBNL-UCB-STI/consist/pull/345)).

### Security

- Update indirect dependencies `filelock` to 4.3.0 and `semver` to 3.1.3 for
  upstream security updates by @dependabot[bot]
  ([#343](https://github.com/LBNL-UCB-STI/consist/pull/343)).

## [0.5.1] - 2026-12-04

### Added

- Add cached `Tracker.exec`, command code identity, and `ScenarioContext.exec`
  for shell command execution with environment hashing and output resolution
  by @zneedell ([#340](https://github.com/LBNL-UCB-STI/consist/pull/340)).
- Add `--cache`, `--identity`, `--year`, `--parent-run-id`, and
  `--allow-external-paths` flags to `consist exec` CLI by @zneedell
  ([#341](https://github.com/LBNL-UCB-STI/consist/pull/341)).
- Add `run_subcommand` for running external CLI commands inside active-run
  contexts with hardened interrupt handling and stream buffering by @zneedell
  ([#339](https://github.com/LBNL-UCB-STI/consist/pull/339)).
- Fast cache-replay with hardlink and reflink materialization modes and lazy
  directory validation by @zneedell
  ([#338](https://github.com/LBNL-UCB-STI/consist/pull/338)).

### Changed

- Add Zensical documentation build check to CI and upgrade `ty` typechecker to
  `>=1.0.0` by @zneedell ([#337](https://github.com/LBNL-UCB-STI/consist/pull/337)).

### Deprecated

- Deprecate passing raw paths (`str`, `Path`, `os.PathLike`) to `Coupler.set(...)`,
  `Coupler.set_from_artifact(...)`, `Coupler.__setitem__`, `Coupler.setdefault(...)`,
  `Coupler.update(...)`, and `CouplerView` variants. Emits a `DeprecationWarning`
  pointing to the caller call site, warning that passing raw paths will raise
  `TypeError` in consist 0.6.0. Callers should migrate to
  `scenario.seed_artifact(key, path)` or pass a tracked `Artifact`:
  ```python
  # Deprecated (emits DeprecationWarning in 0.5.1, raises TypeError in 0.6.0):
  scenario.coupler.set("input_data", "data/input.parquet")

  # Recommended migration:
  scenario.seed_artifact("input_data", "data/input.parquet")
  # or pass an explicit tracked Artifact:
  artifact = tracker.log_input("input_data", "data/input.parquet")
  scenario.coupler.set("input_data", artifact)
  ```

### Security

- Mitigate PyTables attribute unpickling arbitrary code execution (CVE-2026-134019)
  by @zneedell ([#335](https://github.com/LBNL-UCB-STI/consist/pull/335)).
- Update `tornado` to 6.6.1 and `mistune` to 3.3.4 for upstream security updates
  by @dependabot[bot] ([#334](https://github.com/LBNL-UCB-STI/consist/pull/334),
  [#336](https://github.com/LBNL-UCB-STI/consist/pull/336)).

## [0.5.0] - 2026-11-20

### Added

- Add centralized stat-validated in-process digest and config memoization
  (`memoize_with_stat_token`, `path_stat_token`, `register_stat_cache`,
  `clear_digest_cache`, and `bypass_digest_cache` in `consist.digest`) across
  `file_sha256`, `IdentityManager` directory/Zarr hashing, path-backed
  `compute_digest` drivers (`ctd1:sha256`, `h5_fixed_v1:sha256`,
  `h5_dataset_v1:sha256`, `logical_matrices_*`), `canonicalize_gtfs_bundle` /
  `discover_gtfs_members` (with streaming zip-header reads and bounded LRU
  retention), and BEAM / ActivitySim config parsing, while forcing raw disk
  reads inside explicit verification paths by @zneedell
  ([#333](https://github.com/LBNL-UCB-STI/consist/pull/333)).
- Add `DatabaseManager` single-connection native DuckDB persistence and Schema v2
  (`schema_v2.sql`), replacing SQLModel ORM queries and connection churn with direct
  SQL execution and ART index scans by @zneedell
  ([#319](https://github.com/LBNL-UCB-STI/consist/pull/319),
  [#321](https://github.com/LBNL-UCB-STI/consist/pull/321)).
- Add a verified `artifact_location` ledger, `FileStat` / `DirTreeStat` file
  witnesses, scratch eviction safety, and `consist migrate` (v0.4 -> v0.5 schema
  migration) with fast `--dry-run` metadata inspection and `rich` phase/artifact
  progress reporting by @zneedell
  ([#321](https://github.com/LBNL-UCB-STI/consist/pull/321),
  [#327](https://github.com/LBNL-UCB-STI/consist/pull/327)).
- Add typed step binding, ephemeral (Ghost) execution mode, lazy `Coupler` with
  `MutableMapping` support, `ScenarioContext.seed_artifact(...)` for first-class
  scenario seeding, and `HotDataStore` DDL/DML forwarding by @zneedell
  ([#323](https://github.com/LBNL-UCB-STI/consist/pull/323),
  [#324](https://github.com/LBNL-UCB-STI/consist/pull/324),
  [#326](https://github.com/LBNL-UCB-STI/consist/pull/326)).
- Add `Artifact.relative_path`, `Artifact.meta_dict`, per-output `hashing_strategy`
  overrides, explicit admission metadata, and `source_root` recovery copy
  registration by @zneedell
  ([#324](https://github.com/LBNL-UCB-STI/consist/pull/324)).
- Add `consist schemas` and `consist views suggest` CLI discovery helpers, plus
  `consist views create --key` (key-isolated grouped hybrid views) and shell
  autocompletion by @zneedell
  ([#328](https://github.com/LBNL-UCB-STI/consist/pull/328)).
- Add step-level `INFO` summary rollups grouped by artifact role (file counts and
  total bytes) for directory staging and hydration by @zneedell
  ([#328](https://github.com/LBNL-UCB-STI/consist/pull/328)).

### Changed

- Unify artifact location resolution across cache validation, input staging and
  recovery, output materialization, archival, coupler restoration, and CLI
  diagnostics around a typed `TranslatedCoordinate` / `LocationResolver`
  (`MountPrecedenceResolver`) engine: fail-closed single-pass containment and
  three-view symlink checks in `FileSystemManager`, split `location_epoch` /
  `mount_epoch` / `run_epoch` cache invalidation, bulk candidate prefetching,
  and lazy tiered `LocationResolver.iter_candidates` enumeration replacing
  per-site `recovery_roots` probes by @zneedell
  ([#333](https://github.com/LBNL-UCB-STI/consist/pull/333)).
- Replace ORM provenance models with immutable value-model `Artifact` and `Run`
  records and unified scheme digests, including `Artifact.meta` immutability and
  HDF5 slab streaming optimizations by @zneedell
  ([#320](https://github.com/LBNL-UCB-STI/consist/pull/320),
  [#324](https://github.com/LBNL-UCB-STI/consist/pull/324)).
- Switch CLI database auto-discovery (`find_project_root_and_db` / `find_db_path`)
  to strictly bounded `O(1)` zero-glob `stat` checks (supporting
  `.consist/snapshots/latest/provenance.duckdb` and `--run-dir` across CLI
  subcommands) and make `consist validate` mount- and `artifact_location`-aware by
  @zneedell ([#327](https://github.com/LBNL-UCB-STI/consist/pull/327)).
- Bump package version in `pyproject.toml` to `0.5.0` and update v0.5
  documentation by @zneedell
  ([#323](https://github.com/LBNL-UCB-STI/consist/pull/323),
  [#324](https://github.com/LBNL-UCB-STI/consist/pull/324),
  [#328](https://github.com/LBNL-UCB-STI/consist/pull/328)).

### Fixed

- Gate the cache-hit fresh-witness fast path on persisted `digest_verified`
  witnesses in `FileStat` / `DirTreeStat` (eliminating cross-process SLURM and
  eager cache-validation re-hashes without persisting racy witnesses), scope
  overwritten archive recovery-root eviction to matching mount/path coordinates,
  preserve resolved historical recovery candidates when the workspace primary
  location is rejected, and report symlinked recovery sources as
  `missing_source` by @zneedell
  ([#333](https://github.com/LBNL-UCB-STI/consist/pull/333)).
- Prevent machine-local BEAM reference presence from changing portable cache
  identity by hashing declared reference policies and computed content digests
  instead of runtime status, derived delegation keys, or digest-less directory
  observations. Bump the BEAM identity schema to version 2, warn when
  `directory_hash` / `fingerprint_manifest` policies provide no content
  identity, and make optional `path_alias` / `scalar_value` presence changes
  cache-stable while preserving strict validation and file content hashing by
  @zneedell ([#330](https://github.com/LBNL-UCB-STI/consist/pull/330)).
- Deduplicate `artifact_location` upserts across sites (`advisory` -> `archive`),
  resolve `archive` / `advisory` `artifact_location` rows via historical run mounts
  in `ViewFactory` and recovery, and persist lazy-seeded `Coupler` artifacts during
  `capture_coupler_snapshot` by @zneedell
  ([#326](https://github.com/LBNL-UCB-STI/consist/pull/326)).
- Harden outputs staleness guards, `OutputSet` missing-member checks,
  `ParameterizedSQL.params` validation, optional `geopandas` lazy imports, and
  DuckDB 2.0 compatibility by @zneedell
  ([#323](https://github.com/LBNL-UCB-STI/consist/pull/323),
  [#324](https://github.com/LBNL-UCB-STI/consist/pull/324)).
- Populate `content_hash` on `GtfsSchema` and `canonicalize_gtfs_bundle` rows so
  `dedupe_on_hash=True` hits `_ingest_cache_hit` instead of re-ingesting
  unchanged GTFS tables on `apply_config_plan` / `canonicalize_gtfs` runs, add
  `INFO` progress logging before config table ingests, and update removed
  `db_session()` error messages to reference `tracker.db.connection` /
  `tracker.db.transaction()` by @zneedell
  ([#329](https://github.com/LBNL-UCB-STI/consist/pull/329)).

## [0.4.2] - 2026-11-09

### Added

- Add `consist_schema` version tracking and `IncompatibleSchemaError` forward-schema
  guard in `DatabaseManager` so databases created by newer Consist schema versions fail
  fast with a clear upgrade message before any writes occur by @zneedell
  ([#308](https://github.com/LBNL-UCB-STI/consist/pull/308)).
- Add `scripts/v1_db_census.py` for read-only inspection of provenance databases across
  workspace directories by @zneedell
  ([#308](https://github.com/LBNL-UCB-STI/consist/pull/308)).

### Changed

- Pin `duckdb>=1.4.2,<2.0.0` in `pyproject.toml` to ensure compatibility with Ibis
  DuckDB backend connections by @zneedell
  ([#308](https://github.com/LBNL-UCB-STI/consist/pull/308)).

### Fixed

- Cache and reuse a single Ibis DuckDB backend per `(Tracker, db_path)` with matching
  SQLAlchemy `duckdb_engine` connection configuration, and explicitly close the cached
  Ibis backend in `Tracker.close()`, fixing DuckDB connection configuration conflicts
  when opening multiple `ibis_view(...)` / `ibis_grouped_view(...)` handles on the same
  tracker by @zneedell
  ([#308](https://github.com/LBNL-UCB-STI/consist/pull/308)).
- Fall back to `recovery_roots` and `ensure_local_path(...)` when resolving cold-file
  artifacts in `ViewFactory.create_hybrid_view(...)` and `create_grouped_hybrid_view(...)`
  so moved or archived cold files remain queryable through hybrid and Ibis views by
  @zneedell ([#308](https://github.com/LBNL-UCB-STI/consist/pull/308)).

## [0.4.1] - 2026-11-06

### Added

- Add `RunCompletionArchivePolicy` and scenario-level
  `step_run_completion_archive` (`archive_run_outputs(...)`,
  `step_scope="step"` / `"all"`, `prepend_source_mount_root`, and
  `ArchiveResult`) for automatic post-step and post-scenario archival to
  recovery roots by @zneedell
  ([#295](https://github.com/LBNL-UCB-STI/consist/pull/295),
  [#301](https://github.com/LBNL-UCB-STI/consist/pull/301)).
- Add directory manifest validation (`validate_directory_manifests(...)`) during
  cache validation and directory hydration, with automatic fallback to configured
  `recovery_roots` when local workspace directories are missing or modified by
  @zneedell ([#294](https://github.com/LBNL-UCB-STI/consist/pull/294)).
- Add `ScenarioContext.meta` and `ScenarioContext.log_meta(...)` for reading and
  mutating scenario header run metadata during an active scenario block by
  @zneedell ([#296](https://github.com/LBNL-UCB-STI/consist/pull/296)).
- Add `param_aliases` on `ResolvedBinding` and `BindingResult` for mapping
  canonical binding names to step-specific function parameter names by
  @zneedell ([#297](https://github.com/LBNL-UCB-STI/consist/pull/297)).
- Add `StringCapture` token extraction in `FilenamePattern` (including open
  captures and directory wildcard support) and `DirectoryOutputSpec` for typed
  directory output declarations in `OutputSet` by @zneedell
  ([#298](https://github.com/LBNL-UCB-STI/consist/pull/298),
  [#301](https://github.com/LBNL-UCB-STI/consist/pull/301)).
- Add recovery-root input staging, dynamic cache-hit hydration for imperative
  `log_output_file` / `log_output_dir` outputs (`outputs=[]`),
  `Artifact.ensure_local_path(...)` (with `on_hydrated` callback support), and
  `preserve_binding_suffixes` during input staging by @zneedell
  ([#304](https://github.com/LBNL-UCB-STI/consist/pull/304),
  [#305](https://github.com/LBNL-UCB-STI/consist/pull/305)).
- Add `primary_config` and `template_values` options on
  `ActivitySimConfigAdapter` for non-default settings entrypoints (e.g.,
  `settings_mp.yaml`, `wait_time_mode.yaml`) and non-destructive `{key:}` YAML
  template placeholder rendering, plus `.omxz` compressed OpenMatrix support in
  `inspect_matrix_container` for `.omx` $\leftrightarrow$ `.omxz` logical digest
  equivalence under `float32_matrices_v1` by @zneedell
  ([#306](https://github.com/LBNL-UCB-STI/consist/pull/306)).
- Add a repository-root `CITATION.cff` file pointing to the published Journal
  of Open Source Software (JOSS) paper (`10.21105/joss.11131`) by @zneedell.

### Changed

- Consolidate artifact layout, source lookup, and live `Coupler` output sync
  helpers across archival, hydration, and history resolution, and complete NumPy
  docstrings and workflow documentation for `v0.4.1` archive and `OutputSet`
  ergonomics by @zneedell
  ([#301](https://github.com/LBNL-UCB-STI/consist/pull/301),
  [#302](https://github.com/LBNL-UCB-STI/consist/pull/302),
  [#303](https://github.com/LBNL-UCB-STI/consist/pull/303)).
- Compute deterministic multi-root composite digests (`root_digests`) under
  `resolved_config_identity="auto"` in `run_with_config_overrides` so mutations
  in CSV-only calibration overlay directories always invalidate the run cache,
  and support automatic `config_dirs` / `configs_dir` runtime kwarg injection
  for multi-root runners by @zneedell
  ([#306](https://github.com/LBNL-UCB-STI/consist/pull/306)).

### Fixed

- Support archiving excluded nested outputs and shapefile bundles under an
  `OutputSet` root, preserve source resolution after `move` archival with
  excluded files, harden partial directory rollback, and avoid redundant
  `copytree` operations when step archive roots already match by @zneedell
  ([#299](https://github.com/LBNL-UCB-STI/consist/pull/299),
  [#301](https://github.com/LBNL-UCB-STI/consist/pull/301),
  [#303](https://github.com/LBNL-UCB-STI/consist/pull/303),
  [#304](https://github.com/LBNL-UCB-STI/consist/pull/304)).
- Perform transactional in-place output promotion during archival, guard
  cache-hit input staging against overwriting live outputs, scope implicit run
  subdirectories, and accept `Path`, `str`, and `ArtifactLike` entries in
  `Coupler.path(...)` and live coupler sync loops by @zneedell
  ([#305](https://github.com/LBNL-UCB-STI/consist/pull/305)).
- Map SQLAlchemy `JSON` columns (`ActivitySimConstantsCache.value_json`) and
  `dict`/`list` annotations (`ActivitySimProbabilitiesCache.dims` and `probs`)
  to `dlt` `data_type="json"` in `dlt_loader`, preventing child-table splitting
  on list constants and column explosion on wide probability tables by @zneedell
  ([#306](https://github.com/LBNL-UCB-STI/consist/pull/306)).
- Harden `ActivitySimConfigAdapter` discovery and ingestion for multi-model
  regional MPO config packs (SANDAG ABM3 and ActivitySim Prototype MTC / SFBay):
  ignore `SPEC: None` null sentinels, traverse nested `LOGSUM_SETTINGS` /
  `*_SETTINGS` YAML references, match infix `*_coefficients_*.csv` and
  `*_probs_*.csv` tables, exclude expression spec tables from
  `ActivitySimCoefficientsCache`, filter metadata columns (`Description`)
  case-insensitively, set deterministic dimensional `segment` keys, expand
  probability lookup meta keys, honor string `inherit_settings: settings.yaml`
  and per-file `inherit_settings: true`, and extract top-level `constants.yaml`
  and nested `CONSTANTS` blocks by @zneedell
  ([#306](https://github.com/LBNL-UCB-STI/consist/pull/306)).

## [0.4.0] - 2026-10-30

### Added

- Add command execution provenance tracking via the `consist exec` CLI subcommand
  and `tracker.exec(...)` / `consist.exec(...)` APIs, capturing shell
  invocations, exit codes, process streams, and declared file inputs and
  outputs by @zneedell ([#265](https://github.com/LBNL-UCB-STI/consist/pull/265)).
- Add per-run coupler snapshots for scenario resumption, workspace
  materialization and ephemeral directory pruning in `restore_coupler_snapshot`,
  output-direction and cross-tracker prior-run admission, directory/bundle and
  sub-mount materialization, and logical array identity admission for matrix
  and array artifacts by @zneedell
  ([#272](https://github.com/LBNL-UCB-STI/consist/pull/272)).
- Add the `consist.digest` module providing Tracker-free cryptographic hashing
  and canonical serialization utilities (`digest_file`, `digest_table`,
  `digest_directory`, `digest_object`, `digest_array`, `normalize_json`) by
  @zneedell ([#289](https://github.com/LBNL-UCB-STI/consist/pull/289)).
- Add `resolve_run_output_paths(...)` for resolving output artifact paths across
  multiple runs in bulk, add a `columns` projection parameter to `load(...)`,
  `load_df(...)`, and `load_relation(...)`, and add read-only database
  snapshots for safe concurrent inspection on shared filesystems by @zneedell
  ([#286](https://github.com/LBNL-UCB-STI/consist/pull/286)).
- Add canonical cache-hit run resolution (`resolve_canonical_run_id(...)`,
  `resolve_canonical=True` on `find_run(...)` / `get_run_outputs(...)` /
  `resolve_run_output_paths(...)`, and `Run.is_cache_hit` /
  `Run.cache_source_run_id`), plus `copy_mode="hardlink_or_copy"` and
  `allow_missing_keys` in `BeamConfigAdapter.materialize_bundle(...)` by
  @zneedell ([#290](https://github.com/LBNL-UCB-STI/consist/pull/290)).
- Add transitive scenario membership traversal (`consist scenarios`,
  `consist scenario <id>`, and `consist runs --scenario <id>`), scoped artifact
  validation (`consist validate --scenario/--run/--latest/--outputs-only`), and
  lineage pruning flags (`consist lineage --max-depth/--expand-configs/--expand-sets`)
  by @zneedell ([#291](https://github.com/LBNL-UCB-STI/consist/pull/291)).
- Support DuckDB 2.0 `VARIANT` and integer/timestamp alias type mappings in
  `schema_export` and add a DuckDB 2.0 CI smoke matrix leg by @zneedell
  ([#292](https://github.com/LBNL-UCB-STI/consist/pull/292)).

### Changed

- Defer heavy optional dependencies (`tables`, `geopandas`, `xarray`) until
  first use, curate `consist.admission` and `consist.gtfs` submodules with PEP
  562 lazy top-level imports in `consist/__init__.py`, and deprecate
  `IdentityManager` `canonical_json` helpers by @zneedell
  ([#286](https://github.com/LBNL-UCB-STI/consist/pull/286),
  [#289](https://github.com/LBNL-UCB-STI/consist/pull/289)).
- Replace `Table(..., autoload_with=...)` reflection in `materialize` with
  catalog-scoped `information_schema.columns` queries, drop the
  `sqlalchemy < 2.0.45` upper bound, and update `ty` and `sqlalchemy` by
  @zneedell ([#287](https://github.com/LBNL-UCB-STI/consist/pull/287)).
- Preserve caller-declared overlay root priority in `ActivitySimConfigAdapter`
  and disambiguate duplicate config basenames across overlay directories by
  @zneedell ([#290](https://github.com/LBNL-UCB-STI/consist/pull/290)).
- Speed up schema initialization in CI, enforce `ty` type checking, add a smoke
  matrix across Python versions, and satisfy `pandas-stubs` typing annotations
  by @zneedell ([#285](https://github.com/LBNL-UCB-STI/consist/pull/285)).
- Update JOSS paper manuscript, affiliations, bibliography DOIs, and add the
  JOSS badge to `README.md` by @zneedell
  ([#251](https://github.com/LBNL-UCB-STI/consist/pull/251),
  [#252](https://github.com/LBNL-UCB-STI/consist/pull/252),
  [#263](https://github.com/LBNL-UCB-STI/consist/pull/263),
  [#269](https://github.com/LBNL-UCB-STI/consist/pull/269)).
- Update `soupsieve` to 2.9, `gitpython` to 3.1.62, `anyio` to 4.14.2,
  `astral-sh/setup-uv` to 7, roll up locked dependencies, and group Dependabot
  security updates by @zneedell and dependabot[bot]
  ([#250](https://github.com/LBNL-UCB-STI/consist/pull/250),
  [#253](https://github.com/LBNL-UCB-STI/consist/pull/253),
  [#254](https://github.com/LBNL-UCB-STI/consist/pull/254),
  [#255](https://github.com/LBNL-UCB-STI/consist/pull/255),
  [#256](https://github.com/LBNL-UCB-STI/consist/pull/256),
  [#284](https://github.com/LBNL-UCB-STI/consist/pull/284),
  [#288](https://github.com/LBNL-UCB-STI/consist/pull/288)).

### Fixed

- Preserve role information in input identity hashing, resolve HDF5 identity
  mismatches with hash overrides, separate lineage from typed content-identity
  admission, preserve container mount modes, and ensure portable config pack
  hashes by @zneedell ([#225](https://github.com/LBNL-UCB-STI/consist/pull/225)).
- Prevent `ObjectDereferencedError` when copying ORM-backed artifacts by
  overriding `model_copy` on `Artifact` and `ArtifactContent` to avoid
  deep-copying `_sa_instance_state` by @zneedell
  ([#272](https://github.com/LBNL-UCB-STI/consist/pull/272)).
- Handle `ENODATA` mmap errors on Lustre/NFS filesystems during Parquet loading
  with a transparent non-mmap PyArrow fallback by @zneedell
  ([#286](https://github.com/LBNL-UCB-STI/consist/pull/286)).
- Rebind `pyhocon` `_ConfigValues` parent references when rewriting paths in
  `BeamConfigAdapter.materialize_bundle(...)` so `${...}` substitutions remain
  valid by @zneedell ([#290](https://github.com/LBNL-UCB-STI/consist/pull/290)).
- Preserve native integer column dtypes on mixed int/float DataFrames in
  `consist preview` by iterating with `df.itertuples` instead of `df.iterrows`
  by @zneedell ([#291](https://github.com/LBNL-UCB-STI/consist/pull/291)).

## [0.3.5] - 2026-09-09

### Changed

- Move GitPython from the `ingest` extra to a dedicated `git` extra for
  repository code identity, clarify the quickstart prerequisite for inline
  `trace(...)` steps, and make unavailable Git commit errors actionable by
  @zneedell ([#248](https://github.com/LBNL-UCB-STI/consist/pull/248)).

## [0.3.4] - 2026-09-08

### Added

- Add a public `consist.__version__` attribute derived from installed package
  metadata, together with a release-check step that verifies the public API,
  wheel metadata, and `pyproject.toml` agree by @zneedell ([#241](https://github.com/LBNL-UCB-STI/consist/pull/241)).
- Add a self-contained native research-pipeline example with deterministic
  run-local inputs, current input-binding APIs, cache-aware parameters, and an
  end-to-end smoke test by @zneedell ([#235](https://github.com/LBNL-UCB-STI/consist/pull/235)).

### Changed

- Update the JOSS paper, bibliography, and diagram, incorporating review
  suggestions from #230 by @zneedell
  ([#244](https://github.com/LBNL-UCB-STI/consist/pull/244)).
- Remove unused `ipykernel` and `pip` dependencies from the core runtime while
  retaining notebook support in the `examples` extra; refresh the lockfile and
  clarify release tooling installation by @zneedell
  ([#236](https://github.com/LBNL-UCB-STI/consist/pull/236)).
- Make optional-dependency tests skip at their relevant dependency boundary,
  add explicit development dependencies for `PyYAML` and `jsonschema`, and
  preserve the dependency-free `import consist` check for LinkML tooling by
  @zneedell ([#235](https://github.com/LBNL-UCB-STI/consist/pull/235), [#238](https://github.com/LBNL-UCB-STI/consist/pull/238)).
- Update documentation examples and contributor guidance to use `uv`,
  tracker-managed run directories, and the current native workflow by
  @zneedell ([#235](https://github.com/LBNL-UCB-STI/consist/pull/235), [#240](https://github.com/LBNL-UCB-STI/consist/pull/240)).
- Update `mkdocs-material` to 9.7.7, update `mistune` to 3.3.3, and update `tornado` to 6.5.8 by dependabot[bot]
  ([#242](https://github.com/LBNL-UCB-STI/consist/pull/242), [#243](https://github.com/LBNL-UCB-STI/consist/pull/243), [#245](https://github.com/LBNL-UCB-STI/consist/pull/245)).

### Fixed

- Make code identity safe and explicit outside a Git repository: known Python
  callables use a module fallback, unsafe cache lookup fails closed, and the
  resolved identity is used consistently in run metadata, signatures, and
  cache keys by @zneedell
  ([#239](https://github.com/LBNL-UCB-STI/consist/pull/239)).
- Make configuration hashing deterministic for heterogeneous sets across
  Python processes while preserving natural ordering for comparable sets and
  clearly rejecting values that cannot be represented in JSON by @zneedell
  ([#237](https://github.com/LBNL-UCB-STI/consist/pull/237)).
- Correct getting-started and path-staging examples so requested inputs stay
  within the tracker-managed run directory and the CLI uses the tutorial's
  configured database path by @zneedell
  ([#240](https://github.com/LBNL-UCB-STI/consist/pull/240)).

## [0.3.3] - 2026-08-03

### Fixed

- Align `OutputSet` pre-registration with Consist's canonical artifact driver
  resolver, so compound extensions such as `.csv.gz` retain their `csv` driver
  identity. This keeps finalized manifests consistent with their parent
  identity and restores strict central archival without weakening fail-closed
  validation by @zneedell
  ([#214](https://github.com/LBNL-UCB-STI/consist/pull/214)).
- Prune directory trees wholly excluded by an `.../**` pattern before recursive
  `OutputSet` discovery descends into them. Excluded Zarr trees no longer cause
  unnecessary traversal or out-of-scope symlink-safety failures; in-scope
  symlink rejection, filtering, and member ordering are unchanged by
  @zneedell ([#215](https://github.com/LBNL-UCB-STI/consist/pull/215)).

## [0.3.2] - 2026-07-31

### Added

- Publish experimental, portable LinkML provenance-schema assets (schema
  version `0.1.0`) for durable ledger context, run and artifact references,
  lineage associations, and optional cache-aware binding invocations. The
  checksummed source, merged, and generated-reference assets are packaged
  without adding LinkML to Consist's runtime dependencies by @zneedell
  ([#207](https://github.com/LBNL-UCB-STI/consist/pull/207)).
- Add archive and exact recovery support for manifest-backed `OutputSet`
  outputs. Sets are validated and published as a single recovery unit, while
  `ArchivedOutputs.paths` exposes an explicit read-only view of archived paths
  and `.outputs` retains the refreshed artifacts for downstream reuse by
  @zneedell ([#208](https://github.com/LBNL-UCB-STI/consist/pull/208)).
- Add `BeamConfigAdapter.materialize_bundle(...)` and public launch-bundle
  types for creating a recoverable, provenance-backed BEAM configuration tree
  from ordered config roots, overrides, and declared file inputs. Equivalent
  requests reuse a verified durable directory artifact by @zneedell
  ([#210](https://github.com/LBNL-UCB-STI/consist/pull/210)).

### Changed

- Allow `archive_run_outputs(...)` to use a currently configured managed URI
  mount as the final fallback for an ordinary run-owned file when historical
  and recovery sources are unavailable. The fallback is limited to configured
  schemes and verifies the recorded artifact identity before archival or
  recovery-root registration by @zneedell
  ([#209](https://github.com/LBNL-UCB-STI/consist/pull/209)).
- Correct the prospective LinkML release-asset bundle to `0.1.1` with
  timezone-aware UTC metadata, while preserving the `0.1.0` vocabulary by
  @zneedell ([#208](https://github.com/LBNL-UCB-STI/consist/pull/208)).

## [0.3.1] - 2026-07-28

### Added

- Enable content-addressed cache reuse for advanced strict `ResolvedBinding`
  Python runs: identical eligible input content can now hit the cache across
  producer runs and artifact UUIDs, while preserving Scenario-owned strict
  identity, invocation evidence, and fail-closed protocol validation by
  @zneedell ([#203](https://github.com/LBNL-UCB-STI/consist/pull/203)).

### Changed

- Update Pillow, setuptools, GitHub Actions `setup-python`, GitPython, and
  JupyterLab dependencies. The GitPython update includes upstream security
  fixes for unsafe Git option validation by dependabot[bot]
  ([#197](https://github.com/LBNL-UCB-STI/consist/pull/197),
  [#198](https://github.com/LBNL-UCB-STI/consist/pull/198),
  [#201](https://github.com/LBNL-UCB-STI/consist/pull/201),
  [#204](https://github.com/LBNL-UCB-STI/consist/pull/204),
  [#205](https://github.com/LBNL-UCB-STI/consist/pull/205)).

### Fixed

- Preserve named binding keys when staging requested input paths, so aliases
  resolve against callable parameters rather than artifact provenance keys;
  unknown keys continue to be rejected by @zneedell
  ([#199](https://github.com/LBNL-UCB-STI/consist/pull/199)).
- Allow a single tracked artifact bound to multiple callable parameters to
  materialize to each parameter-specific run snapshot while retaining every
  binding in invocation evidence by @zneedell
  ([#200](https://github.com/LBNL-UCB-STI/consist/pull/200)).
- Make `cache_hydration="outputs-requested"` candidate admission all-or-miss:
  Consist now searches same-identity candidates for one that can hydrate every
  requested output, preflights recovery before staging unusable candidates,
  and replaces an incomplete local preference after a fallback run by
  @zneedell ([#202](https://github.com/LBNL-UCB-STI/consist/pull/202)).

## [0.3.0] - 2026-07-20

### Added

- Add receiving-side prior-run artifact admission with full-file SHA-256
  identity checks, deterministic `AdmissionReport` sidecars, explicit completed
  run and input selection, historical-hash trust boundaries, and the
  policy-neutral `consist admission doctor` CLI by @zneedell
  ([#185](https://github.com/LBNL-UCB-STI/consist/pull/185)).
- Add immutable `CanonicalizationSnapshot` and `CanonicalizationReference`
  values on `RunContext`, exposing exact adapter-resolved references to wrapped
  Python steps while preserving existing identity hashes, cache behavior, and
  container execution by @zneedell
  ([#186](https://github.com/LBNL-UCB-STI/consist/pull/186)).
- Extend artifact admission with immutable runtime and consumer-path evidence,
  schema-v2 `AdmissionReport` serialization, and
  `check_admission_reference(...)` while keeping downstream selection,
  staging, mount translation, and policy decisions outside Consist by
  @zneedell ([#190](https://github.com/LBNL-UCB-STI/consist/pull/190)).
- Add exact-destination historical output hydration through
  `hydrate_run_outputs_to_destinations(...)`, including caller-selected runs,
  destination validation, collision diagnostics, and keyed partial outcomes for
  ordinary file and directory artifacts by @zneedell
  ([#191](https://github.com/LBNL-UCB-STI/consist/pull/191)).
- Add file-only completed-run archive reporting through
  `archive_run_output_files(...)`, with per-key copy, verification,
  registration, and diagnostic results, no-overwrite behavior, and retry-safe
  metadata registration by @zneedell
  ([#192](https://github.com/LBNL-UCB-STI/consist/pull/192)).
- Add immutable directory-artifact recovery for Zarr and explicit directories,
  plus Shapefile file-bundle manifests, deterministic tree identity, atomic
  archive/hydration, detached native-driver loading, and fail-closed validation
  by @zneedell ([#193](https://github.com/LBNL-UCB-STI/consist/pull/193)).
- Add the advanced opt-in `ResolvedBinding` contract, immutable artifact
  identities, durable invocation evidence, verified execution snapshots, and
  `scenario.resolve_step_identity(...)` preflight while preserving ordinary
  Coupler, `BindingResult`, and cache behavior by @zneedell
  ([#195](https://github.com/LBNL-UCB-STI/consist/pull/195)).

### Changed

- Add an opt-in `cache_hydration_failure="miss"` policy for
  `cache_hydration="outputs-requested"`, requiring every requested output to
  materialize and validate at its exact destination before admitting a cache
  hit; the default `"warn"` behavior remains unchanged by @zneedell
  ([#194](https://github.com/LBNL-UCB-STI/consist/pull/194)).
- Tighten exact archive and hydration validation for legacy Zarr and Shapefile
  artifacts without immutable manifests: these artifacts now fail closed and
  must be re-logged before exact recovery can be used by @zneedell
  ([#193](https://github.com/LBNL-UCB-STI/consist/pull/193)).
- Update pytest, idna, JupyterLab, mistune, jupyter-server, urllib3, tornado,
  bleach, msgpack, nbconvert, Pillow, pip, and soupsieve dependency versions
  through Dependabot by dependabot[bot] ([#172](https://github.com/LBNL-UCB-STI/consist/pull/172),
  [#173](https://github.com/LBNL-UCB-STI/consist/pull/173),
  [#174](https://github.com/LBNL-UCB-STI/consist/pull/174),
  [#175](https://github.com/LBNL-UCB-STI/consist/pull/175),
  [#176](https://github.com/LBNL-UCB-STI/consist/pull/176),
  [#177](https://github.com/LBNL-UCB-STI/consist/pull/177),
  [#178](https://github.com/LBNL-UCB-STI/consist/pull/178),
  [#179](https://github.com/LBNL-UCB-STI/consist/pull/179),
  [#180](https://github.com/LBNL-UCB-STI/consist/pull/180),
  [#181](https://github.com/LBNL-UCB-STI/consist/pull/181),
  [#182](https://github.com/LBNL-UCB-STI/consist/pull/182),
  [#183](https://github.com/LBNL-UCB-STI/consist/pull/183),
  [#187](https://github.com/LBNL-UCB-STI/consist/pull/187),
  [#188](https://github.com/LBNL-UCB-STI/consist/pull/188),
  [#189](https://github.com/LBNL-UCB-STI/consist/pull/189)).
- Configure Dependabot to open at most one dependency update pull request per
  week by @zneedell ([5a9f653](https://github.com/LBNL-UCB-STI/consist/commit/5a9f653)).

## [0.2.3] - 2026-07-07

### Added

- Add `ArchivedOutputs`, a dict-like return type for
  `archive_run_outputs(...)` and `archive_current_run_outputs(...)`, and
  expose it from the public `consist` and `consist.models` namespaces by
  @zneedell ([#166](https://github.com/LBNL-UCB-STI/consist/pull/166)).
- Add `driver="geoparquet"` support for spatial artifacts, including
  GeoPandas-backed loading, metadata-only spatial ingestion, and docs for
  cold-file DuckDB Spatial querying by @zneedell
  ([#169](https://github.com/LBNL-UCB-STI/consist/pull/169)).
- Add `FilenamePattern` and typed capture specs for `OutputSet`
  declarations so filename wildcards can be captured as queryable facets in a
  fail-closed way by @zneedell
  ([#168](https://github.com/LBNL-UCB-STI/consist/pull/168)).

### Changed

- Refresh the docs surface around CLI discoverability and onboarding with a
  fixture-backed CLI Quick Tour, a common task map, corrected
  path-resolution guidance, real rendered examples, and navigation updates for
  RunSet/grouped views and API helper entries. This also adds
  `--run-dir`, `--mount`, and `--trust-db` support to `consist artifacts` by
  @zneedell ([#170](https://github.com/LBNL-UCB-STI/consist/pull/170)).
- Clean up internal contracts and typing noise across the tracker, CLI,
  workflow, and model layers without changing core runtime behavior by
  @zneedell ([#167](https://github.com/LBNL-UCB-STI/consist/pull/167)).

### Fixed

- Fix `exclude` ordering in `OutputSet` wildcard faceting so excluded files
  are skipped before typed capture validation by @zneedell
  ([#168](https://github.com/LBNL-UCB-STI/consist/pull/168)).
- Fix `consist artifacts --run-dir` resolving moved or archived relative
  artifact paths by @zneedell
  ([#170](https://github.com/LBNL-UCB-STI/consist/pull/170)).

## [0.2.2] - 2026-06-29

### Added

- Add opt-in stale-input recovery for `cache_hydration="inputs-missing"` with
  `validate_materialized_inputs=True`, restoring missing or proven-stale
  inputs from historical roots, `recovery_roots`, or DB fallback by @zneedell
  ([#155](https://github.com/LBNL-UCB-STI/consist/pull/155)).

### Changed

- Add Dependabot and pre-commit hooks, and run Ruff across the repository by
  @zneedell ([#162](https://github.com/LBNL-UCB-STI/consist/pull/162)).
- Bump the `github-actions-dependencies` group, upgrading `actions/checkout`,
  `actions/setup-python`, and `actions/upload-artifact` by dependabot[bot]
  ([#163](https://github.com/LBNL-UCB-STI/consist/pull/163)).

### Fixed

- Fix trusted-DB shell mount inference for scenario-linked artifacts so
  `consist shell --trust-db` resolves multi-linked `data://...` artifacts
  consistently by @zneedell
  ([#154](https://github.com/LBNL-UCB-STI/consist/pull/154)).
- Tighten validated cache-miss input recovery for same-path workflows so
  stale historical sources are skipped in favor of later recovery roots by
  @zneedell ([#164](https://github.com/LBNL-UCB-STI/consist/pull/164)).

## [0.2.1] - 2026-06-24

### Added

- Add a thin, optional Ibis bridge on top of existing Consist DuckDB views so
  tabular analysis can use native Ibis table expressions . Consist still owns
  view creation, provenance, and grouping logic; Ibis is only used as the query
  surface by @zneedell
  ([#144](https://github.com/LBNL-UCB-STI/consist/pull/144)).
- Add first-class `OutputSet` support for logical outputs written as multiple
  files, including a deterministic JSON manifest, `parent_artifact_id`
  links, cache hydration of member files, CLI inspection, and security
  hardening against symlinked or traversed paths by @zneedell
  ([#145](https://github.com/LBNL-UCB-STI/consist/pull/145)).
- Add `StepContract`, `resolve_step_contract(...)`, and
  `collect_step_contracts(...)` so downstream orchestrators can resolve
  declarative step metadata without executing the step by @zneedell
  ([#146](https://github.com/LBNL-UCB-STI/consist/pull/146)).
- Add `ArtifactSpec` / `OutputArtifactSpec` for richer `output_paths`
  declarations, run-level file schema profiling, and expanded OutputSet and
  shell inspection UX by @zneedell
  ([#147](https://github.com/LBNL-UCB-STI/consist/pull/147)).
- Add a provider-agnostic LLM skill package for agents working with Consist in
  downstream projects by @zneedell
  ([#151](https://github.com/LBNL-UCB-STI/consist/pull/151),
  [#152](https://github.com/LBNL-UCB-STI/consist/pull/152)).

### Changed

- Improve Consist’s error-message UX by standardizing core diagnostics around
  `Problem / Likely cause / Suggested fix` and rendering key CLI errors in a
  Rich box by @zneedell
  ([#148](https://github.com/LBNL-UCB-STI/consist/pull/148)).

### Fixed

- Fix `ScenarioContext.run(output_paths=...)` so it accepts
  `ArtifactSpec` / `OutputArtifactSpec`, matching `Tracker.run(...)`
  by @zneedell ([#149](https://github.com/LBNL-UCB-STI/consist/pull/149)).
- Fix shell mount resolution so `consist shell --trust-db` applies trusted
  mount metadata before computing artifact accessibility by @zneedell
  ([#150](https://github.com/LBNL-UCB-STI/consist/pull/150)).

## [0.2.0] - 2026-06-16

### Added

- Add native GTFS support and BEAM integration, including a GTFS driver,
  canonicalization, standard GTFS schemas, CLI preview support, and docs by
  @zneedell ([#135](https://github.com/LBNL-UCB-STI/consist/pull/135)).
- Add `ScenarioContext.map_runs(...)` and process-backed orchestration models
  for parallel scenario sweeps, plus docs and example updates by @zneedell
  ([#136](https://github.com/LBNL-UCB-STI/consist/pull/136)).

### Changed

- Speed up maintenance merge and recovery-copy registration by @zneedell
  ([#132](https://github.com/LBNL-UCB-STI/consist/pull/132)).
- Improve profiling and metadata/cache-hit performance across the tracker and
  persistence hot paths, with supporting benchmark tooling and attribution
  helpers by @zneedell ([#131](https://github.com/LBNL-UCB-STI/consist/pull/131)).
- Remove unnecessary artifact `getattr`/`hasattr` probes in favor of explicit
  typed attributes, improving artifact typing and materialization code paths
  by @zneedell ([#137](https://github.com/LBNL-UCB-STI/consist/pull/137)).
- Fix mount resolution precedence so explicit CLI mounts and `--run-dir` win
  over trusted DB metadata, with updated CLI docs and GTFS driver propagation
  by @zneedell ([#139](https://github.com/LBNL-UCB-STI/consist/pull/139)).
- Add archive-aware mount discovery for promoted or moved runs, including
  `archive_mounts` in tracker config and run metadata, and improved trusted
  CLI inference by @zneedell ([#140](https://github.com/LBNL-UCB-STI/consist/pull/140)).
- Bump runtime and lockfile dependencies by @zneedell
  ([#133](https://github.com/LBNL-UCB-STI/consist/pull/133)).

### Fixed

- Fix the DuckDB detach error during maintenance export by @zneedell
  ([#130](https://github.com/LBNL-UCB-STI/consist/pull/130)).
- Preserve `content_id` when updating artifacts with existing dependents to
  avoid foreign key failures during persistence by @zneedell
  ([#138](https://github.com/LBNL-UCB-STI/consist/pull/138)).
- Fix GTFS discovery in BEAM R5 directories so real GTFS zip bundles are
  found even when the directory also contains CSV sidecars by @zneedell
  ([#141](https://github.com/LBNL-UCB-STI/consist/pull/141)).

## [0.1.5] - 2026-05-21

### Added

- Add first-class semantic run matching APIs for restart/reuse workflows,
  including `Tracker.find_matching_runs(...)`, keyword-mode
  `Tracker.find_matching_run(...)`, and top-level
  `consist.find_matching_run(...)` / `consist.find_matching_runs(...)`
  helpers that select prior runs by canonical workflow fields and deterministic
  recency order by @zneedell
  ([#124](https://github.com/LBNL-UCB-STI/consist/pull/124)).
- Add HDF5 container recovery policy metadata for parent-file recovery and
  descriptive child-table artifacts, including `container_recovery_unit`,
  `child_recovery_policy`, `representation_policy`, and
  `blocked_by_container_policy` registration results by @zneedell
  ([#125](https://github.com/LBNL-UCB-STI/consist/pull/125)).
- Add an `Access` indicator to `artifacts` run mode so archived or
  recovery-root-backed artifacts show whether they are reachable on disk by
  @zneedell ([#126](https://github.com/LBNL-UCB-STI/consist/pull/126)).

### Changed

- Update HDF5 container logging and cache-hit behavior so parent recovery
  policy metadata is persisted when containers are re-logged, and verified
  recovery-copy registration enforces parent-file recovery semantics for HDF5
  parent artifacts by @zneedell
  ([#125](https://github.com/LBNL-UCB-STI/consist/pull/125)).
- Improve CLI artifact-path resolution for archived and moved runs:
  `preview`, `validate`, and `schema capture-file` now consult recorded
  recovery roots when trusted, `validate` accepts `--mount NAME=PATH`,
  `schema capture-file` accepts `--run-dir`, and shell defaults propagate
  consistently to routed commands by @zneedell
  ([#126](https://github.com/LBNL-UCB-STI/consist/pull/126)).

### Fixed

- Fix trusted DB mount inference so `validate` resolves mounts per artifact
  without leaking state between artifacts, and `preview` and
  `schema capture-file` follow the same trust-aware recovery-root behavior by
  @zneedell ([#126](https://github.com/LBNL-UCB-STI/consist/pull/126)).

## [0.1.4] - 2026-05-05

### Fixed

- Fix BEAM config reference discovery so multiline and long comma-separated
  scalar values are not probed as filesystem paths, and path-resolution errors
  fail closed during canonicalization.

## [0.1.3] - 2026-05-04

### Added

- Add verified recovery-copy registration APIs for artifacts copied by external
  infrastructure, including `register_artifact_recovery_copy(...)` and
  `register_run_output_recovery_copies(...)`. These helpers verify existing
  archive-side bytes before recording recovery roots
  by @zneedell ([#116](https://github.com/LBNL-UCB-STI/consist/pull/116)).
- Add structured config identity manifests for adapter-backed runs, persisted
  in `run.meta["config_identity_manifest"]` and exposed through
  `Run.identity_summary`
  by @zneedell ([#117](https://github.com/LBNL-UCB-STI/consist/pull/117)).
- Add manifest-first cache-miss diagnostics for adapter-backed config identity,
  including changed, added, and removed config references/files, reference
  status changes, and adapter identity option drift
  by @zneedell ([#117](https://github.com/LBNL-UCB-STI/consist/pull/117)).
- Add BEAM config reference policies and path alias support so scenario-specific
  paths, runtime/output locations, delegated artifact roots, and ignored dormant
  references can be represented explicitly in config identity
  by @zneedell ([#117](https://github.com/LBNL-UCB-STI/consist/pull/117)).

### Changed

- **Breaking for custom config adapters:** `ConfigAdapter.canonicalize(...)`
  implementations must now return `CanonicalizationResult(..., identity=...)`.
  The in-repo ActivitySim and BEAM adapters have been migrated to the structured
  identity contract
  by @zneedell ([#117](https://github.com/LBNL-UCB-STI/consist/pull/117)).
- Reorganize and simplify the documentation surface around a smaller
  reference-first structure, with clearer navigation, expanded API/CLI coverage,
  focused historical recovery guidance, and refreshed landing-page copy
  by @zneedell ([#115](https://github.com/LBNL-UCB-STI/consist/pull/115)).
- Reorder and refresh the example notebooks into a clearer learning path from
  quickstart through BEAM, parameter sweeps, iterative workflows, and
  transportation demand modeling, while updating examples to emphasize current
  preferred APIs such as run-managed outputs, matrix loading, materialization,
  Pydantic config objects, and requested input staging
  by @zneedell ([#119](https://github.com/LBNL-UCB-STI/consist/pull/119)).
- Refresh config adapter documentation, especially ActivitySim and BEAM adapter
  guidance, to match the structured identity, cache-miss, and path-staging
  surfaces
  by @zneedell ([#117](https://github.com/LBNL-UCB-STI/consist/pull/117),
  [#119](https://github.com/LBNL-UCB-STI/consist/pull/119)).
- Upgrade the docs generator dependency to `zensical>=0.0.39`
  by @zneedell ([#119](https://github.com/LBNL-UCB-STI/consist/pull/119)).

### Fixed

- Fix requested input staging validation so
  `ExecutionOptions(input_materialization="requested", input_paths={...})`
  respects the tracker’s configured artifact identity strategy, including
  `hashing_strategy="fast"`
  by @zneedell ([#118](https://github.com/LBNL-UCB-STI/consist/pull/118)).
- Fix docs homepage/version-menu contrast so versioned docs controls remain
  visible against the light header/background
  by @zneedell ([#114](https://github.com/LBNL-UCB-STI/consist/pull/114)).

## [0.1.2] - 2026-04-14

### Added

- Add `hydrate_run_outputs(...)` and `Run.hydrate_outputs(...)` for keyed
  historical output recovery, including per-output status/result reporting
  for restart, archive-mirror recovery, and cross-workspace reuse
  by @zneedell ([#101](https://github.com/LBNL-UCB-STI/consist/pull/101)).
- Add artifact recovery roots and archive helpers so historical outputs can be
  recovered after archival without minting new artifact identities, including
  `archive_artifact(...)`, `archive_run_outputs(...)`, and
  `archive_current_run_outputs(...)`
  by @zneedell ([#102](https://github.com/LBNL-UCB-STI/consist/pull/102)).
- Add first-class input staging for path-bound workflows via
  `ExecutionOptions(input_materialization="requested", input_paths={...})`,
  plus `stage_artifact(...)` and `stage_inputs(...)` helpers
  by @zneedell ([#106](https://github.com/LBNL-UCB-STI/consist/pull/106)).
- Add canonical parent/child artifact relationships, first-class parent/child
  query helpers, and typed HDF5 child selection/customization via
  `H5ChildSpec`
  by @zneedell ([#111](https://github.com/LBNL-UCB-STI/consist/pull/111)).

### Changed

- Clarify `Artifact.hash` as the canonical public artifact fingerprint while
  keeping `content_id` as an internal DB-local dedupe identity, with docs and
  lifecycle tests updated around that contract
  by @zneedell ([#110](https://github.com/LBNL-UCB-STI/consist/pull/110)).
- Tighten the top-level `consist.*` API around the `Tracker` boundary:
  `consist.run(...)`, `consist.trace(...)`, and `consist.start_run(...)` are
  now deprecated compatibility wrappers, while ambient logging/ingestion
  helpers remain supported
  by @zneedell ([#109](https://github.com/LBNL-UCB-STI/consist/pull/109)).
- Refactor tracker and persistence internals into focused service modules and
  tighten typing/error handling across the codebase to make future evolution
  safer without changing the public composition roots
  by @zneedell ([#107](https://github.com/LBNL-UCB-STI/consist/pull/107),
  [#108](https://github.com/LBNL-UCB-STI/consist/pull/108)).

### Fixed

- Fix detached-artifact replay/cache-reuse paths by cloning DB-loaded
  artifacts before applying overrides or attaching `content_id`, avoiding
  SQLAlchemy mutation failures during hydration and reuse
  by @zneedell ([#105](https://github.com/LBNL-UCB-STI/consist/pull/105)).

## [0.1.1] - 2026-04-08

### Added

- Add shared artifact content identity, reducing duplicate persistence work and
  deprecating output-row reuse semantics
  by @zneedell ([#86](https://github.com/LBNL-UCB-STI/consist/pull/86)).
- Add `MaterializationResult` and `materialize_run_outputs(...)` for cache-hit
  hydration and output materialization workflows
  by @zneedell ([#87](https://github.com/LBNL-UCB-STI/consist/pull/87)).
- Add split metadata/data store support, including hot-data store loaders and
  guardrails for single-store compatibility
  by @zneedell ([#88](https://github.com/LBNL-UCB-STI/consist/pull/88)).
- Add the `BindingResult` API for clearer access to resolved bound inputs and
  outputs, with accompanying docs and test coverage
  by @zneedell ([#89](https://github.com/LBNL-UCB-STI/consist/pull/89)).
- Add cache-miss explainer details for config, input, and code mismatches,
  with expanded docstrings and examples
  by @zneedell ([#92](https://github.com/LBNL-UCB-STI/consist/pull/92)).
- Add `facet={...}` filtering to `find_runs(...)` and `find_latest_run(...)`,
  plus scenario-level `step_tags` / `step_facet` defaults for child
  `run(...)` and `trace(...)` calls
  by @zneedell ([#93](https://github.com/LBNL-UCB-STI/consist/pull/93)).

### Changed

- Promote `stage` and `phase` to first-class run dimensions with query support
  in `find_runs(...)` and `find_latest_run(...)`, including the top-level
  `consist.find_latest_run(...)` helper. Legacy JSON metadata mirrors remain
  for compatibility, and DB rebuild paths restore canonical fields from
  snapshot metadata when available.
  by @zneedell ([#91](https://github.com/LBNL-UCB-STI/consist/pull/91)).
- Reduce DB overhead in hot runtime paths by batching repeated artifact
  persistence, parent-link creation, facet/schema writes, and preferring
  signature-first cache lookup with legacy fallback
  by @zneedell ([#94](https://github.com/LBNL-UCB-STI/consist/pull/94)).
- Clean up the docs surface, publish versioned docs with `mike`, and include
  `pyarrow` in the base install for a smoother default environment
  by @zneedell ([#90](https://github.com/LBNL-UCB-STI/consist/pull/90)).
- Expand the development and release-validation environment to include the
  optional dependencies exercised by the non-heavy BEAM, NetCDF, OpenMatrix,
  and Zarr test suites, and refresh the release runbook to sync that
  environment before validation.

### Fixed

- Prevent `consist db purge` from deleting files outside the active workspace
  by @zneedell ([#95](https://github.com/LBNL-UCB-STI/consist/pull/95)).
- Fix run-query ordering in CI and tighten docs/examples lint coverage
  by @zneedell ([#90](https://github.com/LBNL-UCB-STI/consist/pull/90)).
- Fix optional dependency import handling in NetCDF/OpenMatrix ingestion so a
  missing `zarr` install no longer disables `xarray`-backed ingestion paths.
- Make Docker `pull_latest=True` execution resilient to transient registry pull
  failures by falling back to the local image when available.

## [0.1.0] - 2026-03-11

### Added

- Add cache/debug ergonomics including `Run.identity_summary`,
  `RunResult.output_path(...)`, `Artifact.as_path(...)`, `Artifact.as_df(...)`,
  the top-level `runtime_kwargs={...}` alias, and the new domain-tracker guide
  by @zneedell ([#67](https://github.com/LBNL-UCB-STI/consist/pull/67),
  [#71](https://github.com/LBNL-UCB-STI/consist/pull/71)).
- Add `RunSet` for comparing and querying groups of runs from the public API
  by @zneedell ([#80](https://github.com/LBNL-UCB-STI/consist/pull/80)).
- Add end-to-end DB maintenance workflows, including snapshot/export support,
  merge compatibility checks, `consist db rebuild --mode minimal|full`, and
  `consist db purge --prune-cache`
  by @zneedell ([#74](https://github.com/LBNL-UCB-STI/consist/pull/74),
  [#76](https://github.com/LBNL-UCB-STI/consist/pull/76)).
- Add a clearer advanced/reference docs surface, including API pages for
  essentials vs. advanced usage and the execution-style decision tree
  by @zneedell ([#82](https://github.com/LBNL-UCB-STI/consist/pull/82),
  [#85](https://github.com/LBNL-UCB-STI/consist/pull/85)).

### Changed

- Establish a recommended-path docs/examples surface around
  `run(...)` / `trace(...)` / `scenario(...)`, while repositioning manual
  lifecycle and decorator-heavy patterns as advanced guidance
  by @zneedell ([#68](https://github.com/LBNL-UCB-STI/consist/pull/68),
  [#82](https://github.com/LBNL-UCB-STI/consist/pull/82),
  [#84](https://github.com/LBNL-UCB-STI/consist/pull/84),
  [#85](https://github.com/LBNL-UCB-STI/consist/pull/85)).
- Unify run/trace identity public surface around `adapter=` and
  `identity_inputs=` across `Tracker`, `ScenarioContext`, and top-level
  `consist` wrappers, with `trace(...)` routed through shared invocation
  resolution for parity with `run(...)`
  by @zneedell ([#67](https://github.com/LBNL-UCB-STI/consist/pull/67)).
- Remove deprecated `config_plan`/`hash_inputs` kwargs from run/trace/scenario
  and `define_step`, and add adapter-driven config override helpers
  (`run_with_config_overrides`, `get_config_bundle`, and new ActivitySim
  materialization/lookup helpers). Follow-up ergonomics now support
  `run_with_config_overrides(...)` runtime-kwarg auto-injection from
  materialized override roots (ActivitySim + BEAM), with
  `override_runtime_kwargs` customization and explicit runtime kwargs
  precedence by @zneedell
  ([#71](https://github.com/LBNL-UCB-STI/consist/pull/71)).
- Clarify explicit path/input binding and linked-input forms across the README,
  quickstart, tutorials, and notebooks
  by @zneedell ([#72](https://github.com/LBNL-UCB-STI/consist/pull/72),
  [#77](https://github.com/LBNL-UCB-STI/consist/pull/77),
  [#84](https://github.com/LBNL-UCB-STI/consist/pull/84)).
- Improve CLI discovery and interactive shell workflows, including safer
  preview/shell guards and clearer user guidance
  by @zneedell ([#83](https://github.com/LBNL-UCB-STI/consist/pull/83)).

### Fixed

- Restore canonical `unexpected keyword argument` error shape for rejected
  kwargs in run/scenario entrypoints
  by @zneedell ([#84](https://github.com/LBNL-UCB-STI/consist/pull/84)).
- Upgrade run/trace/scenario validation diagnostics to standardized
  `Problem` / `Cause` / `Fix` messages across identity/path/option failures,
  with matching tests and troubleshooting guidance
  by @zneedell ([#69](https://github.com/LBNL-UCB-STI/consist/pull/69)).
- Harden integration and maintenance edge cases across schema export/stub
  flows, adapter handoff, and DB repair/merge operations
  by @zneedell ([#70](https://github.com/LBNL-UCB-STI/consist/pull/70),
  [#75](https://github.com/LBNL-UCB-STI/consist/pull/75),
  [#76](https://github.com/LBNL-UCB-STI/consist/pull/76)).

## [0.1.0-beta.3] - 2026-02-19

### Added

- Functionally Linked Inputs + Ergonomic Migration Helpers
  by @zneedell ([#56](https://github.com/LBNL-UCB-STI/consist/pull/56)).

### Changed

- Manage output paths by @zneedell
  ([#55](https://github.com/LBNL-UCB-STI/consist/pull/55)).
- Consolidate `run(...)` policy kwargs into typed options objects
  by @zneedell ([#54](https://github.com/LBNL-UCB-STI/consist/pull/54)).
- Remove redundant artifact I/O in hashing and batch logging
  by @zneedell ([#63](https://github.com/LBNL-UCB-STI/consist/pull/63)).
- Duplication cleanup by @zneedell
  ([#65](https://github.com/LBNL-UCB-STI/consist/pull/65)).
- Pull out lifecycle, orchestration, and logging features
  by @zneedell ([#66](https://github.com/LBNL-UCB-STI/consist/pull/66)).
- Improve Consist CLI discovery, search/fix behavior, and interactive shell UX
  by @zneedell ([#59](https://github.com/LBNL-UCB-STI/consist/pull/59)).
- Unify run invocation resolution for tracker + scenario paths
  by @zneedell ([#62](https://github.com/LBNL-UCB-STI/consist/pull/62)).
- Docs update by @zneedell
  ([#61](https://github.com/LBNL-UCB-STI/consist/pull/61)).

### Fixed

- Improve DuckDB lock resilience for concurrent runs and expose global retry
  tuning knobs by @zneedell
  ([#57](https://github.com/LBNL-UCB-STI/consist/pull/57)).
- Improve test coverage and CLI reliability (spatial security checks,
  dlt/materialize branches, docs + CI guardrails)
  by @zneedell ([#60](https://github.com/LBNL-UCB-STI/consist/pull/60)).

## [0.1.0-beta.2] - 2026-02-12

### Added

- Add first-class artifact facets + shared facet core by @zneedell
  ([#52](https://github.com/LBNL-UCB-STI/consist/pull/52)).
- Add schema-family grouped hybrid views by @zneedell
  ([#53](https://github.com/LBNL-UCB-STI/consist/pull/53)).

### Changed

- Workflow Ergonomics & Metadata Resolution Refactor by @zneedell
  ([#51](https://github.com/LBNL-UCB-STI/consist/pull/51)).

## [0.1.0-beta.1] - 2026-02-04

### Added

- First public release of Consist, published as a stable beta and stress-tested
  in PILATES workflows.
- Provenance-first caching for scientific workflows (code + config + inputs).
- Multi-step scenarios with coupler-based artifact handoffs.
- SQL-native analysis via DuckDB (runs, artifacts, facets, lineage).
- Optional ingestion + hybrid views for cross-run queries.
- Container integration for external/legacy tools (Docker, Singularity).
- Portable paths and mounts for multi-machine workflows.
- CLI tools for inspection, lineage, and validation.

### Changed

- Focused beta effort on production-grade stability in real-world workflows and
  fixing low-hanging correctness/usability issues.
- Prioritized subtle edge cases, performance traps, and developer experience
  improvements before `0.1.0`.
- Beta API surface may evolve before the first non-beta release.
- Concurrent write workloads are still constrained by DuckDB locking behavior.
- Default cache hits are metadata-only unless hydration/materialization is
  requested.

### Fixed

- Improved robustness around hydration/materialization behavior, mount/path
  handling, and cross-platform test execution.

[Keep a Changelog]: https://keepachangelog.com/en/1.1.0/

[Semantic Versioning]: https://semver.org/spec/v2.0.0.html

[Unreleased]: https://github.com/LBNL-UCB-STI/consist/compare/v0.5.4...HEAD

[0.5.4]: https://github.com/LBNL-UCB-STI/consist/compare/v0.5.3...v0.5.4

[0.5.3]: https://github.com/LBNL-UCB-STI/consist/compare/v0.5.2...v0.5.3

[0.5.2]: https://github.com/LBNL-UCB-STI/consist/compare/v0.5.1...v0.5.2

[0.5.1]: https://github.com/LBNL-UCB-STI/consist/compare/v0.5.0...v0.5.1

[0.5.0]: https://github.com/LBNL-UCB-STI/consist/compare/v0.4.2...v0.5.0

[0.4.2]: https://github.com/LBNL-UCB-STI/consist/compare/v0.4.1...v0.4.2

[0.4.1]: https://github.com/LBNL-UCB-STI/consist/compare/v0.4.0...v0.4.1

[0.4.0]: https://github.com/LBNL-UCB-STI/consist/compare/v0.3.5...v0.4.0

[0.3.5]: https://github.com/LBNL-UCB-STI/consist/compare/v0.3.4...v0.3.5

[0.3.4]: https://github.com/LBNL-UCB-STI/consist/compare/v0.3.3...v0.3.4

[0.3.3]: https://github.com/LBNL-UCB-STI/consist/compare/v0.3.2...v0.3.3

[0.3.2]: https://github.com/LBNL-UCB-STI/consist/compare/v0.3.1...v0.3.2

[0.3.1]: https://github.com/LBNL-UCB-STI/consist/compare/v0.3.0...v0.3.1

[0.3.0]: https://github.com/LBNL-UCB-STI/consist/compare/v0.2.3...v0.3.0

[0.2.3]: https://github.com/LBNL-UCB-STI/consist/compare/v0.2.2...v0.2.3

[0.2.2]: https://github.com/LBNL-UCB-STI/consist/compare/v0.2.1...v0.2.2

[0.2.1]: https://github.com/LBNL-UCB-STI/consist/compare/v0.2.0...v0.2.1

[0.2.0]: https://github.com/LBNL-UCB-STI/consist/compare/v0.1.5...v0.2.0

[0.1.5]: https://github.com/LBNL-UCB-STI/consist/compare/v0.1.4...v0.1.5

[0.1.4]: https://github.com/LBNL-UCB-STI/consist/compare/v0.1.3...v0.1.4

[0.1.3]: https://github.com/LBNL-UCB-STI/consist/compare/v0.1.2...v0.1.3

[0.1.2]: https://github.com/LBNL-UCB-STI/consist/compare/v0.1.1...v0.1.2

[0.1.1]: https://github.com/LBNL-UCB-STI/consist/compare/v0.1.0...v0.1.1

[0.1.0]: https://github.com/LBNL-UCB-STI/consist/compare/v0.1.0-beta.3...v0.1.0

[0.1.0-beta.3]: https://github.com/LBNL-UCB-STI/consist/compare/v0.1.0-beta.2...v0.1.0-beta.3

[0.1.0-beta.2]: https://github.com/LBNL-UCB-STI/consist/compare/v0.1.0-beta.1...v0.1.0-beta.2

[0.1.0-beta.1]: https://github.com/LBNL-UCB-STI/consist/releases/tag/v0.1.0-beta.1
