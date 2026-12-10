"""
Consist: Automatic provenance tracking and intelligent caching for scientific simulation workflows.

This package provides the main public API for Consist, allowing users to interact with
the Tracker for managing runs, logging artifacts, and ingesting data.
"""

from __future__ import annotations

import importlib
from importlib.metadata import PackageNotFoundError, version as package_version
from typing import TYPE_CHECKING, Any
import warnings

try:
    __version__ = package_version("consist")
except PackageNotFoundError:
    __version__ = "unknown"

if TYPE_CHECKING:
    from consist import admission, digest, gtfs
    from consist.api import (
        RelationConnectionLeakWarning,
        RunContext,
        active_relation_count,
        archive_artifact,
        archive_current_run_outputs,
        archive_run_output_files,
        archive_run_outputs,
        cached_artifacts,
        cached_output,
        capture_outputs,
        config_run_query,
        config_run_rows,
        current_consist,
        current_run,
        current_tracker,
        define_step,
        diff_coupler_snapshots,
        ensure_local_path,
        evict_artifact,
        exec,
        export_manifest,
        find_latest_run,
        find_matching_run,
        find_matching_runs,
        find_run,
        find_runs,
        get_artifact,
        get_coupler_snapshot,
        get_run_result,
        hydrate_run_outputs,
        hydrate_run_outputs_to_destinations,
        ibis_connection,
        ibis_grouped_view,
        ibis_view,
        ingest,
        is_dataframe_artifact,
        is_hdf_artifact,
        is_json_artifact,
        is_spatial_artifact,
        is_tabular_artifact,
        is_zarr_artifact,
        load,
        load_df,
        load_relation,
        log_artifact,
        log_artifacts,
        log_dataframe,
        log_input,
        log_meta,
        log_output,
        materialize_artifact,
        materialize_run_outputs,
        migrate_database,
        output_dir,
        output_path,
        pivot_facets,
        query_df,
        query_rows,
        ref,
        refs,
        register_artifact_facet_parser,
        register_artifact_recovery_copy,
        register_run_output_recovery_copies,
        require_runtime_kwargs,
        resolve_canonical_run_id,
        resolve_run_output_paths,
        run,
        run_query,
        run_set,
        run_subcommand,
        scenario,
        set_artifact_recovery_roots,
        set_current_tracker,
        set_output_meta,
        set_pending_output_meta,
        single_step_scenario,
        stage_artifact,
        stage_inputs,
        start_run,
        to_df,
        trace,
        undo_migrate_database,
        use_tracker,
    )
    from consist.core.migrate import (
        MigrationReport,
    )
    from consist.core.command_exec import (
        CommandExecutionError,
        CommandExecutionResult,
        SubcommandResult,
    )
    from consist.core.config_canonicalization import (
        CanonicalizationArtifactMember,
        CanonicalizationReference,
        CanonicalizationSnapshot,
    )
    from consist.core.coupler import (
        Coupler,
    )
    from consist.core.error_messages import (
        MissingOutputError,
        StaleOutputError,
    )
    from consist.core.indexing import (
        FacetIndex,
        RunFieldIndex,
        index_by_facet,
        index_by_field,
    )
    from consist.core.materialize import (
        ArchivedRunOutputFile,
        ArchivedRunOutputFilesReport,
        ArtifactRecoveryCopyRegistration,
        HydratedRunOutput,
        HydratedRunOutputsResult,
        MaterializationResult,
        MaterializedArtifact,
        RunOutputRecoveryCopiesRegistration,
        StagedInput,
        StagedInputsResult,
    )
    from consist.core.orchestration import (
        BatchResult,
        BatchRunSpec,
        ExecutionAttempt,
        ExecutionSpec,
        ExecutionTarget,
        PythonCallableTarget,
        RunSpecResult,
        execute_worker_run,
        resolve_callable,
    )
    from consist.core.persistence import (
        DatabaseMigrationRequired,
        IncompatibleSchemaError,
        TransactionAbortedError,
    )
    from consist.core.resolved_binding import (
        AdmissionEvidence,
        BoundArtifact,
        ResolvedBinding,
        ResolvedBindingBuilder,
        TrackedArtifactLocator,
        trusted_digest_from_artifact,
    )
    from consist.core.step_contracts import (
        StepContract,
        collect_step_contracts,
        resolve_step_contract,
    )
    from consist.core.tracker import (
        Tracker,
    )
    from consist.core.workflow import (
        RestoredCouplerSnapshotResult,
        StepIdentity,
    )
    from consist.digest import (
        Digest,
        digest_file,
    )
    from consist.models.artifact import (
        ArchivedOutputs,
        Artifact,
    )
    from consist.models.run import (
        CouplerSnapshotPhase,
        Run,
        RunCouplerSnapshot,
        RunResult,
    )
    from consist.protocols import (
        ArtifactLike,
        RunResultLike,
        ScenarioLike,
        TrackerLike,
    )
    from consist.runset import (
        AlignedPair,
        RunSet,
    )
    from consist.runtime import (
        create_tracker,
    )
    from consist.errors import (
        ConsistError,
        DeprecatedViewsError,
    )
    from consist.types import (
        ArtifactSpec,
        BindingResult,
        BuiltinSchemaLiteral,
        CacheOptions,
        DriverType,
        EnumCapture,
        ExecutionOptions,
        FilenameCapture,
        FilenamePattern,
        H5ChildSpec,
        IntCapture,
        OutputArtifactSpec,
        OutputPathRef,
        OutputPolicyOptions,
        OutputSet,
        ParameterizedSQL,
        RunCompletionArchivePolicy,
        StringCapture,
    )

_CORE_EXPORTS: dict[str, tuple[str, str]] = {
    "AdmissionEvidence": ("consist.core.resolved_binding", "AdmissionEvidence"),
    "AlignedPair": ("consist.runset", "AlignedPair"),
    "ArchivedOutputs": ("consist.models.artifact", "ArchivedOutputs"),
    "ArchivedRunOutputFile": ("consist.core.materialize", "ArchivedRunOutputFile"),
    "ArchivedRunOutputFilesReport": (
        "consist.core.materialize",
        "ArchivedRunOutputFilesReport",
    ),
    "Artifact": ("consist.models.artifact", "Artifact"),
    "ArtifactLike": ("consist.protocols", "ArtifactLike"),
    "ArtifactRecoveryCopyRegistration": (
        "consist.core.materialize",
        "ArtifactRecoveryCopyRegistration",
    ),
    "ArtifactSpec": ("consist.types", "ArtifactSpec"),
    "BatchResult": ("consist.core.orchestration", "BatchResult"),
    "BatchRunSpec": ("consist.core.orchestration", "BatchRunSpec"),
    "BindingResult": ("consist.types", "BindingResult"),
    "BoundArtifact": ("consist.core.resolved_binding", "BoundArtifact"),
    "BuiltinSchemaLiteral": ("consist.types", "BuiltinSchemaLiteral"),
    "CacheOptions": ("consist.types", "CacheOptions"),
    "CanonicalizationArtifactMember": (
        "consist.core.config_canonicalization",
        "CanonicalizationArtifactMember",
    ),
    "CanonicalizationReference": (
        "consist.core.config_canonicalization",
        "CanonicalizationReference",
    ),
    "CanonicalizationSnapshot": (
        "consist.core.config_canonicalization",
        "CanonicalizationSnapshot",
    ),
    "CommandExecutionError": ("consist.core.command_exec", "CommandExecutionError"),
    "CommandExecutionResult": ("consist.core.command_exec", "CommandExecutionResult"),
    "ConsistError": ("consist.errors", "ConsistError"),
    "Coupler": ("consist.core.coupler", "Coupler"),
    "CouplerSnapshotPhase": ("consist.models.run", "CouplerSnapshotPhase"),
    "DatabaseMigrationRequired": (
        "consist.core.persistence",
        "DatabaseMigrationRequired",
    ),
    "DeprecatedViewsError": ("consist.errors", "DeprecatedViewsError"),
    "Digest": ("consist.digest", "Digest"),
    "DriverType": ("consist.types", "DriverType"),
    "EnumCapture": ("consist.types", "EnumCapture"),
    "ExecutionAttempt": ("consist.core.orchestration", "ExecutionAttempt"),
    "ExecutionOptions": ("consist.types", "ExecutionOptions"),
    "export_manifest": ("consist.api", "export_manifest"),
    "ExecutionSpec": ("consist.core.orchestration", "ExecutionSpec"),
    "ExecutionTarget": ("consist.core.orchestration", "ExecutionTarget"),
    "FacetIndex": ("consist.core.indexing", "FacetIndex"),
    "FilenameCapture": ("consist.types", "FilenameCapture"),
    "FilenamePattern": ("consist.types", "FilenamePattern"),
    "H5ChildSpec": ("consist.types", "H5ChildSpec"),
    "HydratedRunOutput": ("consist.core.materialize", "HydratedRunOutput"),
    "HydratedRunOutputsResult": (
        "consist.core.materialize",
        "HydratedRunOutputsResult",
    ),
    "IncompatibleSchemaError": (
        "consist.core.persistence",
        "IncompatibleSchemaError",
    ),
    "IntCapture": ("consist.types", "IntCapture"),
    "MaterializationResult": ("consist.core.materialize", "MaterializationResult"),
    "MaterializedArtifact": ("consist.core.materialize", "MaterializedArtifact"),
    "MigrationReport": ("consist.core.migrate", "MigrationReport"),
    "MissingOutputError": ("consist.core.error_messages", "MissingOutputError"),
    "OutputArtifactSpec": ("consist.types", "OutputArtifactSpec"),
    "OutputPathRef": ("consist.types", "OutputPathRef"),
    "OutputPolicyOptions": ("consist.types", "OutputPolicyOptions"),
    "OutputSet": ("consist.types", "OutputSet"),
    "ParameterizedSQL": ("consist.types", "ParameterizedSQL"),
    "PythonCallableTarget": ("consist.core.orchestration", "PythonCallableTarget"),
    "RelationConnectionLeakWarning": ("consist.api", "RelationConnectionLeakWarning"),
    "ResolvedBinding": ("consist.core.resolved_binding", "ResolvedBinding"),
    "ResolvedBindingBuilder": (
        "consist.core.resolved_binding",
        "ResolvedBindingBuilder",
    ),
    "RestoredCouplerSnapshotResult": (
        "consist.core.workflow",
        "RestoredCouplerSnapshotResult",
    ),
    "Run": ("consist.models.run", "Run"),
    "RunCompletionArchivePolicy": (
        "consist.types",
        "RunCompletionArchivePolicy",
    ),
    "RunContext": ("consist.api", "RunContext"),
    "RunCouplerSnapshot": ("consist.models.run", "RunCouplerSnapshot"),
    "RunFieldIndex": ("consist.core.indexing", "RunFieldIndex"),
    "RunOutputRecoveryCopiesRegistration": (
        "consist.core.materialize",
        "RunOutputRecoveryCopiesRegistration",
    ),
    "RunResult": ("consist.models.run", "RunResult"),
    "RunResultLike": ("consist.protocols", "RunResultLike"),
    "RunSet": ("consist.runset", "RunSet"),
    "RunSpecResult": ("consist.core.orchestration", "RunSpecResult"),
    "ScenarioLike": ("consist.protocols", "ScenarioLike"),
    "StaleOutputError": ("consist.core.error_messages", "StaleOutputError"),
    "StagedInput": ("consist.core.materialize", "StagedInput"),
    "StagedInputsResult": ("consist.core.materialize", "StagedInputsResult"),
    "StepContract": ("consist.core.step_contracts", "StepContract"),
    "StepIdentity": ("consist.core.workflow", "StepIdentity"),
    "StringCapture": ("consist.types", "StringCapture"),
    "SubcommandResult": ("consist.core.command_exec", "SubcommandResult"),
    "TrackedArtifactLocator": (
        "consist.core.resolved_binding",
        "TrackedArtifactLocator",
    ),
    "Tracker": ("consist.core.tracker", "Tracker"),
    "TrackerLike": ("consist.protocols", "TrackerLike"),
    "TransactionAbortedError": (
        "consist.core.persistence",
        "TransactionAbortedError",
    ),
    "active_relation_count": ("consist.api", "active_relation_count"),
    "archive_artifact": ("consist.api", "archive_artifact"),
    "archive_current_run_outputs": ("consist.api", "archive_current_run_outputs"),
    "archive_run_output_files": ("consist.api", "archive_run_output_files"),
    "archive_run_outputs": ("consist.api", "archive_run_outputs"),
    "cached_artifacts": ("consist.api", "cached_artifacts"),
    "cached_output": ("consist.api", "cached_output"),
    "capture_outputs": ("consist.api", "capture_outputs"),
    "collect_step_contracts": ("consist.core.step_contracts", "collect_step_contracts"),
    "config_run_query": ("consist.api", "config_run_query"),
    "config_run_rows": ("consist.api", "config_run_rows"),
    "create_tracker": ("consist.runtime", "create_tracker"),
    "current_consist": ("consist.api", "current_consist"),
    "current_run": ("consist.api", "current_run"),
    "current_tracker": ("consist.api", "current_tracker"),
    "define_step": ("consist.api", "define_step"),
    "diff_coupler_snapshots": ("consist.api", "diff_coupler_snapshots"),
    "digest_file": ("consist.digest", "digest_file"),
    "ensure_local_path": ("consist.api", "ensure_local_path"),
    "evict_artifact": ("consist.api", "evict_artifact"),
    "exec": ("consist.api", "exec"),
    "execute_worker_run": ("consist.core.orchestration", "execute_worker_run"),
    "find_latest_run": ("consist.api", "find_latest_run"),
    "find_matching_run": ("consist.api", "find_matching_run"),
    "find_matching_runs": ("consist.api", "find_matching_runs"),
    "find_run": ("consist.api", "find_run"),
    "find_runs": ("consist.api", "find_runs"),
    "get_artifact": ("consist.api", "get_artifact"),
    "get_coupler_snapshot": ("consist.api", "get_coupler_snapshot"),
    "get_run_result": ("consist.api", "get_run_result"),
    "hydrate_run_outputs": ("consist.api", "hydrate_run_outputs"),
    "hydrate_run_outputs_to_destinations": (
        "consist.api",
        "hydrate_run_outputs_to_destinations",
    ),
    "ibis_connection": ("consist.api", "ibis_connection"),
    "ibis_grouped_view": ("consist.api", "ibis_grouped_view"),
    "ibis_view": ("consist.api", "ibis_view"),
    "index_by_facet": ("consist.core.indexing", "index_by_facet"),
    "index_by_field": ("consist.core.indexing", "index_by_field"),
    "ingest": ("consist.api", "ingest"),
    "is_dataframe_artifact": ("consist.api", "is_dataframe_artifact"),
    "is_hdf_artifact": ("consist.api", "is_hdf_artifact"),
    "is_json_artifact": ("consist.api", "is_json_artifact"),
    "is_spatial_artifact": ("consist.api", "is_spatial_artifact"),
    "is_tabular_artifact": ("consist.api", "is_tabular_artifact"),
    "is_zarr_artifact": ("consist.api", "is_zarr_artifact"),
    "load": ("consist.api", "load"),
    "load_df": ("consist.api", "load_df"),
    "load_relation": ("consist.api", "load_relation"),
    "log_artifact": ("consist.api", "log_artifact"),
    "log_artifacts": ("consist.api", "log_artifacts"),
    "log_dataframe": ("consist.api", "log_dataframe"),
    "log_input": ("consist.api", "log_input"),
    "log_meta": ("consist.api", "log_meta"),
    "log_output": ("consist.api", "log_output"),
    "materialize_artifact": ("consist.api", "materialize_artifact"),
    "materialize_run_outputs": ("consist.api", "materialize_run_outputs"),
    "migrate_database": ("consist.api", "migrate_database"),
    "output_dir": ("consist.api", "output_dir"),
    "output_path": ("consist.api", "output_path"),
    "pivot_facets": ("consist.api", "pivot_facets"),
    "query_df": ("consist.api", "query_df"),
    "query_rows": ("consist.api", "query_rows"),
    "ref": ("consist.api", "ref"),
    "refs": ("consist.api", "refs"),
    "register_artifact_facet_parser": ("consist.api", "register_artifact_facet_parser"),
    "register_artifact_recovery_copy": (
        "consist.api",
        "register_artifact_recovery_copy",
    ),
    "register_run_output_recovery_copies": (
        "consist.api",
        "register_run_output_recovery_copies",
    ),
    "require_runtime_kwargs": ("consist.api", "require_runtime_kwargs"),
    "resolve_callable": ("consist.core.orchestration", "resolve_callable"),
    "resolve_canonical_run_id": ("consist.api", "resolve_canonical_run_id"),
    "resolve_run_output_paths": ("consist.api", "resolve_run_output_paths"),
    "resolve_step_contract": ("consist.core.step_contracts", "resolve_step_contract"),
    "run": ("consist.api", "run"),
    "run_query": ("consist.api", "run_query"),
    "run_set": ("consist.api", "run_set"),
    "run_subcommand": ("consist.api", "run_subcommand"),
    "scenario": ("consist.api", "scenario"),
    "set_artifact_recovery_roots": ("consist.api", "set_artifact_recovery_roots"),
    "set_current_tracker": ("consist.api", "set_current_tracker"),
    "set_output_meta": ("consist.api", "set_output_meta"),
    "set_pending_output_meta": ("consist.api", "set_pending_output_meta"),
    "single_step_scenario": ("consist.api", "single_step_scenario"),
    "stage_artifact": ("consist.api", "stage_artifact"),
    "stage_inputs": ("consist.api", "stage_inputs"),
    "start_run": ("consist.api", "start_run"),
    "to_df": ("consist.api", "to_df"),
    "trace": ("consist.api", "trace"),
    "trusted_digest_from_artifact": (
        "consist.core.resolved_binding",
        "trusted_digest_from_artifact",
    ),
    "undo_migrate_database": ("consist.api", "undo_migrate_database"),
    "use_tracker": ("consist.api", "use_tracker"),
}

_DEPRECATED_TOP_LEVEL_EXPORTS: dict[str, tuple[str, str]] = {
    "ARTIFACT_PROVENANCE_SCHEMA_VERSION": (
        "consist.admission",
        "ARTIFACT_PROVENANCE_SCHEMA_VERSION",
    ),
    "AdmissionReference": ("consist.admission", "AdmissionReference"),
    "AdmissionReport": ("consist.admission", "AdmissionReport"),
    "ArrayCanonicalizationPolicy": ("consist.digest", "ArrayCanonicalizationPolicy"),
    "DeclaredDigestExpectation": ("consist.admission", "DeclaredDigestExpectation"),
    "FLOAT32_MATRICES_V1_POLICY": ("consist.digest", "FLOAT32_MATRICES_V1_POLICY"),
    "GTFS_SCHEMAS": ("consist.gtfs", "GTFS_SCHEMAS"),
    "GTFS_SCHEMA_BY_TABLE_NAME": ("consist.gtfs", "GTFS_SCHEMA_BY_TABLE_NAME"),
    "GTFS_TABLE_NAMES": ("consist.gtfs", "GTFS_TABLE_NAMES"),
    "GtfsAgency": ("consist.gtfs", "GtfsAgency"),
    "GtfsCalendar": ("consist.gtfs", "GtfsCalendar"),
    "GtfsCalendarDates": ("consist.gtfs", "GtfsCalendarDates"),
    "GtfsCanonicalizationResult": ("consist.gtfs", "GtfsCanonicalizationResult"),
    "GtfsFareAttributes": ("consist.gtfs", "GtfsFareAttributes"),
    "GtfsFareRules": ("consist.gtfs", "GtfsFareRules"),
    "GtfsFeedInfo": ("consist.gtfs", "GtfsFeedInfo"),
    "GtfsFeedSnapshot": ("consist.gtfs", "GtfsFeedSnapshot"),
    "GtfsFrequencies": ("consist.gtfs", "GtfsFrequencies"),
    "GtfsRoutes": ("consist.gtfs", "GtfsRoutes"),
    "GtfsSchema": ("consist.gtfs", "GtfsSchema"),
    "GtfsShapes": ("consist.gtfs", "GtfsShapes"),
    "GtfsStopTimes": ("consist.gtfs", "GtfsStopTimes"),
    "GtfsStops": ("consist.gtfs", "GtfsStops"),
    "GtfsTransfers": ("consist.gtfs", "GtfsTransfers"),
    "GtfsTrips": ("consist.gtfs", "GtfsTrips"),
    "PRESERVE_CANONICAL_POLICY": ("consist.digest", "PRESERVE_CANONICAL_POLICY"),
    "PriorRunExpectation": ("consist.admission", "PriorRunExpectation"),
    "canonicalize_float32_array": ("consist.digest", "canonicalize_float32_array"),
    "canonicalize_float64_array": ("consist.digest", "canonicalize_float64_array"),
    "canonicalize_float_array": ("consist.digest", "canonicalize_float_array"),
    "canonicalize_gtfs": ("consist.gtfs", "canonicalize_gtfs"),
    "canonicalize_gtfs_bundle": ("consist.gtfs", "canonicalize_gtfs_bundle"),
    "check_admission_reference": ("consist.admission", "check_admission_reference"),
    "check_admission_reference_expected_identity": (
        "consist.admission",
        "check_admission_reference_expected_identity",
    ),
    "check_admission_reference_prior_run_expectation": (
        "consist.admission",
        "check_admission_reference_prior_run_expectation",
    ),
    "check_artifact_identity": ("consist.admission", "check_artifact_identity"),
    "check_expected_identity": ("consist.admission", "check_expected_identity"),
    "check_prior_run_expectation": ("consist.admission", "check_prior_run_expectation"),
    "compare_path_to_identity": ("consist.admission", "compare_path_to_identity"),
    "compute_array_entry_sha256": ("consist.digest", "compute_array_entry_sha256"),
    "compute_logical_matrices_sha256": (
        "consist.digest",
        "compute_logical_matrices_sha256",
    ),
    "compute_omx_logical_matrices_sha256": (
        "consist.digest",
        "compute_omx_logical_matrices_sha256",
    ),
    "compute_zarr_logical_matrices_sha256": (
        "consist.digest",
        "compute_zarr_logical_matrices_sha256",
    ),
    "discover_gtfs_members": ("consist.gtfs", "discover_gtfs_members"),
    "inspect_matrix_container": ("consist.admission", "inspect_matrix_container"),
    "normalize_logical_matrices_identity": (
        "consist.digest",
        "normalize_logical_matrices_identity",
    ),
    "read_artifact_provenance_sidecar": (
        "consist.admission",
        "read_artifact_provenance_sidecar",
    ),
    "resolve_canonicalization_policy": (
        "consist.digest",
        "resolve_canonicalization_policy",
    ),
    "write_artifact_provenance_sidecar": (
        "consist.admission",
        "write_artifact_provenance_sidecar",
    ),
}

__all__ = [
    "__version__",
    "admission",
    "digest",
    "gtfs",
    "AdmissionEvidence",
    "AlignedPair",
    "ArchivedOutputs",
    "ArchivedRunOutputFile",
    "ArchivedRunOutputFilesReport",
    "Artifact",
    "ArtifactLike",
    "ArtifactRecoveryCopyRegistration",
    "ArtifactSpec",
    "BatchResult",
    "BatchRunSpec",
    "BindingResult",
    "BoundArtifact",
    "BuiltinSchemaLiteral",
    "CacheOptions",
    "CanonicalizationArtifactMember",
    "CanonicalizationReference",
    "CanonicalizationSnapshot",
    "CommandExecutionError",
    "CommandExecutionResult",
    "ConsistError",
    "Coupler",
    "CouplerSnapshotPhase",
    "DatabaseMigrationRequired",
    "DeprecatedViewsError",
    "Digest",
    "DriverType",
    "EnumCapture",
    "ExecutionAttempt",
    "ExecutionOptions",
    "ExecutionSpec",
    "ExecutionTarget",
    "export_manifest",
    "FacetIndex",
    "FilenameCapture",
    "FilenamePattern",
    "H5ChildSpec",
    "HydratedRunOutput",
    "HydratedRunOutputsResult",
    "IncompatibleSchemaError",
    "IntCapture",
    "MaterializationResult",
    "MaterializedArtifact",
    "MigrationReport",
    "MissingOutputError",
    "OutputArtifactSpec",
    "OutputPathRef",
    "OutputPolicyOptions",
    "OutputSet",
    "ParameterizedSQL",
    "PythonCallableTarget",
    "RelationConnectionLeakWarning",
    "ResolvedBinding",
    "ResolvedBindingBuilder",
    "RestoredCouplerSnapshotResult",
    "Run",
    "RunCompletionArchivePolicy",
    "RunContext",
    "RunCouplerSnapshot",
    "RunFieldIndex",
    "RunOutputRecoveryCopiesRegistration",
    "RunResult",
    "RunResultLike",
    "RunSet",
    "RunSpecResult",
    "ScenarioLike",
    "StaleOutputError",
    "StagedInput",
    "StagedInputsResult",
    "StepContract",
    "StepIdentity",
    "StringCapture",
    "SubcommandResult",
    "TrackedArtifactLocator",
    "Tracker",
    "TrackerLike",
    "TransactionAbortedError",
    "active_relation_count",
    "archive_artifact",
    "archive_current_run_outputs",
    "archive_run_output_files",
    "archive_run_outputs",
    "cached_artifacts",
    "cached_output",
    "capture_outputs",
    "collect_step_contracts",
    "config_run_query",
    "config_run_rows",
    "create_tracker",
    "current_consist",
    "current_run",
    "current_tracker",
    "define_step",
    "diff_coupler_snapshots",
    "digest_file",
    "ensure_local_path",
    "evict_artifact",
    "exec",
    "execute_worker_run",
    "find_latest_run",
    "find_matching_run",
    "find_matching_runs",
    "find_run",
    "find_runs",
    "get_artifact",
    "get_coupler_snapshot",
    "get_run_result",
    "hydrate_run_outputs",
    "hydrate_run_outputs_to_destinations",
    "ibis_connection",
    "ibis_grouped_view",
    "ibis_view",
    "index_by_facet",
    "index_by_field",
    "ingest",
    "is_dataframe_artifact",
    "is_hdf_artifact",
    "is_json_artifact",
    "is_spatial_artifact",
    "is_tabular_artifact",
    "is_zarr_artifact",
    "load",
    "load_df",
    "load_relation",
    "log_artifact",
    "log_artifacts",
    "log_dataframe",
    "log_input",
    "log_meta",
    "log_output",
    "materialize_artifact",
    "materialize_run_outputs",
    "migrate_database",
    "output_dir",
    "output_path",
    "pivot_facets",
    "query_df",
    "query_rows",
    "ref",
    "refs",
    "register_artifact_facet_parser",
    "register_artifact_recovery_copy",
    "register_run_output_recovery_copies",
    "require_runtime_kwargs",
    "resolve_callable",
    "resolve_canonical_run_id",
    "resolve_run_output_paths",
    "resolve_step_contract",
    "run",
    "run_query",
    "run_set",
    "run_subcommand",
    "scenario",
    "set_artifact_recovery_roots",
    "set_current_tracker",
    "set_output_meta",
    "set_pending_output_meta",
    "single_step_scenario",
    "stage_artifact",
    "stage_inputs",
    "start_run",
    "to_df",
    "trace",
    "trusted_digest_from_artifact",
    "undo_migrate_database",
    "use_tracker",
]


_REMOVED_V04_EXPORTS: dict[str, tuple[str, str]] = {
    "NoopTracker": (
        "consist.NoopTracker was removed in Consist v0.5.0. "
        "Use Tracker() (Ephemeral Mode) or Tracker(run_dir=..., db_path=None) "
        "(JSON-Only Mode) instead.",
        "ImportError",
    ),
    "noop_scenario": (
        "consist.noop_scenario() was removed in Consist v0.5.0. "
        "Use Tracker() (Ephemeral Mode) or Tracker(run_dir=..., db_path=None) "
        "(JSON-Only Mode) with scenario(...) instead.",
        "ImportError",
    ),
    "db_session": (
        "consist.db_session() was removed in Consist v0.5.0. "
        "Use consist.query_df(...), consist.query_rows(...), "
        "tracker.db.connection, tracker.db.transaction(), or consist.ibis_connection(tracker) instead.",
        "ImportError",
    ),
}


def __getattr__(name: str) -> Any:
    if name in ("digest", "gtfs", "admission"):
        module = importlib.import_module(f"consist.{name}")
        globals()[name] = module
        return module

    if name in _CORE_EXPORTS:
        module_path, attr_name = _CORE_EXPORTS[name]
        module = importlib.import_module(module_path)
        val = vars(module)[attr_name]
        globals()[name] = val
        return val

    if name in ("view", "register_views"):
        module = importlib.import_module("consist.api")
        return vars(module)[name]

    if name in _REMOVED_V04_EXPORTS:
        msg, _ = _REMOVED_V04_EXPORTS[name]
        raise ImportError(msg)

    if name in _DEPRECATED_TOP_LEVEL_EXPORTS:
        target_mod, target_attr = _DEPRECATED_TOP_LEVEL_EXPORTS[name]
        warnings.warn(
            f"Importing {name!r} from 'consist' is deprecated; use '{target_mod}.{target_attr}' instead.",
            DeprecationWarning,
            stacklevel=2,
        )
        module = importlib.import_module(target_mod)
        return vars(module)[target_attr]

    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def __dir__() -> list[str]:
    return sorted(
        set(globals().keys())
        | set(_CORE_EXPORTS.keys())
        | {"digest", "gtfs", "admission"}
    )
