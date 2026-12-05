from __future__ import annotations

import hashlib
from datetime import datetime, timezone
from pathlib import Path

import pytest

from consist import Tracker
from consist.core.cache import ActiveRunCacheOptions, materialize_requested_inputs
from consist.core.directory_artifacts import build_directory_manifest
from consist.core.tracker_orchestration import RunTraceCoordinator, RunTraceHelpers
from consist.digest import Digest
from consist.models.artifact import Artifact
from consist.models.run import ConsistRecord, Run
from consist.types import BindingResult, ExecutionOptions


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _make_run(run_id: str = "run_001") -> Run:
    now = datetime.now(timezone.utc)
    return Run(
        id=run_id,
        model_name="model",
        status="running",
        config_hash="config",
        git_hash="git",
        started_at=now,
        created_at=now,
        updated_at=now,
        meta={},
    )


def _db_less_tracker(
    *,
    run_dir: Path,
    current_consist: ConsistRecord | None = None,
) -> Tracker:
    tracker = Tracker(run_dir=run_dir, db_path=None, allow_external_paths=False)
    tracker.current_consist = current_consist
    return tracker


def test_materialize_requested_inputs_stages_requested_key(tmp_path: Path) -> None:
    source = tmp_path / "source.csv"
    source.write_text("value\n1\n", encoding="utf-8")
    destination = tmp_path / "staged" / "raw.csv"

    artifact = Artifact(
        key="raw",
        uri=str(source),
        driver="csv",
        digest=Digest("sha256:file", _sha256(source)),
        meta={},
    )
    run = _make_run()

    tracker = _db_less_tracker(
        run_dir=tmp_path,
        current_consist=ConsistRecord(run=run, inputs=[artifact]),
    )

    staged = materialize_requested_inputs(
        tracker=tracker,
        options=ActiveRunCacheOptions(
            requested_input_paths={"raw": destination},
            requested_input_materialization="requested",
        ),
    )

    assert staged == {"raw": str(destination.resolve())}
    assert destination.read_text(encoding="utf-8") == "value\n1\n"
    assert tracker.current_consist.inputs[0].abs_path == str(destination.resolve())


def test_materialize_requested_inputs_rejects_distinct_artifacts_for_one_key(
    tmp_path: Path,
) -> None:
    first_source = tmp_path / "first.csv"
    first_source.write_text("value\n1\n", encoding="utf-8")
    second_source = tmp_path / "second.csv"
    second_source.write_text("value\n2\n", encoding="utf-8")
    destination = tmp_path / "staged" / "raw.csv"
    first = Artifact(
        key="raw",
        uri=str(first_source),
        driver="csv",
        digest=Digest("sha256:file", _sha256(first_source)),
        meta={},
    )
    second = Artifact(
        key="raw",
        uri=str(second_source),
        driver="csv",
        digest=Digest("sha256:file", _sha256(second_source)),
        meta={},
    )
    tracker = _db_less_tracker(
        run_dir=tmp_path,
        current_consist=ConsistRecord(run=_make_run(), inputs=[first, second]),
    )

    with pytest.raises(ValueError, match="is ambiguous"):
        materialize_requested_inputs(
            tracker=tracker,
            options=ActiveRunCacheOptions(
                requested_input_paths={"raw": destination},
                requested_input_materialization="requested",
            ),
        )


def test_materialize_requested_inputs_stages_manifest_backed_directory(
    tmp_path: Path,
) -> None:
    source = tmp_path / "source.zarr"
    source.mkdir()
    (source / "0.0").write_bytes(b"skim")
    destination = tmp_path / "staged" / "skims.zarr"
    manifest = build_directory_manifest(source)

    artifact = Artifact(
        key="skims",
        uri=str(source),
        driver="zarr",
        digest=Digest("dir_manifest_v1:sha256", manifest["tree_hash"]),
        meta={"directory_artifact": True, "directory_manifest": manifest},
    )
    tracker = _db_less_tracker(
        run_dir=tmp_path,
        current_consist=ConsistRecord(run=_make_run(), inputs=[artifact]),
    )

    staged = materialize_requested_inputs(
        tracker=tracker,
        options=ActiveRunCacheOptions(
            requested_input_paths={"skims": destination},
            requested_input_materialization="requested",
        ),
    )

    assert staged == {"skims": str(destination.resolve())}
    assert build_directory_manifest(destination)["tree_hash"] == artifact.digest.hex


def test_materialize_requested_inputs_rejects_mutated_manifest_directory(
    tmp_path: Path,
) -> None:
    destination = tmp_path / "staged" / "skims.zarr"
    destination.mkdir(parents=True)
    member = destination / "0.0"
    member.write_bytes(b"original")
    manifest = build_directory_manifest(destination)
    member.write_bytes(b"mutated")

    artifact = Artifact(
        key="skims",
        uri=str(destination),
        driver="zarr",
        digest=Digest("dir_manifest_v1:sha256", manifest["tree_hash"]),
        meta={"directory_artifact": True, "directory_manifest": manifest},
    )
    tracker = _db_less_tracker(
        run_dir=tmp_path,
        current_consist=ConsistRecord(run=_make_run(), inputs=[artifact]),
    )

    with pytest.raises(ValueError, match="Hash mismatch"):
        materialize_requested_inputs(
            tracker=tracker,
            options=ActiveRunCacheOptions(
                requested_input_paths={"skims": destination},
                requested_input_materialization="requested",
            ),
        )


def test_materialize_requested_inputs_preserves_legacy_directory_checksum(
    tmp_path: Path,
) -> None:
    destination = tmp_path / "staged" / "legacy.zarr"
    destination.mkdir(parents=True)
    (destination / "0.0").write_bytes(b"legacy")
    from consist.digest import build_manifest_v1

    legacy_manifest = build_manifest_v1(destination)
    artifact = Artifact(
        key="legacy",
        uri=str(tmp_path / "missing.zarr"),
        driver="zarr",
        digest=Digest("dir_manifest_v1:sha256", legacy_manifest["tree_hash"]),
        meta={},
    )
    tracker = _db_less_tracker(
        run_dir=tmp_path,
        current_consist=ConsistRecord(run=_make_run(), inputs=[artifact]),
    )

    staged = materialize_requested_inputs(
        tracker=tracker,
        options=ActiveRunCacheOptions(
            requested_input_paths={"legacy": destination},
            requested_input_materialization="requested",
        ),
    )

    assert staged == {"legacy": str(destination.resolve())}


def test_execute_python_run_uses_staged_input_path(tmp_path: Path) -> None:
    source = tmp_path / "source.csv"
    source.write_text("source\n", encoding="utf-8")
    staged = tmp_path / "staged" / "raw.csv"
    staged.parent.mkdir(parents=True, exist_ok=True)
    staged.write_text("staged\n", encoding="utf-8")

    artifact = Artifact(
        key="raw",
        uri=str(source),
        driver="csv",
        digest=Digest("sha256:file", _sha256(staged)),
        meta={},
    ).with_abs_path(staged)

    tracker = _db_less_tracker(run_dir=tmp_path)

    coordinator = RunTraceCoordinator(
        tracker=tracker,
        helpers=RunTraceHelpers(
            resolve_input_refs=lambda *args, **kwargs: ([], {}),
            preview_run_artifact_dir=lambda *args, **kwargs: tmp_path,
            resolve_output_path=lambda *args, **kwargs: tmp_path / "out",
            is_xarray_dataset=lambda value: False,
            write_xarray_dataset=lambda *args, **kwargs: None,
        ),
    )

    def fn(raw: Path) -> None:
        assert raw == staged
        assert raw.read_text(encoding="utf-8") == "staged\n"

    result, captured = coordinator._execute_python_run(
        tracker=tracker,
        active_tracker=tracker,
        fn=fn,
        resolved_name="step",
        config=None,
        inputs={"raw": artifact},
        runtime_kwargs_dict=None,
        inject_context=None,
        input_binding="paths",
        input_artifacts_by_key={"raw": artifact},
        requested_input_paths={"raw": staged},
        capture_dir=None,
        capture_pattern="*",
    )

    assert result is None
    assert captured == {}


def test_tracker_run_stages_requested_input_paths(tracker, tmp_path: Path) -> None:
    source = tmp_path / "source.csv"
    source.write_text("value\n42\n", encoding="utf-8")
    destination = tracker.run_dir / "staged" / "raw.csv"

    def fn(raw: Path) -> None:
        assert raw == destination.resolve()
        assert raw.read_text(encoding="utf-8") == "value\n42\n"

    result = tracker.run(
        fn=fn,
        name="requested_input_staging",
        inputs={"raw": source},
        execution_options=ExecutionOptions(
            input_binding="paths",
            input_materialization="requested",
            input_paths={"raw": destination},
        ),
    )

    assert result.cache_hit is False
    assert result.run.meta["staged_inputs"] == {"raw": str(destination.resolve())}
    assert destination.read_text(encoding="utf-8") == "value\n42\n"


def test_scenario_binding_stages_requested_input_by_binding_key(
    tracker, tmp_path: Path
) -> None:
    source = tmp_path / "bootstrap.h5"
    source.write_bytes(b"UrbanSim bootstrap")
    destination = tracker.run_dir / "staged" / "usim_datastore.h5"

    tracker.begin_run("bootstrap", "model")
    artifact = tracker.log_artifact(
        source,
        key="usim_datastore_base_h5",
        direction="output",
    )
    tracker.end_run(status="completed")

    received: list[Path] = []

    def consume(usim_datastore_h5: Path) -> None:
        received.append(usim_datastore_h5)
        assert usim_datastore_h5.read_bytes() == b"UrbanSim bootstrap"

    with tracker.scenario("requested_input_binding_alias") as scenario:
        result = scenario.run(
            fn=consume,
            binding=BindingResult(inputs={"usim_datastore_h5": artifact}),
            execution_options=ExecutionOptions(
                input_binding="paths",
                input_materialization="requested",
                input_paths={"usim_datastore_h5": destination},
            ),
        )

    assert result.cache_hit is False
    assert received == [destination.resolve()]
    assert destination.read_bytes() == b"UrbanSim bootstrap"


def test_requested_input_staging_rejects_unknown_binding_key(
    tracker, tmp_path: Path
) -> None:
    source = tmp_path / "bootstrap.h5"
    source.write_bytes(b"UrbanSim bootstrap")

    tracker.begin_run("bootstrap", "model")
    artifact = tracker.log_artifact(
        source,
        key="usim_datastore_base_h5",
        direction="output",
    )
    tracker.end_run(status="completed")

    called = False

    def consume(usim_datastore_h5: Path) -> None:
        nonlocal called
        called = True

    with tracker.scenario("requested_input_unknown_key") as scenario:
        with pytest.raises(ValueError, match="not present in the resolved inputs"):
            scenario.run(
                fn=consume,
                binding=BindingResult(inputs={"usim_datastore_h5": artifact}),
                execution_options=ExecutionOptions(
                    input_binding="paths",
                    input_materialization="requested",
                    input_paths={"usim_datastore_base_h5": tmp_path / "staged.h5"},
                ),
            )

    assert called is False


def test_requested_input_staging_recovers_cold_scratch_from_recovery_roots(
    tracker, tmp_path: Path
) -> None:
    import shutil
    from consist.core.location_resolver import iter_artifact_candidates

    archive_dir = tmp_path / "archive"
    events_path = tracker.run_dir / "beam" / "output" / "0.events.parquet"
    events_path.parent.mkdir(parents=True, exist_ok=True)
    events_path.write_bytes(b"parquet-events-bytes")

    skims_dir = tracker.run_dir / "beam" / "output" / "0.skims.zarr"
    (skims_dir / "chunk").mkdir(parents=True, exist_ok=True)
    (skims_dir / "chunk" / "0.0").write_bytes(b"zarr-chunk-bytes")

    tracker.begin_run("beam_producer", "beam")
    events_artifact = tracker.log_artifact(
        events_path,
        key="events",
        direction="output",
    )
    skims_artifact = tracker.log_output(
        skims_dir,
        key="skims",
        artifact_kind="directory",
        driver="zarr",
    )
    tracker.end_run(status="completed")

    tracker.archive_artifact(events_artifact, archive_dir, mode="copy")
    tracker.archive_artifact(skims_artifact, archive_dir, mode="copy")

    # Simulate cold-scratch wipe of producer outputs
    events_path.unlink()
    shutil.rmtree(skims_dir)

    # Verify candidate resolution finds an existing recovery candidate
    cands = [
        c
        for c in iter_artifact_candidates(tracker, artifact=events_artifact)
        if c.canonical_path.exists()
    ]
    recovered_null_run = cands[0].canonical_path if cands else None
    assert recovered_null_run is not None
    assert recovered_null_run.read_bytes() == b"parquet-events-bytes"

    staged_events = tracker.run_dir / "staged" / "events.parquet"
    staged_skims = tracker.run_dir / "staged" / "skims.zarr"
    received: list[tuple[Path, Path]] = []

    def consume(events: Path, skims: Path) -> None:
        received.append((events, skims))
        assert events.read_bytes() == b"parquet-events-bytes"
        assert (skims / "chunk" / "0.0").read_bytes() == b"zarr-chunk-bytes"

    with tracker.scenario("cold_scratch_requested_inputs") as scenario:
        result = scenario.run(
            fn=consume,
            inputs={"events": events_artifact, "skims": skims_artifact},
            execution_options=ExecutionOptions(
                input_binding="paths",
                input_materialization="requested",
                input_paths={
                    "events": staged_events,
                    "skims": staged_skims,
                },
            ),
        )

    assert result.cache_hit is False
    assert received == [(staged_events.resolve(), staged_skims.resolve())]
    assert staged_events.read_bytes() == b"parquet-events-bytes"
    assert (staged_skims / "chunk" / "0.0").read_bytes() == b"zarr-chunk-bytes"


def test_requested_input_staging_skips_corrupted_first_recovery_root(
    tracker, tmp_path: Path
) -> None:
    import shutil

    bad_archive = tmp_path / "archive_bad"
    good_archive = tmp_path / "archive_good"

    events_path = tracker.run_dir / "beam" / "output" / "0.events.parquet"
    events_path.parent.mkdir(parents=True, exist_ok=True)
    events_path.write_bytes(b"valid-events-payload")

    skims_dir = tracker.run_dir / "beam" / "output" / "0.skims.zarr"
    (skims_dir / "chunk").mkdir(parents=True, exist_ok=True)
    (skims_dir / "chunk" / "0.0").write_bytes(b"valid-zarr-chunk")

    tracker.begin_run("beam_multi_root", "beam")
    events_artifact = tracker.log_artifact(
        events_path,
        key="events",
        direction="output",
    )
    skims_artifact = tracker.log_output(
        skims_dir,
        key="skims",
        artifact_kind="directory",
        driver="zarr",
    )
    tracker.end_run(status="completed")

    tracker.archive_artifact(events_artifact, bad_archive, mode="copy")
    tracker.archive_artifact(events_artifact, good_archive, mode="copy")
    tracker.archive_artifact(skims_artifact, bad_archive, mode="copy")
    tracker.archive_artifact(skims_artifact, good_archive, mode="copy")

    # Corrupt the copies in the first recovery root (bad_archive)
    (bad_archive / "beam" / "output" / "0.events.parquet").write_bytes(
        b"corrupted-events"
    )
    (bad_archive / "beam" / "output" / "0.skims.zarr" / "chunk" / "0.0").write_bytes(
        b"corrupted-zarr-chunk"
    )

    # Wipe scratch copies
    events_path.unlink()
    shutil.rmtree(skims_dir)

    staged_events = tracker.run_dir / "staged_multi" / "events.parquet"
    staged_skims = tracker.run_dir / "staged_multi" / "skims.zarr"

    def consume(events: Path, skims: Path) -> None:
        assert events.read_bytes() == b"valid-events-payload"
        assert (skims / "chunk" / "0.0").read_bytes() == b"valid-zarr-chunk"

    with tracker.scenario("multi_root_requested_inputs") as scenario:
        result = scenario.run(
            fn=consume,
            inputs={"events": events_artifact, "skims": skims_artifact},
            execution_options=ExecutionOptions(
                input_binding="paths",
                input_materialization="requested",
                input_paths={
                    "events": staged_events,
                    "skims": staged_skims,
                },
            ),
        )

    assert result.cache_hit is False
    assert staged_events.read_bytes() == b"valid-events-payload"
    assert (staged_skims / "chunk" / "0.0").read_bytes() == b"valid-zarr-chunk"


def test_requested_input_staging_recovers_step_scoped_outputs_from_historical_mount(
    tmp_path: Path,
) -> None:
    """Incident regression (rev 7 §6.4).

    A directory artifact and a scalar artifact survive only under a
    step-scoped recovery copy on a scratch mount that is recorded in the
    producing run but absent in the resuming session. ``resolve=False``
    (raw-path) translation of the ledger row must still reconstruct the
    step-scoped root so directory staging succeeds exactly like scalar
    staging.
    """
    import shutil

    from consist.core.tracker import Tracker

    db_path = tmp_path / "prov.duckdb"
    scratch = tmp_path / "shared_scratch"
    scratch.mkdir()
    producer_ws = tmp_path / "producer_ws"

    producer = Tracker(
        run_dir=producer_ws,
        db_path=str(db_path),
        mounts={"scratch": str(scratch)},
    )
    try:
        skims_dir = producer_ws / "beam" / "beam_output" / "skims.zarr"
        (skims_dir / "chunk").mkdir(parents=True)
        (skims_dir / "chunk" / "0.0").write_bytes(b"zarr-chunk-bytes")
        events_path = producer_ws / "beam" / "beam_output" / "0.events.parquet"
        events_path.write_bytes(b"parquet-events-bytes")

        with producer.start_run("pilates-run--x", model="beam"):
            skims_artifact = producer.log_output(
                skims_dir,
                key="skims",
                artifact_kind="directory",
                driver="zarr",
            )
            events_artifact = producer.log_output(events_path, key="events")

        # Step-scoped archive on the shared scratch mount.
        step_root = scratch / "pilates-run--x" / "consist-recovery" / "step_sim"
        producer.archive_artifact(skims_artifact, step_root, mode="copy")
        producer.archive_artifact(events_artifact, step_root, mode="copy")

        # The ledger records the step-scoped coordinate under the scratch scheme.
        skims_rows = producer.db.get_artifact_recovery_locations(skims_artifact.id)
        assert any(
            row.uri.startswith("scratch://")
            and row.uri.endswith("beam/beam_output/skims.zarr")
            for row in skims_rows
        )
        events_rows = producer.db.get_artifact_recovery_locations(events_artifact.id)
        assert any(
            row.uri.startswith("scratch://")
            and row.uri.endswith("beam/beam_output/0.events.parquet")
            for row in events_rows
        )
    finally:
        producer.close()

    # The producer workspace is wiped; bytes survive only in the step-scoped
    # recovery copy on the now-unmounted scratch scheme.
    shutil.rmtree(producer_ws)

    consumer = Tracker(run_dir=tmp_path / "consumer_ws", db_path=str(db_path))
    try:
        loaded_skims = consumer.get_artifact(skims_artifact.id)
        loaded_events = consumer.get_artifact(events_artifact.id)
        assert loaded_skims is not None
        assert loaded_events is not None

        staged_skims = consumer.run_dir / "staged" / "skims.zarr"
        staged_events = consumer.run_dir / "staged" / "events.parquet"
        received: list[tuple[Path, Path]] = []

        def consume(skims: Path, events: Path) -> None:
            received.append((skims, events))
            assert (skims / "chunk" / "0.0").read_bytes() == b"zarr-chunk-bytes"
            assert events.read_bytes() == b"parquet-events-bytes"

        with consumer.scenario("resume_step_scoped") as scenario:
            result = scenario.run(
                fn=consume,
                inputs={"skims": loaded_skims, "events": loaded_events},
                execution_options=ExecutionOptions(
                    input_binding="paths",
                    input_materialization="requested",
                    input_paths={
                        "skims": staged_skims,
                        "events": staged_events,
                    },
                ),
            )

        assert result.cache_hit is False
        assert received == [(staged_skims.resolve(), staged_events.resolve())]
        # The staged directory remains manifest-valid.
        assert (
            build_directory_manifest(staged_skims)["tree_hash"]
            == loaded_skims.digest.hex
        )
        assert staged_events.read_bytes() == b"parquet-events-bytes"
    finally:
        consumer.close()


def test_materialize_requested_inputs_stages_output_set_into_shared_dir(
    tmp_path: Path,
) -> None:
    """Staging an OutputSet into a directory that already holds another staged file
    (e.g. ``year2023/households.csv`` + ``year2023/{vehicles,households}_output.RData``)
    must recover the missing OutputSet members from archive without treating the
    partially-populated directory as valid or clobbering existing sibling files.
    """
    import shutil

    from consist import OutputPolicyOptions, OutputSet, RunCompletionArchivePolicy

    db_path = tmp_path / "provenance.duckdb"
    archive_root = tmp_path / "archive"
    producer_ws = tmp_path / "producer_ws"
    consumer_ws = tmp_path / "consumer_ws"

    producer = Tracker(run_dir=producer_ws, db_path=str(db_path))
    try:
        hh_csv = producer_ws / "year2023" / "households.csv"

        def produce_hh() -> None:
            hh_csv.parent.mkdir(parents=True, exist_ok=True)
            hh_csv.write_text("hhid\n1\n", encoding="utf-8")

        def produce_rdata(output_dir: Path) -> None:
            output_dir.mkdir(parents=True, exist_ok=True)
            (output_dir / "vehicles_output.RData").write_bytes(b"veh-rdata")
            (output_dir / "households_output.RData").write_bytes(b"hh-rdata")

        with producer.scenario("produce_year2023") as scenario:
            hh_res = scenario.run(
                fn=produce_hh,
                name="prep_2023",
                outputs={"households_csv": hh_csv},
                output_policy=OutputPolicyOptions(
                    run_completion_archive=RunCompletionArchivePolicy(
                        archive_root=archive_root / "prep_2023",
                        mode="copy",
                    )
                ),
            )
            rdata_res = scenario.run(
                fn=lambda: produce_rdata(producer_ws / "year2023"),
                name="run_2023",
                output_sets={
                    "atlas_continuation_2023": OutputSet(
                        root=producer_ws / "year2023",
                        include=("vehicles_output.RData", "households_output.RData"),
                        expected_members=(
                            "vehicles_output.RData",
                            "households_output.RData",
                        ),
                    )
                },
                output_policy=OutputPolicyOptions(
                    run_completion_archive=RunCompletionArchivePolicy(
                        archive_root=archive_root / "run_2023",
                        mode="copy",
                    )
                ),
            )
            hh_art_id = hh_res.outputs["households_csv"].id
            rdata_art_id = rdata_res.outputs["atlas_continuation_2023"].id
    finally:
        producer.close()

    # Wipe producer workspace to simulate a fresh Slurm job workspace.
    shutil.rmtree(producer_ws)

    consumer = Tracker(run_dir=consumer_ws, db_path=str(db_path))
    try:
        loaded_hh = consumer.get_artifact(hh_art_id)
        loaded_rdata = consumer.get_artifact(rdata_art_id)
        assert loaded_hh is not None
        assert loaded_rdata is not None

        dest_dir = consumer_ws / "year2023"
        received: list[tuple[Path, Path]] = []

        def consume_2025(
            prior_atlas_households_csv: Path,
            prior_atlas_rdata_bundle: Path,
        ) -> None:
            received.append((prior_atlas_households_csv, prior_atlas_rdata_bundle))
            assert (dest_dir / "households.csv").read_text(
                encoding="utf-8"
            ) == "hhid\n1\n"
            assert (dest_dir / "vehicles_output.RData").read_bytes() == b"veh-rdata"
            assert (dest_dir / "households_output.RData").read_bytes() == b"hh-rdata"

        with consumer.scenario("consume_2025") as scenario:
            result = scenario.run(
                fn=consume_2025,
                name="run_2025",
                inputs={
                    "prior_atlas_households_csv": loaded_hh,
                    "prior_atlas_rdata_bundle": loaded_rdata,
                },
                execution_options=ExecutionOptions(
                    input_binding="paths",
                    input_materialization="requested",
                    input_materialization_mode="copy",
                    input_paths={
                        "prior_atlas_households_csv": dest_dir / "households.csv",
                        "prior_atlas_rdata_bundle": dest_dir,
                    },
                ),
            )

        assert result.cache_hit is False
        assert received == [
            ((dest_dir / "households.csv").resolve(), dest_dir.resolve())
        ]
    finally:
        consumer.close()


def _create_archived_output_set(
    tmp_path: Path,
    *,
    member_contents: dict[str, bytes],
) -> tuple[Path, Path, object]:
    """Helper to produce and archive an OutputSet, then wipe its producer workspace."""
    import shutil

    from consist import OutputPolicyOptions, OutputSet, RunCompletionArchivePolicy

    db_path = tmp_path / "provenance.duckdb"
    archive_root = tmp_path / "archive"
    producer_ws = tmp_path / "producer_ws"
    producer = Tracker(run_dir=producer_ws, db_path=str(db_path))
    try:
        out_dir = producer_ws / "bundle"

        def produce_bundle() -> None:
            for rel, content in member_contents.items():
                target = out_dir / rel
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(content)

        res = producer.run(
            fn=produce_bundle,
            name="produce_bundle",
            output_sets={
                "bundle": OutputSet(
                    root=out_dir,
                    include=tuple(member_contents.keys()),
                    expected_members=tuple(member_contents.keys()),
                    recursive=any("/" in rel for rel in member_contents),
                )
            },
            output_policy=OutputPolicyOptions(
                run_completion_archive=RunCompletionArchivePolicy(
                    archive_root=archive_root,
                    mode="copy",
                )
            ),
        )
        art_id = res.outputs["bundle"].id
    finally:
        producer.close()
    shutil.rmtree(producer_ws)
    return db_path, archive_root, art_id


def test_materialize_requested_inputs_recovers_partial_or_corrupted_output_set(
    tmp_path: Path,
) -> None:
    """Partial or corrupted OutputSet directories (including nested members) must
    recover missing/corrupted members without clobbering unrelated sibling files.
    """
    db_path, _, art_id = _create_archived_output_set(
        tmp_path,
        member_contents={
            "a.bin": b"good-a",
            "nested/b.bin": b"good-b",
        },
    )
    consumer_ws = tmp_path / "consumer_ws"
    consumer = Tracker(
        run_dir=consumer_ws,
        db_path=str(db_path),
        mounts={"workspace": str(consumer_ws)},
    )
    try:
        loaded = consumer.get_artifact(art_id)
        assert loaded is not None

        dest_dir = consumer_ws / "shared_dir"
        dest_dir.mkdir(parents=True, exist_ok=True)
        (dest_dir / "sibling.txt").write_text("keep-me", encoding="utf-8")
        # Corrupted first member; missing second nested member.
        (dest_dir / "a.bin").write_bytes(b"stale-a")

        def consume(bundle: Path) -> None:
            assert (bundle / "a.bin").read_bytes() == b"good-a"
            assert (bundle / "nested" / "b.bin").read_bytes() == b"good-b"
            assert (bundle / "sibling.txt").read_text(encoding="utf-8") == "keep-me"

        res = consumer.run(
            fn=consume,
            name="consume_partial",
            inputs={"bundle": loaded},
            execution_options=ExecutionOptions(
                input_binding="paths",
                input_materialization="requested",
                input_materialization_mode="copy",
                input_paths={"bundle": dest_dir},
            ),
        )
        assert res.cache_hit is False
    finally:
        consumer.close()


@pytest.mark.parametrize("hashing_strategy", ["full", "fast", "none"])
def test_candidate_matches_cache_policy_rejects_incomplete_output_set(
    tmp_path: Path,
    hashing_strategy: str,
) -> None:
    """_candidate_matches_cache_policy must not accept an incomplete OutputSet dir."""
    from consist.core.cache import _candidate_matches_cache_policy

    db_path, _, art_id = _create_archived_output_set(
        tmp_path,
        member_contents={"a.bin": b"good-a", "b.bin": b"good-b"},
    )
    consumer_ws = tmp_path / "consumer_ws"
    consumer = Tracker(
        run_dir=consumer_ws,
        db_path=str(db_path),
        hashing_strategy=hashing_strategy,
    )
    try:
        loaded = consumer.get_artifact(art_id)
        assert loaded is not None
        partial_dir = consumer_ws / "partial"
        partial_dir.mkdir(parents=True, exist_ok=True)
        (partial_dir / "a.bin").write_bytes(b"good-a")
        # Missing b.bin -> must be rejected regardless of hashing_strategy.
        assert (
            _candidate_matches_cache_policy(
                consumer.db,
                loaded,
                partial_dir,
                hashing_strategy=hashing_strategy,
            )
            is False
        )
    finally:
        consumer.close()


def test_stage_artifact_and_hydrate_output_set_preserve_shared_dir_siblings(
    tmp_path: Path,
) -> None:
    """stage_artifact and cache_hydration='inputs-missing' must stage OutputSet
    members without clobbering unrelated sibling files in the destination dir.
    """
    from consist.core.materialize import stage_artifact

    db_path, _, art_id = _create_archived_output_set(
        tmp_path,
        member_contents={"a.bin": b"good-a", "b.bin": b"good-b"},
    )
    consumer_ws = tmp_path / "consumer_ws"
    consumer = Tracker(
        run_dir=consumer_ws,
        db_path=str(db_path),
        mounts={"workspace": str(consumer_ws)},
    )
    try:
        loaded = consumer.get_artifact(art_id)
        assert loaded is not None

        staged_dir = consumer_ws / "staged_shared"
        staged_dir.mkdir(parents=True, exist_ok=True)
        (staged_dir / "sibling.txt").write_text("keep-me", encoding="utf-8")

        staged = stage_artifact(consumer, loaded, staged_dir, overwrite=True)
        assert staged.status == "staged"
        assert (staged_dir / "a.bin").read_bytes() == b"good-a"
        assert (staged_dir / "b.bin").read_bytes() == b"good-b"
        assert (staged_dir / "sibling.txt").read_text(encoding="utf-8") == "keep-me"
    finally:
        consumer.close()


def test_output_set_staging_rejects_traversal_and_symlinks(
    tmp_path: Path,
) -> None:
    """OutputSet staging must reject path traversal and symlinked member paths."""
    from consist.core.materialize import materialize_output_set_members

    src_dir = tmp_path / "src"
    dst_dir = tmp_path / "dst"
    src_dir.mkdir()
    dst_dir.mkdir()
    (src_dir / "a.bin").write_bytes(b"good-a")

    with pytest.raises(ValueError, match="must be relative without '..'"):
        materialize_output_set_members(
            source_dir=src_dir,
            destination_dir=dst_dir,
            member_paths={"bad": "../escape.bin"},
            allowed_base=[tmp_path],
        )

    outside = tmp_path / "outside.bin"
    outside.write_bytes(b"secret")
    (src_dir / "link.bin").symlink_to(outside)
    with pytest.raises(ValueError, match="Symlink detected"):
        materialize_output_set_members(
            source_dir=src_dir,
            destination_dir=dst_dir,
            member_paths={"link": "link.bin"},
            allowed_base=[tmp_path],
        )


def test_stage_artifact_output_set_overwrite_false_and_inputs_missing_hydration(
    tmp_path: Path,
) -> None:
    """stage_artifact(..., overwrite=False) and cache_hydration='inputs-missing'
    must handle shared/partial OutputSet directories without clobbering siblings.
    """
    from consist.core.materialize import stage_artifact

    db_path, _, art_id = _create_archived_output_set(
        tmp_path,
        member_contents={"a.bin": b"good-a", "b.bin": b"good-b"},
    )
    consumer_ws = tmp_path / "consumer_ws"
    consumer = Tracker(
        run_dir=consumer_ws,
        db_path=str(db_path),
        mounts={"workspace": str(consumer_ws)},
    )
    try:
        loaded = consumer.get_artifact(art_id)
        assert loaded is not None

        # 1. stage_artifact(overwrite=False) on a complete OutputSet preserves existing
        complete_dir = consumer_ws / "complete_dir"
        complete_dir.mkdir(parents=True, exist_ok=True)
        (complete_dir / "a.bin").write_bytes(b"good-a")
        (complete_dir / "b.bin").write_bytes(b"good-b")
        preserved = stage_artifact(consumer, loaded, complete_dir, overwrite=False)
        assert preserved.status == "preserved_existing"

        # 2. stage_artifact(overwrite=False) on a partial differing dir refuses overwrite
        partial_dir = consumer_ws / "partial_dir"
        partial_dir.mkdir(parents=True, exist_ok=True)
        (partial_dir / "a.bin").write_bytes(b"stale-a")
        refused = stage_artifact(consumer, loaded, partial_dir, overwrite=False)
        assert refused.status == "failed"

        # 3. cache_hydration="inputs-missing" hydrates an incomplete shared OutputSet dir
        #    even when validate_materialized_inputs=False (default).
        from consist.core.cache import ActiveRunCacheOptions, materialize_missing_inputs

        shared_uri_dir = consumer_ws / "bundle"
        shared_uri_dir.mkdir(parents=True, exist_ok=True)
        (shared_uri_dir / "sibling.txt").write_text("keep-me", encoding="utf-8")
        loaded_ws = loaded.model_copy(update={"uri": "workspace://bundle"})

        with consumer.start_run(
            "hydrate_shared",
            model="hydrate_model",
            inputs=[loaded_ws],
        ):
            materialize_missing_inputs(
                tracker=consumer,
                options=ActiveRunCacheOptions(
                    cache_hydration="inputs-missing",
                    validate_materialized_inputs=False,
                ),
            )
            assert (shared_uri_dir / "a.bin").read_bytes() == b"good-a"
            assert (shared_uri_dir / "b.bin").read_bytes() == b"good-b"
            assert (shared_uri_dir / "sibling.txt").read_text(
                encoding="utf-8"
            ) == "keep-me"
    finally:
        consumer.close()


def test_output_set_strict_snapshot_and_empty_member_paths(
    tmp_path: Path,
) -> None:
    """create_execution_snapshot supports OutputSet and cleans up on mismatch;
    empty OutputSet ({}) preserves sibling files without rmtree.
    """
    from consist.core.resolved_binding import create_execution_snapshot
    from consist.digest import Digest

    src_dir = tmp_path / "src_set"
    src_dir.mkdir()
    (src_dir / "a.bin").write_bytes(b"good-a")
    member_paths = {"a": "a.bin"}

    # Wrong digest must clean up destination_dir on failure
    snap_bad = tmp_path / "snap_bad"
    with pytest.raises(ValueError, match="does not match the bound identity"):
        create_execution_snapshot(
            source=src_dir,
            destination=snap_bad,
            identity=Digest("output_set_v1:sha256", "0" * 64),
            output_set_member_paths=member_paths,
            allowed_base=[tmp_path],
        )
    assert not snap_bad.exists()

    # Empty OutputSet must not rmtree a shared directory
    db_path, _, art_id = _create_archived_output_set(
        tmp_path,
        member_contents={"a.bin": b"good-a"},
    )
    consumer_ws = tmp_path / "consumer_empty"
    consumer = Tracker(run_dir=consumer_ws, db_path=str(db_path))
    try:
        loaded = consumer.get_artifact(art_id)
        assert loaded is not None
        empty_meta = dict(loaded.meta or {})
        empty_meta["output_set_member_paths"] = {}
        empty_art = loaded.model_copy(update={"meta": empty_meta, "digest": None})

        shared_dir = consumer_ws / "shared_empty"
        shared_dir.mkdir(parents=True, exist_ok=True)
        (shared_dir / "sibling.txt").write_text("keep-me", encoding="utf-8")

        consumer.run(
            fn=lambda bundle: None,
            name="consume_empty_set",
            inputs={"bundle": empty_art},
            execution_options=ExecutionOptions(
                input_binding="paths",
                input_materialization="requested",
                input_materialization_mode="copy",
                input_paths={"bundle": shared_dir},
            ),
        )
        assert (shared_dir / "sibling.txt").read_text(encoding="utf-8") == "keep-me"
    finally:
        consumer.close()


def test_output_set_requested_strict_snapshot_and_validate_never_and_corrupt_hydration(
    tmp_path: Path,
) -> None:
    """Verify:
    1. materialize_requested_inputs with requested_input_strict_snapshot=True works
       end-to-end for OutputSet via trusted_digest_from_artifact.
    2. requested_input_validate_content_hash='never' still recovers missing OutputSet
       members from archive when artifact.uri points to an incomplete shared dir.
    3. materialize_missing_inputs with validate_materialized_inputs=True repairs a
       corrupted OutputSet member while preserving siblings.
    """
    from consist.core.cache import (
        ActiveRunCacheOptions,
        materialize_missing_inputs,
        materialize_requested_inputs,
    )

    db_path, _, art_id = _create_archived_output_set(
        tmp_path,
        member_contents={"a.bin": b"good-a", "b.bin": b"good-b"},
    )
    consumer_ws = tmp_path / "consumer_ws"
    consumer = Tracker(
        run_dir=consumer_ws,
        db_path=str(db_path),
        mounts={"workspace": str(consumer_ws)},
    )
    try:
        loaded = consumer.get_artifact(art_id)
        assert loaded is not None
        loaded_ws = loaded.model_copy(update={"uri": "workspace://bundle"})

        # 1. Strict snapshot staging via materialize_requested_inputs
        strict_dest = consumer_ws / "strict_snap"
        with consumer.start_run("strict_run", model="m", inputs=[loaded_ws]):
            staged = materialize_requested_inputs(
                tracker=consumer,
                options=ActiveRunCacheOptions(
                    requested_input_materialization="requested",
                    requested_input_materialization_mode="copy",
                    requested_input_paths={"bundle": strict_dest},
                    requested_input_strict_snapshot=True,
                ),
            )
            assert Path(staged["bundle"]) == strict_dest.resolve()
            assert (strict_dest / "a.bin").read_bytes() == b"good-a"
            assert (strict_dest / "b.bin").read_bytes() == b"good-b"

        # 2. validate_content_hash='never' still recovers when uri dir is incomplete
        shared_dir = consumer_ws / "bundle"
        shared_dir.mkdir(parents=True, exist_ok=True)
        (shared_dir / "sibling.txt").write_text("keep-me", encoding="utf-8")
        with consumer.start_run("never_run", model="m", inputs=[loaded_ws]):
            materialize_requested_inputs(
                tracker=consumer,
                options=ActiveRunCacheOptions(
                    requested_input_materialization="requested",
                    requested_input_materialization_mode="copy",
                    requested_input_paths={"bundle": shared_dir},
                    requested_input_validate_content_hash="never",
                ),
            )
            assert (shared_dir / "a.bin").read_bytes() == b"good-a"
            assert (shared_dir / "b.bin").read_bytes() == b"good-b"
            assert (shared_dir / "sibling.txt").read_text(encoding="utf-8") == "keep-me"

        # 3. materialize_missing_inputs(validate_materialized_inputs=True) repairs
        #    corrupted member without deleting sibling.txt
        (shared_dir / "a.bin").write_bytes(b"corrupted-a")
        with consumer.start_run("corrupt_hydrate_run", model="m", inputs=[loaded_ws]):
            materialize_missing_inputs(
                tracker=consumer,
                options=ActiveRunCacheOptions(
                    cache_hydration="inputs-missing",
                    validate_materialized_inputs=True,
                ),
            )
            assert (shared_dir / "a.bin").read_bytes() == b"good-a"
            assert (shared_dir / "b.bin").read_bytes() == b"good-b"
            assert (shared_dir / "sibling.txt").read_text(encoding="utf-8") == "keep-me"
    finally:
        consumer.close()
