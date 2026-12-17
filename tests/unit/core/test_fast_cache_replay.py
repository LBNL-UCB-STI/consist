from __future__ import annotations

import errno
import hashlib
import os
import shutil
import tempfile
import time
from pathlib import Path
from unittest.mock import patch

import pytest

import consist.core.directory_artifacts as directory_artifacts
import consist.core.fs as consist_fs
import consist.core.identity as identity_module
from consist.core.materialize import _materialize_path
from consist.core.tracker import Tracker
from consist.digest import clear_digest_cache
from consist.types import (
    CacheOptions,
    ExecutionOptions,
    OutputPolicyOptions,
    RunCompletionArchivePolicy,
)


def test_copy_file_fast_hardlink_and_overwrite_safety(tmp_path: Path) -> None:
    src = tmp_path / "archive.bin"
    src.write_bytes(b"year-2020-data")

    dst = tmp_path / "workspace.bin"
    prior_year = tmp_path / "year-2015-archive.bin"
    prior_year.write_bytes(b"year-2015-data")
    # Simulate dst previously hardlinked to year-2015-archive.bin
    consist_fs.copy_file_fast(prior_year, dst, copy_mode="hardlink")
    assert dst.stat().st_ino == prior_year.stat().st_ino

    # Overwriting dst with src via hardlink must unlink dst first so prior_year is untouched
    consist_fs.copy_file_fast(src, dst, copy_mode="hardlink")
    assert dst.stat().st_ino == src.stat().st_ino
    assert dst.read_bytes() == b"year-2020-data"
    assert prior_year.read_bytes() == b"year-2015-data"


def test_copy_file_fast_hardlink_exdev_fallback_to_copy2(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    src = tmp_path / "src.bin"
    dst = tmp_path / "dst.bin"
    src.write_bytes(b"cross-device-payload")

    def _raise_exdev(_src: Path, _dst: Path) -> None:
        raise OSError(errno.EXDEV, "Invalid cross-device link")

    monkeypatch.setattr(consist_fs.os, "link", _raise_exdev)
    consist_fs.copy_file_fast(src, dst, copy_mode="hardlink")

    assert dst.read_bytes() == b"cross-device-payload"
    assert dst.stat().st_ino != src.stat().st_ino


def test_copy_file_fast_reflink_and_fallback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    src = tmp_path / "src.bin"
    dst = tmp_path / "dst.bin"
    src.write_bytes(b"reflink-payload")

    consist_fs.copy_file_fast(src, dst, copy_mode="reflink")
    assert dst.read_bytes() == b"reflink-payload"
    assert dst.stat().st_ino != src.stat().st_ino

    dst2 = tmp_path / "dst2.bin"
    monkeypatch.setattr(consist_fs, "_try_reflink_file", lambda _s, _d: False)
    consist_fs.copy_file_fast(src, dst2, copy_mode="reflink")
    assert dst2.read_bytes() == b"reflink-payload"


def test_materialize_path_hardlink_overwrites_safely(tmp_path: Path) -> None:
    src = tmp_path / "src_dir" / "data.bin"
    src.parent.mkdir(parents=True)
    src.write_bytes(b"new-bytes")

    dst = tmp_path / "dst_dir" / "data.bin"
    old_archive = tmp_path / "old_archive.bin"
    old_archive.write_bytes(b"old-bytes")
    dst.parent.mkdir(parents=True)
    consist_fs.os.link(old_archive, dst)

    materialized, skipped = _materialize_path(
        source=src,
        destination=dst,
        preserve_existing=False,
        copy_mode="hardlink",
    )
    assert materialized is True
    assert skipped is False
    assert dst.stat().st_ino == src.stat().st_ino
    assert dst.read_bytes() == b"new-bytes"
    assert old_archive.read_bytes() == b"old-bytes"


def test_outputs_requested_cache_hit_hardlinks_requested_file(tmp_path: Path) -> None:
    db_path = tmp_path / "provenance.duckdb"
    run_dir = tmp_path / "runs"
    tracker = Tracker(run_dir=run_dir, db_path=db_path, allow_external_paths=True)
    try:

        def produce(ctx) -> None:
            out = ctx.run_dir / "datastore.bin"
            out.write_bytes(b"cached-datastore-bytes")

        first = tracker.run(
            fn=produce,
            name="produce_datastore",
            output_paths={"datastore": "datastore.bin"},
            execution_options=ExecutionOptions(inject_context="ctx"),
        )
        source_file = first.outputs["datastore"].path
        assert source_file is not None

        dest_file = tmp_path / "workspace" / "datastore.bin"
        dest_file.parent.mkdir(parents=True)
        dest_file.write_bytes(b"stale-prior-year")

        replay = tracker.run(
            fn=produce,
            name="produce_datastore",
            output_paths={"datastore": dest_file},
            cache_options=CacheOptions(
                cache_hydration="outputs-requested",
                materialize_copy_mode="hardlink",
            ),
            execution_options=ExecutionOptions(inject_context="ctx"),
        )
        assert replay.cache_hit is True
        assert dest_file.read_bytes() == b"cached-datastore-bytes"
        assert dest_file.stat().st_ino == source_file.stat().st_ino
    finally:
        tracker.close()


def test_lazy_validation_skips_directory_member_restat_walks(tmp_path: Path) -> None:
    db_path = tmp_path / "provenance.duckdb"
    producer_dir = tmp_path / "producer_runs"
    consumer_dir = tmp_path / "consumer_runs"

    def write_zarr(ctx) -> None:
        zarr_path = ctx.run_dir / "skims.zarr"
        (zarr_path / "nested").mkdir(parents=True, exist_ok=True)
        (zarr_path / "nested" / "0.0").write_bytes(b"chunk-0")
        (zarr_path / "nested" / "0.1").write_bytes(b"chunk-1")

    producer = Tracker(run_dir=producer_dir, db_path=db_path)
    try:
        first = producer.run(
            fn=write_zarr,
            name="zarr_step",
            output_paths={"skims": "skims.zarr"},
            execution_options=ExecutionOptions(inject_context="ctx"),
        )
        assert first.outputs["skims"].path is not None
    finally:
        producer.close()

    # Pre-populate a stale destination directory in consumer workspace
    stale_dest = tmp_path / "workspace_skims.zarr"
    (stale_dest / "nested").mkdir(parents=True, exist_ok=True)
    (stale_dest / "nested" / "0.0").write_bytes(b"stale-chunk")

    consumer = Tracker(run_dir=consumer_dir, db_path=db_path, allow_external_paths=True)
    try:
        with (
            patch.object(
                directory_artifacts,
                "validate_directory_tree",
                wraps=directory_artifacts.validate_directory_tree,
            ) as validate_tree_spy,
            patch.object(
                directory_artifacts,
                "build_directory_manifest",
                wraps=directory_artifacts.build_directory_manifest,
            ) as build_manifest_spy,
            patch.object(
                directory_artifacts,
                "is_valid_directory_artifact_tree",
                wraps=directory_artifacts.is_valid_directory_artifact_tree,
            ) as is_valid_tree_spy,
        ):
            lazy_replay = consumer.run(
                fn=write_zarr,
                name="zarr_step",
                output_paths={"skims": stale_dest},
                cache_options=CacheOptions(
                    cache_hydration="outputs-requested",
                    validate_cached_outputs="lazy",
                    materialize_copy_mode="hardlink",
                ),
                execution_options=ExecutionOptions(inject_context="ctx"),
            )

        assert lazy_replay.cache_hit is True
        assert (stale_dest / "nested" / "0.0").read_bytes() == b"chunk-0"
        assert (stale_dest / "nested" / "0.1").read_bytes() == b"chunk-1"
        assert validate_tree_spy.call_count == 0
        assert build_manifest_spy.call_count == 0
        assert is_valid_tree_spy.call_count == 0

        # Eager mode must still perform full directory tree validation
        eager_dest = tmp_path / "eager_skims.zarr"
        with patch.object(
            directory_artifacts,
            "validate_directory_tree",
            wraps=directory_artifacts.validate_directory_tree,
        ) as eager_validate_spy:
            eager_replay = consumer.run(
                fn=write_zarr,
                name="zarr_step",
                output_paths={"skims": eager_dest},
                cache_options=CacheOptions(
                    cache_hydration="outputs-requested",
                    validate_cached_outputs="eager",
                ),
                execution_options=ExecutionOptions(inject_context="ctx"),
            )
        assert eager_replay.cache_hit is True
        assert (eager_dest / "nested" / "0.0").read_bytes() == b"chunk-0"
        assert eager_validate_spy.call_count > 0
    finally:
        consumer.close()


def test_copy_file_fast_same_path_preserves_source_and_raises(tmp_path: Path) -> None:
    src = tmp_path / "same.bin"
    src.write_bytes(b"keep-me")
    equivalent = tmp_path / "." / "same.bin"

    with pytest.raises(shutil.SameFileError):
        consist_fs.copy_file_fast(src, src, copy_mode="hardlink")
    with pytest.raises(shutil.SameFileError):
        consist_fs.copy_file_fast(src, equivalent, copy_mode="reflink")

    assert src.read_bytes() == b"keep-me"


def test_scenario_run_forwards_materialize_copy_mode(tmp_path: Path) -> None:
    db_path = tmp_path / "provenance.duckdb"
    producer_dir = tmp_path / "producer_runs"
    consumer_dir = tmp_path / "consumer_runs"

    def write_file(ctx) -> None:
        out = ctx.run_dir / "out.bin"
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_bytes(b"scenario-payload")

    producer = Tracker(run_dir=producer_dir, db_path=db_path)
    try:
        with producer.scenario("s1") as sc:
            res1 = sc.run(
                fn=write_file,
                name="step",
                output_paths={"out": "out.bin"},
                execution_options=ExecutionOptions(inject_context="ctx"),
            )
            assert res1.cache_hit is False
            cached_file = Path(res1.outputs["out"].path)
    finally:
        producer.close()

    consumer = Tracker(run_dir=consumer_dir, db_path=db_path)
    try:
        with consumer.scenario("s2") as sc:
            res2 = sc.run(
                fn=write_file,
                name="step",
                output_paths={"out": "out.bin"},
                cache_options=CacheOptions(
                    cache_hydration="outputs-requested",
                    materialize_copy_mode="hardlink",
                ),
                execution_options=ExecutionOptions(inject_context="ctx"),
            )
            assert res2.cache_hit is True
            replayed_file = Path(res2.outputs["out"].path)
            assert replayed_file != cached_file
            assert replayed_file.stat().st_ino == cached_file.stat().st_ino
    finally:
        consumer.close()


def test_run_completion_archive_policy_short_circuits_on_cache_hit(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "provenance.duckdb"
    run_dir = tmp_path / "runs"
    archive_root = tmp_path / "archive"
    policy = RunCompletionArchivePolicy(archive_root=archive_root, mode="copy")

    def produce(ctx) -> None:
        (ctx.run_dir / "out.bin").write_bytes(b"archive-payload")

    tracker = Tracker(run_dir=run_dir, db_path=db_path)
    try:
        first = tracker.run(
            fn=produce,
            name="archive_step",
            output_paths={"out": "out.bin"},
            execution_options=ExecutionOptions(inject_context="ctx"),
            output_policy=OutputPolicyOptions(run_completion_archive=policy),
        )
        assert first.cache_hit is False
        rel_path = tracker.fs.get_remappable_relative_path(first.outputs["out"].uri)
        assert rel_path is not None
        archived_file = archive_root / rel_path
        assert archived_file.exists()
        assert str(archive_root.resolve()) in first.outputs["out"].recovery_roots

        with patch.object(
            tracker._archive_service,
            "archive_current_run_outputs_for_completion_policy",
            wraps=tracker._archive_service.archive_current_run_outputs_for_completion_policy,
        ) as archive_spy:
            second = tracker.run(
                fn=produce,
                name="archive_step",
                output_paths={"out": "out.bin"},
                execution_options=ExecutionOptions(inject_context="ctx"),
                output_policy=OutputPolicyOptions(run_completion_archive=policy),
            )
            assert second.cache_hit is True
            assert archive_spy.call_count == 0
            assert str(archive_root.resolve()) in second.outputs["out"].recovery_roots

        # Missing destination in archive must fall through and repair cleanly
        archived_file.unlink()
        with patch.object(
            tracker._archive_service,
            "archive_current_run_outputs_for_completion_policy",
            wraps=tracker._archive_service.archive_current_run_outputs_for_completion_policy,
        ) as repair_spy:
            third = tracker.run(
                fn=produce,
                name="archive_step",
                output_paths={"out": "out.bin"},
                execution_options=ExecutionOptions(inject_context="ctx"),
                output_policy=OutputPolicyOptions(run_completion_archive=policy),
            )
            assert third.cache_hit is True
            assert repair_spy.call_count == 1
            assert archived_file.exists()
            assert archived_file.read_bytes() == b"archive-payload"

        # Corrupted destination in archive must also fall through and repair
        archived_file.write_bytes(b"corrupted-bytes")
        with patch.object(
            tracker._archive_service,
            "archive_current_run_outputs_for_completion_policy",
            wraps=tracker._archive_service.archive_current_run_outputs_for_completion_policy,
        ) as corrupt_spy:
            fourth = tracker.run(
                fn=produce,
                name="archive_step",
                output_paths={"out": "out.bin"},
                execution_options=ExecutionOptions(inject_context="ctx"),
                output_policy=OutputPolicyOptions(run_completion_archive=policy),
            )
            assert fourth.cache_hit is True
            assert corrupt_spy.call_count == 1
            assert archived_file.read_bytes() == b"archive-payload"
    finally:
        tracker.close()


def test_completion_archive_missing_sources_on_cache_hit(
    tmp_path: Path, caplog
) -> None:
    archive_root = tmp_path / "archive"
    policy = RunCompletionArchivePolicy(archive_root=archive_root, mode="copy")

    def produce(ctx) -> None:
        (ctx.run_dir / "out.bin").write_bytes(b"payload")

    tracker = Tracker(run_dir=tmp_path / "runs", db_path=tmp_path / "db.duckdb")
    try:
        kwargs = dict(
            fn=produce,
            name="missing_archive",
            output_paths={"out": "out.bin"},
            execution_options=ExecutionOptions(inject_context="ctx"),
            output_policy=OutputPolicyOptions(run_completion_archive=policy),
        )
        first = tracker.run(**kwargs)
        relative = tracker.fs.get_remappable_relative_path(first.outputs["out"].uri)
        assert relative is not None
        (archive_root / relative).unlink()
        Path(first.outputs["out"].path).unlink()
        replay = tracker.run(**kwargs)
        assert replay.cache_hit
        assert "out" in replay.outputs
        assert "Skipping completion archival for cache-hit" in caplog.text
    finally:
        tracker.close()


@pytest.mark.parametrize("existing_archive", [False, True])
def test_completion_archive_move_missing_later_source_preserves_locations(
    tmp_path: Path, caplog, existing_archive: bool
) -> None:
    archive_root = tmp_path / "archive"
    if existing_archive:
        archive_root.mkdir()
        (archive_root / "old").write_bytes(b"old")
    tracker = Tracker(run_dir=tmp_path / "runs", db_path=tmp_path / "db.duckdb")

    def produce(ctx) -> None:
        (ctx.run_dir / "first.bin").write_bytes(b"first")
        (ctx.run_dir / "second.bin").write_bytes(b"second")

    kwargs = dict(
        fn=produce,
        name="partial_archive",
        output_paths={"first": "first.bin", "second": "second.bin"},
        execution_options=ExecutionOptions(inject_context="ctx"),
    )
    try:
        first = tracker.run(**kwargs)
        first_path = Path(first.outputs["first"].path)
        Path(first.outputs["second"].path).unlink()
        before = tracker.db.get_active_artifact_locations(
            artifact_id=first.outputs["first"].id
        )
        archive = (
            tracker._archive_service.archive_current_run_outputs_for_completion_policy
        )

        def archive_in_move_mode(root, **options):
            options["mode"] = "move"
            return archive(root, **options)

        with patch.object(
            tracker._archive_service,
            "archive_current_run_outputs_for_completion_policy",
            side_effect=archive_in_move_mode,
        ):
            replay = tracker.run(
                **kwargs,
                output_policy=OutputPolicyOptions(
                    run_completion_archive=RunCompletionArchivePolicy(
                        archive_root=archive_root
                    )
                ),
            )
        assert replay.cache_hit
        assert first_path.read_bytes() == b"first"
        after = tracker.db.get_active_artifact_locations(
            artifact_id=first.outputs["first"].id
        )
        assert {row.location_id for row in after} == {row.location_id for row in before}
        relative = tracker.fs.get_remappable_relative_path(first.outputs["first"].uri)
        assert relative is not None
        assert not (archive_root / relative).exists()
        if existing_archive:
            assert (archive_root / "old").read_bytes() == b"old"
        assert "Skipping completion archival for cache-hit" in caplog.text
    finally:
        tracker.close()


def test_completion_archive_only_suppresses_missing_sources_on_hits(
    tmp_path: Path,
) -> None:
    from consist.core.tracker_archive import ArchiveSourceMissingError
    from consist.core.tracker_orchestration import RunTraceCoordinator

    tracker = Tracker(run_dir=tmp_path / "runs", db_path=tmp_path / "db.duckdb")
    policy = RunCompletionArchivePolicy(archive_root=tmp_path / "archive")

    def produce(ctx) -> None:
        (ctx.run_dir / "out.bin").write_bytes(b"payload")

    kwargs = dict(
        fn=produce,
        name="archive_errors",
        output_paths={"out": "out.bin"},
        execution_options=ExecutionOptions(inject_context="ctx"),
        output_policy=OutputPolicyOptions(run_completion_archive=policy),
    )
    try:
        with patch.object(
            tracker._archive_service,
            "archive_current_run_outputs_for_completion_policy",
            side_effect=ArchiveSourceMissingError("missing"),
        ):
            with pytest.raises(ArchiveSourceMissingError):
                tracker.run(**kwargs)
        tracker.run(**kwargs)
        with (
            patch.object(
                RunTraceCoordinator,
                "_verified_completion_archive_destinations",
                return_value=None,
            ),
            patch.object(
                tracker._archive_service,
                "archive_current_run_outputs_for_completion_policy",
                side_effect=ArchiveSourceMissingError("late failure"),
            ),
            pytest.raises(ArchiveSourceMissingError, match="late failure"),
        ):
            tracker.run(**kwargs)
        with (
            patch.object(
                RunTraceCoordinator,
                "_verified_completion_archive_destinations",
                return_value=None,
            ),
            patch.object(
                tracker._archive_service,
                "archive_current_run_outputs_for_completion_policy",
                side_effect=FileNotFoundError("destination vanished"),
            ),
        ):
            with pytest.raises(FileNotFoundError, match="destination vanished"):
                tracker.run(**kwargs)
    finally:
        tracker.close()


def test_trace_completion_archive_policy_short_circuits_on_cache_hit(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "provenance.duckdb"
    run_dir = tmp_path / "runs"
    archive_root = tmp_path / "archive"
    policy = RunCompletionArchivePolicy(archive_root=archive_root, mode="copy")

    tracker = Tracker(run_dir=run_dir, db_path=db_path)
    try:
        with tracker.trace(
            "trace_archive_step",
            output_paths={"out": "out.bin"},
            run_completion_archive=policy,
        ) as active:
            assert not active.is_cached
            (active.run_dir / "out.bin").write_bytes(b"trace-payload")

        with patch.object(
            tracker._archive_service,
            "archive_current_run_outputs_for_completion_policy",
            wraps=tracker._archive_service.archive_current_run_outputs_for_completion_policy,
        ) as archive_spy:
            with tracker.trace(
                "trace_archive_step",
                output_paths={"out": "out.bin"},
                run_completion_archive=policy,
            ) as active_hit:
                assert active_hit.is_cached
            assert archive_spy.call_count == 0
    finally:
        tracker.close()


def test_identity_stat_digest_cache_reuses_duckdb_across_trackers_and_detects_changes(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "provenance.duckdb"
    static_file = tmp_path / "network.bin"
    static_file.write_bytes(b"aaaa")
    static_dir = tmp_path / "static_dir"
    static_dir.mkdir()
    (static_dir / "a.txt").write_text("alpha", encoding="utf-8")

    # Ensure settled mtime/ctime well in the past relative to settled_now_ns
    old_ns = 1_700_000_000_000_000_000
    os.utime(static_file, ns=(old_ns, old_ns))
    os.utime(static_dir / "a.txt", ns=(old_ns, old_ns))
    settled_now_ns = time.time_ns() + 60_000_000_000

    clear_digest_cache()
    tracker1 = Tracker(run_dir=tmp_path / "runs1", db_path=db_path)
    try:
        expected_file_hash = hashlib.sha256(b"aaaa").hexdigest()
        h1 = tracker1.identity.compute_file_checksum(static_file, now_ns=settled_now_ns)
        assert h1 == expected_file_hash
        d1 = tracker1.identity.compute_file_checksum(static_dir, now_ns=settled_now_ns)
    finally:
        tracker1.close()

    # Simulate a fresh process: clear in-memory digest caches and open a new Tracker
    clear_digest_cache()
    tracker2 = Tracker(run_dir=tmp_path / "runs2", db_path=db_path)
    try:
        with patch.object(
            identity_module,
            "file_sha256",
            side_effect=AssertionError("should not re-hash settled file from disk"),
        ):
            h2 = tracker2.identity.compute_file_checksum(
                static_file, now_ns=settled_now_ns
            )
            assert h2 == expected_file_hash

        with patch.object(
            tracker2.identity,
            "_update_hash_from_file",
            side_effect=AssertionError(
                "should not re-hash settled directory from disk"
            ),
        ):
            d2 = tracker2.identity.compute_file_checksum(
                static_dir, now_ns=settled_now_ns
            )
            assert d2 == d1

        # Racy mtime (now_ns within settle window) must bypass cache and hash from disk
        st_now = static_file.stat()
        racy_now_ns = max(int(st_now.st_mtime_ns), int(st_now.st_ctime_ns)) + 1_000
        with patch.object(
            identity_module,
            "file_sha256",
            wraps=identity_module.file_sha256,
        ) as file_sha_spy:
            h_racy = tracker2.identity.compute_file_checksum(
                static_file, now_ns=racy_now_ns
            )
            assert h_racy == expected_file_hash
            assert file_sha_spy.call_count == 1

        # Same-size content modification with updated mtime must invalidate and re-hash
        static_file.write_bytes(b"bbbb")
        new_ns = old_ns + 5_000_000_000
        os.utime(static_file, ns=(new_ns, new_ns))
        h3 = tracker2.identity.compute_file_checksum(static_file, now_ns=settled_now_ns)
        assert h3 == hashlib.sha256(b"bbbb").hexdigest()
        assert h3 != expected_file_hash
    finally:
        tracker2.close()


def test_outputs_requested_direct_hardlink_skips_temp_dir_staging(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "provenance.duckdb"
    run_dir = tmp_path / "runs"
    tracker = Tracker(run_dir=run_dir, db_path=db_path, allow_external_paths=True)
    try:

        def produce(ctx) -> None:
            (ctx.run_dir / "table.parquet").write_bytes(b"parquet-bytes")

        first = tracker.run(
            fn=produce,
            name="produce_table",
            output_paths={"table": "table.parquet"},
            execution_options=ExecutionOptions(inject_context="ctx"),
        )
        src_path = Path(first.outputs["table"].path)
        dest_path = tmp_path / "workspace" / "table.parquet"

        with (
            patch.object(
                tempfile,
                "TemporaryDirectory",
                side_effect=AssertionError("should not create TemporaryDirectory"),
            ),
            patch.object(
                shutil,
                "copy2",
                side_effect=AssertionError("should hardlink directly without copy2"),
            ),
        ):
            replay = tracker.run(
                fn=produce,
                name="produce_table",
                output_paths={"table": dest_path},
                cache_options=CacheOptions(
                    cache_hydration="outputs-requested",
                    materialize_copy_mode="hardlink",
                ),
                execution_options=ExecutionOptions(inject_context="ctx"),
            )

        assert replay.cache_hit is True
        assert dest_path.exists()
        assert dest_path.stat().st_ino == src_path.stat().st_ino
    finally:
        tracker.close()


def test_per_run_allow_external_paths_hydrates_outputs_requested(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "provenance.duckdb"
    producer_dir = tmp_path / "producer_runs"
    consumer_dir = tmp_path / "consumer_runs"
    external_dest = tmp_path / "external_outputs" / "out.bin"

    def produce(ctx) -> None:
        out = ctx.run_dir / "out.bin"
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_bytes(b"external-allow-payload")

    producer = Tracker(
        run_dir=producer_dir, db_path=db_path, allow_external_paths=False
    )
    try:
        first = producer.run(
            fn=produce,
            name="produce_external",
            output_paths={"out": "out.bin"},
            execution_options=ExecutionOptions(inject_context="ctx"),
        )
        assert first.cache_hit is False
    finally:
        producer.close()

    consumer = Tracker(
        run_dir=consumer_dir, db_path=db_path, allow_external_paths=False
    )
    try:
        replay = consumer.run(
            fn=produce,
            name="produce_external",
            output_paths={"out": external_dest},
            cache_options=CacheOptions(
                cache_hydration="outputs-requested",
                materialize_copy_mode="hardlink",
            ),
            execution_options=ExecutionOptions(
                inject_context="ctx",
                allow_external_paths=True,
            ),
        )
        assert replay.cache_hit is True
        assert external_dest.exists()
        assert external_dest.read_bytes() == b"external-allow-payload"
    finally:
        consumer.close()


def test_database_manager_read_only_stat_digest_cache(tmp_path: Path) -> None:
    from consist.core.persistence import DatabaseManager

    db_path = tmp_path / "ro_stat_digest.duckdb"
    rw_db = DatabaseManager(db_path)
    try:
        rw_db.store_stat_digest("key-1", "digest-1", updated_at_ns=123456)
    finally:
        rw_db.close()

    ro_db = DatabaseManager(db_path, read_only=True)
    try:
        assert ro_db.lookup_stat_digest("key-1") == "digest-1"
        assert ro_db.lookup_stat_digest("missing-key") is None
        ro_db.store_stat_digest("key-2", "digest-2", updated_at_ns=789)
        assert ro_db.lookup_stat_digest("key-2") == "digest-2"
    finally:
        ro_db.close()


def test_persistent_stat_digest_cache_reused_for_digest_path_and_zarr(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "provenance.duckdb"
    plain_dir = tmp_path / "plain_dir"
    plain_dir.mkdir()
    plain_file = plain_dir / "data.txt"
    plain_file.write_bytes(b"plain-content")

    zarr_dir = tmp_path / "store.zarr"
    zarr_dir.mkdir()
    (zarr_dir / ".zgroup").write_text('{"zarr_format": 2}', encoding="utf-8")
    chunk_file = zarr_dir / "0.0"
    chunk_file.write_bytes(b"zarr-chunk-bytes")

    old_ns = time.time_ns() - 10_000_000_000
    for target in (plain_file, plain_dir, zarr_dir / ".zgroup", chunk_file, zarr_dir):
        os.utime(target, ns=(old_ns, old_ns))
    settled_now_ns = time.time_ns() + 10_000_000_000

    tracker1 = Tracker(run_dir=tmp_path / "runs1", db_path=db_path)
    try:
        d_plain = tracker1.identity.digest_path(plain_dir, now_ns=settled_now_ns)
        d_zarr = tracker1.identity.compute_file_checksum(
            zarr_dir, now_ns=settled_now_ns
        )
    finally:
        tracker1.close()

    clear_digest_cache()

    tracker2 = Tracker(run_dir=tmp_path / "runs2", db_path=db_path)
    try:
        with patch.object(
            tracker2.identity,
            "_update_hash_from_file",
            side_effect=AssertionError(
                "should reuse persistent stat_digest_cache without reading files"
            ),
        ):
            assert (
                tracker2.identity.digest_path(plain_dir, now_ns=settled_now_ns)
                == d_plain
            )
            assert (
                tracker2.identity.compute_file_checksum(zarr_dir, now_ns=settled_now_ns)
                == d_zarr
            )
    finally:
        tracker2.close()


def test_hydrate_run_outputs_keys_filter_with_destinations_by_key_fallback(
    tmp_path: Path,
) -> None:
    from consist.core.materialize import hydrate_run_outputs

    db_path = tmp_path / "provenance.duckdb"
    producer_dir = tmp_path / "producer_runs"
    consumer_dir = tmp_path / "consumer_runs"

    src_a = tmp_path / "external_src" / "a.txt"
    src_b = tmp_path / "external_src" / "b.txt"
    src_a.parent.mkdir(parents=True, exist_ok=True)
    src_a.write_bytes(b"alpha")
    src_b.write_bytes(b"beta")

    producer = Tracker(run_dir=producer_dir, db_path=db_path, allow_external_paths=True)
    try:
        with producer.start_run("prod_run", model="test"):
            producer.log_artifact(src_a, key="a", direction="output")
            producer.log_artifact(src_b, key="b", direction="output")
    finally:
        producer.close()

    dest_a = tmp_path / "dest" / "a.txt"
    dest_b = tmp_path / "dest" / "b.txt"

    consumer = Tracker(run_dir=consumer_dir, db_path=db_path, allow_external_paths=True)
    try:
        run = consumer.get_run("prod_run")
        assert run is not None
        result = hydrate_run_outputs(
            consumer,
            run,
            target_root=consumer.run_dir,
            source_root=None,
            keys=["a"],
            allowed_base=None,
            preserve_existing=False,
            on_missing="warn",
            db_fallback="if_ingested",
            destinations_by_key={"a": dest_a, "b": dest_b},
        )
        assert list(result.outputs) == ["a"]
        assert result.outputs["a"].status == "materialized_from_filesystem"
        assert dest_a.read_bytes() == b"alpha"
        assert not dest_b.exists()
    finally:
        consumer.close()
