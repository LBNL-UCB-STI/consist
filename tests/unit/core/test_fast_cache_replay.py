from __future__ import annotations

import errno
import shutil
from pathlib import Path
from unittest.mock import patch

import pytest

import consist.core.directory_artifacts as directory_artifacts
import consist.core.fs as consist_fs
from consist.core.materialize import _materialize_path
from consist.core.tracker import Tracker
from consist.types import CacheOptions, ExecutionOptions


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
