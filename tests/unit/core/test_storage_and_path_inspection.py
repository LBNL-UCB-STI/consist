from __future__ import annotations

import json
from pathlib import Path
import uuid

import consist
from consist.cli import app
from consist.core.tracker import Tracker
from consist.models.artifact import Artifact
from consist.types import ExecutionOptions, OutputSet


def test_inspection_is_read_only_and_reports_mismatch(tracker, run_dir: Path) -> None:
    path = run_dir / "output.csv"
    path.write_text("original", encoding="utf-8")
    with tracker.start_run("path-run", model="demo"):
        art = tracker.log_output(path, key="output")
    assert tracker.db is not None
    before = tracker.db.fetchall("SELECT status, witness_json FROM artifact_location")
    result = consist.inspect_artifact_path(art, tracker=tracker, verify_digest=True)
    assert result.path == path.resolve()
    assert result.source in {"ledger_primary", "runtime_abs"}
    assert result.lexical_uri_path == Path(tracker.resolve_uri(art.uri))
    assert tracker.resolve_artifact_paths([art])[art.id].path == result.path
    path.write_text("corrupt!", encoding="utf-8")
    result = tracker.inspect_artifact_path(art, verify_digest=True)
    assert result.path is None and result.saw_digest_mismatch
    assert tracker.resolve_artifact_path(art, verify_digest=True) is None
    assert (
        tracker.db.fetchall("SELECT status, witness_json FROM artifact_location")
        == before
    )


def test_summary_db_only_and_cli(
    tracker, run_dir: Path, cli_runner, monkeypatch
) -> None:
    first = run_dir / "a.csv"
    second = run_dir / "b.csv"
    first.write_bytes(b"12345")
    second.write_bytes(b"12345")
    with tracker.start_run("storage-run", model="demo", year=2030):
        a = tracker.log_output(first, key="a")
        tracker.log_output(second, key="b")
    assert tracker.db is not None
    missing = Artifact(
        id=uuid.uuid4(),
        key="unsized",
        uri="workspace://gone",
        driver="csv",
        run_id="storage-run",
    )
    tracker.db.sync_artifact(missing)
    tracker.db.execute(
        "INSERT INTO run_artifact_link (run_id, artifact_id, direction) VALUES (?, ?, 'output')",
        ["storage-run", missing.id],
    )
    first.unlink()
    second.unlink()
    with monkeypatch.context() as patch:
        patch.setattr(
            Path,
            "stat",
            lambda *args, **kwargs: (_ for _ in ()).throw(
                AssertionError("filesystem accessed")
            ),
        )
        result = consist.storage_summary(tracker=tracker, run_ids=["storage-run"])
    assert result.artifact_count == 3
    assert result.total_logical_bytes == 10
    assert result.unique_content_bytes == 5
    assert result.unsized_artifact_count == 1
    assert result.file_count is None
    assert result.to_frame().shape[0] == 1
    assert tracker.storage_summary(model="other").artifact_count == 0
    assert tracker.storage_summary(year=2030).artifact_count == 3
    cli = cli_runner.invoke(app, ["storage", "--json"])
    assert cli.exit_code == 0, cli.output
    assert json.loads(cli.output)["unsized_artifact_count"] == 1
    cli = cli_runner.invoke(app, ["artifacts", "storage-run", "--check-paths"])
    assert cli.exit_code == 0, cli.output
    assert "missing" in cli.output
    assert a.id in tracker.resolve_artifact_paths([a])


def test_snapshot_storage_summary(tmp_path: Path) -> None:
    root = tmp_path / "run"
    root.mkdir()
    db_path = tmp_path / "provenance.duckdb"
    path = root / "out.csv"
    path.write_bytes(b"123")
    tracker = Tracker(run_dir=root, db_path=str(db_path))
    with tracker.start_run("snapshot-run", model="demo"):
        tracker.log_output(path, key="out")
    tracker.close()
    path.unlink()
    reader = Tracker(run_dir=root, db_path=str(db_path), read_only=True)
    try:
        assert reader.storage_summary().total_logical_bytes == 3
    finally:
        reader.close()


def test_archived_paths_and_output_set_accounting(tracker, tmp_path: Path) -> None:
    def step(ctx):
        root = ctx.run_dir / "annual"
        root.mkdir(parents=True, exist_ok=True)
        (root / "one.csv").write_bytes(b"123")
        (root / "two.csv").write_bytes(b"4567")
        (root / "excluded.bin").write_bytes(b"x" * 100)
        return {}

    result = tracker.run(
        fn=step,
        name="sets",
        run_id="set-run",
        outputs=[],
        output_sets={"annual": OutputSet(root="annual", include="*.csv")},
        execution_options=ExecutionOptions(inject_context="ctx"),
    )
    parent = result.outputs["annual"]
    default = tracker.storage_summary(run_ids=["set-run"])
    expanded = tracker.storage_summary(run_ids=["set-run"], expand_output_sets=True)
    assert (
        default.total_logical_bytes,
        default.artifact_count,
        default.file_count,
    ) == (7, 1, 2)
    assert (
        expanded.total_logical_bytes,
        expanded.artifact_count,
        expanded.file_count,
    ) == (7, 2, 2)
    tracker.archive_artifact(parent, tmp_path / "archive", mode="copy")
    import shutil

    shutil.rmtree(parent.path)
    inspected = tracker.inspect_artifact_path(parent, ignore_runtime_abs_path=True)
    assert inspected.exists
    assert inspected.source in {"ledger_primary", "ledger_historical", "recovery_root"}
    assert inspected.path is not None and inspected.path.is_dir()


def test_batch_archived_shapefile_and_zarr(
    tracker, run_dir: Path, tmp_path: Path, monkeypatch
) -> None:
    shape = run_dir / "zones.shp"
    for suffix in (".shp", ".shx", ".dbf"):
        shape.with_suffix(suffix).write_bytes(suffix.encode())
    zarr = run_dir / "data.zarr"
    zarr.mkdir()
    (zarr / ".zgroup").write_text('{"zarr_format":2}')
    with tracker.start_run("archive-run", model="demo"):
        shp_art = tracker.log_output(shape, key="shape")
        zarr_art = tracker.log_output(
            zarr, key="zarr", driver="zarr", artifact_kind="directory"
        )
    tracker.archive_artifact(shp_art, tmp_path / "archive", mode="copy")
    tracker.archive_artifact(zarr_art, tmp_path / "archive", mode="copy")
    import shutil

    for suffix in (".shp", ".shx", ".dbf"):
        shape.with_suffix(suffix).unlink()
    shutil.rmtree(zarr)
    assert tracker.db is not None
    tracker.db._location_resolution_cache.clear()
    tracker.location_resolver._rows_by_key_memo.clear()
    calls = []
    bulk = tracker.db.get_active_artifact_locations_bulk

    def counted(artifacts, **kwargs):
        calls.append(len(artifacts))
        return bulk(artifacts, **kwargs)

    monkeypatch.setattr(tracker.db, "get_active_artifact_locations_bulk", counted)
    results = tracker.resolve_artifact_paths(
        [shp_art, zarr_art], ignore_runtime_abs_path=True
    )
    assert calls == [2]
    assert results[shp_art.id].path.name == "zones.shp"
    assert results[zarr_art.id].path.is_dir()
    assert all(result.exists for result in results.values())
    assert (
        tracker.resolve_artifact_path(
            shp_art, ignore_runtime_abs_path=True, allow_recovery_roots=False
        )
        is None
    )
