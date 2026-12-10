"""Tests for Slice 2: Tracker integration with RealizationManifest and export_manifest."""

from __future__ import annotations

from pathlib import Path

import pytest

import consist.api as consist_api
from consist.core.tracker import Tracker
from consist.digest import file_sha256
from consist.location import _NON_PORTABLE_DIGEST_PREFIXES, ArtifactLocationRow
from consist.manifest import (
    LocationIndex,
    ManifestEntry,
    RealizationManifest,
    verify_manifest,
)
from consist.types import CacheOptions, ExecutionOptions


def _make_sample_manifest(
    *,
    digest_a: str = "sha256:file:" + ("a" * 64),
    digest_b: str = "sha256:file:" + ("b" * 64),
    params_b: dict | None = None,
    derived_from_b: tuple[str, ...] = ("role.a",),
    kind_b: str = "file",
    scenario: str | None = "austin/baseline",
    role_class_a: str | None = "checkpoint",
    meta: dict | None = None,
) -> RealizationManifest:
    return RealizationManifest(
        scenario=scenario,
        schema_ref="synergy-schema:sha256:" + ("0" * 64),
        meta=meta or {"region": "austin"},
        entries={
            "role.a": ManifestEntry(
                kind="file",
                digest=digest_a,
                role_class=role_class_a,
            ),
            "role.b": ManifestEntry(
                kind=kind_b,
                digest=digest_b,
                parameters=params_b or {},
                derived_from=derived_from_b,
            ),
        },
    )


def test_tracker_run_inputs_manifest_cache_hit_and_derived_from_exclusion(
    tmp_path: Path,
) -> None:
    tracker = Tracker(run_dir=tmp_path / "runs", db_path=tmp_path / "db.duckdb")
    calls = 0

    def step() -> dict[str, str]:
        nonlocal calls
        calls += 1
        return {"calls": str(calls)}

    m1 = _make_sample_manifest(derived_from_b=("role.a",), scenario="scen-1")
    r1 = tracker.run(
        fn=step,
        name="manifest_step",
        inputs=m1,
        cache_options=CacheOptions(code_identity="callable_source"),
    )
    assert not r1.is_cache_hit
    assert calls == 1
    assert "manifest_inputs" in r1.run.meta
    assert [item["role"] for item in r1.run.meta["manifest_inputs"]] == [
        "role.a",
        "role.b",
    ]

    # Changing derived_from, scenario, role_class, or meta must NOT bust per-role cache.
    m2 = _make_sample_manifest(
        derived_from_b=(),
        scenario="scen-2",
        role_class_a="summary",
        meta={"region": "dfw"},
    )
    assert m1.digest != m2.digest  # Whole-manifest digest changed due to derived_from
    r2 = tracker.run(
        fn=step,
        name="manifest_step",
        inputs=m2,
        cache_options=CacheOptions(code_identity="callable_source"),
    )
    assert r2.is_cache_hit
    assert r2.run.input_hash == r1.run.input_hash
    assert calls == 1

    # Changing parameters, kind, or digest MUST bust the cache.
    m_param = _make_sample_manifest(params_b={"columns": ["person_id"]})
    r_param = tracker.run(
        fn=step,
        name="manifest_step",
        inputs=m_param,
        cache_options=CacheOptions(code_identity="callable_source"),
    )
    assert not r_param.is_cache_hit
    assert r_param.run.input_hash != r1.run.input_hash
    assert calls == 2

    m_kind = _make_sample_manifest(kind_b="table")
    r_kind = tracker.run(
        fn=step,
        name="manifest_step",
        inputs=m_kind,
        cache_options=CacheOptions(code_identity="callable_source"),
    )
    assert not r_kind.is_cache_hit
    assert r_kind.run.input_hash != r1.run.input_hash
    assert calls == 3

    m_digest = _make_sample_manifest(digest_b="sha256:file:" + ("c" * 64))
    r_digest = tracker.run(
        fn=step,
        name="manifest_step",
        inputs=m_digest,
        cache_options=CacheOptions(code_identity="callable_source"),
    )
    assert not r_digest.is_cache_hit
    assert calls == 4


def test_tracker_run_manifest_select_isolates_unrelated_roles(tmp_path: Path) -> None:
    tracker = Tracker(run_dir=tmp_path / "runs", db_path=tmp_path / "db.duckdb")
    calls = 0

    def step() -> None:
        nonlocal calls
        calls += 1

    m1 = _make_sample_manifest(digest_b="sha256:file:" + ("b" * 64))
    r1 = tracker.run(
        fn=step,
        name="select_step",
        inputs=m1.select(["role.a"]),
        cache_options=CacheOptions(code_identity="callable_source"),
    )
    assert not r1.is_cache_hit
    assert calls == 1

    # Role B changes, but step only bound role.a via manifest.select(["role.a"]).
    m2 = _make_sample_manifest(digest_b="sha256:file:" + ("d" * 64))
    r2 = tracker.run(
        fn=step,
        name="select_step",
        inputs=m2.select(["role.a"]),
        cache_options=CacheOptions(code_identity="callable_source"),
    )
    assert r2.is_cache_hit
    assert r2.run.input_hash == r1.run.input_hash
    assert calls == 1


def test_tracker_run_manifest_entry_and_monolithic_snapshot_binding(
    tmp_path: Path,
) -> None:
    tracker = Tracker(run_dir=tmp_path / "runs", db_path=tmp_path / "db.duckdb")
    raw_file = tmp_path / "raw.txt"
    raw_file.write_text("hello", encoding="utf-8")

    m1 = _make_sample_manifest(derived_from_b=("role.a",))
    observed: list[str] = []

    def consume_entry(skims: ManifestEntry, raw: Path) -> None:
        observed.append(f"{skims.digest}:{raw.read_text(encoding='utf-8')}")

    r1 = tracker.run(
        fn=consume_entry,
        name="entry_step",
        inputs={"skims": m1.entries["role.b"], "raw": raw_file},
        cache_options=CacheOptions(code_identity="callable_source"),
    )
    assert not r1.is_cache_hit
    assert len(observed) == 1

    # Re-running with identical ManifestEntry hits cache.
    r2 = tracker.run(
        fn=consume_entry,
        name="entry_step",
        inputs={"skims": m1.entries["role.b"], "raw": raw_file},
        cache_options=CacheOptions(code_identity="callable_source"),
    )
    assert r2.is_cache_hit
    assert len(observed) == 1

    # Explicitly binding a ManifestEntry with input_binding='paths' fails clearly.
    with pytest.raises(ValueError, match="cannot bind manifest input"):
        tracker.run(
            fn=consume_entry,
            name="entry_step_paths",
            inputs={"skims": m1.entries["role.b"], "raw": raw_file},
            execution_options=ExecutionOptions(input_binding="paths"),
            cache_options=CacheOptions(code_identity="callable_source"),
        )

    # Binding a RealizationManifest as a value in a dict uses manifest.digest (monolithic).
    snapshot_calls = 0

    def snapshot_step(snapshot: RealizationManifest) -> None:
        nonlocal snapshot_calls
        snapshot_calls += 1
        assert snapshot.digest == m1.digest

    s1 = tracker.run(
        fn=snapshot_step,
        name="snapshot_step",
        inputs={"snapshot": m1},
        cache_options=CacheOptions(code_identity="callable_source"),
    )
    assert not s1.is_cache_hit
    assert snapshot_calls == 1

    m_changed_lineage = _make_sample_manifest(derived_from_b=())
    s2 = tracker.run(
        fn=lambda snapshot: None,
        name="snapshot_step",
        inputs={"snapshot": m_changed_lineage},
        cache_options=CacheOptions(code_identity="callable_source"),
    )
    assert not s2.is_cache_hit
    assert s2.run.input_hash != s1.run.input_hash


def test_export_manifest_resolves_mounts_verifies_bundle_and_maps_evicted(
    tmp_path: Path,
) -> None:
    workspace = tmp_path / "ws"
    workspace.mkdir()
    tracker = Tracker(
        run_dir=tmp_path / "runs",
        db_path=tmp_path / "db.duckdb",
        mounts={"workspace": str(workspace)},
    )

    out_path = workspace / "outputs" / "data.txt"
    out_path.parent.mkdir(parents=True, exist_ok=True)

    def produce() -> None:
        out_path.write_text("payload-123", encoding="utf-8")

    result = tracker.run(
        fn=produce,
        name="produce_step",
        output_paths={"data": out_path},
        cache_options=CacheOptions(code_identity="callable_source"),
    )

    # 1. Site-scoped file:// export (default)
    manifest, locations = result.export_manifest(
        role_map={"data": "outputs.data"},
        role_classes={"outputs.data": "checkpoint"},
        scenario="austin/2030",
        current_site="lbnl-lawrencium",
    )
    assert "outputs.data" in manifest.entries
    entry = manifest.entries["outputs.data"]
    assert entry.kind == "file"
    assert entry.role_class == "checkpoint"
    assert entry.digest == f"sha256:file:{file_sha256(out_path)}"
    recs = locations.locations[entry.digest]
    assert len(recs) == 1
    assert recs[0].uri == out_path.resolve().as_uri()
    assert recs[0].site == "lbnl-lawrencium"
    assert recs[0].status == "active"

    report_site = verify_manifest(manifest, locations, current_site="lbnl-lawrencium")
    assert report_site.ok, report_site

    # 2. Bundle-relative export
    manifest_b, locations_b = tracker.export_manifest(
        result.run.id,
        role_map={"data": "outputs.data"},
        bundle_root=workspace,
    )
    recs_b = locations_b.locations[entry.digest]
    assert len(recs_b) == 1
    assert recs_b[0].uri == "outputs/data.txt"
    assert recs_b[0].site == "bundle"

    report_bundle = verify_manifest(manifest_b, locations_b, bundle_root=workspace)
    assert report_bundle.ok, report_bundle

    # 3. Stale/evicted mapping
    assert tracker.db is not None
    stale_path = workspace / "outputs" / "stale.txt"
    stale_path.write_text("old", encoding="utf-8")
    stale_row = ArtifactLocationRow.create(
        digest=entry.digest,
        artifact_id=result.outputs["data"].id,
        site="workspace",
        mount_name="workspace",
        mount_instance_id="",
        uri="workspace://outputs/stale.txt",
        status="stale",
    )
    tracker.db.upsert_artifact_locations([stale_row])

    _, loc_no_evicted = consist_api.export_manifest(
        result.run.id, tracker=tracker, bundle_root=workspace
    )
    assert all(r.status == "active" for r in loc_no_evicted.locations[entry.digest])

    _, loc_with_evicted = consist_api.export_manifest(
        result.run.id,
        tracker=tracker,
        bundle_root=workspace,
        include_evicted=True,
    )
    statuses = {r.uri: r.status for r in loc_with_evicted.locations[entry.digest]}
    assert statuses["outputs/stale.txt"] == "evicted"
    assert statuses["outputs/data.txt"] == "active"


def test_export_manifest_rehashes_or_rejects_non_portable_digests(
    tmp_path: Path,
) -> None:
    workspace = tmp_path / "ws"
    workspace.mkdir()
    tracker = Tracker(
        run_dir=tmp_path / "runs",
        db_path=tmp_path / "db.duckdb",
        hashing_strategy="fast",
        mounts={"workspace": str(workspace)},
    )
    out_path = workspace / "fast_file.bin"

    def write_fast() -> None:
        out_path.write_bytes(b"fast-strategy-bytes")

    result = tracker.run(
        fn=write_fast,
        name="fast_step",
        output_paths={"fast_out": out_path},
        cache_options=CacheOptions(code_identity="callable_source"),
    )
    assert str(result.outputs["fast_out"].digest).startswith("stat_file_v1:")

    with pytest.raises(ValueError, match="non-portable"):
        result.export_manifest(rehash_non_portable=False)

    manifest_out = tmp_path / "out" / "realization.json"
    locations_out = tmp_path / "out" / "realization.locations.json"
    manifest, locations = result.export_manifest(
        rehash_non_portable=True,
        bundle_root=workspace,
        manifest_out=manifest_out,
        locations_out=locations_out,
    )
    exported_digest = manifest.entries["fast_out"].digest
    assert not exported_digest.startswith(_NON_PORTABLE_DIGEST_PREFIXES)
    assert exported_digest == f"sha256:file:{file_sha256(out_path)}"
    assert manifest_out.exists()
    assert locations_out.exists()
    loaded_manifest = RealizationManifest.load(manifest_out)
    loaded_locations = LocationIndex.load(locations_out)
    assert loaded_manifest.digest == manifest.digest
    assert verify_manifest(loaded_manifest, loaded_locations, bundle_root=workspace).ok


def test_top_level_consist_export_manifest_and_empty_member_normalization(
    tmp_path: Path,
) -> None:
    import consist

    workspace = tmp_path / "ws"
    workspace.mkdir()
    tracker = Tracker(
        run_dir=tmp_path / "runs",
        db_path=tmp_path / "db.duckdb",
        mounts={"workspace": str(workspace)},
    )
    out_path = workspace / "empty_member.txt"

    out_path.write_text("hello", encoding="utf-8")

    with tracker.start_run("empty_member_run", "write_out"):
        tracker.log_artifact(out_path, key="data", direction="output", member="")

    manifest, locations = consist.export_manifest(
        "empty_member_run",
        tracker=tracker,
        bundle_root=workspace,
    )
    digest = manifest.entries["data"].digest
    assert "member" not in manifest.entries["data"].parameters
    assert locations.locations[digest][0].member is None


def test_start_run_trace_and_mixed_manifest_inputs(tmp_path: Path) -> None:
    workspace = tmp_path / "ws"
    workspace.mkdir()
    raw_file = workspace / "raw.txt"
    raw_file.write_text("raw-content", encoding="utf-8")

    tracker = Tracker(
        run_dir=tmp_path / "runs",
        db_path=tmp_path / "db.duckdb",
        mounts={"workspace": str(workspace)},
    )
    skims_path = workspace / "skims.bin"
    skims_path.write_bytes(b"skims-v1")
    entry = ManifestEntry(
        kind="file",
        digest=f"sha256:file:{file_sha256(skims_path)}",
    )
    manifest = RealizationManifest(entries={"skims": entry})

    with tracker.start_run("start_manifest_1", "start_model", inputs=manifest):
        assert tracker.current_consist is not None
        assert tracker.current_consist.run.meta["manifest_inputs"][0]["role"] == "skims"

    with tracker.start_run("start_manifest_2", "start_model", inputs=manifest):
        assert tracker.current_consist is not None
        assert tracker.is_cached is True

    with tracker.start_run("start_entry_1", "start_entry_model", inputs=[entry]):
        assert tracker.current_consist is not None
        assert (
            tracker.current_consist.run.meta["manifest_inputs"][0]["kind"]
            == "positional"
        )

    with tracker.trace("trace_manifest_1", inputs=manifest):
        assert tracker.current_consist is not None
        assert tracker.current_consist.run.meta["manifest_inputs"][0]["role"] == "skims"

    with tracker.trace("trace_named_entry", inputs={"skims": entry}):
        assert tracker.current_consist is not None
        assert tracker.current_consist.run.meta["manifest_inputs"][0]["role"] == "skims"

    mixed_calls = 0

    def mixed_step() -> None:
        nonlocal mixed_calls
        mixed_calls += 1

    res1 = tracker.run(
        fn=mixed_step,
        name="mixed_step",
        inputs=[entry, raw_file],
        depends_on=[entry],
        cache_options=CacheOptions(code_identity="callable_source"),
    )
    res2 = tracker.run(
        fn=mixed_step,
        name="mixed_step",
        inputs=[entry, raw_file],
        depends_on=[entry],
        cache_options=CacheOptions(code_identity="callable_source"),
    )
    assert mixed_calls == 1
    assert res1.cache_hit is False
    assert res2.cache_hit is True
