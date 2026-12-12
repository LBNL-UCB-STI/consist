"""Tests for digest registry consolidation, HasConsistArtifact, object drivers, and store guards."""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
from pathlib import Path
from typing import Annotated, Any, Mapping, Optional
from unittest.mock import patch
import uuid

import pytest

import consist
from consist.core.admission import hash_semantics_for_new_artifact
from consist.core.artifacts import _coerce_caller_content_hash
from consist.core.cache import (
    ActiveRunCacheOptions,
    materialize_missing_inputs,
    validate_cached_run_outputs,
)
from consist.core.fs import capture_artifact_witness
from consist.core.identity import IdentityManager
from consist.core.materialize import (
    _portable_artifact_digest,
    _verify_scalar_artifact_digest,
)
from consist.core.run_invocation import (
    infer_parameter_binding_kinds,
    infer_parameter_target_types,
)
from consist.core.tracker import Tracker
from consist.core.tracker_recovery import (
    _artifact_has_portable_content_identity,
    verify_candidate_against_artifact,
)
from consist.digest import (
    DIGEST_DRIVERS,
    Digest,
    compute_digest,
    is_digest_cache_bypassed,
    is_portable_digest_scheme,
    register_digest_driver,
    verify_digest,
)
from consist.location import compute_location_id
from consist.manifest import _canonicalize_entry_digest
from consist.models.artifact import Artifact
import consist.object_drivers as object_drivers
from consist.types import (
    HasConsistArtifact,
    RunCompletionArchivePolicy,
)


def _sha256_hex(label: str) -> str:
    return hashlib.sha256(label.encode("utf-8")).hexdigest()


class _FakePopulation:
    def __init__(self, rows: int) -> None:
        self.rows = rows


@dataclass(frozen=True)
class _FakeSnapshot:
    store_path: Path
    member: str
    digest_value: str

    def to_consist_artifact(self) -> dict[str, Any]:
        return {
            "path": self.store_path,
            "driver": "fake_store",
            "member": self.member,
            "digest": self.digest_value,
            "meta": {"delta": self.member},
        }


@dataclass(frozen=True)
class _FakeUriSnapshot:
    uri: str
    member: str
    digest_value: str

    def to_consist_artifact(self) -> dict[str, Any]:
        return {
            "uri": self.uri,
            "driver": "fake_store",
            "member": self.member,
            "digest": self.digest_value,
            "meta": {"remote": True},
        }


class _FakeStoreDriver:
    name: str = "fake_store"
    protocol_version: int = 1
    storage_kind: str = "store"
    digest_schemes: tuple[str, ...] = ("fake_store_v1:sha256",)
    supported_types: tuple[type[Any], ...] = (_FakePopulation, _FakeSnapshot)

    def __init__(self) -> None:
        self.digest_calls: list[tuple[Path | str, str | None, bool]] = []
        self.load_calls: list[
            tuple[Path | str | Mapping[str, Any], str | None, Any]
        ] = []

    def load(
        self,
        path: Path | str | Mapping[str, Any],
        *,
        member: str | None = None,
        target_type: Any = None,
        columns: dict[str, list[str]] | None = None,
    ) -> _FakePopulation | _FakeSnapshot:
        del columns
        self.load_calls.append((path, member, target_type))
        digest_val = f"fake_store_v1:sha256:{_sha256_hex(member or 'default')}"
        if target_type is _FakeSnapshot:
            return _FakeSnapshot(Path(str(path)), member or "default", digest_val)
        return _FakePopulation(rows=42)

    def digest(
        self,
        path: Path | str,
        *,
        member: str | None = None,
        verify: bool = False,
    ) -> str:
        self.digest_calls.append((path, member, verify))
        manifest_file = Path(path) / "members" / f"{member or 'default'}.digest"
        if manifest_file.exists():
            return manifest_file.read_text(encoding="utf-8").strip()
        return f"fake_store_v1:sha256:{_sha256_hex(member or 'default')}"


@pytest.fixture
def isolated_driver_registries():
    """Snapshot and restore digest/object driver registries around tests."""
    with object_drivers.isolated_driver_registries():
        yield


def test_digest_registry_consolidation_and_portability_parity(
    isolated_driver_registries, tmp_path: Path
) -> None:
    scheme_portable = "test_portable_v1:sha256"
    scheme_local = "test_local_v1:sha256"
    expected_hex = _sha256_hex("payload")
    bypass_states: list[bool] = []

    def _portable_fn(path: Path | None, member: str | None, options: Any) -> Digest:
        del path, member, options
        bypass_states.append(is_digest_cache_bypassed())
        return Digest(scheme_portable, expected_hex)

    def _local_fn(path: Path | None, member: str | None, options: Any) -> Digest:
        del path, member, options
        return Digest(scheme_local, expected_hex)

    register_digest_driver(scheme_portable, _portable_fn, portable=True)
    register_digest_driver(scheme_local, _local_fn, portable=False)

    with pytest.raises(ValueError, match="already registered"):
        register_digest_driver(scheme_portable, _portable_fn)
    register_digest_driver(scheme_portable, _portable_fn, overwrite=True)

    assert scheme_portable in DIGEST_DRIVERS
    assert is_portable_digest_scheme(scheme_portable) is True
    assert is_portable_digest_scheme(scheme_local) is False
    assert is_portable_digest_scheme("unregistered_scheme_v1:sha256") is False

    # compute_digest vs verify_digest bypass delegation
    dummy_file = tmp_path / "dummy.txt"
    dummy_file.write_text("hi", encoding="utf-8")
    assert compute_digest(dummy_file, driver=scheme_portable) == Digest(
        scheme_portable, expected_hex
    )
    assert verify_digest(dummy_file, f"{scheme_portable}:{expected_hex}") is True
    assert bypass_states == [False, True]

    # _coerce_caller_content_hash & _trusted_input_digest_reason alignment
    unregistered_token = f"unregistered_v1:sha256:{expected_hex}"
    coerced_unreg, raw_unreg = _coerce_caller_content_hash(unregistered_token)
    assert coerced_unreg is not None
    assert coerced_unreg.scheme == "caller_supplied_v1:sha256"
    assert raw_unreg == unregistered_token

    portable_token = f"{scheme_portable}:{expected_hex}"
    coerced_port, raw_port = _coerce_caller_content_hash(portable_token)
    assert coerced_port == Digest(scheme_portable, expected_hex)
    assert raw_port is None

    art_portable = Artifact(
        key="p",
        uri="workspace://p",
        driver="custom",
        digest=Digest(scheme_portable, expected_hex),
    )
    art_local = Artifact(
        key="l",
        uri="workspace://l",
        driver="custom",
        digest=Digest(scheme_local, expected_hex),
    )
    art_unreg = Artifact(
        key="u",
        uri="workspace://u",
        driver="custom",
        digest=Digest("unregistered_v1:sha256", expected_hex),
    )

    assert IdentityManager._trusted_input_digest_reason(art_portable) == (
        Digest(scheme_portable, expected_hex),
        None,
    )
    assert IdentityManager._trusted_input_digest_reason(art_local) == (
        None,
        "weak_observation",
    )
    assert IdentityManager._trusted_input_digest_reason(art_unreg) == (
        None,
        "weak_observation",
    )

    # Manifest canonicalization parity
    assert _canonicalize_entry_digest(portable_token) == portable_token
    with pytest.raises(ValueError, match="Non-portable local digest scheme"):
        _canonicalize_entry_digest(f"{scheme_local}:{expected_hex}")

    # Location ID parity: portable uses digest-only token; non-portable includes id:
    aid = uuid.uuid4()
    loc_port_1 = compute_location_id(
        artifact_id=aid,
        digest=portable_token,
        site="workspace",
        mount_name="workspace",
        mount_instance_id="m1",
        uri="workspace://p",
    )
    loc_port_2 = compute_location_id(
        artifact_id=uuid.uuid4(),
        digest=portable_token,
        site="workspace",
        mount_name="workspace",
        mount_instance_id="m1",
        uri="workspace://p",
    )
    assert loc_port_1 == loc_port_2

    loc_local_1 = compute_location_id(
        artifact_id=aid,
        digest=f"{scheme_local}:{expected_hex}",
        site="workspace",
        mount_name="workspace",
        mount_instance_id="m1",
        uri="workspace://l",
    )
    loc_local_2 = compute_location_id(
        artifact_id=uuid.uuid4(),
        digest=f"{scheme_local}:{expected_hex}",
        site="workspace",
        mount_name="workspace",
        mount_instance_id="m1",
        uri="workspace://l",
    )
    assert loc_local_1 != loc_local_2

    # Recovery & materialize parity
    assert _artifact_has_portable_content_identity(art_portable) is True
    assert _artifact_has_portable_content_identity(art_local) is False
    assert (
        _verify_scalar_artifact_digest(dummy_file, art_local, art_local.digest) is False
    )
    tracker_stub = type(
        "T", (), {"identity": type("I", (), {"hashing_strategy": "full"})()}
    )()
    assert _portable_artifact_digest(tracker_stub, art_local) is None
    assert _portable_artifact_digest(tracker_stub, art_portable) == art_portable.digest


def test_lazy_entrypoint_loading_isolation_and_annotation_invalidation(
    isolated_driver_registries, tmp_path: Path
) -> None:
    object_drivers._ENTRY_POINTS_LOADED = False
    driver_instance = _FakeStoreDriver()

    class _BadEP:
        name = "broken_plugin"

        def load(self) -> Any:
            raise ImportError("missing optional C extension")

    class _WrongVersionDriver:
        name = "future_driver"
        protocol_version = 99
        storage_kind = "store"
        digest_schemes = ("future_v99:sha256",)
        supported_types = ()

        def load(
            self,
            path: Any,
            *,
            member: str | None = None,
            target_type: Any = None,
            **kwargs: Any,
        ) -> Any:
            return None

        def digest(
            self, path: Any, *, member: str | None = None, verify: bool = False
        ) -> str:
            return ""

    class _WrongVersionEP:
        name = "future_plugin"

        def load(self) -> Any:
            return _WrongVersionDriver()

    class _GoodEP:
        name = "fake_store"

        def load(self) -> Any:
            return driver_instance

    def _step(
        pop: _FakePopulation,
        snap: Optional[_FakeSnapshot],
        ann: Annotated[_FakePopulation, "meta"],
    ) -> None:
        del pop, snap, ann

    # Before plugin load, annotations are unclassified
    assert infer_parameter_binding_kinds(_step) == {}
    assert infer_parameter_target_types(_step) == {}

    object_drivers._ENTRY_POINTS_LOADED = False
    with patch(
        "importlib.metadata.entry_points",
        return_value=[_BadEP(), _WrongVersionEP(), _GoodEP()],
    ):
        # Trigger lazy load via is_portable_digest_scheme in a fresh state
        assert is_portable_digest_scheme("fake_store_v1:sha256") is True

    assert object_drivers.get_object_driver("fake_store") is driver_instance
    assert object_drivers.get_object_driver("future_driver") is None

    # _PARAM_BINDING_CACHE must invalidate now that fake_store registered supported_types
    assert infer_parameter_binding_kinds(_step) == {
        "pop": "loaded",
        "snap": "loaded",
        "ann": "loaded",
    }
    assert infer_parameter_target_types(_step) == {
        "pop": _FakePopulation,
        "snap": _FakeSnapshot,
        "ann": _FakePopulation,
    }

    # Unregistered driver gives a clear error on disk load
    missing_art = Artifact(
        key="x",
        uri=str(tmp_path / "x"),
        driver="nonexistent_store_driver",
    )
    missing_art = missing_art.with_abs_path(str(tmp_path / "x"))
    (tmp_path / "x").mkdir()
    with pytest.raises(ValueError, match="consist.drivers"):
        consist.load(missing_art)


def test_has_consist_artifact_inputs_outputs_and_binding(
    isolated_driver_registries, tmp_path: Path
) -> None:
    driver = _FakeStoreDriver()
    object_drivers.register_object_driver(driver)

    store_dir = tmp_path / "store"
    (store_dir / "members").mkdir(parents=True)
    d1 = f"fake_store_v1:sha256:{_sha256_hex('m1')}"
    d2 = f"fake_store_v1:sha256:{_sha256_hex('m2')}"
    (store_dir / "members" / "m1.digest").write_text(d1, encoding="utf-8")
    (store_dir / "members" / "m2.digest").write_text(d2, encoding="utf-8")

    tracker = Tracker(
        run_dir=tmp_path / "runs",
        db_path=tmp_path / "prov.duckdb",
        mounts={"store": str(store_dir)},
    )

    snap_in = _FakeSnapshot(store_dir, "m1", d1)
    assert isinstance(snap_in, HasConsistArtifact)

    seen: list[tuple[Any, Any]] = []

    def producer(pop: _FakePopulation, snap: _FakeSnapshot) -> _FakeSnapshot:
        seen.append((pop, snap))
        return _FakeSnapshot(store_dir, "m2", d2)

    res = tracker.run(
        fn=producer,
        name="produce_step",
        inputs={"pop": snap_in, "snap": snap_in},
        outputs=["out_snap"],
    )

    assert len(seen) == 1
    assert isinstance(seen[0][0], _FakePopulation)
    assert isinstance(seen[0][1], _FakeSnapshot)
    assert driver.load_calls[0][2] is _FakePopulation
    assert driver.load_calls[1][2] is _FakeSnapshot

    out_art = res.outputs["out_snap"]
    assert out_art.uri == "store://."
    assert out_art.driver == "fake_store"
    assert out_art.member == "m2"
    assert out_art.digest == Digest.parse(d2)
    assert out_art.meta["storage_kind"] == "store"
    assert out_art.meta["hash_semantics"]["source"] == "store_driver"
    assert out_art.meta["hash_semantics"]["digest_contract"] == "fake_store_v1:sha256"

    # Output inference without explicit outputs=[...]
    def inferred_step() -> _FakeSnapshot:
        return _FakeSnapshot(store_dir, "m2", d2)

    inferred_res = tracker.run(fn=inferred_step, name="inferred_step")
    assert "inferred_step" in inferred_res.outputs
    assert inferred_res.outputs["inferred_step"].meta["storage_kind"] == "store"

    # URI-only HasConsistArtifact (e.g. remote s3:// handle)
    d_remote = f"fake_store_v1:sha256:{_sha256_hex('m_remote')}"
    uri_snap = _FakeUriSnapshot("s3://my-bucket/popdelta", "m_remote", d_remote)
    uri_art = tracker.artifacts.create_artifact(
        uri_snap, key="remote_pop", direction="input"
    )
    assert uri_art.uri == "s3://my-bucket/popdelta"
    assert uri_art.meta["storage_kind"] == "store"
    loaded_remote = consist.load(uri_art, tracker=tracker)
    assert isinstance(loaded_remote, _FakePopulation)
    assert driver.load_calls[-1][0] == "s3://my-bucket/popdelta"

    # Store input reuse requires digest match (forked/recreated store at same path must not reuse)
    d1_new = f"fake_store_v1:sha256:{_sha256_hex('m1_recreated')}"
    (store_dir / "members" / "m1.digest").write_text(d1_new, encoding="utf-8")
    snap_recreated = _FakeSnapshot(store_dir, "m1", d1_new)
    reused_art = tracker.artifacts.create_artifact(
        snap_in, key="pop", direction="input"
    )
    new_art = tracker.artifacts.create_artifact(
        snap_recreated, key="pop", direction="input"
    )
    assert new_art.id != reused_art.id
    assert new_art.digest == Digest.parse(d1_new)


def test_store_cache_hit_validation_and_shared_store_non_invalidation(
    isolated_driver_registries, tmp_path: Path
) -> None:
    driver = _FakeStoreDriver()
    object_drivers.register_object_driver(driver)

    store_dir = tmp_path / "store"
    (store_dir / "members").mkdir(parents=True)
    d1 = f"fake_store_v1:sha256:{_sha256_hex('m1')}"
    d2 = f"fake_store_v1:sha256:{_sha256_hex('m2')}"
    (store_dir / "members" / "m1.digest").write_text(d1, encoding="utf-8")
    (store_dir / "members" / "m2.digest").write_text(d2, encoding="utf-8")

    tracker = Tracker(run_dir=tmp_path / "runs", db_path=tmp_path / "prov.duckdb")
    calls = {"n": 0}

    def step_a() -> _FakeSnapshot:
        calls["n"] += 1
        return _FakeSnapshot(store_dir, "m1", d1)

    res1 = tracker.run(fn=step_a, name="step_a", outputs=["snap"])
    assert calls["n"] == 1
    assert not res1.run.meta.get("cache_hit")

    # Commit another member into the same store directory (modifies store_dir contents/mtime)
    (store_dir / "members" / "m2_extra.parquet").write_bytes(b"new-delta-bytes")

    # Cache hit under "lazy" must still succeed and NOT be invalidated by m2_extra.parquet
    res2 = tracker.run(
        fn=step_a,
        name="step_a",
        outputs=["snap"],
        cache_options=consist.CacheOptions(validate_cached_outputs="lazy"),
    )
    assert calls["n"] == 1
    assert res2.run.meta.get("cache_hit") is True

    # Mutate m1's manifest digest -> even under "lazy", validate_cached_run_outputs returns False
    d1_corrupt = f"fake_store_v1:sha256:{_sha256_hex('m1_mutated')}"
    (store_dir / "members" / "m1.digest").write_text(d1_corrupt, encoding="utf-8")

    assert (
        validate_cached_run_outputs(
            tracker=tracker,
            run=res1.run,
            options=ActiveRunCacheOptions(validate_cached_outputs="lazy"),
        )
        is False
    )

    # Re-running under "lazy" detects the mismatch and re-executes
    res3 = tracker.run(
        fn=step_a,
        name="step_a",
        outputs=["snap"],
        cache_options=consist.CacheOptions(validate_cached_outputs="lazy"),
    )
    assert calls["n"] == 2
    assert not res3.run.meta.get("cache_hit")


def test_store_guards_at_witness_recovery_hydration_archive_and_evict(
    isolated_driver_registries, tmp_path: Path
) -> None:
    driver = _FakeStoreDriver()
    object_drivers.register_object_driver(driver)

    store_dir = tmp_path / "store"
    (store_dir / "members").mkdir(parents=True)
    d1 = f"fake_store_v1:sha256:{_sha256_hex('m1')}"
    (store_dir / "members" / "m1.digest").write_text(d1, encoding="utf-8")

    tracker = Tracker(run_dir=tmp_path / "runs", db_path=tmp_path / "prov.duckdb")
    snap = _FakeSnapshot(store_dir, "m1", d1)

    with tracker.start_run("guard_run", model="test_model", outputs=["snap"]) as ctx:
        art = tracker.log_artifact(snap, key="snap", direction="output")
        assert ctx is not None

    # 1. Witness capture returns None for store artifacts (never runs DirTreeStat)
    assert capture_artifact_witness(store_dir, art) is None

    # 2. hash_semantics never stamps directory heuristics
    sem = hash_semantics_for_new_artifact(
        path=store_dir,
        hashing_strategy="fast",
        source="computed",
        digest=art.digest,
        storage_kind="store",
    )
    assert sem["kind"] == "store"
    assert sem["source"] == "store_driver"

    # 3. verify_candidate_against_artifact uses explicit store branch
    driver.digest_calls.clear()
    assert (
        verify_candidate_against_artifact(store_dir, art, verify_digest_content=False)
        is True
    )
    assert driver.digest_calls[-1][2] is False
    assert (
        verify_candidate_against_artifact(store_dir, art, verify_digest_content=True)
        is True
    )
    assert driver.digest_calls[-1][2] is True

    # 4. RunCompletionArchivePolicy skips store outputs without failing missing_recovery_keys
    archive_root = tmp_path / "archive"
    archive_root.mkdir()

    def store_step() -> _FakeSnapshot:
        return _FakeSnapshot(store_dir, "m1", d1)

    archived_res = tracker.run(
        fn=store_step,
        name="store_archive_step",
        outputs=["snap"],
        output_policy=consist.OutputPolicyOptions(
            run_completion_archive=RunCompletionArchivePolicy(archive_root=archive_root)
        ),
    )
    assert archived_res.outputs["snap"].meta["storage_kind"] == "store"

    # 5. Direct archive_artifact and evict_artifact reject store artifacts
    with pytest.raises(ValueError, match="store"):
        tracker._archive_service.archive_artifact(art, archive_root)
    with pytest.raises(ValueError, match="store"):
        tracker._archive_service.evict_artifact(art)

    # 6. materialize_missing_inputs skips store artifacts
    with tracker.start_run("consumer_run", model="test_model", inputs=[art]):
        materialize_missing_inputs(
            tracker=tracker,
            options=ActiveRunCacheOptions(cache_hydration="inputs-missing"),
        )


def test_list_form_has_consist_artifact_in_inputs_and_depends_on(
    isolated_driver_registries, tmp_path: Path
) -> None:
    driver = _FakeStoreDriver()
    object_drivers.register_object_driver(driver)

    store_dir = tmp_path / "store"
    (store_dir / "members").mkdir(parents=True)
    d1 = f"fake_store_v1:sha256:{_sha256_hex('m1')}"
    (store_dir / "members" / "m1.digest").write_text(d1, encoding="utf-8")

    snap_in = _FakeSnapshot(store_dir, "m1", d1)
    tracker = Tracker(run_dir=tmp_path / "runs", db_path=tmp_path / "prov.duckdb")

    def step_inputs() -> dict[str, Any]:
        return {"out": _FakeSnapshot(store_dir, "m1", d1)}

    res_inputs = tracker.run(
        fn=step_inputs,
        name="step_list_inputs",
        inputs=[snap_in],
        outputs=["out"],
    )
    inputs_artifacts = tracker.get_artifacts_for_run(res_inputs.run.id).inputs
    assert len(inputs_artifacts) == 1
    in_art = next(iter(inputs_artifacts.values()))
    assert in_art.driver == "fake_store"
    assert in_art.member == "m1"

    res_depends = tracker.run(
        fn=step_inputs,
        name="step_list_depends_on",
        depends_on=[snap_in],
        outputs=["out"],
    )
    depends_artifacts = tracker.get_artifacts_for_run(res_depends.run.id).inputs
    assert len(depends_artifacts) == 1
    dep_art = next(iter(depends_artifacts.values()))
    assert dep_art.driver == "fake_store"
    assert dep_art.member == "m1"


def test_cache_hit_outputs_all_hydration_skips_store_outputs(
    isolated_driver_registries, tmp_path: Path
) -> None:
    driver = _FakeStoreDriver()
    object_drivers.register_object_driver(driver)

    store_dir = tmp_path / "store"
    (store_dir / "members").mkdir(parents=True)
    d1 = f"fake_store_v1:sha256:{_sha256_hex('m1')}"
    (store_dir / "members" / "m1.digest").write_text(d1, encoding="utf-8")

    tracker = Tracker(run_dir=tmp_path / "runs", db_path=tmp_path / "prov.duckdb")
    txt = tmp_path / "runs" / "regular.txt"
    txt.parent.mkdir(parents=True, exist_ok=True)
    txt.write_text("hello", encoding="utf-8")

    with tracker.start_run(
        "mixed_step_1",
        model="mixed_step",
        cache_mode="overwrite",
    ) as t1:
        t1.log_artifact(txt, key="regular", direction="output")
        t1.log_artifact(
            _FakeSnapshot(store_dir, "m1", d1), key="snap", direction="output"
        )

    hydrate_dir = tmp_path / "runs" / "hydrated_out"
    with tracker.start_run(
        "mixed_step_hit",
        model="mixed_step",
        cache_mode="reuse",
        cache_hydration="outputs-all",
        materialize_cached_outputs_dir=hydrate_dir,
    ) as t2:
        assert t2.is_cached
        assert t2.current_consist is not None
        hydrated_keys = {art.key for art in t2.current_consist.outputs}
        assert hydrated_keys == {"regular", "snap"}
    assert (hydrate_dir / "regular.txt").exists()
    assert not (hydrate_dir / "store").exists()


def test_validate_cached_run_outputs_remote_uri_store_artifact(
    isolated_driver_registries, tmp_path: Path
) -> None:
    driver = _FakeStoreDriver()
    object_drivers.register_object_driver(driver)

    tracker = Tracker(run_dir=tmp_path / "runs", db_path=tmp_path / "prov.duckdb")
    remote_digest = f"fake_store_v1:sha256:{_sha256_hex('remote_m1')}"
    remote_snap = _FakeUriSnapshot("s3://bucket/stores/remote", "m1", remote_digest)

    def produce_remote() -> _FakeUriSnapshot:
        return remote_snap

    res1 = tracker.run(
        fn=produce_remote,
        name="remote_store_step",
        outputs=["snap"],
    )
    assert (
        validate_cached_run_outputs(
            tracker=tracker,
            run=res1.run,
            options=ActiveRunCacheOptions(validate_cached_outputs="eager"),
        )
        is True
    )
    assert (
        validate_cached_run_outputs(
            tracker=tracker,
            run=res1.run,
            options=ActiveRunCacheOptions(validate_cached_outputs="lazy"),
        )
        is True
    )


def test_declared_output_artifact_spec_with_store_driver_not_stamped_directory_artifact(
    isolated_driver_registries, tmp_path: Path
) -> None:
    driver = _FakeStoreDriver()
    object_drivers.register_object_driver(driver)

    store_dir = tmp_path / "store_declared"
    (store_dir / "members").mkdir(parents=True)
    d1 = f"fake_store_v1:sha256:{_sha256_hex('m1')}"
    (store_dir / "members" / "m1.digest").write_text(d1, encoding="utf-8")

    tracker = Tracker(run_dir=tmp_path / "runs", db_path=tmp_path / "prov.duckdb")

    def declared_step() -> None:
        return None

    res = tracker.run(
        fn=declared_step,
        name="declared_store_step",
        output_paths={
            "snap": consist.OutputArtifactSpec(
                path=store_dir,
                driver="fake_store",
                meta={"member": "m1"},
            )
        },
        output_policy=consist.OutputPolicyOptions(output_missing="error"),
    )
    snap_art = res.outputs["snap"]
    assert snap_art.meta.get("storage_kind") == "store"
    assert snap_art.meta.get("directory_artifact") is not True


def test_unmounted_local_mount_vs_remote_uri_in_validation_and_load(
    isolated_driver_registries, tmp_path: Path
) -> None:
    driver = _FakeStoreDriver()
    object_drivers.register_object_driver(driver)

    store_dir = tmp_path / "mounted_store"
    (store_dir / "members").mkdir(parents=True)
    digest_val = f"fake_store_v1:sha256:{_sha256_hex('2010')}"
    (store_dir / "members" / "2010.digest").write_text(digest_val, encoding="utf-8")

    # 1. Mounted local store -> validate_cached_run_outputs succeeds; unmounting fails validation.
    tracker_mounted = Tracker(
        run_dir=tmp_path / "runs",
        db_path=str(tmp_path / "db.duckdb"),
        mounts={"popdelta": str(store_dir)},
    )
    with tracker_mounted.start_run("prod_mount", model="test_model"):
        tracker_mounted.log_artifact(
            store_dir / "sub",
            key="snap",
            driver="fake_store",
            member="2010",
            digest=Digest.parse(digest_val),
        )
    # Create the subdir on disk so mounted validation passes
    ((store_dir / "sub") / "members").mkdir(parents=True)
    ((store_dir / "sub") / "members" / "2010.digest").write_text(
        digest_val, encoding="utf-8"
    )
    run_obj = tracker_mounted.get_run("prod_mount")
    assert run_obj is not None
    assert validate_cached_run_outputs(
        tracker=tracker_mounted,
        run=run_obj,
        options=ActiveRunCacheOptions(validate_cached_outputs="lazy"),
    )

    tracker_unmounted = Tracker(
        run_dir=tmp_path / "runs",
        db_path=str(tmp_path / "db.duckdb"),
        mounts={},
    )
    unmounted_art = Artifact(
        id=uuid.uuid4(),
        key="snap_unmounted",
        uri="popdelta://.",
        driver="fake_store",
        member="2010",
        digest=Digest.parse(digest_val),
        meta={"storage_kind": "store", "mount_scheme": "popdelta"},
    )
    # Unmounted local mount must NOT be passed raw to driver.load
    with pytest.raises(FileNotFoundError):
        consist.load(unmounted_art, tracker=tracker_unmounted)
    assert driver.load_calls == []

    # file:// missing path must also NOT be passed raw to driver.load
    file_art = Artifact(
        id=uuid.uuid4(),
        key="snap_file",
        uri=f"file://{tmp_path / 'does_not_exist'}",
        driver="fake_store",
        member="2010",
        digest=Digest.parse(digest_val),
        meta={"storage_kind": "store"},
    )
    with pytest.raises(FileNotFoundError):
        consist.load(file_art, tracker=tracker_unmounted)
    assert driver.load_calls == []

    # Real remote URI (s3://...) is treated as remote in consist.load
    remote_art = Artifact(
        id=uuid.uuid4(),
        key="snap_s3",
        uri="s3://my-bucket/popdelta-store",
        driver="fake_store",
        member="2010",
        digest=Digest.parse(digest_val),
        meta={"storage_kind": "store"},
    )
    loaded = consist.load(remote_art, tracker=tracker_unmounted)
    assert isinstance(loaded, _FakePopulation)
    assert driver.load_calls[-1][0] == "s3://my-bucket/popdelta-store"


def test_has_consist_artifact_non_store_file_wrapper_not_forced_to_store(
    tmp_path: Path,
) -> None:
    csv_path = tmp_path / "table.csv"
    csv_path.write_text("a,b\n1,2\n", encoding="utf-8")

    @dataclass(frozen=True)
    class _CsvWrapper:
        path: Path

        def to_consist_artifact(self) -> dict[str, Any]:
            return {"path": self.path, "driver": "csv"}

    tracker = Tracker(run_dir=tmp_path / "runs", db_path=str(tmp_path / "db.duckdb"))
    with tracker.start_run("csv_wrapper_run", model="test_model"):
        art = tracker.log_artifact(_CsvWrapper(csv_path), key="tbl", direction="output")

    assert art.meta.get("storage_kind") is None
    assert object_drivers.is_store_artifact(art) is False


def test_cache_hit_output_logging_demotes_on_divergent_member_or_has_consist_artifact(
    isolated_driver_registries, tmp_path: Path
) -> None:
    driver = _FakeStoreDriver()
    object_drivers.register_object_driver(driver)

    store_a = tmp_path / "store_a"
    store_b = tmp_path / "store_b"
    store_a.mkdir()
    store_b.mkdir()
    digest_2010 = f"fake_store_v1:sha256:{_sha256_hex('2010')}"
    digest_2011 = f"fake_store_v1:sha256:{_sha256_hex('2011')}"

    @dataclass(frozen=True)
    class _KeyedSnap:
        store_path: Path
        member: str
        digest_value: str

        def to_consist_artifact(self) -> dict[str, Any]:
            return {
                "key": "snap",
                "path": self.store_path,
                "driver": "fake_store",
                "member": self.member,
                "digest": self.digest_value,
            }

    tracker = Tracker(run_dir=tmp_path / "runs", db_path=str(tmp_path / "db.duckdb"))

    # 1. Matching HasConsistArtifact (with descriptor key) preserves cache hit
    with tracker.start_run("prod_ok", model="test_model", config={"v": 1}):
        cached_art = tracker.log_artifact(
            _KeyedSnap(store_a, "2010", digest_2010), direction="output"
        )
    with tracker.start_run("hit_ok", model="test_model", config={"v": 1}):
        assert tracker.is_cached is True
        relogged = tracker.log_artifact(
            _KeyedSnap(store_a, "2010", digest_2010), direction="output"
        )
        assert relogged.id == cached_art.id
        assert tracker.is_cached is True

    # 2. Divergent HasConsistArtifact member demotes cache hit
    with tracker.start_run("prod_m", model="test_model", config={"v": 2}):
        tracker.log_artifact(
            _KeyedSnap(store_a, "2010", digest_2010), direction="output"
        )
    with tracker.start_run("hit_bad_member", model="test_model", config={"v": 2}):
        assert tracker.is_cached is True
        tracker.log_artifact(
            _KeyedSnap(store_a, "2011", digest_2010), direction="output"
        )
        assert tracker.is_cached is False

    # 3. Divergent HasConsistArtifact path demotes cache hit
    with tracker.start_run("prod_p", model="test_model", config={"v": 3}):
        tracker.log_artifact(
            _KeyedSnap(store_a, "2010", digest_2010), direction="output"
        )
    with tracker.start_run("hit_bad_path", model="test_model", config={"v": 3}):
        assert tracker.is_cached is True
        tracker.log_artifact(
            _KeyedSnap(store_b, "2010", digest_2010), direction="output"
        )
        assert tracker.is_cached is False

    # 4. Divergent HasConsistArtifact digest demotes cache hit
    with tracker.start_run("prod_d", model="test_model", config={"v": 4}):
        tracker.log_artifact(
            _KeyedSnap(store_a, "2010", digest_2010), direction="output"
        )
    with tracker.start_run("hit_bad_digest", model="test_model", config={"v": 4}):
        assert tracker.is_cached is True
        tracker.log_artifact(
            _KeyedSnap(store_a, "2010", digest_2011), direction="output"
        )
        assert tracker.is_cached is False

    # 5. Artifact with same URI but different member demotes cache hit
    with tracker.start_run("prod_a", model="test_model", config={"v": 5}):
        cached_a = tracker.log_artifact(
            _KeyedSnap(store_a, "2010", digest_2010), direction="output"
        )
    with tracker.start_run("hit_bad_art_member", model="test_model", config={"v": 5}):
        assert tracker.is_cached is True
        other_member_art = Artifact(
            id=uuid.uuid4(),
            key="snap",
            uri=cached_a.uri,
            driver="fake_store",
            member="2011",
            digest=Digest.parse(digest_2010),
        )
        tracker.log_artifact(other_member_art, key="snap", direction="output")
        assert tracker.is_cached is False


def test_stringified_type_checking_annotations_resolve_object_driver_types(
    isolated_driver_registries,
) -> None:
    driver = _FakeStoreDriver()
    object_drivers.register_object_driver(driver)

    def _string_annotated_step(
        pop: "_FakePopulation",
        snap: "Optional[_FakeSnapshot]",
        count: "int",
    ) -> None:
        del pop, snap, count

    assert infer_parameter_binding_kinds(_string_annotated_step) == {
        "pop": "loaded",
        "snap": "loaded",
    }
    assert infer_parameter_target_types(_string_annotated_step) == {
        "pop": _FakePopulation,
        "snap": _FakeSnapshot,
    }


def test_scenario_seed_artifact_register_input_false_with_has_consist_artifact(
    isolated_driver_registries, tmp_path: Path
) -> None:
    driver = _FakeStoreDriver()
    object_drivers.register_object_driver(driver)

    store_dir = tmp_path / "seed_store"
    store_dir.mkdir()
    snap = _FakeSnapshot(
        store_dir, "2010", f"fake_store_v1:sha256:{_sha256_hex('2010')}"
    )

    tracker = Tracker(run_dir=tmp_path / "runs", db_path=str(tmp_path / "db.duckdb"))
    with tracker.scenario("seed_scen") as sc:
        seeded = sc.seed_artifact("pop_seed", snap, register_input=False)
        assert seeded.key == "pop_seed"
        assert seeded.driver == "fake_store"
        assert seeded.member == "2010"
        assert sc.coupler.get("pop_seed") is not None


def test_list_form_has_consist_artifact_distinct_member_keys_and_uri_sanitization(
    isolated_driver_registries, tmp_path: Path
) -> None:
    driver = _FakeStoreDriver()
    object_drivers.register_object_driver(driver)

    store_dir = tmp_path / "store"
    store_dir.mkdir()

    calls = 0

    @dataclass
    class _CountingSnap:
        store_path: Path
        member: str
        digest_value: str

        def to_consist_artifact(self) -> dict[str, Any]:
            nonlocal calls
            calls += 1
            return {
                "path": self.store_path,
                "driver": "fake_store",
                "member": self.member,
                "digest": self.digest_value,
            }

    snap_2010 = _CountingSnap(
        store_dir, "2010", f"fake_store_v1:sha256:{_sha256_hex('2010')}"
    )
    snap_2011 = _CountingSnap(
        store_dir, "2011", f"fake_store_v1:sha256:{_sha256_hex('2011')}"
    )
    dot_uri_snap = _FakeUriSnapshot(
        "popdelta://.", "2010", f"fake_store_v1:sha256:{_sha256_hex('2010')}"
    )

    tracker = Tracker(run_dir=tmp_path / "runs", db_path=str(tmp_path / "db.duckdb"))
    with tracker.start_run(
        "multi_member_inputs",
        model="test_model",
        inputs=[snap_2010, snap_2011, dot_uri_snap],
    ) as active:
        assert active.current_consist is not None
        input_keys = [art.key for art in active.current_consist.inputs]

    assert calls == 2
    assert input_keys == ["store_2010", "store_2011", "popdelta_2010"]


def test_verify_manifest_and_admission_support_store_artifacts(
    isolated_driver_registries, tmp_path: Path
) -> None:
    from consist.core.admission import _parse_admission_digest
    from consist.manifest import (
        ByteLocationRecord,
        LocationIndex,
        ManifestEntry,
        RealizationManifest,
        verify_manifest,
    )

    driver = _FakeStoreDriver()
    object_drivers.register_object_driver(driver)

    store_dir = tmp_path / "store"
    (store_dir / "members").mkdir(parents=True)
    digest_val = f"fake_store_v1:sha256:{_sha256_hex('2010')}"
    (store_dir / "members" / "2010.digest").write_text(digest_val, encoding="utf-8")

    # Admission accepts registered portable store scheme
    parsed = _parse_admission_digest(digest_val)
    assert parsed.scheme == "fake_store_v1:sha256"

    manifest = RealizationManifest(
        entries={
            "snap": ManifestEntry(
                kind="fake_store",
                digest=digest_val,
                parameters={"member": "2010"},
            )
        }
    )
    locations = LocationIndex.from_records(
        [
            ByteLocationRecord(
                digest=digest_val,
                uri=f"file://{store_dir}",
                site="local",
                member="2010",
            )
        ]
    )
    report = verify_manifest(manifest, locations)
    assert report.ok is True
    assert report.failed_roles == ()
    assert "snap" in report.checked_roles


def test_load_with_object_driver_rejects_unknown_caller_kwargs(
    isolated_driver_registries, tmp_path: Path
) -> None:
    driver = _FakeStoreDriver()
    object_drivers.register_object_driver(driver)

    with pytest.raises(TypeError, match="unexpected keyword argument"):
        object_drivers.load_with_object_driver(
            driver,
            tmp_path,
            member="2010",
            target_type=_FakePopulation,
            bogus_user_arg=True,
        )


def test_atomic_register_object_driver_overwrite_and_custom_non_builtin_blocking(
    isolated_driver_registries,
) -> None:
    class _OtherType:
        pass

    class _CollidingDriver:
        name = "colliding"
        protocol_version = 1
        storage_kind = "store"
        digest_schemes = ("fresh_scheme_v1:sha256", "sha256:file")
        supported_types = (_OtherType,)

        def load(self, path: Any, **kwargs: Any) -> Any:
            return None

        def digest(self, path: Any, **kwargs: Any) -> str:
            return ""

    with pytest.raises(ValueError, match="already registered"):
        object_drivers.register_object_driver(_CollidingDriver(), overwrite=False)

    assert object_drivers.get_object_driver("colliding") is None
    assert "fresh_scheme_v1:sha256" not in DIGEST_DRIVERS

    # Overwrite drops old supported_types
    d1 = _FakeStoreDriver()
    object_drivers.register_object_driver(d1)
    assert object_drivers.is_registered_object_driver_type(_FakePopulation) is True

    class _ReplacementDriver:
        name = "fake_store"
        protocol_version = 1
        storage_kind = "store"
        digest_schemes = ("fake_store_v1:sha256",)
        supported_types = (_OtherType,)

        def load(self, path: Any, **kwargs: Any) -> Any:
            return None

        def digest(self, path: Any, **kwargs: Any) -> str:
            return ""

    object_drivers.register_object_driver(_ReplacementDriver(), overwrite=True)
    assert object_drivers.is_registered_object_driver_type(_FakePopulation) is False
    assert object_drivers.is_registered_object_driver_type(_OtherType) is True

    assert object_drivers.unregister_object_driver("fake_store") is True
    assert "fake_store_v1:sha256" not in DIGEST_DRIVERS
    assert object_drivers.is_registered_object_driver_type(_OtherType) is False

    # Custom driver named "duckdb" is not blocked by is_store_driver
    class _DuckStoreDriver:
        name = "duckdb"
        protocol_version = 1
        storage_kind = "store"
        digest_schemes = ("duck_store_v1:sha256",)
        supported_types = ()

        def load(self, path: Any, **kwargs: Any) -> Any:
            return None

        def digest(self, path: Any, **kwargs: Any) -> str:
            return ""

    object_drivers.register_object_driver(_DuckStoreDriver())
    assert object_drivers.is_store_driver("duckdb") is True


def test_object_drivers_layer1_zero_pydantic_and_driver_type_parity() -> None:
    import subprocess
    import sys

    from consist.types import DriverType

    assert {d.value for d in DriverType} <= object_drivers._BUILTIN_NON_STORE_DRIVERS

    proc = subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys, consist.object_drivers; assert 'pydantic' not in sys.modules",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr


def test_cross_process_uninstalled_plugin_manifest_location_identity_and_export(
    isolated_driver_registries, tmp_path: Path
) -> None:
    from consist.core.identity import IdentityManager
    from consist.core.manifest_export import export_run_manifest
    from consist.digest import (
        Digest,
        is_non_portable_digest_scheme,
        is_portable_digest_scheme,
        register_digest_driver,
    )
    from consist.location import compute_location_id
    from consist.manifest import ManifestEntry, RealizationManifest
    from consist.models.artifact import Artifact

    uninstalled_scheme = "uninstalled_plugin_v1:sha256"
    digest_str = f"{uninstalled_scheme}:{_sha256_hex('snap')}"

    assert not is_portable_digest_scheme(uninstalled_scheme)
    assert not is_non_portable_digest_scheme(uninstalled_scheme)
    assert is_non_portable_digest_scheme("stat_file_v1:sha256")

    # Custom portable=False scheme is classified as non-portable
    custom_non_portable = "local_stat_custom_v1:sha256"
    register_digest_driver(
        custom_non_portable,
        lambda path, member, opts: Digest(custom_non_portable, _sha256_hex("x")),
        portable=False,
    )
    assert is_non_portable_digest_scheme(custom_non_portable)
    assert not is_portable_digest_scheme(custom_non_portable)

    # Manifest accepts uninstalled portable-by-default scheme
    manifest = RealizationManifest(
        entries={"snap": ManifestEntry(kind="fake_store", digest=digest_str)}
    )
    assert manifest.entries["snap"].digest == digest_str

    # Location ID is identical whether or not plugin is registered
    lid_without_plugin = compute_location_id(
        digest=digest_str,
        artifact_id=uuid.uuid4(),
        site="workspace",
        mount_name="outputs",
        mount_instance_id="m1",
        uri="outputs://store",
        member="2010",
    )
    register_digest_driver(
        uninstalled_scheme,
        lambda path, member, opts: Digest.parse(digest_str),
        portable=True,
    )
    lid_with_plugin = compute_location_id(
        digest=digest_str,
        artifact_id=uuid.uuid4(),
        site="workspace",
        mount_name="outputs",
        mount_instance_id="m1",
        uri="outputs://store",
        member="2010",
    )
    assert lid_without_plugin == lid_with_plugin

    # Unregister again to test IdentityManager and export_run_manifest without plugin
    assert object_drivers._digest_mod.unregister_digest_driver(uninstalled_scheme)

    art = Artifact(
        key="snap",
        uri="outputs://store",
        driver="fake_store",
        member="2010",
        digest=Digest.parse(digest_str),
        meta={"content_identity": digest_str, "storage_kind": "store"},
    )
    trusted, reason = IdentityManager._trusted_input_digest_reason(art)
    assert trusted == Digest.parse(digest_str)
    assert reason is None

    art_untrusted = Artifact(
        key="snap",
        uri="outputs://store",
        driver="fake_store",
        member="2010",
        digest=Digest.parse(digest_str),
        meta={"storage_kind": "store"},
    )
    trusted_u, reason_u = IdentityManager._trusted_input_digest_reason(art_untrusted)
    assert trusted_u is None
    assert reason_u == "weak_observation"

    # export_run_manifest with rehash_non_portable=False trusts content_identity match
    tracker = consist.Tracker(
        run_dir=tmp_path / "runs", db_path=str(tmp_path / "db.duckdb")
    )
    with tracker.start_run("producer", model="m"):
        exported_art = Artifact(
            key="snap",
            uri="s3://bucket/store",
            driver="fake_store",
            member="2010",
            digest=Digest.parse(digest_str),
            meta={"content_identity": digest_str, "storage_kind": "store"},
        )
        tracker.current_consist.outputs.append(exported_art)
        tracker.persistence.sync_artifact(exported_art, direction="output")

    exported_manifest, exported_locations = export_run_manifest(
        tracker, "producer", rehash_non_portable=False
    )
    assert exported_manifest.entries["snap"].digest == digest_str
    assert exported_manifest.entries["snap"].parameters["member"] == "2010"
    records = exported_locations.records()
    assert len(records) == 1
    assert records[0].uri == "s3://bucket/store"
    assert records[0].member == "2010"


def test_store_compute_digest_fail_fast_and_eager_cache_validation(
    isolated_driver_registries, tmp_path: Path
) -> None:
    class _StrictStoreDriver(_FakeStoreDriver):
        name = "strict_store"
        digest_schemes = ("strict_store_v1:sha256",)

        def digest(
            self, path: Path | str, *, member: str | None = None, verify: bool = False
        ) -> str:
            manifest_file = Path(path) / "members" / f"{member or 'default'}.digest"
            if not manifest_file.exists():
                raise FileNotFoundError(manifest_file)
            return manifest_file.read_text(encoding="utf-8").strip()

    class _VerifyAwareStoreDriver(_FakeStoreDriver):
        name = "verify_aware_store"
        digest_schemes = ("verify_aware_v1:sha256",)

        def __init__(self) -> None:
            super().__init__()
            self.stale_on_verify = False

        def digest(
            self, path: Path | str, *, member: str | None = None, verify: bool = False
        ) -> str:
            self.digest_calls.append((path, member, verify))
            if verify and self.stale_on_verify:
                return f"verify_aware_v1:sha256:{_sha256_hex('mutated')}"
            return f"verify_aware_v1:sha256:{_sha256_hex(member or 'default')}"

    driver = _VerifyAwareStoreDriver()
    strict_driver = _StrictStoreDriver()
    object_drivers.register_object_driver(driver)
    object_drivers.register_object_driver(strict_driver)

    store_dir = tmp_path / "store"
    (store_dir / "members").mkdir(parents=True)
    # Deliberately omit member digest file -> strict_driver.digest raises FileNotFoundError
    tracker = consist.Tracker(
        run_dir=tmp_path / "runs", db_path=str(tmp_path / "db.duckdb")
    )
    with tracker.start_run("fail_fast", model="m"):
        with pytest.raises(FileNotFoundError):
            tracker.log_artifact(
                store_dir,
                key="snap",
                direction="output",
                driver="strict_store",
                member="missing_member",
            )

    # Now test eager vs lazy cache validation and missing-driver non-poisoning
    with tracker.start_run("seed", model="m", cache_mode="overwrite") as t:
        t.log_artifact(
            store_dir,
            key="snap",
            direction="output",
            driver="verify_aware_store",
            member="2010",
        )

    # Mutate underlying content so verify=True sees mismatch while verify=False stays fast
    driver.stale_on_verify = True
    run_obj = tracker.db.get_run("seed")
    assert run_obj is not None
    assert (
        validate_cached_run_outputs(
            tracker=tracker,
            run=run_obj,
            options=ActiveRunCacheOptions(validate_cached_outputs="lazy"),
        )
        is True
    )
    assert (
        validate_cached_run_outputs(
            tracker=tracker,
            run=run_obj,
            options=ActiveRunCacheOptions(validate_cached_outputs="eager"),
        )
        is False
    )

    # Missing driver returns False without marking DB artifact_location stale
    object_drivers.unregister_object_driver("verify_aware_store")
    assert (
        validate_cached_run_outputs(
            tracker=tracker,
            run=run_obj,
            options=ActiveRunCacheOptions(validate_cached_outputs="lazy"),
        )
        is False
    )
    snap_id = tracker.get_artifacts_for_run("seed").outputs["snap"].id
    locs = tracker.db.get_artifact_locations_for_export(artifact_id=snap_id)
    assert all(loc.status != "stale" for loc in locs)


def test_export_run_manifest_rehash_store_and_export_bundle_guard(
    isolated_driver_registries, tmp_path: Path
) -> None:
    from consist.core.manifest_export import export_run_manifest
    from consist.manifest import export_bundle

    driver = _FakeStoreDriver()
    object_drivers.register_object_driver(driver)

    store_dir = tmp_path / "store"
    (store_dir / "members").mkdir(parents=True)
    digest_val = f"fake_store_v1:sha256:{_sha256_hex('2010')}"
    (store_dir / "members" / "2010.digest").write_text(digest_val, encoding="utf-8")

    tracker = consist.Tracker(
        run_dir=tmp_path / "runs", db_path=str(tmp_path / "db.duckdb")
    )
    with tracker.start_run("store_run", model="m") as t:
        art = t.log_artifact(
            store_dir,
            key="snap",
            direction="output",
            driver="fake_store",
            member="2010",
            content_hash=f"caller_supplied_v1:sha256:{_sha256_hex('caller')}",
            force_hash_override=True,
        )
        assert art.digest is not None
        assert art.digest.scheme == "caller_supplied_v1:sha256"

    manifest, locations = export_run_manifest(
        tracker, "store_run", rehash_non_portable=True
    )
    assert manifest.entries["snap"].digest == digest_val
    assert manifest.entries["snap"].parameters["member"] == "2010"

    with pytest.raises(ValueError, match="cannot copy store-backed role"):
        export_bundle(
            manifest,
            locations=locations,
            bundle_root=tmp_path / "bundle",
        )


def test_dotted_type_checking_annotations_and_meta_not_leaked_to_kwargs(
    isolated_driver_registries, tmp_path: Path
) -> None:
    class _KwargsOnlyDriver:
        name = "kwargs_only"
        protocol_version = 1
        storage_kind = "store"
        digest_schemes = ("kw_v1:sha256",)
        supported_types = (_FakePopulation,)

        def __init__(self) -> None:
            self.last_kwargs: dict[str, Any] = {}

        def load(self, path: Path | str, **kwargs: Any) -> Any:
            self.last_kwargs = dict(kwargs)
            return _FakePopulation(rows=42)

        def digest(
            self, path: Path | str, *, member: str | None = None, verify: bool = False
        ) -> str:
            return f"kw_v1:sha256:{_sha256_hex(str(member))}"

    class _ExplicitMetaDriver:
        name = "explicit_meta"
        protocol_version = 1
        storage_kind = "store"
        digest_schemes = ("em_v1:sha256",)
        supported_types = ()

        def __init__(self) -> None:
            self.last_meta: Any = None

        def load(
            self,
            path: Path | str,
            *,
            member: str | None = None,
            meta: Mapping[str, Any] | None = None,
        ) -> Any:
            self.last_meta = meta
            return (path, member, meta)

        def digest(
            self, path: Path | str, *, member: str | None = None, verify: bool = False
        ) -> str:
            return f"em_v1:sha256:{_sha256_hex(str(member))}"

    kw_drv = _KwargsOnlyDriver()
    em_drv = _ExplicitMetaDriver()
    object_drivers.register_object_driver(kw_drv)
    object_drivers.register_object_driver(em_drv)

    # Top-level package re-export & dotted alias matching
    top_pkg = _FakePopulation.__module__.split(".", 1)[0]
    assert (
        object_drivers.resolve_object_driver_type_by_name(
            f"{top_pkg}.{_FakePopulation.__qualname__}"
        )
        is _FakePopulation
    )
    assert (
        object_drivers.resolve_object_driver_type_by_name(
            f"popdelta.{_FakePopulation.__qualname__}"
        )
        is _FakePopulation
    )

    # meta is NOT leaked to **kwargs, but IS passed when explicitly declared
    object_drivers.load_with_object_driver(
        kw_drv, tmp_path, member="2010", meta={"secret": 1}
    )
    assert "meta" not in kw_drv.last_kwargs

    object_drivers.load_with_object_driver(
        em_drv, tmp_path, member="2010", meta={"secret": 1}
    )
    assert em_drv.last_meta == {"secret": 1}


def test_cache_output_logging_forwards_driver_digest_and_virtualizes_desc_uri(
    isolated_driver_registries, tmp_path: Path
) -> None:
    driver = _FakeStoreDriver()
    object_drivers.register_object_driver(driver)

    store_dir = tmp_path / "store"
    (store_dir / "members").mkdir(parents=True)
    digest_val = f"fake_store_v1:sha256:{_sha256_hex('2010')}"
    (store_dir / "members" / "2010.digest").write_text(digest_val, encoding="utf-8")

    tracker = consist.Tracker(
        run_dir=tmp_path / "runs", db_path=str(tmp_path / "db.duckdb")
    )
    with tracker.start_run("step_cache_log", model="m", config={"v": 1}) as t:
        t.log_artifact(
            store_dir,
            key="snap",
            direction="output",
            driver="fake_store",
            member="2010",
        )

    # Virtualized non-scheme uri on HasConsistArtifact matches cached output
    class _VirtualUriWrapper:
        def to_consist_artifact(self) -> dict[str, Any]:
            return {
                "uri": str(store_dir),
                "driver": "fake_store",
                "member": "2010",
                "storage_kind": "store",
            }

    with tracker.start_run("step_cache_log_hit", model="m", config={"v": 1}) as t:
        assert t.is_cached is True
        res = t.log_artifact(_VirtualUriWrapper(), key="snap", direction="output")
        assert res.member == "2010"
        assert t.is_cached is True

    # Divergent driver on Path demotes cache hit
    with tracker.start_run("step_cache_log_demote", model="m", config={"v": 1}) as t:
        assert t.is_cached is True
        t.log_artifact(
            store_dir,
            key="snap",
            direction="output",
            driver="other_driver",
            member="2010",
        )
        assert t.is_cached is False


def test_output_artifact_spec_member_driver_cache_bust_and_isolated_threading(
    isolated_driver_registries, tmp_path: Path
) -> None:
    import threading

    from consist.core.run_invocation import (
        build_declared_outputs_identity,
        normalize_declared_outputs_mapping,
    )

    spec_a = normalize_declared_outputs_mapping(
        {
            "snap": consist.OutputArtifactSpec(
                path=tmp_path / "store", driver="fake_store", member="2010"
            )
        }
    )
    spec_b = normalize_declared_outputs_mapping(
        {
            "snap": consist.OutputArtifactSpec(
                path=tmp_path / "store", driver="fake_store", member="2020"
            )
        }
    )
    spec_c = normalize_declared_outputs_mapping(
        {
            "snap": consist.OutputArtifactSpec(
                path=tmp_path / "store", driver="other_store", member="2010"
            )
        }
    )
    id_a = build_declared_outputs_identity(spec_a)
    id_b = build_declared_outputs_identity(spec_b)
    id_c = build_declared_outputs_identity(spec_c)
    assert id_a != id_b
    assert id_a != id_c

    # Threaded isolated_driver_registries must not deadlock
    errors: list[BaseException] = []

    def _worker() -> None:
        try:
            object_drivers.ensure_driver_plugins_loaded()
            _ = object_drivers.get_object_driver("parquet")
        except BaseException as exc:
            errors.append(exc)

    with object_drivers.isolated_driver_registries(reset_entry_points=True):
        th = threading.Thread(target=_worker)
        th.start()
        th.join(timeout=5.0)
        assert not th.is_alive(), (
            "Worker thread deadlocked inside isolated_driver_registries"
        )
    assert not errors


def test_has_consist_artifact_coupler_binding_seed_remote_load_and_exports(
    isolated_driver_registries, tmp_path: Path
) -> None:
    from consist.models.artifact import Artifact
    from consist.types import BindingResult

    driver = _FakeStoreDriver()
    object_drivers.register_object_driver(driver)

    store_dir = tmp_path / "store"
    (store_dir / "members").mkdir(parents=True)
    digest_val = f"fake_store_v1:sha256:{_sha256_hex('2010')}"
    (store_dir / "members" / "2010.digest").write_text(digest_val, encoding="utf-8")
    snap = _FakeSnapshot(store_path=store_dir, member="2010", digest_value=digest_val)

    # BindingResult.path_for supports HasConsistArtifact
    binding = BindingResult(inputs={"snap": snap})
    assert binding.path_for("snap") == store_dir

    # Remote load without tracker works for registered ObjectDriver + remote URI
    remote_art = Artifact(
        key="remote_snap",
        uri="s3://bucket/fake_store",
        driver="fake_store",
        member="2010",
        meta={"storage_kind": "store"},
    )
    loaded_remote = consist.load(remote_art)
    assert isinstance(loaded_remote, _FakePopulation)
    assert loaded_remote.rows == 42

    tracker = consist.Tracker(
        run_dir=tmp_path / "runs", db_path=str(tmp_path / "db.duckdb")
    )
    with tracker.scenario("sc") as sc:
        # Coupler._resolve_lazy_entry resolves HasConsistArtifact
        sc.coupler._artifacts["lazy_snap"] = snap
        resolved = sc.coupler.get("lazy_snap")
        assert isinstance(resolved, Artifact)
        assert resolved.member == "2010"

        # seed_artifact with HasConsistArtifact:
        # 1) reuse_if_unchanged=False skips latest-artifact lookup (parent_artifact_id=None)
        seed_store_dir = tmp_path / "seed_store"
        (seed_store_dir / "members").mkdir(parents=True)
        seed_snap = _FakeSnapshot(
            store_path=seed_store_dir, member="2010", digest_value=digest_val
        )
        seeded1 = sc.seed_artifact("seeded", seed_snap)
        seeded_fresh = sc.seed_artifact("seeded", seed_snap, reuse_if_unchanged=False)
        assert seeded_fresh.id != seeded1.id
        assert seeded_fresh.parent_artifact_id is None

        # 2) Reusing an existing DB Artifact skips re-persisting,
        #    and mints a standalone ID when caller overrides are supplied
        seeded_reused = sc.seed_artifact("seeded", seeded1)
        assert seeded_reused.id == seeded1.id
        seeded_override = sc.seed_artifact("seeded", seeded1, tag="v2")
        assert seeded_override.id != seeded1.id
        assert seeded_override.parent_artifact_id == seeded1.id

    # Top-level lazy re-exports
    assert consist.HasConsistArtifact is not None
    assert consist.ArtifactDescriptor is not None
    assert consist.ObjectDriver is object_drivers.ObjectDriver
    assert consist.register_object_driver is object_drivers.register_object_driver
