from __future__ import annotations

from pathlib import Path
import warnings
from typing import cast

import pytest

from consist.core.coupler import Coupler
from consist.models.artifact import Artifact


def _artifact(*, key: str, uri: str = "workspace://dummy.csv") -> Artifact:
    return Artifact(key=key, uri=uri, driver="csv")


def test_coupler_set_get_update_mapping_protocol() -> None:
    coupler = Coupler()
    art_a = _artifact(key="a")
    art_b = _artifact(key="b", uri="workspace://b.csv")
    art_c = _artifact(key="c", uri="workspace://c.csv")

    assert coupler.get("a") is None
    assert "a" not in coupler

    coupler.set("a", art_a)
    assert coupler.get("a") == art_a
    assert coupler["a"] == art_a
    assert "a" in coupler

    coupler["b"] = art_b
    assert coupler.get("b") == art_b

    coupler.update({"c": art_c})
    assert coupler.get("c") == art_c

    coupler.update(d=art_a)
    assert coupler.get("d") == art_a


def test_coupler_require_raises_with_available_keys() -> None:
    coupler = Coupler()
    coupler.set("persons", _artifact(key="persons"))

    with pytest.raises(KeyError) as excinfo:
        coupler.require("households")

    msg = str(excinfo.value)
    assert "missing key" in msg.lower()
    assert "households" in msg
    assert "persons" in msg


def test_coupler_path_requires_tracker() -> None:
    coupler = Coupler()
    coupler.set("data", _artifact(key="data", uri="inputs://data.csv"))

    with pytest.raises(RuntimeError) as excinfo:
        coupler.path("data")
    assert "no tracker" in str(excinfo.value).lower()


def test_coupler_path_resolves_without_mutating_artifact() -> None:
    art = _artifact(key="data", uri="inputs://data.csv")
    coupler = Coupler()
    coupler.tracker = type(
        "TrackerStub",
        (),
        {"resolve_uri": lambda _self, uri: "/abs/data.csv"},
    )()
    coupler.set("data", art)

    assert art.abs_path is None
    resolved = coupler.path("data")
    assert resolved == Path("/abs/data.csv")
    assert art.abs_path is None


def test_coupler_declare_outputs_tracks_missing_required() -> None:
    coupler = Coupler()
    coupler.declare_outputs("zarr", "csv", required={"zarr": True, "csv": False})

    assert coupler.missing_declared_outputs() == ["zarr"]

    coupler.set("zarr", _artifact(key="zarr"))
    assert coupler.missing_declared_outputs() == []


def test_coupler_missing_declared_outputs_treats_none_as_missing() -> None:
    coupler = Coupler()
    coupler.declare_outputs("required", required=True)

    coupler.set("required", cast(Artifact, None))
    assert coupler.missing_declared_outputs() == ["required"]


def test_coupler_collect_by_keys_updates_coupler() -> None:
    coupler = Coupler()
    outputs = {"a": _artifact(key="a"), "b": _artifact(key="b")}

    collected = coupler.collect_by_keys(outputs, "a", prefix="2024_")

    assert "2024_a" in coupler
    assert collected == {"2024_a": outputs["a"]}


def test_coupler_warns_on_undefined_key() -> None:
    coupler = Coupler()
    coupler.require_outputs("known", warn_undefined=True)

    with pytest.warns(UserWarning, match="undefined"):
        coupler.set("unknown", _artifact(key="unknown"))


def test_coupler_update_warns_on_undefined_key() -> None:
    coupler = Coupler()
    coupler.require_outputs("known", warn_undefined=True)

    with pytest.warns(UserWarning, match="undefined"):
        coupler.update({"unknown": _artifact(key="unknown")})


def test_coupler_set_from_artifact_warns_on_undefined_key() -> None:
    coupler = Coupler()
    coupler.require_outputs("known", warn_undefined=True)

    with pytest.warns(UserWarning, match="undefined"):
        coupler.set_from_artifact("unknown", _artifact(key="unknown"))


def test_coupler_warns_only_once_per_key() -> None:
    coupler = Coupler()
    coupler.require_outputs("known", warn_undefined=True)
    art = _artifact(key="unknown")

    with warnings.catch_warnings(record=True) as captured:
        warnings.simplefilter("always")
        coupler.set("unknown", art)
        coupler.set("unknown", art)

    assert len(captured) == 1


def test_coupler_require_outputs_defaults_required() -> None:
    coupler = Coupler()
    coupler.require_outputs("required")

    assert coupler.missing_declared_outputs() == ["required"]


def test_coupler_set_from_artifact_with_real_artifact() -> None:
    """Test set_from_artifact with a real Artifact object."""
    coupler = Coupler()
    art = _artifact(key="data")

    result = coupler.set_from_artifact("data", art)

    assert result == art
    assert coupler.get("data") == art


def test_coupler_set_from_artifact_with_artifact_like() -> None:
    """Test set_from_artifact with an artifact-like object (has .path and .uri)."""
    from dataclasses import dataclass

    @dataclass
    class _ArtifactLikeStub:
        key: str
        path: Path
        uri: str

    coupler = Coupler()
    stub_art = _ArtifactLikeStub(
        key="persons",
        path=Path("workspace/persons.parquet"),
        uri="workspace://persons.parquet",
    )

    result = coupler.set_from_artifact("persons", stub_art)

    assert result == stub_art
    assert coupler.get("persons") == stub_art


def test_coupler_set_from_artifact_with_path() -> None:
    """Test set_from_artifact with a Path object."""
    coupler = Coupler()
    path = Path("workspace/data.csv")

    with pytest.deprecated_call():
        result = coupler.set_from_artifact("data", path)

    assert result == path
    assert coupler.get("data") == path


def test_coupler_set_from_artifact_with_string_path() -> None:
    """Test set_from_artifact with a string path."""
    coupler = Coupler()
    path_str = "workspace/data.csv"

    with pytest.deprecated_call():
        result = coupler.set_from_artifact("data", path_str)

    assert result == path_str
    assert coupler.get("data") == path_str


def test_coupler_view_sets_namespaced_keys_and_preserves_global_access() -> None:
    coupler = Coupler()
    beam = coupler.view("beam")
    art = _artifact(key="plans_in")

    beam.set("plans_in", art)

    assert beam.require("plans_in") == art
    assert coupler.require("beam/plans_in") == art
    assert "plans_in" in beam
    assert "beam/plans_in" in coupler
    assert set(beam.keys()) == {"plans_in"}
    assert dict(beam.items()) == {"plans_in": art}


def test_coupler_view_nested_namespace_is_composable() -> None:
    coupler = Coupler()
    nested = coupler.view("/beam/").view("postprocess")
    art = _artifact(key="linkstats")

    nested["linkstats"] = art

    assert nested.qualify("linkstats") == "beam/postprocess/linkstats"
    assert coupler.require("beam/postprocess/linkstats") == art
    assert nested.require("linkstats") == art


def test_coupler_view_require_outputs_tracks_namespaced_contracts() -> None:
    coupler = Coupler()
    beam = coupler.view("beam")

    beam.require_outputs("plans")

    assert coupler.missing_declared_outputs() == ["beam/plans"]
    assert beam.missing_declared_outputs() == ["plans"]

    beam.set("plans", _artifact(key="plans"))

    assert coupler.missing_declared_outputs() == []
    assert beam.missing_declared_outputs() == []


def test_coupler_view_path_resolves_tracker() -> None:
    coupler = Coupler()
    coupler.tracker = type(
        "TrackerStub",
        (),
        {"resolve_uri": lambda _self, uri: "/abs/beam/data.csv"},
    )()
    beam = coupler.view("beam")
    beam.set("data", _artifact(key="data", uri="inputs://beam/data.csv"))

    assert beam.path("data") == Path("/abs/beam/data.csv")


def test_coupler_view_rejects_empty_namespace() -> None:
    coupler = Coupler()

    with pytest.raises(ValueError, match="cannot be empty"):
        coupler.view("///")


def test_coupler_pop() -> None:
    coupler = Coupler()
    art_a = _artifact(key="a")
    coupler.set("a", art_a)

    # Pop existing
    popped = coupler.pop("a")
    assert popped == art_a
    assert "a" not in coupler
    assert coupler.get("a") is None

    # Pop missing returns default (None)
    assert coupler.pop("a") is None
    sentinel = _artifact(key="sentinel")
    assert coupler.pop("missing", sentinel) == sentinel

    # Invalid key triggers validation
    with pytest.raises(ValueError):
        coupler.pop("")
    with pytest.raises(ValueError):
        coupler.pop("   ")


def test_coupler_view_pop() -> None:
    coupler = Coupler()
    beam = coupler.view("beam")
    plans = _artifact(key="plans")
    beam.set("plans", plans)

    assert "beam/plans" in coupler
    assert "plans" in beam

    popped = beam.pop("plans")
    assert popped == plans
    assert "plans" not in beam
    assert "beam/plans" not in coupler

    # Pop missing returns default
    assert beam.pop("plans") is None
    default_art = _artifact(key="default")
    assert beam.pop("missing", default_art) == default_art

    # Invalid key triggers validation
    with pytest.raises(ValueError):
        beam.pop("")


def test_coupler_path_supports_path_string_and_artifact_like() -> None:
    from dataclasses import dataclass

    @dataclass
    class _ArtifactLikeStub:
        key: str
        path: Path
        uri: str

    coupler = Coupler()
    with pytest.deprecated_call():
        coupler.set_from_artifact("as_path", Path("workspace/data.csv"))
    with pytest.deprecated_call():
        coupler.set_from_artifact("as_str", "workspace/other.csv")
    coupler.set_from_artifact(
        "as_stub",
        _ArtifactLikeStub(
            key="as_stub",
            path=Path("workspace/persons.parquet"),
            uri="workspace://persons.parquet",
        ),
    )

    assert coupler.path("as_path") == Path("workspace/data.csv")
    assert coupler.path("as_str") == Path("workspace/other.csv")
    assert coupler.path("as_stub") == Path("workspace/persons.parquet")

    coupler.tracker = type(
        "TrackerStub",
        (),
        {"resolve_uri": lambda _self, uri: f"/resolved/{uri.split('://', 1)[1]}"},
    )()
    with pytest.deprecated_call():
        coupler.set_from_artifact("as_uri_str", "inputs://table.parquet")
    assert coupler.path("as_uri_str") == Path("/resolved/table.parquet")


def test_coupler_path_uses_artifact_as_path_recovery_fallback(tmp_path: Path) -> None:
    from consist.core.tracker import Tracker

    primary_runs = tmp_path / "primary_runs"
    recovery_root = tmp_path / "recovery"

    tracker = Tracker(
        run_dir=primary_runs,
        db_path=tmp_path / "prov.duckdb",
    )
    with tracker.start_run("seed", model="seed"):
        src = tracker.run_artifact_dir() / "recovered.csv"
        src.parent.mkdir(parents=True, exist_ok=True)
        src.write_text("v\n1\n", encoding="utf-8")
        art = tracker.log_output(src, key="recovered")

    archived_path = Path(tracker.archive_artifact(art, recovery_root, mode="copy"))
    src.unlink()
    assert not src.exists()
    assert archived_path.exists()

    coupler = Coupler(tracker=tracker)
    coupler.set("recovered", art)

    assert coupler.path("recovered") == archived_path


def test_coupler_mutable_mapping_protocol_delitem_and_to_dict() -> None:
    from collections.abc import Mapping, MutableMapping

    coupler = Coupler()
    assert isinstance(coupler, Mapping)
    assert isinstance(coupler, MutableMapping)

    art_a = _artifact(key="a", uri="workspace://a.csv")
    art_b = _artifact(key="b", uri="workspace://b.csv")
    coupler["a"] = art_a
    coupler["b"] = art_b

    assert dict(coupler) == {"a": art_a, "b": art_b}
    assert coupler.to_dict() == {"a": art_a, "b": art_b}
    assert coupler.get("missing", art_a) is art_a

    del coupler["a"]
    assert "a" not in coupler
    assert list(coupler.keys()) == ["b"]

    with pytest.raises(KeyError):
        del coupler["a"]


def test_coupler_raw_path_deprecation_warning_emitted() -> None:
    coupler = Coupler()
    path = Path("workspace/data.csv")
    path_str = "workspace/data.csv"

    val_type = type(path).__name__
    expected_msg_path = (
        f"Passing a raw path ({val_type}) to Coupler.set('k_path', ...) is deprecated and will "
        "raise TypeError in consist 0.6.0. Use scenario.seed_artifact('k_path', path) "
        "or pass a tracked Artifact instead."
    )
    with pytest.deprecated_call() as warning_info:
        coupler.set("k_path", path)
    assert str(warning_info.list[0].message) == expected_msg_path

    with pytest.deprecated_call(
        match=r"Passing a raw path \(str\) to Coupler\.set\('k_str', \.\.\.\) is deprecated"
    ):
        coupler.set("k_str", path_str)

    with pytest.deprecated_call(
        match=rf"Passing a raw path \({val_type}\) to Coupler\.set\('k_from_art', \.\.\.\) is deprecated"
    ):
        coupler.set_from_artifact("k_from_art", path)

    with pytest.deprecated_call(
        match=rf"Passing a raw path \({val_type}\) to Coupler\.set\('k_item', \.\.\.\) is deprecated"
    ):
        coupler["k_item"] = path

    with pytest.deprecated_call(
        match=rf"Passing a raw path \({val_type}\) to Coupler\.set\('k_up_dict', \.\.\.\) is deprecated"
    ):
        coupler.update({"k_up_dict": path})

    with pytest.deprecated_call(
        match=rf"Passing a raw path \({val_type}\) to Coupler\.set\('k_up_kw', \.\.\.\) is deprecated"
    ):
        coupler.update(k_up_kw=path)

    with pytest.deprecated_call(
        match=rf"Passing a raw path \({val_type}\) to Coupler\.set\('k_up_iter', \.\.\.\) is deprecated"
    ):
        coupler.update([("k_up_iter", path)])

    with pytest.deprecated_call(
        match=rf"Passing a raw path \({val_type}\) to Coupler\.set\('k_setdefault', \.\.\.\) is deprecated"
    ):
        coupler.setdefault("k_setdefault", path)

    view = coupler.view("sub")
    with pytest.deprecated_call(
        match=rf"Passing a raw path \({val_type}\) to Coupler\.set\('sub/k_view', \.\.\.\) is deprecated"
    ):
        view.set("k_view", path)

    with pytest.deprecated_call(
        match=rf"Passing a raw path \({val_type}\) to Coupler\.set\('sub/k_view_from_art', \.\.\.\) is deprecated"
    ):
        view.set_from_artifact("k_view_from_art", path)

    with pytest.deprecated_call(
        match=rf"Passing a raw path \({val_type}\) to Coupler\.set\('sub/k_view_item', \.\.\.\) is deprecated"
    ):
        view["k_view_item"] = path

    with pytest.deprecated_call(
        match=rf"Passing a raw path \({val_type}\) to Coupler\.set\('sub/k_view_up', \.\.\.\) is deprecated"
    ):
        view.update({"k_view_up": path})

    with pytest.deprecated_call(
        match=rf"Passing a raw path \({val_type}\) to Coupler\.set\('sub/k_view_setdefault', \.\.\.\) is deprecated"
    ):
        view.setdefault("k_view_setdefault", path)

    nested_view = coupler.view("sub1").view("sub2")
    with pytest.deprecated_call(
        match=rf"Passing a raw path \({val_type}\) to Coupler\.set\('sub1/sub2/k_nested', \.\.\.\) is deprecated"
    ):
        nested_view.set("k_nested", path)

    # Values must still be stored and accessible
    assert coupler.get("k_path") == path
    assert coupler.get("k_str") == path_str


def test_coupler_raw_path_deprecation_warning_stacklevel() -> None:
    import inspect

    coupler = Coupler()
    view = coupler.view("sub")
    p = Path("workspace/data.csv")

    with warnings.catch_warnings(record=True) as recorded:
        warnings.simplefilter("always")

        line_set = inspect.currentframe().f_lineno + 1
        coupler.set("a", p)
        assert recorded[-1].filename == __file__
        assert recorded[-1].lineno == line_set

        line_sfa = inspect.currentframe().f_lineno + 1
        coupler.set_from_artifact("b", p)
        assert recorded[-1].filename == __file__
        assert recorded[-1].lineno == line_sfa

        line_item = inspect.currentframe().f_lineno + 1
        coupler["c"] = p
        assert recorded[-1].filename == __file__
        assert recorded[-1].lineno == line_item

        line_up = inspect.currentframe().f_lineno + 1
        coupler.update({"d": p})
        assert recorded[-1].filename == __file__
        assert recorded[-1].lineno == line_up

        line_up_iter = inspect.currentframe().f_lineno + 1
        coupler.update([("d_iter", p)])
        assert recorded[-1].filename == __file__
        assert recorded[-1].lineno == line_up_iter

        line_sdef = inspect.currentframe().f_lineno + 1
        coupler.setdefault("d_sdef", p)
        assert recorded[-1].filename == __file__
        assert recorded[-1].lineno == line_sdef

        line_vset = inspect.currentframe().f_lineno + 1
        view.set("e", p)
        assert recorded[-1].filename == __file__
        assert recorded[-1].lineno == line_vset

        line_vsfa = inspect.currentframe().f_lineno + 1
        view.set_from_artifact("f", p)
        assert recorded[-1].filename == __file__
        assert recorded[-1].lineno == line_vsfa

        line_vitem = inspect.currentframe().f_lineno + 1
        view["g"] = p
        assert recorded[-1].filename == __file__
        assert recorded[-1].lineno == line_vitem

        line_vup = inspect.currentframe().f_lineno + 1
        view.update({"h": p})
        assert recorded[-1].filename == __file__
        assert recorded[-1].lineno == line_vup

        line_vsdef = inspect.currentframe().f_lineno + 1
        view.setdefault("h_sdef", p)
        assert recorded[-1].filename == __file__
        assert recorded[-1].lineno == line_vsdef

        nested_view = coupler.view("sub1").view("sub2")
        line_nested = inspect.currentframe().f_lineno + 1
        nested_view.set("nested_key", p)
        assert recorded[-1].filename == __file__
        assert recorded[-1].lineno == line_nested


def test_coupler_warning_free_for_artifacts_and_seed_artifact(tmp_path: Path) -> None:
    from consist.core.tracker import Tracker

    coupler = Coupler()
    art = _artifact(key="art_key")

    with warnings.catch_warnings(record=True) as recorded:
        warnings.simplefilter("always")

        coupler.set("art_key", art)
        coupler.set_from_artifact("art_key2", art)
        coupler["art_key3"] = art
        coupler.update({"art_key4": art})
        view = coupler.view("v")
        view.set("art_key5", art)
        view.set_from_artifact("art_key6", art)
        view["art_key7"] = art
        view.update({"art_key8": art})

        dep_warnings = [
            w for w in recorded if issubclass(w.category, DeprecationWarning)
        ]
        assert len(dep_warnings) == 0

    # Test seed_artifact inside a scenario context
    db_path = tmp_path / "prov.duckdb"
    run_dir = tmp_path / "runs"
    tracker = Tracker(run_dir=run_dir, db_path=db_path)
    seed_file = tmp_path / "seed.csv"
    seed_file.write_text("a,b\n1,2\n", encoding="utf-8")

    with tracker.scenario("test_seed_warning_free") as sc:
        with warnings.catch_warnings(record=True) as recorded:
            warnings.simplefilter("always")

            # Seed raw path
            sc.seed_artifact("input_data", seed_file)
            # Seed Artifact object
            sc.seed_artifact("artifact_input", art)
            # Seed with register_input=True
            sc.seed_artifact("reg_input", seed_file, register_input=True)

            dep_warnings = [
                w for w in recorded if issubclass(w.category, DeprecationWarning)
            ]
            assert len(dep_warnings) == 0
