"""Unit tests for Wire-Format Slice 0: ctd2:sha256, allow_nan, and v1 golden fixtures."""

from __future__ import annotations

import hashlib
from importlib import resources
import json
from pathlib import Path
import sqlite3
import struct

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from consist.digest import (
    DIGEST_DRIVERS,
    Digest,
    canonical_json_sha256,
    canonical_json_str,
    compute_ctd1_digest,
    compute_ctd2_digest,
    compute_digest,
    digest_state,
    digest_table,
    rehash_ctd1_to_ctd2,
    resolve_default_scheme,
    verify_digest,
)


def test_canonical_json_allow_nan_flag() -> None:
    payload = {"x": float("nan"), "y": float("inf"), "z": float("-inf")}
    # Default allow_nan=True preserves backwards compatibility.
    assert '"x":NaN' in canonical_json_str(payload)
    assert len(canonical_json_sha256(payload)) == 64

    for bad in [float("nan"), float("inf"), float("-inf")]:
        with pytest.raises(ValueError, match="Out of range float values"):
            canonical_json_str({"v": bad}, allow_nan=False)
        with pytest.raises(ValueError, match="Out of range float values"):
            canonical_json_sha256({"v": bad}, allow_nan=False)

    assert (
        canonical_json_str({"a": 1.5, "b": "ok"}, allow_nan=False)
        == '{"a":1.5,"b":"ok"}'
    )


def test_shared_v1_golden_fixtures_via_importlib_resources() -> None:
    fixtures_dir = resources.files("consist.contracts.fixtures.v1")
    expected_ctd2 = json.loads(
        (fixtures_dir / "ctd2_edge_cases.expected.json").read_text(encoding="utf-8")
    )

    ref = expected_ctd2["reference_vector"]
    preimage = bytes.fromhex(ref["preimage_hex"])
    assert f"ctd2:sha256:{hashlib.sha256(preimage).hexdigest()}" == ref["digest"]
    ref_table = pa.table(
        {
            "k": pa.array([row[0] for row in ref["rows"]], type=pa.int64()),
            "v": pa.array([row[1] for row in ref["rows"]], type=pa.string()),
        }
    )
    assert digest_table(ref_table, profile="ctd2") == ref["digest"]

    with resources.as_file(
        fixtures_dir / expected_ctd2["parquet_file"]
    ) as parquet_path:
        cases = expected_ctd2["cases"]
        assert (
            digest_table(parquet_path, profile="ctd2") == cases["full_table"]["digest"]
        )
        assert (
            digest_table(
                parquet_path,
                columns=cases["reordered_columns"]["columns"],
                profile="ctd2",
            )
            == cases["reordered_columns"]["digest"]
        )
        assert (
            digest_table(parquet_path, columns=["all_null"], profile="ctd2")
            == cases["all_null_only"]["digest"]
        )
        assert (
            digest_table(parquet_path, columns=[], profile="ctd2")
            == cases["zero_columns_8_rows"]["digest"]
        )

    assert (
        digest_table(
            pa.table(
                {
                    "a": pa.array([], type=pa.int64()),
                    "b": pa.array([], type=pa.string()),
                }
            ),
            profile="ctd2",
        )
        == cases["empty_zero_rows"]["digest"]
    )
    assert (
        digest_table(pa.table({}), profile="ctd2")
        == cases["empty_zero_cols_zero_rows"]["digest"]
    )
    assert (
        cases["zero_columns_8_rows"]["digest"]
        != cases["empty_zero_cols_zero_rows"]["digest"]
    )

    must_reject_cases = {entry["case"] for entry in expected_ctd2["must_reject"]}
    assert must_reject_cases == {
        "timestamp_column",
        "fixed_size_binary_column",
        "duplicate_column_name",
        "key_parameter",
    }

    expected_state = json.loads(
        (fixtures_dir / "core_state_v1.expected.json").read_text(encoding="utf-8")
    )
    assert (
        digest_state(expected_state["entries"], profile=expected_state["profile"])
        == expected_state["digest"]
    )


def test_ctd2_type_width_and_dictionary_parity() -> None:
    t_narrow = pa.table(
        {
            "i": pa.array([1, 2, None], type=pa.int32()),
            "f": pa.array([0.5, -0.0, None], type=pa.float32()),
            "s": pa.array(["cafe\u0301", "a", None], type=pa.string()),
            "b": pa.array([b"\x00\x1f", b"", None], type=pa.binary()),
            "d": pa.DictionaryArray.from_arrays(
                pa.array([0, 1, None], type=pa.int8()),
                pa.array(["x", "y"], type=pa.string()),
            ),
        }
    )
    t_wide = pa.table(
        {
            "i": pa.array([1, 2, None], type=pa.uint64()),
            "f": pa.array([0.5, 0.0, None], type=pa.float64()),
            "s": pa.array(["caf\u00e9", "a", None], type=pa.string_view()),
            "b": pa.array([b"\x00\x1f", b"", None], type=pa.binary_view()),
            "d": pa.array(["x", "y", None], type=pa.large_string()),
        }
    )
    assert digest_table(t_narrow, profile="ctd2") == digest_table(
        t_wide, profile="ctd2"
    )


def test_ctd2_float_precision_and_nan_sort_order() -> None:
    t_f32_01 = pa.table({"x": pa.array([0.1], type=pa.float32())})
    t_f64_01 = pa.table({"x": pa.array([0.1], type=pa.float64())})
    assert digest_table(t_f32_01, profile="ctd2") != digest_table(
        t_f64_01, profile="ctd2"
    )

    nan_alt = struct.unpack("<d", struct.pack("<Q", 0x7FF8000000000123))[0]
    t_nan_1 = pa.table({"x": pa.array([float("nan"), 1.0], type=pa.float64())})
    t_nan_2 = pa.table({"x": pa.array([1.0, nan_alt], type=pa.float64())})
    assert digest_table(t_nan_1, profile="ctd2") == digest_table(
        t_nan_2, profile="ctd2"
    )

    # Verify documented float sort order: null < NaN < -inf < finite < +inf.
    t_order = pa.table(
        {
            "x": pa.array(
                [float("inf"), 1.0, float("-inf"), float("nan"), None],
                type=pa.float64(),
            ),
            "tag": pa.array(["e", "d", "c", "b", "a"], type=pa.string()),
        }
    )
    sorted_t = t_order.sort_by([("x", "ascending")], null_placement="at_start")
    assert sorted_t.column("tag").to_pylist() == ["a", "b", "c", "d", "e"]


def test_ctd2_type_separation_and_row_column_permutation() -> None:
    samples = [
        pa.array([1], type=pa.int64()),
        pa.array(["1"], type=pa.string()),
        pa.array([True], type=pa.bool_()),
        pa.array(["true"], type=pa.string()),
        pa.array([float("nan")], type=pa.float64()),
        pa.array(["nan"], type=pa.string()),
        pa.array([""], type=pa.string()),
        pa.array([None], type=pa.string()),
    ]
    assert len(
        {digest_table(pa.table({"v": a}), profile="ctd2") for a in samples}
    ) == len(samples)

    t1 = pa.table({"k": [1, 1, 2], "v": ["b", "a", "c"]})
    t2 = pa.table({"k": [2, 1, 1], "v": ["c", "a", "b"]})
    assert digest_table(t1, profile="ctd2") == digest_table(t2, profile="ctd2")
    assert digest_table(t1, columns=["v", "k"], profile="ctd2") == digest_table(
        t2, columns=["v", "k"], profile="ctd2"
    )


def test_ctd2_must_reject_cases() -> None:
    t_ts = pa.table({"ts": pa.array([0], type=pa.timestamp("us"))})
    with pytest.raises(TypeError, match="Unsupported Arrow type"):
        digest_table(t_ts, profile="ctd2")

    t_fsb = pa.table({"b": pa.array([b"ab"], type=pa.binary(2))})
    with pytest.raises(TypeError, match="Unsupported Arrow type"):
        digest_table(t_fsb, profile="ctd2")

    t_ok = pa.table({"a": [1, 2], "b": [3, 4]})
    with pytest.raises(ValueError, match="Duplicate column names"):
        digest_table(t_ok, columns=["a", "a"], profile="ctd2")

    with pytest.raises(ValueError, match="key/key_columns are not supported"):
        digest_table(t_ok, key=["a"], profile="ctd2")

    with pytest.raises(ValueError, match="key/key_columns are not supported"):
        compute_digest(None, driver="ctd2", options={"source": t_ok, "key": ["a"]})


def test_ctd2_driver_and_rehash_ctd1_to_ctd2(tmp_path: Path) -> None:
    assert "ctd2:sha256" in DIGEST_DRIVERS
    assert resolve_default_scheme(None, driver="ctd2") == "ctd2:sha256"

    parquet_path = tmp_path / "sample.parquet"
    pq.write_table(pa.table({"id": [2, 1], "name": ["b", "a"]}), parquet_path)

    d_ctd1 = compute_ctd1_digest(parquet_path, key=["id"])
    d_ctd2 = compute_ctd2_digest(parquet_path)
    assert d_ctd1.scheme == "ctd1:sha256"
    assert d_ctd2.scheme == "ctd2:sha256"
    assert compute_digest(parquet_path, driver="ctd2") == d_ctd2
    assert verify_digest(parquet_path, d_ctd2)
    assert rehash_ctd1_to_ctd2(parquet_path, expected_ctd1=d_ctd1, key=["id"]) == d_ctd2

    with pytest.raises(ValueError, match="failed legacy ctd1 verification"):
        rehash_ctd1_to_ctd2(
            parquet_path,
            expected_ctd1=Digest("ctd1:sha256", "0" * 64),
            key=["id"],
        )

    db_path = tmp_path / "sample.sqlite"
    with sqlite3.connect(db_path) as con:
        con.execute("CREATE TABLE items (id INTEGER, name TEXT)")
        con.executemany("INSERT INTO items VALUES (?, ?)", [(2, "b"), (1, "a")])
        con.commit()

    assert compute_ctd2_digest(db_path, sqlite_table="items") == d_ctd2
    assert compute_ctd2_digest(
        db_path, columns=[], sqlite_table="items"
    ) == compute_ctd2_digest(parquet_path, columns=[])
