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


def test_ctd2_byte_level_reference_vector() -> None:
    table = pa.table(
        {
            "k": pa.array([2, 1], type=pa.int64()),
            "v": pa.array(["caf\u00e9", None], type=pa.string()),
        }
    )
    # Sorted by (k, v): row (1, None) then (2, "café")
    h = hashlib.sha256()
    h.update(b"ctd2\x00" + struct.pack("<Q", 2))
    h.update(struct.pack("<Q", 1) + b"k")
    h.update(struct.pack("<Q", 1) + b"v")
    h.update(struct.pack("<Q", 2))
    # Row 0: k=1, v=None
    h.update(b"I" + struct.pack("<Q", 1) + b"1")
    h.update(b"N")
    # Row 1: k=2, v="café"
    v_bytes = "caf\u00e9".encode("utf-8")
    h.update(b"I" + struct.pack("<Q", 1) + b"2")
    h.update(b"S" + struct.pack("<Q", len(v_bytes)) + v_bytes)

    expected = f"ctd2:sha256:{h.hexdigest()}"
    assert digest_table(table, profile="ctd2") == expected


def test_shared_v1_golden_fixtures_via_importlib_resources() -> None:
    fixtures_dir = resources.files("consist.contracts.fixtures.v1")
    expected_ctd2 = json.loads(
        (fixtures_dir / "ctd2_edge_cases.expected.json").read_text(encoding="utf-8")
    )
    with resources.as_file(
        fixtures_dir / expected_ctd2["parquet_file"]
    ) as parquet_path:
        cases = expected_ctd2["cases"]
        assert (
            digest_table(parquet_path, profile="ctd2") == cases["full_table"]["digest"]
        )
        assert (
            digest_table(parquet_path, key=["id"], profile="ctd2")
            == cases["key_id"]["digest"]
        )
        assert (
            digest_table(
                parquet_path,
                columns=cases["reordered_columns_key_label"]["columns"],
                key=cases["reordered_columns_key_label"]["key"],
                profile="ctd2",
            )
            == cases["reordered_columns_key_label"]["digest"]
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


def test_ctd2_float_precision_and_nan_canonicalization() -> None:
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


def test_ctd2_type_separation_and_duplicate_key_permutation() -> None:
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
    assert digest_table(t1, key=["k"], profile="ctd2") == digest_table(
        t2, key=["k"], profile="ctd2"
    )
    assert digest_table(
        t1, columns=["v", "k"], key=["k"], profile="ctd2"
    ) == digest_table(
        pa.table({"k": [2, 1, 1], "v": ["c", "a", "b"]}),
        columns=["v", "k"],
        key=["k"],
        profile="ctd2",
    )


def test_ctd2_rejects_unsupported_types_and_duplicate_keys() -> None:
    t_ts = pa.table({"ts": pa.array([0], type=pa.timestamp("us"))})
    with pytest.raises(TypeError, match="Unsupported Arrow type"):
        digest_table(t_ts, profile="ctd2")

    t_ok = pa.table({"a": [1, 2], "b": [3, 4]})
    with pytest.raises(ValueError, match="Duplicate key column"):
        digest_table(t_ok, key=["a", "a"], profile="ctd2")


def test_ctd2_driver_and_rehash_ctd1_to_ctd2(tmp_path: Path) -> None:
    assert "ctd2:sha256" in DIGEST_DRIVERS
    assert resolve_default_scheme(None, driver="ctd2") == "ctd2:sha256"

    parquet_path = tmp_path / "sample.parquet"
    pq.write_table(pa.table({"id": [2, 1], "name": ["b", "a"]}), parquet_path)

    d_ctd1 = compute_ctd1_digest(parquet_path, key=["id"])
    d_ctd2 = compute_ctd2_digest(parquet_path, key=["id"])
    assert d_ctd1.scheme == "ctd1:sha256"
    assert d_ctd2.scheme == "ctd2:sha256"
    assert (
        compute_digest(parquet_path, driver="ctd2", options={"key": ["id"]}) == d_ctd2
    )
    assert verify_digest(parquet_path, d_ctd2, options={"key": ["id"]})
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

    assert compute_ctd2_digest(db_path, key=["id"], sqlite_table="items") == d_ctd2
    assert compute_ctd2_digest(
        db_path, columns=[], sqlite_table="items"
    ) == compute_ctd2_digest(parquet_path, columns=[])
