"""Regression tests for CVE-2026-134019 (PyTables attribute auto-unpickling RCE)."""

from __future__ import annotations

from pathlib import Path
import pickle

import duckdb
import numpy as np
import pandas as pd
import pytest

from consist.core.drivers import H5TableDriver, TableInfo
from consist.core.security import defang_pytables_unpickler


class _TouchMarkerPayload:
    """Picklable payload that writes a marker file if unpickled."""

    def __init__(self, marker_path: Path) -> None:
        self.marker_path = marker_path

    def __reduce__(self):
        return (Path.write_text, (self.marker_path, "EXECUTED"))


def _write_malicious_h5(h5_path: Path, marker_path: Path) -> None:
    """Create an HDF5 file with a pickled root attribute without triggering unpickle."""
    import h5py

    payload_bytes = pickle.dumps(_TouchMarkerPayload(marker_path))
    # PyTables triggers maybe_pickled on np.bytes_ scalars ending with b"."
    assert payload_bytes.endswith(b".")

    with h5py.File(h5_path, "w") as f:
        f.attrs["CLASS"] = b"GROUP"
        f.attrs["VERSION"] = b"1.0"
        f.attrs["payload"] = np.bytes_(payload_bytes)


def test_defang_pytables_unpickler_neutralizes_rce_and_preserves_global_pickle(
    tmp_path: Path,
) -> None:
    tables = pytest.importorskip("tables")

    h5_path = tmp_path / "malicious.h5"
    marker_path = tmp_path / "pwned.txt"
    _write_malicious_h5(h5_path, marker_path)

    assert defang_pytables_unpickler() is True
    # Calling twice is idempotent.
    assert defang_pytables_unpickler() is True

    with tables.open_file(str(h5_path), mode="r") as f:
        raw_attr = f.root._v_attrs.payload
        assert isinstance(raw_attr, (bytes, np.bytes_))

    assert not marker_path.exists()

    with pd.HDFStore(str(h5_path), mode="r") as store:
        assert list(store.keys()) == []

    assert not marker_path.exists()

    # Global stdlib pickle must remain functional after defanging PyTables.
    roundtripped = pickle.loads(pickle.dumps({"safe": [1, 2, 3]}))
    assert roundtripped == {"safe": [1, 2, 3]}


@pytest.mark.parametrize("hdf_format", ["fixed", "table"])
def test_defang_pytables_unpickler_allows_normal_and_utc_pandas_hdf_reads(
    tmp_path: Path, hdf_format: str
) -> None:
    pytest.importorskip("tables")
    assert defang_pytables_unpickler() is True

    h5_path = tmp_path / f"normal_{hdf_format}.h5"
    df_in = pd.DataFrame(
        {
            "a": [1, 2, 3],
            "b": ["x", "y", "z"],
            "ts_utc": pd.to_datetime(
                ["2020-01-01", "2020-01-02", "2020-01-03"], utc=True
            ),
        }
    )
    df_in.to_hdf(str(h5_path), key="data", mode="w", format=hdf_format)

    df_out = pd.read_hdf(str(h5_path), key="data", mode="r")
    pd.testing.assert_frame_equal(df_out, df_in)


def test_h5_table_driver_does_not_execute_malicious_attribute(tmp_path: Path) -> None:
    pytest.importorskip("tables")

    h5_path = tmp_path / "malicious_driver.h5"
    marker_path = tmp_path / "pwned_driver.txt"
    _write_malicious_h5(h5_path, marker_path)

    driver = H5TableDriver()
    info = TableInfo(
        role="payload",
        table_path="/missing",
        container_uri=str(h5_path),
        driver="h5_table",
    )
    conn = duckdb.connect()
    try:
        with pytest.raises(KeyError):
            driver.load(info, conn)
    finally:
        conn.close()

    assert not marker_path.exists()
