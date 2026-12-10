"""Unit tests for Wire-Format Slice 1b: locations, receipts, and manifest verification."""

from __future__ import annotations

import copy
import importlib.metadata
import json
from pathlib import Path
import pickle
import sqlite3
import subprocess
import sys

import pytest

from consist.digest import compute_ctd2_digest, compute_digest, digest_file
from consist.manifest import (
    ByteLocationRecord,
    LocationIndex,
    ManifestEntry,
    RealizationManifest,
    ReceiptSet,
    ValidationReceipt,
    VerificationContext,
    register_verifier,
    verify_manifest,
)
import consist.manifest as manifest_mod

_SHA_A = "a" * 64
_SHA_B = "b" * 64
_SHA_C = "c" * 64
_SHA_MANIFEST = "f" * 64


def test_layer1_import_and_verify_isolation_subprocess(tmp_path: Path) -> None:
    """Verify Slice 1b verification of file/directory/sqlite-table stays Layer-1 isolated."""
    sample_file = tmp_path / "data.txt"
    sample_file.write_text("hello consist\n", encoding="utf-8")
    file_digest = digest_file(sample_file)

    manifest = RealizationManifest(
        entries={"raw": ManifestEntry(kind="file", digest=file_digest)}
    )
    locations = LocationIndex.from_records(
        [ByteLocationRecord(digest=file_digest, uri="data.txt", site="bundle")]
    )
    manifest_path = manifest.save(tmp_path / "manifest.json")
    locations_path = locations.save(tmp_path / "manifest.locations.json")

    cmd = [
        sys.executable,
        "-c",
        (
            "import sys; "
            "from pathlib import Path; "
            "from consist.manifest import RealizationManifest, verify_manifest; "
            f"m = RealizationManifest.load({str(manifest_path)!r}); "
            f"rep = verify_manifest(m, Path({str(locations_path)!r})); "
            "assert rep.ok, rep; "
            "forbidden = [mod for mod in sys.modules if any(x in mod for x in "
            "('duckdb', 'pyarrow', 'pandas', 'sqlalchemy', 'sqlmodel', 'pydantic'))]; "
            "assert not forbidden, f'Forbidden modules loaded: {forbidden}'"
        ),
    ]
    res = subprocess.run(cmd, capture_output=True, text=True)
    assert res.returncode == 0, f"STDOUT: {res.stdout}\nSTDERR: {res.stderr}"


def test_location_index_round_trip_merge_and_sorting(tmp_path: Path) -> None:
    digest_1 = f"sha256:file:{_SHA_A}"
    digest_2 = f"dir_manifest_v1:sha256:{_SHA_B}"
    legacy_digest_2 = f"sha256:manifest-v1:{_SHA_B}"

    rec_older = ByteLocationRecord(
        digest=digest_1,
        uri="checkpoints/b.bin",
        site="bundle",
        status="pending_transfer",
        observed_at="2026-12-08T10:00:00Z",
    )
    rec_newer = ByteLocationRecord(
        digest=digest_1,
        uri="checkpoints/b.bin",
        site="bundle",
        status="active",
        container_identity=f"sha256:file:{_SHA_C}",
        size_bytes=1234,
        observed_at="2026-12-08T12:00:00Z",
    )
    rec_no_ts = ByteLocationRecord(
        digest=digest_1,
        uri="checkpoints/a.bin",
        site="bundle",
        status="active",
    )
    rec_dir = ByteLocationRecord(
        digest=legacy_digest_2,
        uri="file:///scratch/run1/dir_store",
        site="lbnl-lawrencium",
        status="active",
    )

    idx1 = LocationIndex.from_records([rec_newer, rec_no_ts])
    idx2 = LocationIndex.from_records([rec_older, rec_dir])
    merged = idx1.merge(idx2)

    # Latest observed_at wins even when older record is merged later.
    found = merged.lookup(digest_1)
    assert [r.uri for r in found] == ["checkpoints/a.bin", "checkpoints/b.bin"]
    assert found[1].status == "active"
    assert found[1].size_bytes == 1234

    # Legacy sha256:manifest-v1 canonicalizes to dir_manifest_v1:sha256.
    assert merged.lookup(digest_2, site="lbnl-lawrencium")[0].digest == digest_2
    assert merged.lookup(digest_2, site="other-site") == ()

    # On-disk JSON factors out digest as the map key and omits it from elements.
    saved = merged.save(tmp_path / "run.locations.json")
    raw = json.loads(saved.read_text(encoding="utf-8"))
    assert raw["locations_version"] == "1"
    assert sorted(raw["locations"].keys()) == sorted([digest_1, digest_2])
    for elem in raw["locations"][digest_1]:
        assert "digest" not in elem

    reloaded = LocationIndex.load(saved)
    assert reloaded == merged
    assert pickle.loads(pickle.dumps(merged)) == merged
    assert copy.deepcopy(merged) == merged


def test_location_record_strict_validation(tmp_path: Path) -> None:
    valid_digest = f"sha256:file:{_SHA_A}"

    # Valid URI forms.
    for uri in (
        "checkpoints/y2030/skims.omx",
        "file:///T:/models/skims.omx",
        "file://fileserver/share/skims.omx",
        "s3://bucket/prefix/skims.omx",
        "gs://bucket/skims.omx",
        "globus://endpoint/path/skims.omx",
    ):
        rec = ByteLocationRecord(digest=valid_digest, uri=uri, site="bundle")
        assert rec.uri == uri

    # Invalid URIs (escapes, absolute non-URI, backslashes, Windows drive letters).
    for bad_uri in (
        "",
        ".",
        "..",
        "../escape.parquet",
        "a/../b.parquet",
        "a/./b.parquet",
        "a//b.parquet",
        "trailing/",
        "/abs/path.parquet",
        "a\\b.parquet",
        "C:\\models\\skims.omx",
        "C:/models/skims.omx",
        "file://",
    ):
        with pytest.raises(ValueError):
            ByteLocationRecord(digest=valid_digest, uri=bad_uri, site="bundle")

    # Non-portable digest rejected.
    with pytest.raises(ValueError, match="Non-portable"):
        ByteLocationRecord(
            digest=f"stat_file_v1:sha256:{_SHA_A}",
            uri="a.bin",
            site="bundle",
        )

    # Invalid status, size_bytes, observed_at.
    with pytest.raises(ValueError, match="Invalid ByteLocationRecord.status"):
        ByteLocationRecord(
            digest=valid_digest,
            uri="a.bin",
            site="bundle",
            status="bogus",  # type: ignore[arg-type]
        )
    for bad_size in (-1, True):
        with pytest.raises(ValueError, match="size_bytes"):
            ByteLocationRecord(
                digest=valid_digest,
                uri="a.bin",
                site="bundle",
                size_bytes=bad_size,  # type: ignore[arg-type]
            )
    with pytest.raises(ValueError, match="Invalid ISO-8601"):
        ByteLocationRecord(
            digest=valid_digest,
            uri="a.bin",
            site="bundle",
            observed_at="not-a-date",
        )

    # Reject unknown fields and embedded 'digest' on disk.
    bad_loc_path = tmp_path / "bad.locations.json"
    bad_loc_path.write_text(
        json.dumps(
            {
                "locations_version": "1",
                "locations": {
                    valid_digest: [
                        {
                            "digest": valid_digest,
                            "uri": "a.bin",
                            "site": "bundle",
                            "status": "active",
                        }
                    ]
                },
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="Unknown ByteLocationRecord field"):
        LocationIndex.load(bad_loc_path)

    # Reject duplicate JSON keys and NaN.
    dup_loc_path = tmp_path / "dup.locations.json"
    dup_loc_path.write_text(
        '{"locations_version":"1","locations":{"sha256:file:'
        + _SHA_A
        + '":[],"sha256:file:'
        + _SHA_A
        + '":[]}}',
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="Duplicate JSON object key"):
        LocationIndex.load(dup_loc_path)


def test_receipt_set_round_trip_merge_and_validation(tmp_path: Path) -> None:
    m_digest = f"manifest_v1:sha256:{_SHA_MANIFEST}"
    r1 = ValidationReceipt(
        role="z.role",
        kind="file",
        digest=f"sha256:file:{_SHA_A}",
        lineage="declared",
        ok=True,
        verifier="consist.builtin",
        verifier_version="0.5.2",
        checked_at="2026-12-08T12:00:00Z",
        location_checked="z.bin",
        details={"verified_via": "logical_digest"},
    )
    r2 = ValidationReceipt(
        role="a.role",
        kind="table",
        digest=f"ctd2:sha256:{_SHA_B}",
        lineage="tracked",
        ok=False,
        verifier="consist.builtin",
        verifier_version="0.5.2",
        checked_at="2026-12-08T12:01:00Z",
        details={"reason": "digest_mismatch"},
    )

    rs1 = ReceiptSet(manifest_digest=m_digest, receipts=(r1,))
    rs2 = ReceiptSet(manifest_digest=m_digest, receipts=(r2, r1))
    merged = rs1.merge(rs2)
    assert [r.role for r in merged.receipts] == ["a.role", "z.role"]

    saved = merged.save(tmp_path / "run.receipts.json")
    reloaded = ReceiptSet.load(saved)
    assert reloaded == merged
    assert pickle.loads(pickle.dumps(merged)) == merged

    # Mismatched manifest_digest cannot merge.
    other = ReceiptSet(manifest_digest=f"manifest_v1:sha256:{_SHA_B}")
    with pytest.raises(ValueError, match="Cannot merge ReceiptSet"):
        merged.merge(other)

    # Strict validation: NaN in details and unknown receipt field rejected.
    with pytest.raises(ValueError, match="Out of range float"):
        ValidationReceipt(
            role="a.role",
            kind="file",
            digest=f"sha256:file:{_SHA_A}",
            details={"bad": float("nan")},
        )
    with pytest.raises(ValueError, match="Unknown ValidationReceipt field"):
        ValidationReceipt.from_dict(
            {
                "role": "a.role",
                "kind": "file",
                "digest": f"sha256:file:{_SHA_A}",
                "lineage": "declared",
                "ok": True,
                "verifier": "consist.builtin",
                "verifier_version": "0.5.2",
                "checked_at": "2026-12-08T12:00:00Z",
                "extra": 1,
            }
        )


def test_verify_manifest_builtin_file_dir_and_table(tmp_path: Path) -> None:
    # 1. File artifact
    file_path = tmp_path / "inputs" / "zones.txt"
    file_path.parent.mkdir(parents=True)
    file_path.write_text("zone_id\n1\n2\n", encoding="utf-8")
    file_digest = digest_file(file_path)

    # 2. Directory artifact
    dir_path = tmp_path / "checkpoints" / "store"
    dir_path.mkdir(parents=True)
    (dir_path / "part0.txt").write_text("abc", encoding="utf-8")
    dir_digest = str(compute_digest(dir_path, driver="directory"))

    # 3. SQLite table artifact (ctd2:sha256, pure stdlib Layer-1)
    db_path = tmp_path / "checkpoints" / "demand.sqlite"
    with sqlite3.connect(db_path) as conn:
        conn.execute("CREATE TABLE Demand (person_id INTEGER, trips INTEGER)")
        conn.execute("INSERT INTO Demand VALUES (1, 2), (2, 4)")
        conn.commit()
    table_digest = str(
        compute_ctd2_digest(
            db_path, columns=["person_id", "trips"], sqlite_table="Demand"
        )
    )

    manifest = RealizationManifest(
        entries={
            "inputs.zones": ManifestEntry(
                kind="file", digest=file_digest, role_class="checkpoint"
            ),
            "store.dir": ManifestEntry(
                kind="directory", digest=dir_digest, role_class="checkpoint"
            ),
            "demand.table": ManifestEntry(
                kind="table",
                digest=table_digest,
                role_class="checkpoint",
                parameters={
                    "sqlite_table": "Demand",
                    "columns": ["person_id", "trips"],
                },
            ),
            "detailed.log": ManifestEntry(
                kind="file",
                digest=f"sha256:file:{_SHA_C}",
                role_class="detailed_output",
            ),
        }
    )

    locations = LocationIndex.from_records(
        [
            ByteLocationRecord(
                digest=file_digest, uri="inputs/zones.txt", site="bundle"
            ),
            ByteLocationRecord(
                digest=dir_digest, uri="checkpoints/store", site="bundle"
            ),
            ByteLocationRecord(
                digest=table_digest, uri="checkpoints/demand.sqlite", site="bundle"
            ),
        ]
    )
    loc_path = locations.save(tmp_path / "bundle.locations.json")

    # Full verification fails on uncopied detailed.log.
    full_report = verify_manifest(manifest, loc_path)
    assert full_report.ok is False
    assert full_report.missing_roles == ("detailed.log",)
    assert full_report.checked_roles == ("demand.table", "inputs.zones", "store.dir")

    # Checkpoint-only filtering skips detailed_output cleanly.
    ckpt_report = verify_manifest(
        manifest, loc_path, role_classes=["checkpoint"], lineage="tracked"
    )
    assert ckpt_report.ok is True
    assert ckpt_report.skipped_roles == ("detailed.log",)
    assert ckpt_report.checked_roles == ("demand.table", "inputs.zones", "store.dir")
    assert all(r.lineage == "tracked" for r in ckpt_report.receipts)
    assert all(
        r.details.get("verified_via") == "logical_digest" for r in ckpt_report.receipts
    )

    # Corrupting a file causes failed_roles.
    file_path.write_text("corrupted!", encoding="utf-8")
    corrupt_report = verify_manifest(manifest, loc_path, roles=["inputs.zones"])
    assert corrupt_report.ok is False
    assert corrupt_report.failed_roles == ("inputs.zones",)
    assert corrupt_report.receipts[0].ok is False


def test_verify_manifest_file_uri_site_guard(tmp_path: Path) -> None:
    local_file = tmp_path / "external.bin"
    local_file.write_bytes(b"payload")
    file_digest = digest_file(local_file)

    manifest = RealizationManifest(
        entries={"ext": ManifestEntry(kind="file", digest=file_digest)}
    )
    locations = LocationIndex.from_records(
        [
            ByteLocationRecord(
                digest=file_digest,
                uri=local_file.as_uri(),
                site="lbnl-lawrencium",
                status="active",
            )
        ]
    )

    # Without current_site, file:// is ineligible.
    no_site = verify_manifest(manifest, locations)
    assert no_site.ok is False
    assert no_site.missing_roles == ("ext",)

    # With mismatched current_site, file:// is ineligible.
    wrong_site = verify_manifest(manifest, locations, current_site="anl-polaris")
    assert wrong_site.ok is False
    assert wrong_site.missing_roles == ("ext",)

    # With matching current_site, file:// succeeds.
    right_site = verify_manifest(manifest, locations, current_site="lbnl-lawrencium")
    assert right_site.ok is True
    assert right_site.checked_roles == ("ext",)


def test_verify_manifest_trust_container_identity_guard(tmp_path: Path) -> None:
    db_path = tmp_path / "demand.sqlite"
    with sqlite3.connect(db_path) as conn:
        conn.execute("CREATE TABLE Demand (person_id INTEGER)")
        conn.execute("INSERT INTO Demand VALUES (1)")
        conn.commit()

    actual_container_digest = digest_file(db_path)
    # Intentionally claim a different logical table digest while container_identity matches bytes.
    claimed_logical_digest = f"ctd2:sha256:{_SHA_A}"

    manifest = RealizationManifest(
        entries={
            "demand": ManifestEntry(
                kind="table",
                digest=claimed_logical_digest,
                parameters={"sqlite_table": "Demand", "columns": ["person_id"]},
            )
        }
    )
    locations = LocationIndex.from_records(
        [
            ByteLocationRecord(
                digest=claimed_logical_digest,
                uri="demand.sqlite",
                site="bundle",
                container_identity=actual_container_digest,
            )
        ]
    )

    # Default (trust_container_identity=False) MUST do full logical verification and fail.
    default_report = verify_manifest(manifest, locations, bundle_root=tmp_path)
    assert default_report.ok is False
    assert default_report.failed_roles == ("demand",)
    assert default_report.receipts[0].details["verified_via"] == "logical_digest"

    # Opt-in (trust_container_identity=True) accepts matching container_identity and records it.
    trusted_report = verify_manifest(
        manifest,
        locations,
        bundle_root=tmp_path,
        trust_container_identity=True,
    )
    assert trusted_report.ok is True
    assert trusted_report.checked_roles == ("demand",)
    assert trusted_report.receipts[0].details["verified_via"] == "container_identity"


def test_verify_manifest_unverified_register_and_entrypoint(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    state_file = tmp_path / "popdelta.state"
    state_file.write_text("commit-1", encoding="utf-8")

    manifest = RealizationManifest(
        entries={
            "population.core": ManifestEntry(
                kind="popdelta_commit",
                digest=f"sha256:{_SHA_A}",
                parameters={"upto": "2030_01"},
            )
        }
    )
    locations = LocationIndex.from_records(
        [
            ByteLocationRecord(
                digest=f"sha256:{_SHA_A}",
                uri="popdelta.state",
                site="bundle",
            )
        ]
    )

    # No verifier registered -> unverified_roles.
    unverified_report = verify_manifest(manifest, locations, bundle_root=tmp_path)
    assert unverified_report.ok is False
    assert unverified_report.unverified_roles == ("population.core",)

    allowed_report = verify_manifest(
        manifest, locations, bundle_root=tmp_path, allow_unverified=True
    )
    assert allowed_report.ok is True
    assert allowed_report.unverified_roles == ("population.core",)

    # Entry-point discovery via importlib.metadata.entry_points(group="consist.verifiers").
    def _ep_verifier(
        entry: ManifestEntry, path: Path | None, ctx: VerificationContext
    ) -> ValidationReceipt:
        assert path == state_file
        assert ctx.bundle_root == tmp_path
        assert ctx.location_checked == "popdelta.state"
        assert ctx.digest_helper is not None
        return ValidationReceipt(
            role="population.core",
            kind=entry.kind,
            digest=entry.digest,
            lineage=ctx.lineage,
            ok=True,
            verifier="synergy.popdelta",
            verifier_version="1.0.0",
            location_checked=ctx.location_checked,
            details={"upto": entry.parameters["upto"]},
        )

    class _FakeEntryPoint:
        name = "popdelta_commit"
        value = "synergy.popdelta:verify"
        group = "consist.verifiers"

        def load(self):
            return _ep_verifier

    def _fake_entry_points(*, group: str = ""):
        if group == "consist.verifiers":
            return (_FakeEntryPoint(),)
        return ()

    monkeypatch.setattr(importlib.metadata, "entry_points", _fake_entry_points)
    ep_report = verify_manifest(manifest, locations, bundle_root=tmp_path)
    assert ep_report.ok is True
    assert ep_report.checked_roles == ("population.core",)
    assert ep_report.receipts[0].verifier == "synergy.popdelta"

    # Explicit register_verifier overrides entry point (clean up after test).
    def _custom_verifier(
        entry: ManifestEntry, path: Path | None, ctx: VerificationContext
    ) -> ValidationReceipt:
        return ValidationReceipt(
            role="population.core",
            kind=entry.kind,
            digest=entry.digest,
            lineage=ctx.lineage,
            ok=True,
            verifier="custom.override",
            verifier_version="2.0.0",
            location_checked=ctx.location_checked,
        )

    monkeypatch.setitem(
        manifest_mod._REGISTERED_VERIFIERS, "popdelta_commit", _custom_verifier
    )
    reg_report = verify_manifest(manifest, locations, bundle_root=tmp_path)
    assert reg_report.ok is True
    assert reg_report.receipts[0].verifier == "custom.override"

    # Verify register_verifier API directly as well.
    monkeypatch.delitem(manifest_mod._REGISTERED_VERIFIERS, "popdelta_commit")
    try:
        register_verifier("popdelta_commit", _custom_verifier)
        assert "popdelta_commit" in manifest_mod._REGISTERED_VERIFIERS
    finally:
        manifest_mod._REGISTERED_VERIFIERS.pop("popdelta_commit", None)


def test_verify_manifest_rejects_bundle_symlink_escape(tmp_path: Path) -> None:
    bundle_dir = tmp_path / "bundle"
    bundle_dir.mkdir()
    outside = tmp_path / "outside.txt"
    outside.write_text("secret", encoding="utf-8")
    outside_digest = digest_file(outside)

    escape_link = bundle_dir / "escape.txt"
    escape_link.symlink_to(outside)

    manifest = RealizationManifest(
        entries={"x": ManifestEntry(kind="file", digest=outside_digest)}
    )
    locations = LocationIndex.from_records(
        [ByteLocationRecord(digest=outside_digest, uri="escape.txt", site="bundle")]
    )

    report = verify_manifest(manifest, locations, bundle_root=bundle_dir)
    assert report.ok is False
    assert report.failed_roles == ("x",)
    assert report.receipts[0].details["reason"] == "path_escape"


def test_verify_manifest_strips_unsafe_parameters_and_file_uri_edge_cases(
    tmp_path: Path,
) -> None:
    # Empty path in file://localhost must be rejected.
    with pytest.raises(ValueError, match="Empty path in file://"):
        ByteLocationRecord(
            digest=f"sha256:file:{_SHA_A}",
            uri="file://localhost",
            site="local-site",
        )

    # Create two SQLite DBs: one at the bundle path (empty) and one outside (valid Demand).
    other_db = tmp_path / "outside.sqlite"
    with sqlite3.connect(other_db) as conn:
        conn.execute("CREATE TABLE Demand (person_id INTEGER)")
        conn.execute("INSERT INTO Demand VALUES (1)")
        conn.commit()
    other_digest = compute_ctd2_digest(other_db, sqlite_table="Demand")

    bundle_db = tmp_path / "bundle.sqlite"
    with sqlite3.connect(bundle_db) as conn:
        conn.execute("CREATE TABLE Demand (person_id INTEGER)")
        conn.commit()

    # Even with parameters={"source": str(other_db)}, verification must check bundle_db, not other_db.
    manifest = RealizationManifest(
        entries={
            "demand": ManifestEntry(
                kind="table",
                digest=other_digest,
                parameters={
                    "sqlite_table": "Demand",
                    "source": str(other_db),
                },
            )
        }
    )
    locations = LocationIndex.from_records(
        [
            ByteLocationRecord(
                digest=other_digest,
                uri=bundle_db.as_uri().replace("file://", "FILE://", 1),
                site="workstation",
            )
        ]
    )

    report = verify_manifest(manifest, locations, current_site="workstation")
    assert report.ok is False
    assert report.failed_roles == ("demand",)
    assert report.receipts[0].details["reason"] == "digest_mismatch"


def test_verify_manifest_container_identity_mismatch_and_cache(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = tmp_path / "demand.sqlite"
    with sqlite3.connect(db_path) as conn:
        conn.execute("CREATE TABLE Demand (person_id INTEGER)")
        conn.execute("INSERT INTO Demand VALUES (1)")
        conn.commit()

    actual_table_digest = compute_ctd2_digest(db_path, sqlite_table="Demand")
    actual_container_digest = digest_file(db_path)
    wrong_container_digest = f"sha256:file:{_SHA_B}"

    # 1) Mismatched container_identity returns ok=False with reason=container_identity_mismatch.
    manifest_one = RealizationManifest(
        entries={
            "demand": ManifestEntry(
                kind="table",
                digest=actual_table_digest,
                parameters={"sqlite_table": "Demand"},
            )
        }
    )
    mismatch_locs = LocationIndex.from_records(
        [
            ByteLocationRecord(
                digest=actual_table_digest,
                uri="demand.sqlite",
                site="bundle",
                container_identity=wrong_container_digest,
            )
        ]
    )
    mismatch_report = verify_manifest(
        manifest_one,
        mismatch_locs,
        bundle_root=tmp_path,
        trust_container_identity=True,
    )
    assert mismatch_report.ok is True
    assert mismatch_report.checked_roles == ("demand",)
    assert mismatch_report.receipts[0].details["verified_via"] == "logical_digest"

    # 2) container_identity=None falls back to logical_digest even when trust_container_identity=True.
    no_container_locs = LocationIndex.from_records(
        [
            ByteLocationRecord(
                digest=actual_table_digest,
                uri="demand.sqlite",
                site="bundle",
                container_identity=None,
            )
        ]
    )
    fallback_report = verify_manifest(
        manifest_one,
        no_container_locs,
        bundle_root=tmp_path,
        trust_container_identity=True,
    )
    assert fallback_report.ok is True
    assert fallback_report.receipts[0].details["verified_via"] == "logical_digest"

    # 3) Multiple roles sharing one container hash the container only once per verify_manifest call.
    d1 = f"ctd2:sha256:{_SHA_A}"
    d2 = f"ctd2:sha256:{_SHA_B}"
    multi_manifest = RealizationManifest(
        entries={
            "r1": ManifestEntry(kind="table", digest=d1),
            "r2": ManifestEntry(kind="table", digest=d2),
        }
    )
    multi_locs = LocationIndex.from_records(
        [
            ByteLocationRecord(
                digest=d1,
                uri="demand.sqlite",
                site="bundle",
                container_identity=actual_container_digest,
            ),
            ByteLocationRecord(
                digest=d2,
                uri="demand.sqlite",
                site="bundle",
                container_identity=actual_container_digest,
            ),
        ]
    )
    calls: list[str] = []
    real_verify_digest = manifest_mod.verify_digest

    def _counting_verify_digest(path: Path, expected: str, **kwargs: object) -> bool:
        calls.append(expected)
        return real_verify_digest(path, expected, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(manifest_mod, "verify_digest", _counting_verify_digest)
    cached_report = verify_manifest(
        multi_manifest,
        multi_locs,
        bundle_root=tmp_path,
        trust_container_identity=True,
    )
    assert cached_report.ok is True
    assert cached_report.checked_roles == ("r1", "r2")
    assert len(calls) == 1


def test_verify_manifest_lazy_entry_point_loading_and_unknown_roles(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    f = tmp_path / "a.txt"
    f.write_text("hello", encoding="utf-8")
    d = digest_file(f)
    manifest = RealizationManifest(entries={"a": ManifestEntry(kind="file", digest=d)})
    locations = LocationIndex.from_records(
        [ByteLocationRecord(digest=d, uri="a.txt", site="bundle")]
    )

    class _BrokenEntryPoint:
        name = "unused_broken_kind"

        def load(self) -> object:
            raise RuntimeError("should not be loaded for built-in kinds")

    monkeypatch.setattr(
        importlib.metadata,
        "entry_points",
        lambda *, group: (_BrokenEntryPoint(),) if group == "consist.verifiers" else (),
    )

    report = verify_manifest(manifest, locations, bundle_root=tmp_path)
    assert report.ok is True

    with pytest.raises(ValueError, match="Unknown role"):
        verify_manifest(manifest, locations, bundle_root=tmp_path, roles=["missing"])


def test_verify_manifest_probes_and_contract_hardening(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # 1) Relative path & file:// query/fragment rejections + UTC Z normalization.
    for bad_uri in (
        "file:///a/b#c.txt",
        "file:///a/b?x=1",
        "file:/a/b",
        "aa:b/c",
        "~/x",
        "a/b ",
        "a\tb",
    ):
        with pytest.raises(ValueError):
            ByteLocationRecord(
                digest=f"sha256:file:{_SHA_A}", uri=bad_uri, site="bundle"
            )

    for bad_ts in ("2026-12-08T12:00:00", "2026-12-08"):
        with pytest.raises(ValueError, match="timezone-aware"):
            ByteLocationRecord(
                digest=f"sha256:file:{_SHA_A}",
                uri="a.txt",
                site="bundle",
                observed_at=bad_ts,
            )

    rec_offset = ByteLocationRecord(
        digest=f"sha256:file:{_SHA_A}",
        uri="a.txt",
        site="bundle",
        observed_at="2026-12-08T04:00:00-08:00",
    )
    assert rec_offset.observed_at == "2026-12-08T12:00:00Z"

    # 2) Order-independent merge ties for LocationIndex and ReceiptSet.
    idx_active = LocationIndex.from_records(
        [
            ByteLocationRecord(
                digest=f"sha256:file:{_SHA_A}",
                uri="a.txt",
                site="bundle",
                status="active",
                observed_at="2026-12-08T12:00:00Z",
            )
        ]
    )
    idx_evicted = LocationIndex.from_records(
        [
            ByteLocationRecord(
                digest=f"sha256:file:{_SHA_A}",
                uri="a.txt",
                site="bundle",
                status="evicted",
                observed_at="2026-12-08T12:00:00Z",
            )
        ]
    )
    assert idx_active.merge(idx_evicted) == idx_evicted.merge(idx_active)
    assert idx_active.merge(idx_evicted).records()[0].status == "active"

    manifest_id = f"manifest_v1:sha256:{_SHA_MANIFEST}"
    r_ok = ValidationReceipt(
        role="r",
        kind="file",
        digest=f"sha256:file:{_SHA_A}",
        lineage="declared",
        ok=True,
        verifier="v",
        verifier_version="1",
        checked_at="2026-12-08T12:00:00Z",
    )
    r_fail = ValidationReceipt(
        role="r",
        kind="file",
        digest=f"sha256:file:{_SHA_A}",
        lineage="declared",
        ok=False,
        verifier="v",
        verifier_version="1",
        checked_at="2026-12-08T12:00:00Z",
    )
    assert hash(r_ok) != hash(r_fail)
    rs_ok = ReceiptSet(manifest_digest=manifest_id, receipts=(r_ok,))
    rs_fail = ReceiptSet(manifest_digest=manifest_id, receipts=(r_fail,))
    assert rs_ok.merge(rs_fail) == rs_fail.merge(rs_ok)
    assert rs_ok.merge(rs_fail).receipts[0].ok is True

    with pytest.raises(ValueError, match="manifest_v1:sha256"):
        ReceiptSet(manifest_digest=f"sha256:file:{_SHA_A}", receipts=())

    # 3) Multiple candidates: stale bundle copy + valid site file:// copy succeeds.
    bundle_dir = tmp_path / "bundle"
    bundle_dir.mkdir()
    (bundle_dir / "data.txt").write_text("stale", encoding="utf-8")
    good_file = tmp_path / "good.txt"
    good_file.write_text("good", encoding="utf-8")
    good_digest = digest_file(good_file)

    m_multi = RealizationManifest(
        entries={"r": ManifestEntry(kind="file", digest=good_digest)}
    )
    locs_multi = LocationIndex.from_records(
        [
            ByteLocationRecord(digest=good_digest, uri="data.txt", site="bundle"),
            ByteLocationRecord(
                digest=good_digest, uri=good_file.as_uri(), site="workstation"
            ),
        ]
    )
    multi_report = verify_manifest(
        m_multi, locs_multi, bundle_root=bundle_dir, current_site="workstation"
    )
    assert multi_report.ok is True
    assert multi_report.checked_roles == ("r",)
    assert multi_report.receipts[0].location_checked == good_file.as_uri()

    # 4) (kind, scheme) pair dispatch & container_identity contradicting byte-level entry.
    bad_pair = RealizationManifest(
        entries={"t": ManifestEntry(kind="table", digest=good_digest)}
    )
    bad_pair_report = verify_manifest(
        bad_pair, locs_multi, bundle_root=bundle_dir, current_site="workstation"
    )
    assert bad_pair_report.ok is False
    assert bad_pair_report.unverified_roles == ("t",)

    contradict_locs = LocationIndex.from_records(
        [
            ByteLocationRecord(
                digest=good_digest,
                uri=good_file.as_uri(),
                site="workstation",
                container_identity=f"sha256:file:{_SHA_B}",
            )
        ]
    )
    contradict_report = verify_manifest(
        m_multi,
        contradict_locs,
        current_site="workstation",
        trust_container_identity=True,
    )
    assert contradict_report.ok is True
    assert contradict_report.receipts[0].details["verified_via"] == "logical_digest"

    # 5) VerificationContext.role, receipt role/digest check, and custom verifier exceptions.
    custom_m = RealizationManifest(
        entries={"my.role": ManifestEntry(kind="custom_kind", digest=good_digest)}
    )
    seen_roles: list[str] = []

    def _good_custom(
        entry: ManifestEntry, path: Path | None, ctx: VerificationContext
    ) -> ValidationReceipt:
        seen_roles.append(ctx.role)
        return ValidationReceipt(
            role=ctx.role,
            kind=entry.kind,
            digest=entry.digest,
            lineage=ctx.lineage,
            ok=True,
            verifier="custom",
            verifier_version="1",
            location_checked=ctx.location_checked,
        )

    monkeypatch.setitem(manifest_mod._REGISTERED_VERIFIERS, "custom_kind", _good_custom)
    custom_report = verify_manifest(
        custom_m, locs_multi, bundle_root=bundle_dir, current_site="workstation"
    )
    assert custom_report.ok is True
    assert seen_roles == ["my.role"]

    def _raising_custom(
        entry: ManifestEntry, path: Path | None, ctx: VerificationContext
    ) -> ValidationReceipt:
        raise RuntimeError("boom")

    monkeypatch.setitem(
        manifest_mod._REGISTERED_VERIFIERS, "custom_kind", _raising_custom
    )
    err_report = verify_manifest(
        custom_m, locs_multi, bundle_root=bundle_dir, current_site="workstation"
    )
    assert err_report.ok is False
    assert err_report.failed_roles == ("my.role",)
    assert err_report.receipts[0].details["reason"] == "verifier_exception"

    def _wrong_role_custom(
        entry: ManifestEntry, path: Path | None, ctx: VerificationContext
    ) -> ValidationReceipt:
        return ValidationReceipt(
            role="other.role",
            kind=entry.kind,
            digest=entry.digest,
            lineage=ctx.lineage,
            ok=True,
            verifier="custom",
            verifier_version="1",
        )

    monkeypatch.setitem(
        manifest_mod._REGISTERED_VERIFIERS, "custom_kind", _wrong_role_custom
    )
    mismatched_report = verify_manifest(
        custom_m, locs_multi, bundle_root=bundle_dir, current_site="workstation"
    )
    assert mismatched_report.ok is False
    assert mismatched_report.failed_roles == ("my.role",)
    assert (
        mismatched_report.receipts[0].details["reason"] == "verifier_mismatched_receipt"
    )


def test_verify_manifest_empty_role_classes_raises(tmp_path: Path) -> None:
    p = tmp_path / "a.bin"
    p.write_bytes(b"hello")
    manifest = RealizationManifest(
        entries={
            "role.a": ManifestEntry(
                kind="file", digest=str(digest_file(p)), role_class="checkpoint"
            )
        }
    )
    locs = LocationIndex.from_records(
        [
            ByteLocationRecord(
                digest=manifest.entries["role.a"].digest, uri="a.bin", site="bundle"
            )
        ]
    )

    with pytest.raises(ValueError, match="matched 0 roles"):
        verify_manifest(manifest, locs, bundle_root=tmp_path, role_classes=["summary"])

    with pytest.raises(ValueError, match="matched 0 roles"):
        verify_manifest(
            manifest,
            locs,
            bundle_root=tmp_path,
            roles=["role.a"],
            role_classes=["summary"],
        )


def test_frozen_dataclasses_hashable_and_file_uri_percent_preserved(
    tmp_path: Path,
) -> None:
    from consist.manifest import AliasResolution, resolve_location_path

    e1 = ManifestEntry(kind="file", digest=f"sha256:file:{_SHA_A}", parameters={"a": 1})
    e2 = ManifestEntry(kind="file", digest=f"sha256:file:{_SHA_A}", parameters={"a": 1})
    assert hash(e1) == hash(e2)
    assert len({e1, e2}) == 1

    rec = ByteLocationRecord(
        digest=e1.digest, uri="data/rate%25.txt", site="bundle", status="active"
    )
    idx1 = LocationIndex.from_records([rec])
    idx2 = LocationIndex.from_records([rec])
    assert hash(idx1) == hash(idx2)
    assert len({idx1, idx2}) == 1

    alias1 = AliasResolution(
        namespace="ns",
        alias="latest",
        target_digest=f"manifest_v1:sha256:{_SHA_MANIFEST}",
        reason="promote",
        assigned_at="2026-12-08T12:00:00Z",
        entry_meta={"role.a": {"producer": "test"}},
    )
    alias2 = AliasResolution(
        namespace="ns",
        alias="latest",
        target_digest=f"manifest_v1:sha256:{_SHA_MANIFEST}",
        reason="promote",
        assigned_at="2026-12-08T12:00:00Z",
        entry_meta={"role.a": {"producer": "test"}},
    )
    assert hash(alias1) == hash(alias2)

    pct_file = tmp_path / "rate%25.txt"
    pct_file.write_text("pct", encoding="utf-8")
    manifest = RealizationManifest(
        entries={"rate": ManifestEntry(kind="file", digest=digest_file(pct_file))}
    )
    pct_locs = LocationIndex.from_records(
        [
            ByteLocationRecord(
                digest=manifest.entries["rate"].digest,
                uri=pct_file.as_uri(),
                site="workstation",
            )
        ]
    )
    resolved = resolve_location_path(
        manifest, pct_locs, "rate", current_site="workstation"
    )
    assert resolved == pct_file
    assert verify_manifest(manifest, pct_locs, current_site="workstation").ok


def test_verify_manifest_same_digest_multimember_and_parquet_sqlite_table_compat(
    tmp_path: Path,
) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    db_path = tmp_path / "multi.sqlite"
    with sqlite3.connect(db_path) as conn:
        conn.execute("CREATE TABLE TableA (id INTEGER)")
        conn.execute("INSERT INTO TableA VALUES (1), (2)")
        conn.execute("CREATE TABLE TableB (id INTEGER)")
        conn.execute("INSERT INTO TableB VALUES (99)")
        conn.commit()

    digest_a = str(compute_ctd2_digest(db_path, sqlite_table="TableA"))
    # Both roles claim digest_a, but role.b points to TableB which has different data.
    manifest = RealizationManifest(
        entries={
            "role.a": ManifestEntry(
                kind="table", digest=digest_a, parameters={"sqlite_table": "TableA"}
            ),
            "role.b": ManifestEntry(
                kind="table", digest=digest_a, parameters={"sqlite_table": "TableB"}
            ),
        }
    )
    locations = LocationIndex.from_records(
        [
            ByteLocationRecord(
                digest=digest_a, uri="multi.sqlite", site="bundle", member="TableA"
            ),
            ByteLocationRecord(
                digest=digest_a, uri="multi.sqlite", site="bundle", member="TableB"
            ),
        ]
    )
    report = verify_manifest(manifest, locations, bundle_root=tmp_path)
    assert report.ok is False
    assert report.checked_roles == ("role.a",)
    assert report.failed_roles == ("role.b",)

    # A table archived as Parquet with sqlite_table still in parameters verifies cleanly.
    pq_path = tmp_path / "demand.parquet"
    pq.write_table(pa.table({"id": [1, 2]}), pq_path)
    pq_manifest = RealizationManifest(
        entries={
            "demand": ManifestEntry(
                kind="table", digest=digest_a, parameters={"sqlite_table": "TableA"}
            )
        }
    )
    pq_locs = LocationIndex.from_records(
        [ByteLocationRecord(digest=digest_a, uri="demand.parquet", site="bundle")]
    )
    assert verify_manifest(pq_manifest, pq_locs, bundle_root=tmp_path).ok


def test_sqlite_ctd2_boolean_and_real_types_match_pyarrow(tmp_path: Path) -> None:
    import pyarrow as pa

    arrow_tbl = pa.table(
        {
            "flag": pa.array([True, False], type=pa.bool_()),
            "weight": pa.array([1.0, 2.0], type=pa.float64()),
        }
    )
    db_path = tmp_path / "typed.sqlite"
    with sqlite3.connect(db_path) as conn:
        conn.execute("CREATE TABLE Items (flag BOOLEAN, weight REAL)")
        conn.execute("INSERT INTO Items VALUES (1, 1), (0, 2)")
        conn.commit()

    assert compute_ctd2_digest(arrow_tbl) == compute_ctd2_digest(
        db_path, sqlite_table="Items"
    )


def test_verify_manifest_non_local_roles_distinction(tmp_path: Path) -> None:
    local_file = tmp_path / "data.txt"
    local_file.write_text("hello", encoding="utf-8")
    d_remote = digest_file(local_file)
    d_unlocated = f"sha256:file:{_SHA_B}"

    manifest = RealizationManifest(
        entries={
            "remote_only": ManifestEntry(kind="file", digest=d_remote),
            "unlocated": ManifestEntry(kind="file", digest=d_unlocated),
        }
    )
    locs = LocationIndex.from_records(
        [
            ByteLocationRecord(
                digest=d_remote,
                uri="s3://bucket/data.txt",
                site="s3",
            )
        ]
    )
    report = verify_manifest(manifest, locs)
    assert report.ok is False
    assert report.missing_roles == ("remote_only", "unlocated")
    assert report.non_local_roles == ("remote_only",)
