from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import sys
import time

import pytest

from consist.digest import Digest, compute_digest, digest_file
from consist.manifest import (
    AliasConflictError,
    AliasResolution,
    ByteLocationRecord,
    DirectoryRegistryClient,
    LocationIndex,
    ManifestEntry,
    RealizationManifest,
    ReceiptSet,
    RegistryClient,
    ValidationReceipt,
    _acquire_shard_lock,
    _copy_or_hardlink_file,
    decode_scheme_slug,
    encode_scheme_slug,
    export_bundle,
    resolve_manifest,
    verify_manifest,
)

HEX_A = "a" * 64
HEX_B = "b" * 64
HEX_C = "c" * 64


def _make_manifest(
    *,
    scenario: str | None = "synergy/austin-baseline/2030",
    meta: dict[str, object] | None = None,
    with_role_classes: bool = True,
) -> RealizationManifest:
    return RealizationManifest(
        scenario=scenario,
        schema_ref=f"synergy-schema:sha256:{HEX_A}",
        meta={"region": "austin"} if meta is None else meta,
        entries={
            "population.core": ManifestEntry(
                kind="file",
                digest=f"sha256:file:{HEX_B}",
                role_class="checkpoint" if with_role_classes else None,
                meta={"producer": "popdelta"},
            ),
            "outputs.summary": ManifestEntry(
                kind="file",
                digest=f"sha256:file:{HEX_C}",
                role_class="summary" if with_role_classes else None,
            ),
        },
    )


def test_layer1_registry_import_isolation_subprocess() -> None:
    cmd = [
        sys.executable,
        "-c",
        (
            "import sys; "
            "from consist.manifest import DirectoryRegistryClient, RegistryClient, "
            "AliasResolution, export_bundle; "
            "forbidden = [m for m in sys.modules if any(x in m for x in "
            "('duckdb', 'pyarrow', 'pandas', 'sqlalchemy', 'sqlmodel', 'pydantic'))]; "
            "assert not forbidden, f'Forbidden modules loaded: {forbidden}'"
        ),
    ]
    res = subprocess.run(cmd, capture_output=True, text=True)
    assert res.returncode == 0, f"STDOUT: {res.stdout}\nSTDERR: {res.stderr}"


def test_scheme_slug_bijection_and_validation() -> None:
    cases = {
        "sha256:file": "sha256~~file",
        "ctd2:sha256": "ctd2~~sha256",
        "manifest_v1:sha256": "manifest_v1~~sha256",
        "logical_matrices_canonical_v1:sha256": "logical_matrices_canonical_v1~~sha256",
        "core_state/v1.2+beta:sha256": "core_state~sv1~d2~pbeta~~sha256",
        "a:/b": "a~~~sb",
    }
    for scheme, expected_slug in cases.items():
        slug = encode_scheme_slug(scheme)
        assert slug == expected_slug
        assert "/" not in slug
        assert decode_scheme_slug(slug) == scheme

    for bad_scheme in ("", "bad~scheme", ":leading", "trailing:"):
        with pytest.raises(ValueError):
            encode_scheme_slug(bad_scheme)

    for bad_slug in ("", "trailing~", "bad~x", "a~x"):
        with pytest.raises(ValueError):
            decode_scheme_slug(bad_slug)


def test_directory_registry_publish_get_and_alias_cas(tmp_path: Path) -> None:
    registry_root = tmp_path / "registry"
    client = DirectoryRegistryClient(registry_root)
    assert isinstance(client, RegistryClient)

    manifest = _make_manifest(
        scenario="synergy/austin-baseline/2030",
        meta={"region": "austin", "year": 2030},
    )
    digest = client.publish_manifest(
        manifest,
        namespace="synergy",
        alias="austin/baseline-2030",
        reason="initial release",
        assigned_by="tester",
    )
    assert digest == manifest.canonical_digest
    assert (registry_root / ".gitignore").read_text(encoding="utf-8") == "*.lock\n"

    parsed = Digest.parse(digest)
    manifest_shard = (
        registry_root
        / "manifests"
        / "manifest_v1~~sha256"
        / parsed.hex[:2]
        / f"{parsed.hex}.manifest.json"
    )
    assert manifest_shard.exists()

    # Identity-only storage: scenario, role_class, and meta are omitted in manifests/
    stored_raw = json.loads(manifest_shard.read_text(encoding="utf-8"))
    assert "scenario" not in stored_raw
    assert "meta" not in stored_raw
    assert "role_class" not in stored_raw["entries"]["population.core"]
    assert "meta" not in stored_raw["entries"]["population.core"]

    loaded = client.get_manifest(digest)
    assert loaded is not None
    assert loaded.canonical_digest == digest
    assert loaded.scenario is None
    assert client.get_manifest(f"manifest_v1:sha256:{'0' * 64}") is None

    # Re-registering identical manifest digest is a verified no-op
    mtime_before = manifest_shard.stat().st_mtime_ns
    digest_again = client.publish_manifest(manifest)
    assert digest_again == digest
    assert manifest_shard.stat().st_mtime_ns == mtime_before

    # Alias resolution records scenario and meta annotations
    resolved = client.resolve_alias("synergy", "austin/baseline-2030")
    assert isinstance(resolved, AliasResolution)
    assert resolved.target_digest == digest
    assert resolved.revision == 1
    assert resolved.previous_digest is None
    assert resolved.scenario == "synergy/austin-baseline/2030"
    assert dict(resolved.meta) == {"region": "austin", "year": 2030}

    with pytest.raises(NotImplementedError):
        client.resolve_alias(
            "synergy",
            "austin/baseline-2030",
            as_of=datetime(2026, 12, 8, tzinfo=timezone.utc),
        )

    # CAS mismatch fails
    other_manifest = _make_manifest(scenario="other", meta={"region": "dfw"})
    other_with_diff_entry = RealizationManifest(
        entries={
            "population.core": ManifestEntry(
                kind="file",
                digest=f"sha256:file:{HEX_C}",
            )
        }
    )
    other_digest = client.publish_manifest(other_with_diff_entry)
    with pytest.raises(AliasConflictError):
        client.promote_alias(
            "synergy",
            "austin/baseline-2030",
            other_digest,
            reason="wrong expected",
            expected_current_digest=f"manifest_v1:sha256:{'9' * 64}",
        )

    promoted = client.promote_alias(
        "synergy",
        "austin/baseline-2030",
        other_digest,
        reason="update baseline",
        assigned_by="lead",
        expected_current_digest=digest,
        scenario=other_manifest.scenario,
        meta={"region": "dfw"},
    )
    assert promoted.revision == 2
    assert promoted.previous_digest == digest
    assert promoted.target_digest == other_digest
    assert promoted.scenario == "other"


def test_directory_registry_locations_receipts_and_local_guard(tmp_path: Path) -> None:
    client = DirectoryRegistryClient(tmp_path / "registry")

    local_rec = ByteLocationRecord(
        digest=f"sha256:file:{HEX_A}",
        uri="file:///tmp/local.parquet",
        site="local",
        status="active",
    )
    with pytest.raises(ValueError, match="site='local'"):
        client.register_location(local_rec)

    manifest = _make_manifest()
    with pytest.raises(ValueError, match="site='local'"):
        client.publish_manifest(manifest, locations=[local_rec])

    rec_pending = ByteLocationRecord(
        digest=f"sha256:file:{HEX_B}",
        uri="s3://bucket/pop.parquet",
        site="aws-us-west-2",
        status="pending_transfer",
        transfer_ref="globus:task:123",
        observed_at="2026-12-08T10:00:00Z",
    )
    rec_active = ByteLocationRecord(
        digest=f"sha256:file:{HEX_C}",
        uri="file:///cfs/outputs/summary.parquet",
        site="lbnl-lawrencium",
        status="active",
        observed_at="2026-12-08T10:00:00Z",
    )
    client.register_location(rec_pending)
    client.register_location(rec_active)

    assert client.lookup_locations(f"sha256:file:{HEX_B}", status="active") == ()
    all_b = client.lookup_locations(f"sha256:file:{HEX_B}", status="all")
    assert len(all_b) == 1
    assert all_b[0].status == "pending_transfer"

    # Update via transfer_ref scan (no identity supplied)
    updated = client.update_location_status(
        transfer_ref="globus:task:123", new_status="active"
    )
    assert len(updated) == 1
    assert updated[0].status == "active"
    assert (
        len(
            client.lookup_locations(
                f"sha256:file:{HEX_B}", site="aws-us-west-2", status="active"
            )
        )
        == 1
    )

    # Update via O(1) identity shard
    evicted = client.update_location_status(
        identity=f"sha256:file:{HEX_C}",
        location_uri="file:///cfs/outputs/summary.parquet",
        new_status="evicted",
    )
    assert len(evicted) == 1
    assert evicted[0].status == "evicted"

    # Receipts publish & merge
    receipt_1 = ValidationReceipt(
        role="population.core",
        kind="file",
        digest=f"sha256:file:{HEX_B}",
        ok=True,
        checked_at="2026-12-08T11:00:00Z",
    )
    receipt_2 = ValidationReceipt(
        role="outputs.summary",
        kind="file",
        digest=f"sha256:file:{HEX_C}",
        ok=True,
        checked_at="2026-12-08T11:05:00Z",
    )
    client.publish_receipts(manifest.canonical_digest, [receipt_1])
    client.publish_receipts(manifest.canonical_digest, [receipt_2])
    loaded_receipts = client.get_receipts(manifest.canonical_digest)
    assert {r.role for r in loaded_receipts} == {"population.core", "outputs.summary"}


def test_directory_registry_locking_stale_timeout_and_concurrency(
    tmp_path: Path,
) -> None:
    registry_root = tmp_path / "registry"
    client = DirectoryRegistryClient(
        registry_root, lock_timeout_seconds=0.15, stale_lock_seconds=0.05
    )

    # Stale lock is cleaned up and write succeeds
    digest_str = f"sha256:file:{HEX_A}"
    loc_shard = (
        registry_root
        / "locations"
        / "sha256~~file"
        / HEX_A[:2]
        / f"{HEX_A}.locations.json"
    )
    lock_file = loc_shard.with_name(f"{loc_shard.name}.lock")
    lock_file.parent.mkdir(parents=True, exist_ok=True)
    old_ts = time.time() - 120.0
    lock_file.write_text(f"pid=999999\ntimestamp={old_ts:.6f}\n", encoding="utf-8")

    client.register_location(
        ByteLocationRecord(
            digest=digest_str,
            uri="s3://bucket/a.parquet",
            site="aws-us-west-2",
            status="active",
        )
    )
    assert not lock_file.exists()

    # Fresh lock held by another worker times out
    strict_client = DirectoryRegistryClient(
        registry_root, lock_timeout_seconds=0.1, stale_lock_seconds=60.0
    )
    lock_file.write_text(f"pid=999999\ntimestamp={time.time():.6f}\n", encoding="utf-8")
    with pytest.raises(TimeoutError):
        strict_client.register_location(
            ByteLocationRecord(
                digest=digest_str,
                uri="s3://bucket/b.parquet",
                site="aws-us-west-2",
                status="active",
            )
        )
    lock_file.unlink()

    # Concurrent registrations on the same shard merge without losing records
    concurrent_client = DirectoryRegistryClient(
        registry_root, lock_timeout_seconds=5.0, stale_lock_seconds=60.0
    )

    def _register(idx: int) -> None:
        concurrent_client.register_location(
            ByteLocationRecord(
                digest=digest_str,
                uri=f"s3://bucket/item_{idx}.parquet",
                site="aws-us-west-2",
                status="active",
            )
        )

    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(_register, range(8)))

    found = concurrent_client.lookup_locations(digest_str, status="active")
    assert len(found) == 9


def test_export_bundle_selective_roles_layout_modes_and_guards(tmp_path: Path) -> None:
    src_dir = tmp_path / "source"
    src_dir.mkdir()
    ckpt_file = src_dir / "skims.bin"
    ckpt_file.write_bytes(b"checkpoint-bytes")
    summary_file = src_dir / "metrics.csv"
    summary_file.write_text("metric,value\nvmt,123\n", encoding="utf-8")
    detail_dir = src_dir / "pop_store"
    detail_dir.mkdir()
    (detail_dir / "part-0.txt").write_text("detailed", encoding="utf-8")

    ckpt_digest = str(digest_file(ckpt_file))
    summary_digest = str(digest_file(summary_file))
    detail_digest = str(compute_digest(detail_dir, driver="directory"))

    manifest = RealizationManifest(
        scenario="pilates/austin/2030",
        entries={
            "transportation.skims": ManifestEntry(
                kind="file", digest=ckpt_digest, role_class="checkpoint"
            ),
            "outputs.metrics": ManifestEntry(
                kind="file", digest=summary_digest, role_class="summary"
            ),
            "population.detailed": ManifestEntry(
                kind="directory", digest=detail_digest, role_class="detailed_output"
            ),
        },
    )

    index = LocationIndex.from_records(
        [
            ByteLocationRecord(
                digest=ckpt_digest,
                uri=ckpt_file.as_uri(),
                site="lbnl-lawrencium",
                status="active",
            ),
            ByteLocationRecord(
                digest=summary_digest,
                uri=summary_file.as_uri(),
                site="lbnl-lawrencium",
                status="active",
            ),
            ByteLocationRecord(
                digest=detail_digest,
                uri="s3://archive-bucket/pop_store",
                site="aws-us-west-2",
                status="archived",
            ),
        ]
    )

    # Disallow symlink mode
    with pytest.raises(ValueError, match="copy_mode"):
        export_bundle(
            manifest,
            index,
            tmp_path / "bad_bundle",
            copy_mode="symlink",  # type: ignore[arg-type]
            current_site="lbnl-lawrencium",
        )

    # Default Proposal 5 filtering copies checkpoint & summary, retains detailed_output archive record
    bundle_hardlink = tmp_path / "bundle_hardlink"
    receipt = ValidationReceipt(
        role="transportation.skims",
        kind="file",
        digest=ckpt_digest,
        ok=True,
    )
    res = export_bundle(
        manifest,
        index,
        bundle_hardlink,
        current_site="lbnl-lawrencium",
        receipts=[receipt],
    )
    assert res.copied_roles == ("outputs.metrics", "transportation.skims")
    assert res.retained_roles == ("population.detailed",)
    assert res.missing_roles == ()
    assert res.receipts_path == bundle_hardlink / "receipts.json"

    expected_ckpt = (
        bundle_hardlink / "checkpoints" / "transportation.skims" / "skims.bin"
    )
    expected_summary = (
        bundle_hardlink / "outputs" / "summaries" / "outputs.metrics" / "metrics.csv"
    )
    assert expected_ckpt.exists()
    assert expected_summary.exists()
    assert os.stat(expected_ckpt).st_ino == os.stat(ckpt_file).st_ino

    # Exported bundle verifies cleanly for copied role classes
    report = verify_manifest(
        RealizationManifest.load(res.manifest_path),
        res.locations_path,
        role_classes=["checkpoint", "summary"],
    )
    assert report.ok
    assert report.skipped_roles == ("population.detailed",)

    # Retained archive record is preserved in bundle locations.json
    loaded_locs = LocationIndex.load(res.locations_path)
    retained_locs = loaded_locs.lookup(detail_digest, status="archived")
    assert len(retained_locs) == 1
    assert retained_locs[0].uri == "s3://archive-bucket/pop_store"

    # copy_mode="copy" with custom role_layout creates independent copy
    bundle_copy = tmp_path / "bundle_copy"
    res_copy = export_bundle(
        manifest,
        index,
        bundle_copy,
        roles=["transportation.skims"],
        role_layout={"transportation.skims": Path("checkpoints/y2030/skims.bin")},
        copy_mode="copy",
        current_site="lbnl-lawrencium",
    )
    copied_ckpt = bundle_copy / "checkpoints" / "y2030" / "skims.bin"
    assert copied_ckpt.exists()
    assert os.stat(copied_ckpt).st_ino != os.stat(ckpt_file).st_ino
    assert res_copy.copied_roles == ("transportation.skims",)

    # Path traversal in role_layout is rejected
    for bad_dest in ("../escape.bin", "/abs/path.bin", "s3://bucket/x", "a\\b.bin"):
        with pytest.raises(ValueError):
            export_bundle(
                manifest,
                index,
                tmp_path / "bundle_escape",
                roles=["transportation.skims"],
                role_layout={"transportation.skims": bad_dest},
                current_site="lbnl-lawrencium",
            )


def test_verify_manifest_with_registry_client_and_directory_export(
    tmp_path: Path,
) -> None:
    src_dir = tmp_path / "pop_store"
    src_dir.mkdir()
    (src_dir / "a.txt").write_text("alpha", encoding="utf-8")
    dir_digest = str(compute_digest(src_dir, driver="directory"))

    manifest = RealizationManifest(
        entries={
            "population.store": ManifestEntry(kind="directory", digest=dir_digest),
        }
    )
    client = DirectoryRegistryClient(tmp_path / "registry")
    client.publish_manifest(
        manifest,
        locations=[
            ByteLocationRecord(
                digest=dir_digest,
                uri=src_dir.as_uri(),
                site="anl-polaris",
                status="active",
            )
        ],
    )

    report = verify_manifest(manifest, client, current_site="anl-polaris")
    assert report.ok
    assert report.checked_roles == ("population.store",)

    # Exporting from RegistryClient with copy_mode="copy" copies directory without symlinks
    bundle_dir = tmp_path / "dir_bundle"
    export_res = export_bundle(
        manifest,
        client,
        bundle_dir,
        copy_mode="copy",
        current_site="anl-polaris",
    )
    staged_file = bundle_dir / "population.store" / "pop_store" / "a.txt"
    assert staged_file.exists()
    assert not staged_file.is_symlink()
    assert os.stat(staged_file).st_ino != os.stat(src_dir / "a.txt").st_ino
    assert verify_manifest(
        RealizationManifest.load(export_res.manifest_path), export_res.locations_path
    ).ok


def test_export_bundle_collisions_and_upfront_receipt_validation(
    tmp_path: Path,
) -> None:
    src_dir = tmp_path / "source"
    src_dir.mkdir()
    file_a = src_dir / "a.bin"
    file_a.write_bytes(b"alpha")
    file_b = src_dir / "b.bin"
    file_b.write_bytes(b"beta")

    digest_a = str(digest_file(file_a))
    digest_b = str(digest_file(file_b))
    manifest = RealizationManifest(
        entries={
            "role.a": ManifestEntry(
                kind="file", digest=digest_a, role_class="checkpoint"
            ),
            "role.b": ManifestEntry(
                kind="file", digest=digest_b, role_class="checkpoint"
            ),
        }
    )
    index = LocationIndex.from_records(
        [
            ByteLocationRecord(
                digest=digest_a,
                uri=file_a.as_uri(),
                site="lbnl-lawrencium",
                status="active",
            ),
            ByteLocationRecord(
                digest=digest_b,
                uri=file_b.as_uri(),
                site="lbnl-lawrencium",
                status="active",
            ),
        ]
    )

    # Reserved sidecar names are rejected
    for reserved in ("manifest.json", "locations.json", "receipts.json"):
        with pytest.raises(ValueError, match="reserved bundle sidecar"):
            export_bundle(
                manifest,
                index,
                tmp_path / "reserved_bundle",
                roles=["role.a"],
                role_layout={"role.a": reserved},
                current_site="lbnl-lawrencium",
            )

    # Duplicate destination paths across roles are rejected
    with pytest.raises(ValueError, match="Duplicate export_bundle destination"):
        export_bundle(
            manifest,
            index,
            tmp_path / "dup_bundle",
            role_layout={
                "role.a": "shared/data.bin",
                "role.b": Path("shared/data.bin"),
            },
            current_site="lbnl-lawrencium",
        )

    # Mismatched receipts fail upfront without creating bundle_root
    mismatched_receipts = ReceiptSet(
        manifest_digest=f"manifest_v1:sha256:{'9' * 64}",
        receipts=(),
    )
    untouched_bundle = tmp_path / "untouched_bundle"
    with pytest.raises(ValueError, match="does not match manifest"):
        export_bundle(
            manifest,
            index,
            untouched_bundle,
            current_site="lbnl-lawrencium",
            receipts=mismatched_receipts,
        )
    assert not untouched_bundle.exists()


def test_copy_or_hardlink_replaces_preexisting_symlink_to_src(tmp_path: Path) -> None:
    src = tmp_path / "src.bin"
    src.write_bytes(b"payload")
    dst = tmp_path / "dst.bin"
    dst.symlink_to(src)
    assert dst.is_symlink()

    _copy_or_hardlink_file(src, dst, copy_mode="copy")
    assert dst.exists()
    assert not dst.is_symlink()
    assert dst.read_bytes() == b"payload"


def test_publish_manifest_upfront_validation_prevents_partial_writes(
    tmp_path: Path,
) -> None:
    registry_root = tmp_path / "registry"
    client = DirectoryRegistryClient(registry_root)
    manifest = _make_manifest()
    loc = ByteLocationRecord(
        digest=f"sha256:file:{HEX_B}",
        uri="s3://bucket/pop.parquet",
        site="aws-us-west-2",
        status="active",
    )
    receipt = ValidationReceipt(
        role="population.core",
        kind="file",
        digest=f"sha256:file:{HEX_B}",
        ok=True,
    )

    with pytest.raises(ValueError):
        client.publish_manifest(
            manifest,
            locations=[loc],
            receipts=[receipt],
            namespace="../bad",
            alias="ok",
        )
    with pytest.raises(ValueError):
        client.publish_manifest(
            manifest,
            locations=[loc],
            receipts=[receipt],
            namespace="synergy",
            alias="bad/../../alias",
        )
    with pytest.raises(ValueError, match="reason"):
        client.publish_manifest(
            manifest,
            locations=[loc],
            receipts=[receipt],
            namespace="synergy",
            alias="valid",
            reason="   ",
        )

    assert not (registry_root / "manifests").exists()
    assert not (registry_root / "locations").exists()
    assert not (registry_root / "receipts").exists()


def test_export_bundle_options_missing_roles_and_cyclic_symlink(
    tmp_path: Path,
) -> None:
    source_root = tmp_path / "src_root"
    source_root.mkdir()
    summary_file = source_root / "summary.csv"
    summary_file.write_text("k,v\na,1\n", encoding="utf-8")
    summary_digest = str(digest_file(summary_file))

    missing_digest = f"sha256:file:{HEX_A}"
    manifest = RealizationManifest(
        entries={
            "outputs.summary": ManifestEntry(
                kind="file", digest=summary_digest, role_class="summary"
            ),
            "population.core": ManifestEntry(
                kind="file", digest=missing_digest, role_class="checkpoint"
            ),
        }
    )

    # Bundle-relative locations with explicit source_bundle_root override
    locs_file = tmp_path / "other_dir" / "locations.json"
    locs_file.parent.mkdir()
    LocationIndex.from_records(
        [
            ByteLocationRecord(
                digest=summary_digest,
                uri="summary.csv",
                site="bundle",
                status="active",
            )
        ]
    ).save(locs_file)

    out_bundle = tmp_path / "exported"
    res = export_bundle(
        manifest,
        locs_file,
        out_bundle,
        include_role_classes=["summary", "checkpoint"],
        role_layout=lambda role, entry: f"custom/{entry.role_class}/{role}.dat",
        source_bundle_root=source_root,
        strict=False,
    )
    assert res.copied_roles == ("outputs.summary",)
    assert res.missing_roles == ("population.core",)
    assert res.retained_roles == ()
    assert (out_bundle / "custom" / "summary" / "outputs.summary.dat").exists()

    # Cyclic directory symlink is rejected with ValueError
    cyclic_dir = tmp_path / "cyclic_dir"
    cyclic_dir.mkdir()
    (cyclic_dir / "file.txt").write_text("hi", encoding="utf-8")
    (cyclic_dir / "loop").symlink_to(cyclic_dir, target_is_directory=True)
    cyclic_digest = f"sha256:directory:{HEX_C}"
    cyclic_manifest = RealizationManifest(
        entries={"dir.role": ManifestEntry(kind="directory", digest=cyclic_digest)}
    )
    cyclic_index = LocationIndex.from_records(
        [
            ByteLocationRecord(
                digest=cyclic_digest,
                uri=cyclic_dir.as_uri(),
                site="lbnl-lawrencium",
                status="active",
            )
        ]
    )
    with pytest.raises(ValueError, match="Cyclic directory symlink"):
        export_bundle(
            cyclic_manifest,
            cyclic_index,
            tmp_path / "cyclic_bundle",
            current_site="lbnl-lawrencium",
        )


def test_update_location_status_combined_filters_and_invalid_inputs(
    tmp_path: Path,
) -> None:
    client = DirectoryRegistryClient(tmp_path / "registry")
    digest_b = f"sha256:file:{HEX_B}"
    rec_1 = ByteLocationRecord(
        digest=digest_b,
        uri="s3://bucket/one.parquet",
        site="aws-us-west-2",
        status="pending_transfer",
        transfer_ref="globus:1",
    )
    rec_2 = ByteLocationRecord(
        digest=digest_b,
        uri="s3://bucket/two.parquet",
        site="aws-us-west-2",
        status="pending_transfer",
        transfer_ref="globus:2",
    )
    client.register_location(rec_1)
    client.register_location(rec_2)

    with pytest.raises(ValueError, match="Invalid new_status"):
        client.update_location_status(
            transfer_ref="globus:1",
            new_status="bogus",  # type: ignore[arg-type]
        )

    with pytest.raises(ValueError, match="requires at least one"):
        client.update_location_status(new_status="active")

    # Combined filters match only the intersecting record
    updated = client.update_location_status(
        identity=digest_b,
        transfer_ref="globus:1",
        location_uri="s3://bucket/one.parquet",
        new_status="active",
    )
    assert len(updated) == 1
    assert updated[0].uri == "s3://bucket/one.parquet"
    assert updated[0].status == "active"

    # Non-matching combined filter leaves rec_2 untouched
    assert (
        client.update_location_status(
            transfer_ref="globus:1",
            location_uri="s3://bucket/two.parquet",
            new_status="evicted",
        )
        == ()
    )
    remaining_pending = client.lookup_locations(digest_b, status="pending_transfer")
    assert len(remaining_pending) == 1
    assert remaining_pending[0].uri == "s3://bucket/two.parquet"


def test_export_bundle_reexport_directory_clears_leftover_files(tmp_path: Path) -> None:
    src_dir = tmp_path / "src_store"
    src_dir.mkdir()
    (src_dir / "part1.bin").write_bytes(b"v2-data")
    dir_digest = str(compute_digest(src_dir, driver="directory"))

    manifest = RealizationManifest(
        entries={
            "store.dir": ManifestEntry(
                kind="directory", digest=dir_digest, role_class="checkpoint"
            )
        }
    )
    index = LocationIndex.from_records(
        [
            ByteLocationRecord(
                digest=dir_digest,
                uri=src_dir.as_uri(),
                site="lbnl-lawrencium",
                status="active",
            )
        ]
    )

    bundle_root = tmp_path / "bundle"
    stale_dir = bundle_root / "checkpoints" / "store.dir" / "src_store"
    stale_dir.mkdir(parents=True)
    (stale_dir / "leftover.bin").write_bytes(b"stale")

    res = export_bundle(manifest, index, bundle_root, current_site="lbnl-lawrencium")
    assert res.copied_roles == ("store.dir",)
    assert not (stale_dir / "leftover.bin").exists()
    assert (stale_dir / "part1.bin").read_bytes() == b"v2-data"
    assert verify_manifest(manifest, res.locations_path).ok


def test_export_bundle_verify_rejects_stale_source_and_allows_custom_kind(
    tmp_path: Path,
) -> None:
    src_file = tmp_path / "data.bin"
    src_file.write_bytes(b"actual-bytes")
    wrong_digest = f"sha256:file:{HEX_A}"

    manifest = RealizationManifest(
        entries={"role.a": ManifestEntry(kind="file", digest=wrong_digest)}
    )
    index = LocationIndex.from_records(
        [
            ByteLocationRecord(
                digest=wrong_digest,
                uri=src_file.as_uri(),
                site="lbnl-lawrencium",
                status="active",
            )
        ]
    )

    with pytest.raises(ValueError, match="verification failed"):
        export_bundle(
            manifest,
            index,
            tmp_path / "verified_bundle",
            current_site="lbnl-lawrencium",
        )

    res = export_bundle(
        manifest,
        index,
        tmp_path / "unverified_bundle",
        current_site="lbnl-lawrencium",
        verify=False,
    )
    assert res.copied_roles == ("role.a",)

    # Unregistered custom kind passes verify=True via allow_unverified=True
    custom_manifest = RealizationManifest(
        entries={
            "custom.role": ManifestEntry(
                kind="unregistered_custom", digest=wrong_digest
            )
        }
    )
    custom_res = export_bundle(
        custom_manifest,
        index,
        tmp_path / "custom_bundle",
        current_site="lbnl-lawrencium",
    )
    assert custom_res.copied_roles == ("custom.role",)


def test_export_bundle_upfront_source_resolution_no_partial_bundle(
    tmp_path: Path,
) -> None:
    src_a = tmp_path / "a.bin"
    src_a.write_bytes(b"alpha")
    digest_a = str(digest_file(src_a))
    digest_b = f"sha256:file:{HEX_B}"

    manifest = RealizationManifest(
        entries={
            "role.a": ManifestEntry(kind="file", digest=digest_a),
            "role.b": ManifestEntry(kind="file", digest=digest_b),
        }
    )
    index = LocationIndex.from_records(
        [
            ByteLocationRecord(
                digest=digest_a,
                uri=src_a.as_uri(),
                site="lbnl-lawrencium",
                status="active",
            )
        ]
    )

    bundle_root = tmp_path / "never_created"
    with pytest.raises(FileNotFoundError, match="role.b"):
        export_bundle(
            manifest, index, bundle_root, current_site="lbnl-lawrencium", strict=True
        )
    assert not bundle_root.exists()


def test_export_bundle_case_insensitive_sidecars_and_prefix_collisions(
    tmp_path: Path,
) -> None:
    src_a = tmp_path / "a.bin"
    src_a.write_bytes(b"alpha")
    src_b = tmp_path / "b.bin"
    src_b.write_bytes(b"beta")
    digest_a = str(digest_file(src_a))
    digest_b = str(digest_file(src_b))

    manifest = RealizationManifest(
        entries={
            "role.a": ManifestEntry(kind="file", digest=digest_a),
            "role.b": ManifestEntry(kind="file", digest=digest_b),
        }
    )
    index = LocationIndex.from_records(
        [
            ByteLocationRecord(
                digest=digest_a,
                uri=src_a.as_uri(),
                site="lbnl-lawrencium",
                status="active",
            ),
            ByteLocationRecord(
                digest=digest_b,
                uri=src_b.as_uri(),
                site="lbnl-lawrencium",
                status="active",
            ),
        ]
    )

    for bad_sidecar in (
        "Manifest.JSON",
        "LOCATIONS.json",
        "Receipts.json",
        "manifest.json/z",
        "Manifest.JSON/z",
    ):
        with pytest.raises(ValueError, match="reserved bundle sidecar"):
            export_bundle(
                manifest,
                index,
                tmp_path / "sidecar_bundle",
                roles=["role.a"],
                role_layout={"role.a": bad_sidecar},
                current_site="lbnl-lawrencium",
            )

    for layout in (
        {"role.a": "x", "role.b": "x/y"},
        {"role.a": "x/y", "role.b": "x"},
        {"role.a": "X", "role.b": "x/y"},
    ):
        bundle_dir = tmp_path / "prefix_bundle"
        with pytest.raises(ValueError, match="prefix collision"):
            export_bundle(
                manifest,
                index,
                bundle_dir,
                role_layout=layout,
                current_site="lbnl-lawrencium",
            )
        assert not bundle_dir.exists()


def test_export_bundle_empty_include_role_classes_guard(tmp_path: Path) -> None:
    src_a = tmp_path / "a.bin"
    src_a.write_bytes(b"alpha")
    digest_a = str(digest_file(src_a))
    manifest = RealizationManifest(
        entries={
            "role.a": ManifestEntry(
                kind="file", digest=digest_a, role_class="checkpoint"
            )
        }
    )
    index = LocationIndex.from_records(
        [
            ByteLocationRecord(
                digest=digest_a,
                uri=src_a.as_uri(),
                site="lbnl-lawrencium",
                status="active",
            )
        ]
    )
    with pytest.raises(ValueError, match="matched 0 targeted roles"):
        export_bundle(
            manifest,
            index,
            tmp_path / "empty_filter",
            include_role_classes=["summary"],
            current_site="lbnl-lawrencium",
        )


def test_shard_lock_token_checked_stale_break_and_release(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    target = tmp_path / "shard.json"
    lock_path = tmp_path / "shard.json.lock"

    # Holding lock writes a token and does not unlink if replaced by another owner
    with _acquire_shard_lock(target, timeout_seconds=1.0, stale_after_seconds=60.0):
        content = lock_path.read_text(encoding="utf-8")
        assert "token=" in content
        lock_path.write_text(
            "pid=999999\ntimestamp=9999999999.0\ntoken=other-owner\n",
            encoding="utf-8",
        )
    assert lock_path.exists()
    assert "token=other-owner" in lock_path.read_text(encoding="utf-8")
    lock_path.unlink()

    # Stale lock break skips unlink if token changes between inspect and re-read
    lock_path.write_text(
        f"pid=111\ntimestamp={time.time() - 120.0:.6f}\ntoken=stale-tok\n",
        encoding="utf-8",
    )
    import consist.manifest as manifest_mod

    orig_inspect = manifest_mod._inspect_stale_lock
    swapped = False

    def _swap_after_first_inspect(path: Path, *, stale_after_seconds: float):
        nonlocal swapped
        res = orig_inspect(path, stale_after_seconds=stale_after_seconds)
        if not swapped:
            swapped = True
            # Another waiter broke the stale lock and wrote a fresh token
            path.write_text(
                f"pid=222\ntimestamp={time.time():.6f}\ntoken=fresh-tok\n",
                encoding="utf-8",
            )
        return res

    monkeypatch.setattr(manifest_mod, "_inspect_stale_lock", _swap_after_first_inspect)
    with pytest.raises(TimeoutError):
        with _acquire_shard_lock(
            target, timeout_seconds=0.05, stale_after_seconds=10.0
        ):
            pass
    assert "token=fresh-tok" in lock_path.read_text(encoding="utf-8")


def test_alias_role_classes_and_resolve_manifest_round_trip(tmp_path: Path) -> None:
    # Empty role_classes omitted from JSON
    plain_alias = AliasResolution(
        namespace="synergy",
        alias="baseline",
        target_digest=f"manifest_v1:sha256:{HEX_A}",
        reason="init",
    )
    assert "role_classes" not in plain_alias.to_dict()
    assert AliasResolution.from_dict(plain_alias.to_dict()) == plain_alias

    with pytest.raises(ValueError, match="role_classes"):
        AliasResolution(
            namespace="synergy",
            alias="baseline",
            target_digest=f"manifest_v1:sha256:{HEX_A}",
            reason="init",
            role_classes={"role.a": "  "},
        )

    client = DirectoryRegistryClient(tmp_path / "registry")
    manifest = _make_manifest(scenario="austin-2030", meta={"year": 2030})
    digest = client.publish_manifest(
        manifest,
        alias="baseline",
        namespace="synergy",
        reason="publish",
        assigned_by="ci",
    )

    # get_manifest remains unannotated
    unannotated = client.get_manifest(digest)
    assert unannotated is not None
    assert unannotated.scenario is None
    assert unannotated.meta == {}
    assert all(e.role_class is None for e in unannotated.entries.values())

    # Alias carries role_classes and resolve_manifest re-hydrates annotations
    alias_res = client.resolve_alias("synergy", "baseline")
    assert alias_res is not None
    assert dict(alias_res.role_classes) == {
        "outputs.summary": "summary",
        "population.core": "checkpoint",
    }

    resolved = resolve_manifest(client, "synergy", "baseline")
    assert resolved is not None
    assert resolved.canonical_digest == manifest.canonical_digest
    assert resolved.scenario == "austin-2030"
    assert dict(resolved.meta) == {"year": 2030}
    assert resolved.entries["population.core"].role_class == "checkpoint"
    assert resolved.entries["outputs.summary"].role_class == "summary"

    assert resolve_manifest(client, "synergy", "missing") is None
    with pytest.raises(NotImplementedError):
        resolve_manifest(client, "synergy", "baseline", as_of="2026-12-08T00:00:00Z")

    # promote_alias rejects unknown role_classes when target manifest is in registry
    with pytest.raises(ValueError, match="unknown role"):
        client.promote_alias(
            "synergy",
            "baseline",
            digest,
            reason="bad role_classes",
            role_classes={"no.such.role": "checkpoint"},
        )

    # promote_alias allows role_classes when target manifest is not in registry
    future_digest = f"manifest_v1:sha256:{HEX_C}"
    promoted = client.promote_alias(
        "synergy",
        "future",
        future_digest,
        reason="pre-register",
        role_classes={"population.core": "checkpoint"},
    )
    assert dict(promoted.role_classes) == {"population.core": "checkpoint"}
    assert resolve_manifest(client, "synergy", "future") is None


def test_registry_rejects_non_uri_bundle_site_and_enforces_manifest_tie_in(
    tmp_path: Path,
) -> None:
    client = DirectoryRegistryClient(tmp_path / "registry")
    manifest = _make_manifest()

    rel_rec = ByteLocationRecord(
        digest=f"sha256:file:{HEX_A}",
        uri="checkpoints/pop.parquet",
        site="aws-us-west-2",
    )
    bundle_rec = ByteLocationRecord(
        digest=f"sha256:file:{HEX_A}",
        uri="s3://bucket/pop.parquet",
        site="bundle",
    )
    for bad_rec in (rel_rec, bundle_rec):
        with pytest.raises(ValueError):
            client.register_location(bad_rec)
        with pytest.raises(ValueError):
            client.publish_manifest(manifest, locations=[bad_rec])

    # promote_alias requires manifest_v1:sha256 scheme
    with pytest.raises(ValueError, match="manifest_v1:sha256"):
        client.promote_alias(
            "synergy", "bad-scheme", f"sha256:file:{HEX_A}", reason="bad"
        )

    # publish_manifest requires location digests to match manifest entries
    unrelated_rec = ByteLocationRecord(
        digest=f"sha256:file:{'9' * 64}",
        uri="s3://bucket/unrelated.parquet",
        site="aws-us-west-2",
    )
    with pytest.raises(ValueError, match="does not match any entry"):
        client.publish_manifest(manifest, locations=[unrelated_rec])


def test_registry_preserves_entry_meta_and_non_monotonic_eviction_updates(
    tmp_path: Path,
) -> None:
    src_file = tmp_path / "data.bin"
    src_file.write_bytes(b"payload")
    file_digest = digest_file(src_file)

    manifest = RealizationManifest(
        scenario="scen-1",
        meta={"top": "val"},
        entries={
            "role.a": ManifestEntry(
                kind="file",
                digest=file_digest,
                role_class="checkpoint",
                meta={"producer": "synergy-schema"},
            )
        },
    )
    client = DirectoryRegistryClient(tmp_path / "registry")
    rec = ByteLocationRecord(
        digest=file_digest,
        uri="s3://bucket/data.bin",
        site="aws-us-west-2",
        status="active",
        transfer_ref="tx-1",
    )
    client.publish_manifest(
        manifest,
        locations=[rec],
        namespace="synergy",
        alias="latest",
        reason="publish",
    )

    resolved = resolve_manifest(client, "synergy", "latest")
    assert resolved is not None
    assert dict(resolved.entries["role.a"].meta) == {"producer": "synergy-schema"}

    # Updating status to evicted within the same second must not roll back to active.
    updated = client.update_location_status(transfer_ref="tx-1", new_status="evicted")
    assert len(updated) == 1
    assert updated[0].status == "evicted"
    assert len(client.lookup_locations(file_digest, status="active")) == 0

    # register_location with observed_at=None and status="archived" also supersedes.
    client.register_location(
        ByteLocationRecord(
            digest=file_digest,
            uri="s3://bucket/data.bin",
            site="aws-us-west-2",
            status="archived",
        )
    )
    archived = client.lookup_locations(file_digest, status="archived")
    assert len(archived) == 1
    assert archived[0].status == "archived"


def test_export_bundle_shared_container_shapefile_and_strips_local_file_uris(
    tmp_path: Path,
) -> None:
    import sqlite3
    from consist.digest import compute_ctd2_digest

    db_path = tmp_path / "shared.sqlite"
    with sqlite3.connect(db_path) as conn:
        conn.execute("CREATE TABLE A (id INTEGER)")
        conn.execute("INSERT INTO A VALUES (1)")
        conn.execute("CREATE TABLE B (id INTEGER)")
        conn.execute("INSERT INTO B VALUES (2)")
        conn.commit()

    d_a = str(compute_ctd2_digest(db_path, sqlite_table="A"))
    d_b = str(compute_ctd2_digest(db_path, sqlite_table="B"))

    shp_dir = tmp_path / "shp_src"
    shp_dir.mkdir()
    shp = shp_dir / "zones.shp"
    shp.write_bytes(b"shp-bytes")
    (shp_dir / "zones.shx").write_bytes(b"shx-bytes")
    (shp_dir / "zones.dbf").write_bytes(b"dbf-bytes")
    (shp_dir / "zones.prj").write_text("WGS84", encoding="utf-8")
    d_shp = str(compute_digest(shp, driver="shapefile"))

    manifest = RealizationManifest(
        entries={
            "tbl.a": ManifestEntry(
                kind="table", digest=d_a, parameters={"sqlite_table": "A"}
            ),
            "tbl.b": ManifestEntry(
                kind="table", digest=d_b, parameters={"sqlite_table": "B"}
            ),
            "zones": ManifestEntry(kind="shapefile", digest=d_shp),
        }
    )
    locs = LocationIndex.from_records(
        [
            ByteLocationRecord(
                digest=d_a, uri=db_path.as_uri(), site="local", member="A"
            ),
            ByteLocationRecord(
                digest=d_b, uri=db_path.as_uri(), site="local", member="B"
            ),
            ByteLocationRecord(digest=d_shp, uri=shp.as_uri(), site="local"),
            ByteLocationRecord(
                digest=d_shp,
                uri="s3://archive/zones.shp",
                site="aws-archive",
                status="archived",
            ),
        ]
    )

    bundle_root = tmp_path / "bundle"
    res = export_bundle(
        manifest,
        locs,
        bundle_root,
        current_site="local",
        role_layout={
            "tbl.a": "checkpoints/shared.sqlite",
            "tbl.b": "checkpoints/shared.sqlite",
            "zones": "inputs/zones.shp",
        },
        verify=True,
    )
    assert res.verification_report is not None
    assert res.verification_report.ok
    assert (bundle_root / "inputs" / "zones.dbf").exists()

    exported_locs = LocationIndex.load(res.locations_path)
    # No site="local" or file:// URIs leaked into the exported bundle.
    assert all(
        r.site != "local" and not r.uri.startswith("file://")
        for r in exported_locs.records()
    )
    assert any(r.uri == "s3://archive/zones.shp" for r in exported_locs.records())


def test_resolve_location_path_with_registry_client_and_status_filters(
    tmp_path: Path,
) -> None:
    from consist.manifest import resolve_location_path

    data_file = tmp_path / "data.bin"
    data_file.write_bytes(b"abc")
    d = digest_file(data_file)
    manifest = RealizationManifest(
        entries={"data": ManifestEntry(kind="file", digest=d)}
    )

    client = DirectoryRegistryClient(tmp_path / "reg")
    client.publish_manifest(
        manifest,
        locations=[
            ByteLocationRecord(
                digest=d,
                uri=data_file.as_uri(),
                site="workstation",
                status="archived",
            )
        ],
    )
    assert (
        resolve_location_path(
            manifest, client, "data", current_site="workstation", status="active"
        )
        is None
    )
    assert (
        resolve_location_path(
            manifest, client, "data", current_site="workstation", status="all"
        )
        == data_file
    )
    assert (
        resolve_location_path(
            manifest, client, "data", current_site="workstation", status=None
        )
        == data_file
    )


def test_alias_annotation_preservation_noop_republish_and_cas(tmp_path: Path) -> None:
    client = DirectoryRegistryClient(tmp_path / "registry")
    manifest = _make_manifest(
        scenario="austin/2030",
        meta={"region": "austin"},
        with_role_classes=True,
    )
    digest = client.publish_manifest(
        manifest,
        namespace="synergy",
        alias="baseline",
        reason="initial",
        assigned_by="ci",
    )

    # Re-publishing identical manifest + alias + annotations is a no-op (no revision bump).
    client.publish_manifest(
        manifest,
        namespace="synergy",
        alias="baseline",
        reason="republish",
        assigned_by="ci",
    )
    res1 = client.resolve_alias("synergy", "baseline")
    assert res1 is not None
    assert res1.revision == 1

    # Bare promote_alias on the same digest preserves scenario, meta, role_classes, entry_meta.
    promoted = client.promote_alias(
        "synergy",
        "baseline",
        digest,
        reason="touch",
        entry_meta=None,
    )
    assert promoted.scenario == "austin/2030"
    assert dict(promoted.meta) == {"region": "austin"}
    assert dict(promoted.role_classes) == {
        "outputs.summary": "summary",
        "population.core": "checkpoint",
    }

    # publish_manifest enforces expected_current_digest CAS when provided.
    other = RealizationManifest(
        entries={
            "population.core": ManifestEntry(kind="file", digest=f"sha256:file:{HEX_C}")
        }
    )
    with pytest.raises(AliasConflictError):
        client.publish_manifest(
            other,
            namespace="synergy",
            alias="baseline",
            reason="cas-fail",
            expected_current_digest=f"manifest_v1:sha256:{'d' * 64}",
        )


def test_publish_manifest_reactivates_evicted_location_and_site_scoped_status(
    tmp_path: Path,
) -> None:
    client = DirectoryRegistryClient(tmp_path / "registry")
    manifest = _make_manifest(with_role_classes=False)
    digest_a = manifest.entries["population.core"].digest

    rec_site1 = ByteLocationRecord(
        digest=digest_a,
        uri="file:///shared/pop.parquet",
        site="site-a",
        status="active",
        observed_at="2026-01-01T00:00:00Z",
    )
    rec_site2 = ByteLocationRecord(
        digest=digest_a,
        uri="file:///shared/pop.parquet",
        site="site-b",
        status="active",
        observed_at="2026-01-01T00:00:00Z",
    )
    client.publish_manifest(manifest, locations=[rec_site1, rec_site2])

    # Site-scoped update_location_status only affects site-a, leaving site-b active.
    updated = client.update_location_status(
        location_uri="file:///shared/pop.parquet",
        site="site-a",
        new_status="evicted",
    )
    assert len(updated) == 1
    assert updated[0].site == "site-a"
    assert len(client.lookup_locations(digest_a, site="site-b", status="active")) == 1
    assert len(client.lookup_locations(digest_a, site="site-a", status="active")) == 0

    # Re-publishing the evicted record as active (even with its original old timestamp) re-activates it.
    client.publish_manifest(manifest, locations=[rec_site1])
    active_site1 = client.lookup_locations(digest_a, site="site-a", status="active")
    assert len(active_site1) == 1
    assert active_site1[0].status == "active"


def test_export_bundle_retained_file_uri_mixed_labels_cleanup_and_receipts(
    tmp_path: Path,
) -> None:
    ckpt_file = tmp_path / "ckpt.bin"
    ckpt_file.write_bytes(b"checkpoint-bytes")
    ckpt_digest = digest_file(ckpt_file)

    unlabeled_file = tmp_path / "unlabeled.bin"
    unlabeled_file.write_bytes(b"unlabeled-bytes")
    unlabeled_digest = digest_file(unlabeled_file)

    mixed_manifest = RealizationManifest(
        entries={
            "ckpt": ManifestEntry(
                kind="file", digest=ckpt_digest, role_class="checkpoint"
            ),
            "other": ManifestEntry(
                kind="file", digest=unlabeled_digest, role_class=None
            ),
        }
    )
    locs = LocationIndex.from_records(
        [
            ByteLocationRecord(
                digest=ckpt_digest, uri=ckpt_file.as_uri(), site="mpo-shared"
            ),
            ByteLocationRecord(
                digest=unlabeled_digest,
                uri="file:///mnt/mpo/shared/unlabeled.bin",
                site="mpo-shared",
            ),
        ]
    )

    # Mixed labelling with strict=True raises ValueError.
    with pytest.raises(ValueError, match="Mixed role_class labelling"):
        export_bundle(
            mixed_manifest,
            locs,
            tmp_path / "bundle_strict_fail",
            current_site="mpo-shared",
            strict=True,
        )

    # Non-strict retains non-local file:// URI for retained role and writes receipts.json.
    bundle_ok = tmp_path / "bundle_ok"
    res = export_bundle(
        mixed_manifest,
        locs,
        bundle_ok,
        current_site="mpo-shared",
        strict=False,
        verify=True,
    )
    assert res.copied_roles == ("ckpt",)
    assert res.retained_roles == ("other",)
    assert res.receipts_path == bundle_ok / "receipts.json"
    assert res.receipts_path.exists()
    loaded_locs = LocationIndex.load(res.locations_path)
    assert any(
        r.uri == "file:///mnt/mpo/shared/unlabeled.bin" and r.site == "mpo-shared"
        for r in loaded_locs.records()
    )

    # Failed post-export verification cleans up the bundle directory.
    bad_manifest = RealizationManifest(
        entries={
            "ckpt": ManifestEntry(
                kind="file",
                digest=f"sha256:file:{HEX_C}",
                role_class="checkpoint",
            )
        }
    )
    bad_locs = LocationIndex.from_records(
        [
            ByteLocationRecord(
                digest=f"sha256:file:{HEX_C}",
                uri=ckpt_file.as_uri(),
                site="mpo-shared",
            )
        ]
    )
    failed_bundle = tmp_path / "bundle_failed_verify"
    with pytest.raises(ValueError, match="Exported bundle verification failed"):
        export_bundle(
            bad_manifest,
            bad_locs,
            failed_bundle,
            current_site="mpo-shared",
            verify=True,
        )
    assert not failed_bundle.exists()


def test_publish_receipts_validates_role_and_digest_against_manifest(
    tmp_path: Path,
) -> None:
    client = DirectoryRegistryClient(tmp_path / "registry")
    manifest = _make_manifest(with_role_classes=False)
    digest = client.publish_manifest(manifest)

    bad_role_receipt = ValidationReceipt(
        role="nonexistent.role",
        kind="file",
        digest=manifest.entries["population.core"].digest,
        lineage="declared",
        ok=True,
        verifier="test",
    )
    with pytest.raises(ValueError, match="does not exist in manifest"):
        client.publish_receipts(digest, [bad_role_receipt])

    bad_digest_receipt = ValidationReceipt(
        role="population.core",
        kind="file",
        digest=f"sha256:file:{'d' * 64}",
        lineage="declared",
        ok=True,
        verifier="test",
    )
    with pytest.raises(ValueError, match="does not match manifest entry digest"):
        client.publish_receipts(digest, [bad_digest_receipt])


def test_export_bundle_existing_dest_cleans_up_dirs_and_shapefile_sidecars_on_failure(
    tmp_path: Path,
) -> None:
    src_dir = tmp_path / "src_dir"
    src_dir.mkdir()
    (src_dir / "part.txt").write_text("hello", encoding="utf-8")

    shp_dir = tmp_path / "shp_src"
    shp_dir.mkdir()
    shp_path = shp_dir / "zones.shp"
    dbf_path = shp_dir / "zones.dbf"
    shp_path.write_bytes(b"shp-bytes")
    dbf_path.write_bytes(b"dbf-bytes")

    dir_digest = compute_digest(src_dir, driver="directory")
    # Intentional wrong digest on shapefile triggers post-stage verification failure
    bad_shp_digest = f"sha256:file:{'0' * 64}"

    manifest = RealizationManifest(
        entries={
            "grid.dir": ManifestEntry(kind="directory", digest=dir_digest),
            "zones.shp": ManifestEntry(kind="shapefile", digest=bad_shp_digest),
        }
    )
    locs = LocationIndex.from_records(
        [
            ByteLocationRecord(
                digest=dir_digest,
                uri=src_dir.resolve().as_uri(),
                site="local",
            ),
            ByteLocationRecord(
                digest=bad_shp_digest,
                uri=shp_path.resolve().as_uri(),
                site="local",
            ),
        ]
    )

    existing_bundle = tmp_path / "existing_bundle"
    existing_bundle.mkdir()
    sentinel = existing_bundle / "keep.txt"
    sentinel.write_text("keep", encoding="utf-8")

    with pytest.raises(ValueError, match="Exported bundle verification failed"):
        export_bundle(
            manifest,
            locs,
            existing_bundle,
            current_site="local",
            verify=True,
        )

    assert sentinel.exists()
    assert not (existing_bundle / "manifest.json").exists()
    assert not (existing_bundle / "locations.json").exists()
    assert not (existing_bundle / "grid.dir").exists()
    assert not (existing_bundle / "zones.shp").exists()
    assert not (existing_bundle / "zones.dbf").exists()
