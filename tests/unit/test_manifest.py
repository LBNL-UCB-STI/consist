"""Unit tests for Wire-Format Slice 1a: consist.manifest and v1 manifest fixtures."""

from __future__ import annotations

from importlib import resources
import json
from pathlib import Path
import subprocess
import sys

import pytest

from consist.manifest import (
    ManifestEntry,
    RealizationManifest,
    diff_manifests,
    validate_namespace,
    validate_role_name,
)

_SHA_A = "a" * 64
_SHA_B = "b" * 64
_SHA_C = "c" * 64
_SHA_D = "d" * 64


def _entry(
    digest: str = f"sha256:file:{_SHA_A}",
    *,
    kind: str = "file",
    role_class: str | None = None,
    parameters: dict | None = None,
    derived_from: tuple[str, ...] = (),
    meta: dict | None = None,
) -> ManifestEntry:
    return ManifestEntry(
        kind=kind,
        digest=digest,
        role_class=role_class,
        parameters={} if parameters is None else parameters,
        derived_from=derived_from,
        meta={} if meta is None else meta,
    )


def test_layer1_import_isolation_subprocess() -> None:
    """Verify importing consist.manifest does not load heavy or Layer-2+ dependencies."""
    cmd = [
        sys.executable,
        "-c",
        (
            "import sys; "
            "import consist.manifest; "
            "forbidden = [m for m in sys.modules if any(x in m for x in "
            "('duckdb', 'pyarrow', 'pandas', 'sqlalchemy', 'sqlmodel', 'pydantic'))]; "
            "assert not forbidden, f'Forbidden modules loaded: {forbidden}'"
        ),
    ]
    res = subprocess.run(cmd, capture_output=True, text=True)
    assert res.returncode == 0, f"STDOUT: {res.stdout}\nSTDERR: {res.stderr}"


def test_golden_manifest_v1_fixture_and_round_trip(tmp_path: Path) -> None:
    fixtures_dir = resources.files("consist.contracts.fixtures.v1")
    expected = json.loads(
        (fixtures_dir / "manifest_v1.expected.json").read_text(encoding="utf-8")
    )

    with resources.as_file(fixtures_dir / expected["manifest_file"]) as manifest_path:
        manifest = RealizationManifest.load(manifest_path)

    assert manifest.canonical_digest == expected["canonical_digest"]
    assert manifest.digest == expected["canonical_digest"]
    assert manifest.canonical_payload() == expected["canonical_payload"]
    assert manifest.to_dict(identity_only=True) == expected["canonical_payload"]

    saved_path = manifest.save(tmp_path / "nested" / "manifest.json")
    reloaded = RealizationManifest.load(saved_path)
    assert reloaded == manifest
    assert reloaded.canonical_digest == expected["canonical_digest"]

    # Non-identity-bearing fields (scenario, role_class, meta) must not alter digest.
    retagged = RealizationManifest(
        manifest_version=manifest.manifest_version,
        scenario="different/scenario/name",
        schema_ref=manifest.schema_ref,
        meta={"region": "dfw", "extra": [1, 2, 3]},
        entries={
            role: ManifestEntry(
                kind=entry.kind,
                digest=entry.digest,
                role_class="summary"
                if role == "population.core"
                else "detailed_output",
                parameters=entry.parameters,
                derived_from=entry.derived_from,
                meta={"retagged": True},
            )
            for role, entry in manifest.entries.items()
        },
    )
    assert retagged.canonical_digest == manifest.canonical_digest


def test_entry_normalization_and_legacy_scheme_canonicalization() -> None:
    entry = ManifestEntry(
        kind="directory",
        digest=f"sha256:manifest-v1:{_SHA_A}",
        derived_from=("z.role", "a.role", "z.role"),
    )
    assert entry.digest == f"dir_manifest_v1:sha256:{_SHA_A}"
    assert entry.derived_from == ("a.role", "z.role")


def test_select_with_and_without_dependencies() -> None:
    manifest = RealizationManifest(
        scenario="test/2030",
        schema_ref=f"schema:sha256:{_SHA_A}",
        meta={"tag": "v1"},
        entries={
            "raw.inputs": _entry(f"sha256:file:{_SHA_A}"),
            "pop.core": _entry(
                f"ctd2:sha256:{_SHA_B}",
                kind="table",
                derived_from=("raw.inputs",),
            ),
            "skims": _entry(
                f"logical_matrices_canonical_v1:sha256:{_SHA_C}",
                kind="logical_matrices",
            ),
            "demand": _entry(
                f"ctd2:sha256:{_SHA_D}",
                kind="table",
                derived_from=("pop.core", "skims"),
            ),
        },
    )

    shallow = manifest.select(["demand", "pop.core"], include_dependencies=False)
    assert set(shallow.entries.keys()) == {"demand", "pop.core"}
    assert shallow.entries["pop.core"].derived_from == ()
    assert shallow.entries["demand"].derived_from == ("pop.core",)
    assert shallow.scenario == "test/2030"
    assert shallow.schema_ref == f"schema:sha256:{_SHA_A}"

    deep = manifest.select(["demand"], include_dependencies=True)
    assert set(deep.entries.keys()) == {"demand", "pop.core", "raw.inputs", "skims"}
    assert deep.entries["demand"].derived_from == ("pop.core", "skims")

    with pytest.raises(ValueError, match="Unknown role"):
        manifest.select(["nonexistent"])

    with pytest.raises(ValueError, match="not a string"):
        manifest.select("demand")


def test_diff_manifests_identity_metadata_and_impacted_closure() -> None:
    base = RealizationManifest(
        scenario="s1",
        schema_ref=f"schema:sha256:{_SHA_A}",
        meta={"run": 1},
        entries={
            "root": _entry(f"sha256:file:{_SHA_A}", role_class="checkpoint"),
            "mid": _entry(
                f"ctd2:sha256:{_SHA_B}",
                kind="table",
                derived_from=("root",),
                role_class="checkpoint",
            ),
            "leaf": _entry(
                f"ctd2:sha256:{_SHA_C}",
                kind="table",
                derived_from=("mid",),
                role_class="summary",
            ),
            "independent": _entry(f"sha256:file:{_SHA_D}"),
            "obsolete": _entry(f"sha256:file:{_SHA_A}"),
        },
    )

    # 1. Changing root's digest impacts root -> mid -> leaf, leaving independent untouched.
    updated = RealizationManifest(
        scenario="s1",
        schema_ref=f"schema:sha256:{_SHA_A}",
        meta={"run": 1},
        entries={
            "root": _entry(f"sha256:file:{_SHA_B}", role_class="checkpoint"),
            "mid": _entry(
                f"ctd2:sha256:{_SHA_B}",
                kind="table",
                derived_from=("root",),
                role_class="checkpoint",
            ),
            "leaf": _entry(
                f"ctd2:sha256:{_SHA_C}",
                kind="table",
                derived_from=("mid",),
                role_class="summary",
            ),
            "independent": _entry(
                f"sha256:file:{_SHA_D}",
                role_class="detailed_output",
                meta={"note": "retagged"},
            ),
            "new_role": _entry(f"sha256:file:{_SHA_C}", derived_from=("leaf",)),
        },
    )

    diff = diff_manifests(base, updated)
    assert diff.added == ("new_role",)
    assert diff.removed == ("obsolete",)
    assert diff.changed == ("root",)
    assert diff.metadata_changed == ("independent",)
    assert diff.impacted == ("leaf", "mid", "new_role", "root")
    assert diff.schema_ref_changed is False
    assert diff.manifest_metadata_changed is False
    assert diff.has_identity_changes is True
    assert diff.has_metadata_changes is True

    # 2. Changing schema_ref marks all roles in b as impacted without polluting per-role changed.
    schema_bumped = RealizationManifest(
        scenario="s1",
        schema_ref=f"schema:sha256:{_SHA_B}",
        meta={"run": 1},
        entries=base.entries,
    )
    schema_diff = diff_manifests(base, schema_bumped)
    assert schema_diff.schema_ref_changed is True
    assert schema_diff.changed == ()
    assert schema_diff.impacted == tuple(sorted(base.entries.keys()))

    # 3. Changing scenario or top-level meta sets manifest_metadata_changed without polluting per-role metadata_changed.
    relabelled = RealizationManifest(
        scenario="s2",
        schema_ref=f"schema:sha256:{_SHA_A}",
        meta={"run": 2},
        entries=base.entries,
    )
    meta_diff = diff_manifests(base, relabelled)
    assert meta_diff.has_identity_changes is False
    assert meta_diff.has_metadata_changes is True
    assert meta_diff.manifest_metadata_changed is True
    assert meta_diff.metadata_changed == ()
    assert meta_diff.impacted == ()


def test_must_reject_validation_rules(tmp_path: Path) -> None:
    # Cycle in derived_from (2-node and self-loop).
    with pytest.raises(ValueError, match="Cycle detected"):
        RealizationManifest(
            entries={
                "a": _entry(derived_from=("b",)),
                "b": _entry(derived_from=("a",)),
            }
        )
    with pytest.raises(ValueError, match="Cycle detected"):
        RealizationManifest(entries={"a": _entry(derived_from=("a",))})

    # Dangling derived_from reference.
    with pytest.raises(ValueError, match="unknown derived_from role"):
        RealizationManifest(entries={"a": _entry(derived_from=("missing",))})

    # Unknown manifest_version.
    with pytest.raises(ValueError, match="Unsupported manifest_version"):
        RealizationManifest.from_dict({"manifest_version": "2", "entries": {}})

    # Unknown top-level field.
    with pytest.raises(ValueError, match="Unknown RealizationManifest field"):
        RealizationManifest.from_dict(
            {"manifest_version": "1", "entries": {}, "extra": 1}
        )

    # Unknown entry field.
    with pytest.raises(ValueError, match="Unknown ManifestEntry field"):
        RealizationManifest.from_dict(
            {
                "manifest_version": "1",
                "entries": {
                    "a": {
                        "kind": "file",
                        "digest": f"sha256:file:{_SHA_A}",
                        "bogus": True,
                    }
                },
            }
        )

    # Non-finite floats (NaN, Inf, -Inf) in parameters, meta, and JSON file load.
    for bad_float in (float("nan"), float("inf"), float("-inf")):
        with pytest.raises(ValueError, match="Out of range float"):
            _entry(parameters={"threshold": bad_float})
        with pytest.raises(ValueError, match="Out of range float"):
            _entry(meta={"score": bad_float})
        with pytest.raises(ValueError, match="Out of range float"):
            RealizationManifest(entries={}, meta={"score": bad_float})

    bad_json_path = tmp_path / "nan.manifest.json"
    bad_json_path.write_text(
        json.dumps(
            {
                "manifest_version": "1",
                "entries": {
                    "a": {
                        "kind": "file",
                        "digest": f"sha256:file:{_SHA_A}",
                        "parameters": {"x": 1.0},
                    }
                },
            }
        ).replace("1.0", "NaN"),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="Out of range float"):
        RealizationManifest.load(bad_json_path)

    # Non-portable digest schemes.
    for non_portable in (
        f"stat_file_v1:sha256:{_SHA_A}",
        f"stat_dir_v1:sha256:{_SHA_A}",
        f"caller_supplied_v1:sha256:{_SHA_A}",
    ):
        with pytest.raises(ValueError, match="Non-portable local digest scheme"):
            _entry(non_portable)

    # Invalid role names / path escapes.
    for bad_role in (
        "",
        "../escape",
        "a/../b",
        "a/..",
        "a//b",
        "a/./b",
        "/leading",
        "trailing/",
        "back\\slash",
        "-starts-with-dash",
        "has space",
    ):
        with pytest.raises(ValueError, match="Invalid role name"):
            validate_role_name(bad_role)

    assert (
        validate_role_name("transportation.skims/2030_v1")
        == "transportation.skims/2030_v1"
    )

    # Namespace grammar (no '/').
    assert validate_namespace("synergy.austin-1_0") == "synergy.austin-1_0"
    for bad_ns in ("", "x/y", "/x", ".hidden", "has space"):
        with pytest.raises(ValueError, match="Invalid namespace"):
            validate_namespace(bad_ns)

    # Empty kind or surrounding whitespace.
    for bad_kind in ("", "   ", " file "):
        with pytest.raises(ValueError, match="kind must be a non-empty string"):
            _entry(kind=bad_kind)

    # Empty schema_ref.
    for bad_schema_ref in ("", "   "):
        with pytest.raises(ValueError, match="schema_ref must be a non-empty string"):
            RealizationManifest(entries={}, schema_ref=bad_schema_ref)

    # Lone surrogate strings are rejected.
    with pytest.raises(ValueError, match="Lone surrogate"):
        _entry(parameters={"bad": "\ud800"})
    with pytest.raises(ValueError, match="Lone surrogate"):
        _entry(meta={"\ud800": "bad"})

    # Duplicate JSON keys are rejected on load.
    dup_json_path = tmp_path / "dup.manifest.json"
    dup_json_path.write_text(
        '{"manifest_version":"1","entries":{"a":{"kind":"file","digest":"sha256:file:'
        + _SHA_A
        + '"},"a":{"kind":"file","digest":"sha256:file:'
        + _SHA_B
        + '"}}}',
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="Duplicate JSON object key"):
        RealizationManifest.load(dup_json_path)

    # Deep derived_from chains (3,000 roles) do not hit RecursionError.
    deep_entries: dict[str, ManifestEntry] = {"r0": _entry()}
    for idx in range(1, 3000):
        deep_entries[f"r{idx}"] = _entry(derived_from=(f"r{idx - 1}",))
    deep_manifest = RealizationManifest(entries=deep_entries)
    assert len(deep_manifest.entries) == 3000

    # Mixed-type entry keys raise ValueError (not TypeError).
    with pytest.raises(ValueError, match="Invalid role name"):
        RealizationManifest(entries={1: _entry(), "a": _entry()})  # type: ignore[dict-item]

    # Legacy Digest(scheme="sha256:manifest-v1") canonicalizes identically to string.
    from consist.digest import Digest

    legacy_obj_entry = ManifestEntry(
        kind="directory",
        digest=Digest(scheme="sha256:manifest-v1", hex=_SHA_A),  # type: ignore[arg-type]
    )
    assert legacy_obj_entry.digest == f"dir_manifest_v1:sha256:{_SHA_A}"

    # Null / string-typed collection fields in from_dict are rejected.
    for bad_field, bad_val in (
        ("parameters", None),
        ("meta", None),
        ("derived_from", None),
        ("derived_from", "a"),
    ):
        with pytest.raises(ValueError):
            RealizationManifest.from_dict(
                {
                    "manifest_version": "1",
                    "entries": {
                        "a": {
                            "kind": "file",
                            "digest": f"sha256:file:{_SHA_A}",
                            bad_field: bad_val,
                        }
                    },
                }
            )


def test_diff_manifests_type_strict_json_and_select_empty_and_isolation() -> None:
    m_int = RealizationManifest(
        entries={"a": _entry(parameters={"flag": 1}), "b": _entry(derived_from=("a",))},
        meta={"count": 1},
    )
    m_bool = RealizationManifest(
        entries={
            "a": _entry(parameters={"flag": True}),
            "b": _entry(derived_from=("a",)),
        },
        meta={"count": True},
    )
    m_float = RealizationManifest(
        entries={
            "a": _entry(parameters={"flag": 1.0}),
            "b": _entry(derived_from=("a",)),
        },
        meta={"count": 1.0},
    )

    assert m_int.canonical_digest != m_bool.canonical_digest
    assert m_int.canonical_digest != m_float.canonical_digest

    diff_ib = diff_manifests(m_int, m_bool)
    assert diff_ib.has_identity_changes is True
    assert diff_ib.manifest_metadata_changed is True
    assert diff_ib.impacted == ("a", "b")

    diff_if = diff_manifests(m_int, m_float)
    assert diff_if.has_identity_changes is True
    assert diff_if.manifest_metadata_changed is True
    assert diff_if.impacted == ("a", "b")

    # Empty selection returns an empty manifest without error.
    empty = m_int.select([])
    assert dict(empty.entries) == {}

    # Mutating to_dict() / canonical_payload() does not mutate the manifest.
    dumped = m_int.to_dict()
    dumped["entries"]["a"]["parameters"]["flag"] = 999
    assert m_int.entries["a"].parameters["flag"] == 1
    assert m_int.canonical_payload()["entries"]["a"]["parameters"]["flag"] == 1

    # Equality matches digest type-strictness, and manifests are hashable / picklable / deepcopyable.
    import copy
    import pickle

    assert _entry(parameters={"x": 1}) != _entry(parameters={"x": True})
    assert m_int != m_bool
    assert hash(m_int) == hash(RealizationManifest.from_dict(m_int.to_dict()))
    assert pickle.loads(pickle.dumps(m_int)) == m_int
    assert copy.deepcopy(m_int) == m_int
