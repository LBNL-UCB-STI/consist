from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

import consist
from consist.core.command_exec import CommandExecutionResult
from consist.core.config_canonicalization import (
    CanonicalConfig,
    CanonicalConfigIdentity,
    CanonicalizationResult,
    ConfigAdapter,
)
from consist.core.identity import IdentityManager
from consist.core.tracker import Tracker
from consist.types import CacheOptions


def _write_copy_script(script_path: Path) -> None:
    script_path.write_text(
        "import argparse, pathlib\n"
        "p = argparse.ArgumentParser()\n"
        "p.add_argument('inp')\n"
        "p.add_argument('out')\n"
        "p.add_argument('--scale', default='1')\n"
        "p.add_argument('--sentinel', default=None)\n"
        "args = p.parse_args()\n"
        "if args.sentinel:\n"
        "    sp = pathlib.Path(args.sentinel)\n"
        "    prev = int(sp.read_text()) if sp.exists() else 0\n"
        "    sp.write_text(str(prev + 1))\n"
        "data = pathlib.Path(args.inp).read_text()\n"
        "out_p = pathlib.Path(args.out)\n"
        "out_p.parent.mkdir(parents=True, exist_ok=True)\n"
        "out_p.write_text(f'{data}|scale={args.scale}')\n",
        encoding="utf-8",
    )


def _write_env_copy_script(script_path: Path) -> None:
    script_path.write_text(
        "import os, pathlib, sys\n"
        "inp, out, sentinel = sys.argv[1], sys.argv[2], sys.argv[3]\n"
        "sp = pathlib.Path(sentinel)\n"
        "prev = int(sp.read_text()) if sp.exists() else 0\n"
        "sp.write_text(str(prev + 1))\n"
        "data = pathlib.Path(inp).read_text()\n"
        "out_p = pathlib.Path(out)\n"
        "out_p.parent.mkdir(parents=True, exist_ok=True)\n"
        "mode = os.environ.get('CUSTOM_MODE', 'none')\n"
        "out_p.write_text(f'{data}|mode={mode}')\n",
        encoding="utf-8",
    )


def test_tracker_exec_reuse_cache_hit_and_invalidation(
    tracker: Tracker,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    script = tmp_path / "tool.py"
    _write_env_copy_script(script)

    inp = tmp_path / "input.txt"
    inp.write_text("hello", encoding="utf-8")
    out = tracker.run_dir / "out" / "result.txt"
    sentinel = tmp_path / "sentinel.txt"

    res1 = tracker.exec(
        "copy_step",
        [sys.executable, str(script), str(inp), str(out), str(sentinel)],
        inputs={"data": inp},
        outputs={"result": out},
        env={"CUSTOM_MODE": "v1"},
        cache_mode="reuse",
    )
    assert res1.is_success
    assert res1.run is not None
    assert not res1.run.meta.get("cache_hit")
    assert res1.run.meta.get("code_identity") == "command"
    assert sentinel.read_text() == "1"
    assert out.read_text() == "hello|mode=v1"

    # Ambient PATH/LANG changes and unrelated git identity changes must NOT invalidate.
    monkeypatch.setenv("PATH", f"/nonexistent/bin:{os.environ.get('PATH', '')}")
    monkeypatch.setenv("LANG", "C.UTF-8")
    monkeypatch.setattr(tracker.identity, "get_code_version", lambda: "deadbeef" * 5)

    res2 = tracker.exec(
        "copy_step",
        [sys.executable, str(script), str(inp), str(out), str(sentinel)],
        inputs={"data": inp},
        outputs={"result": out},
        env={"CUSTOM_MODE": "v1"},
        cache_mode="reuse",
    )
    assert res2.is_success
    assert res2.run is not None
    assert res2.run.meta.get("cache_hit") is True
    assert res2.duration == 0.0
    assert sentinel.read_text() == "1"

    # Explicit env override change MUST invalidate.
    res3 = tracker.exec(
        "copy_step",
        [sys.executable, str(script), str(inp), str(out), str(sentinel)],
        inputs={"data": inp},
        outputs={"result": out},
        env={"CUSTOM_MODE": "v2"},
        cache_mode="reuse",
    )
    assert res3.is_success
    assert res3.run is not None
    assert not res3.run.meta.get("cache_hit")
    assert sentinel.read_text() == "2"
    assert out.read_text() == "hello|mode=v2"


def test_tracker_exec_reuse_flag_invalidation_and_cross_path_relocation(
    tmp_path: Path,
) -> None:
    run_dir = tmp_path / "runs"
    tracker = Tracker(run_dir=run_dir, db_path=str(tmp_path / "db.duckdb"))

    script = tmp_path / "scale_tool.py"
    _write_copy_script(script)
    inp = tmp_path / "in.txt"
    inp.write_text("payload", encoding="utf-8")
    sentinel = tmp_path / "sentinel.txt"

    out_s1 = tmp_path / "external_s1" / "res.txt"
    out_s2 = tmp_path / "external_s2" / "res.txt"

    res1 = tracker.exec(
        "scale_step",
        [
            sys.executable,
            str(script),
            str(inp),
            str(out_s1),
            "--scale",
            "1",
            "--sentinel",
            str(sentinel),
        ],
        inputs={"inp": inp},
        outputs={"res": out_s1},
        cache_mode="reuse",
        allow_external_paths=True,
    )
    assert res1.is_success
    assert sentinel.read_text() == "1"
    assert out_s1.read_text() == "payload|scale=1"

    # Cross-path output relocation to out_s2 outside run_dir hits cache and hydrates.
    res2 = tracker.exec(
        "scale_step",
        [
            sys.executable,
            str(script),
            str(inp),
            str(out_s2),
            "--scale",
            "1",
            "--sentinel",
            str(sentinel),
        ],
        inputs={"inp": inp},
        outputs={"res": out_s2},
        cache_mode="reuse",
        allow_external_paths=True,
    )
    assert res2.is_success
    assert res2.run is not None
    assert res2.run.meta.get("cache_hit") is True
    assert sentinel.read_text() == "1"
    assert out_s2.read_text() == "payload|scale=1"

    # Non-path CLI flag change invalidates cache.
    res3 = tracker.exec(
        "scale_step",
        [
            sys.executable,
            str(script),
            str(inp),
            str(out_s2),
            "--scale",
            "2",
            "--sentinel",
            str(sentinel),
        ],
        inputs={"inp": inp},
        outputs={"res": out_s2},
        cache_mode="reuse",
        allow_external_paths=True,
    )
    assert res3.is_success
    assert res3.run is not None
    assert not res3.run.meta.get("cache_hit")
    assert sentinel.read_text() == "2"
    assert out_s2.read_text() == "payload|scale=2"


def test_tracker_exec_missing_cached_output_reexecutes(
    tracker: Tracker,
    tmp_path: Path,
) -> None:
    script = tmp_path / "tool.py"
    _write_copy_script(script)
    inp = tmp_path / "in.txt"
    inp.write_text("abc", encoding="utf-8")
    out = tracker.run_dir / "out.txt"
    sentinel = tmp_path / "sentinel.txt"

    res1 = tracker.exec(
        "reexec_step",
        [
            sys.executable,
            str(script),
            str(inp),
            str(out),
            "--sentinel",
            str(sentinel),
        ],
        inputs={"inp": inp},
        outputs={"out": out},
        cache_mode="reuse",
    )
    assert res1.is_success
    assert sentinel.read_text() == "1"

    # Remove output from disk; cache_hydration_failure="miss" triggers re-execution.
    out.unlink()
    res2 = tracker.exec(
        "reexec_step",
        [
            sys.executable,
            str(script),
            str(inp),
            str(out),
            "--sentinel",
            str(sentinel),
        ],
        inputs={"inp": inp},
        outputs={"out": out},
        cache_mode="reuse",
    )
    assert res2.is_success
    assert res2.run is not None
    assert not res2.run.meta.get("cache_hit")
    assert sentinel.read_text() == "2"
    assert out.exists()


def test_tracker_exec_check_false_failure_not_cached(
    tracker: Tracker,
    tmp_path: Path,
) -> None:
    fail_script = tmp_path / "fail.py"
    fail_script.write_text(
        "import pathlib, sys\n"
        "sp = pathlib.Path(sys.argv[1])\n"
        "prev = int(sp.read_text()) if sp.exists() else 0\n"
        "sp.write_text(str(prev + 1))\n"
        "sys.exit(3)\n",
        encoding="utf-8",
    )
    sentinel = tmp_path / "sentinel.txt"
    out = tracker.run_dir / "never_created.txt"

    res1 = tracker.exec(
        "fail_step",
        [sys.executable, str(fail_script), str(sentinel)],
        outputs={"out": out},
        cache_mode="reuse",
        check=False,
    )
    assert not res1.is_success
    assert res1.exit_code == 3
    assert res1.run is not None
    assert res1.run.status == "failed"
    assert sentinel.read_text() == "1"

    res2 = tracker.exec(
        "fail_step",
        [sys.executable, str(fail_script), str(sentinel)],
        outputs={"out": out},
        cache_mode="reuse",
        check=False,
    )
    assert not res2.is_success
    assert res2.exit_code == 3
    assert sentinel.read_text() == "2"


def test_tracker_exec_reuse_guardrails(tracker: Tracker, tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="non-empty 'outputs'"):
        tracker.exec("g1", [sys.executable, "-c", "pass"], cache_mode="reuse")

    with pytest.raises(ValueError, match="outputs_dir"):
        tracker.exec(
            "g2",
            [sys.executable, "-c", "pass"],
            outputs={"out": tmp_path / "out.txt"},
            outputs_dir=tmp_path / "dir",
            cache_mode="reuse",
        )

    with pytest.raises(ValueError, match="shell=True"):
        tracker.exec(
            "g3",
            "echo hi",
            outputs={"out": tmp_path / "out.txt"},
            shell=True,
            cache_mode="reuse",
        )

    with pytest.raises(ValueError, match="accept_suggested=True"):
        tracker.exec(
            "g4",
            [sys.executable, "-c", "pass"],
            outputs={"out": tmp_path / "out.txt"},
            accept_suggested=True,
            cache_mode="reuse",
        )


class _SimpleTestAdapter(ConfigAdapter):
    model_name = "simple_test"

    def __init__(self, root_dir: Path) -> None:
        self._root_dir = root_dir

    @property
    def root_dirs(self) -> list[Path]:
        return [self._root_dir]

    def discover(
        self,
        root_dirs: list[Path],
        *,
        identity: IdentityManager,
        strict: bool = False,
        options=None,
    ) -> CanonicalConfig:
        cfg_file = self._root_dir / "settings.txt"
        content = cfg_file.read_text() if cfg_file.exists() else ""
        return CanonicalConfig(
            root_dirs=root_dirs,
            primary_config=cfg_file if cfg_file.exists() else None,
            config_files=[cfg_file] if cfg_file.exists() else [],
            external_files=[],
            content_hash=str(hash(content)),
        )

    def canonicalize(
        self,
        config: CanonicalConfig,
        *,
        run=None,
        tracker=None,
        strict: bool = False,
        plan_only: bool = False,
        **kwargs,
    ) -> CanonicalizationResult:
        cfg_file = self._root_dir / "settings.txt"
        content = cfg_file.read_text() if cfg_file.exists() else ""
        return CanonicalizationResult(
            artifacts=[],
            ingestables=[],
            identity=CanonicalConfigIdentity(
                adapter_name=self.model_name,
                adapter_version="1.0",
                primary_config=str(cfg_file) if cfg_file.exists() else None,
                identity_hash=str(abs(hash(content))),
            ),
        )


def test_tracker_exec_with_config_adapter_overwrite(
    tracker: Tracker,
    tmp_path: Path,
) -> None:
    cfg_dir = tmp_path / "cfg"
    cfg_dir.mkdir()
    (cfg_dir / "settings.txt").write_text("alpha=1", encoding="utf-8")
    out = tracker.run_dir / "adapter_out.txt"

    res = tracker.exec(
        "adapter_step",
        [
            sys.executable,
            "-c",
            f"import pathlib; pathlib.Path({str(out)!r}).write_text('ok')",
        ],
        outputs={"out": out},
        adapter=_SimpleTestAdapter(cfg_dir),
        cache_mode="overwrite",
    )
    assert res.is_success
    assert res.run is not None
    assert res.run.meta.get("config_adapter") == "simple_test"
    assert out.read_text() == "ok"


def test_code_identity_command_rejected_on_plain_tracker_run(
    tracker: Tracker,
) -> None:
    def plain_step() -> None:
        pass

    with pytest.raises(ValueError, match="code_identity='command'"):
        tracker.run(
            fn=plain_step,
            name="plain_step",
            cache_options=CacheOptions(code_identity="command"),
        )


def test_cache_miss_explainer_reports_command_argv_and_env_diffs(
    tracker: Tracker,
    tmp_path: Path,
) -> None:
    script = tmp_path / "tool.py"
    _write_copy_script(script)
    inp = tmp_path / "in.txt"
    inp.write_text("x", encoding="utf-8")
    out = tracker.run_dir / "out.txt"

    res1 = tracker.exec(
        "explain_step",
        [sys.executable, str(script), str(inp), str(out), "--scale", "1"],
        inputs={"inp": inp},
        outputs={"out": out},
        env={"CUSTOM_FLAG": "A"},
        cache_mode="reuse",
    )
    res2 = tracker.exec(
        "explain_step",
        [sys.executable, str(script), str(inp), str(out), "--scale", "2"],
        inputs={"inp": inp},
        outputs={"out": out},
        env={"CUSTOM_FLAG": "B"},
        cache_mode="reuse",
    )
    assert res1.run is not None and res2.run is not None
    miss_info = res2.run.meta.get("cache_miss_explanation")
    assert isinstance(miss_info, dict)
    assert miss_info.get("reason") == "code_changed"
    details = miss_info.get("details")
    assert isinstance(details, dict)
    assert "command_argv_changed" in details
    assert "command_env_changed" in details


def test_scenario_context_exec_with_refs_templates_and_replay(
    tracker: Tracker,
    tmp_path: Path,
) -> None:
    prep_out = tracker.run_dir / "prep.txt"
    exec_out = tracker.run_dir / "exec_out.txt"
    final_out = tracker.run_dir / "final.txt"
    sentinel = tmp_path / "sc_sentinel.txt"

    script = tmp_path / "sc_tool.py"
    _write_copy_script(script)

    def prep_step() -> dict[str, Path]:
        prep_out.parent.mkdir(parents=True, exist_ok=True)
        prep_out.write_text("from_prep", encoding="utf-8")
        return {"prep_file": prep_out}

    def consume_step(exec_file: Path) -> dict[str, Path]:
        final_out.write_text(f"consumed:{exec_file.read_text()}", encoding="utf-8")
        return {"final": final_out}

    def run_scenario(sc) -> tuple[CommandExecutionResult, consist.RunResult]:
        r_prep = sc.run(
            fn=prep_step,
            name="prep",
            output_paths={"prep_file": prep_out},
        )
        r_exec = sc.exec(
            "cli_transform",
            [
                sys.executable,
                str(script),
                consist.ref(r_prep, key="prep_file"),
                "{output:transformed}",
                "--scale",
                "5",
                "--sentinel",
                str(sentinel),
            ],
            outputs={"transformed": exec_out},
        )
        r_consume = sc.run(
            fn=consume_step,
            name="consume",
            inputs={"exec_file": consist.ref(r_exec, key="transformed")},
            output_paths={"final": final_out},
        )
        return r_exec, r_consume

    with tracker.scenario("sc_exec_test") as sc:
        r_exec1, r_consume1 = run_scenario(sc)
        assert isinstance(r_exec1, CommandExecutionResult)
        assert r_exec1.is_success
        assert r_exec1.exit_code == 0
        assert "transformed" in sc.coupler
        assert exec_out.read_text() == "from_prep|scale=5"
        assert final_out.read_text() == "consumed:from_prep|scale=5"
        assert sentinel.read_text() == "1"

    # Second scenario run replays from cache without re-running subprocess.
    with tracker.scenario("sc_exec_test_replay") as sc2:
        r_exec2, r_consume2 = run_scenario(sc2)
        assert r_exec2.run is not None
        assert r_exec2.run.meta.get("cache_hit") is True
        assert r_exec2.duration == 0.0
        assert r_consume2.run.meta.get("cache_hit") is True
        assert "transformed" in sc2.coupler
        assert sentinel.read_text() == "1"


def test_scenario_context_exec_relative_and_uri_outputs(tmp_path: Path) -> None:
    mount_dir = tmp_path / "mount_out"
    mount_dir.mkdir()
    tracker = Tracker(
        run_dir=tmp_path / "runs",
        db_path=str(tmp_path / "db.duckdb"),
        mounts={"m": str(mount_dir)},
    )
    script = tmp_path / "tool.py"
    _write_copy_script(script)
    inp = tmp_path / "in.txt"
    inp.write_text("rel_uri", encoding="utf-8")
    sentinel = tmp_path / "sentinel.txt"

    with tracker.scenario("sc_rel_uri") as sc:
        res_rel = sc.exec(
            "rel_step",
            [
                sys.executable,
                str(script),
                str(inp),
                "{output:rel_out}",
                "--sentinel",
                str(sentinel),
            ],
            inputs={"inp": inp},
            outputs={"rel_out": "nested/rel.txt"},
        )
        assert res_rel.is_success
        rel_path = res_rel.outputs["rel_out"].as_path(tracker)
        assert rel_path.exists()
        assert rel_path.read_text() == "rel_uri|scale=1"

        res_uri = sc.exec(
            "uri_step",
            [
                sys.executable,
                str(script),
                str(inp),
                "{output:uri_out}",
                "--sentinel",
                str(sentinel),
            ],
            inputs={"inp": inp},
            outputs={"uri_out": "m://uri_result.txt"},
        )
        assert res_uri.is_success
        assert (mount_dir / "uri_result.txt").read_text() == "rel_uri|scale=1"
        assert sentinel.read_text() == "2"


def test_exec_with_explicit_cache_options_reexecutes_on_missing_output(
    tracker: Tracker,
    tmp_path: Path,
) -> None:
    script = tmp_path / "tool.py"
    _write_copy_script(script)
    inp = tmp_path / "in.txt"
    inp.write_text("opts", encoding="utf-8")
    out = tracker.run_dir / "opts_out.txt"
    sentinel = tmp_path / "sentinel.txt"

    res1 = tracker.exec(
        "opts_step",
        [
            sys.executable,
            str(script),
            str(inp),
            str(out),
            "--sentinel",
            str(sentinel),
        ],
        inputs={"inp": inp},
        outputs={"out": out},
        cache_mode="reuse",
        cache_options=CacheOptions(cache_version=2),
    )
    assert res1.is_success
    assert sentinel.read_text() == "1"

    out.unlink()
    res2 = tracker.exec(
        "opts_step",
        [
            sys.executable,
            str(script),
            str(inp),
            str(out),
            "--sentinel",
            str(sentinel),
        ],
        inputs={"inp": inp},
        outputs={"out": out},
        cache_mode="reuse",
        cache_options=CacheOptions(cache_version=2),
    )
    assert res2.is_success
    assert res2.run is not None
    assert not res2.run.meta.get("cache_hit")
    assert sentinel.read_text() == "2"
    assert out.exists()


def test_external_output_out_of_band_modification_triggers_reexec(
    tmp_path: Path,
) -> None:
    tracker = Tracker(run_dir=tmp_path / "runs", db_path=str(tmp_path / "db.duckdb"))
    script = tmp_path / "tool.py"
    _write_copy_script(script)
    inp = tmp_path / "in.txt"
    inp.write_text("clean", encoding="utf-8")
    sentinel = tmp_path / "sentinel.txt"

    out_s1 = tmp_path / "ext_s1" / "res.txt"
    out_s2 = tmp_path / "ext_s2" / "res.txt"

    res1 = tracker.exec(
        "ext_tamper_step",
        [
            sys.executable,
            str(script),
            str(inp),
            str(out_s1),
            "--sentinel",
            str(sentinel),
        ],
        inputs={"inp": inp},
        outputs={"res": out_s1},
        cache_mode="reuse",
        allow_external_paths=True,
    )
    assert res1.is_success
    assert sentinel.read_text() == "1"

    # Tamper with out_s1 out-of-band; relocated reuse must NOT hydrate corrupted bytes.
    out_s1.write_text("CORRUPTED", encoding="utf-8")

    res2 = tracker.exec(
        "ext_tamper_step",
        [
            sys.executable,
            str(script),
            str(inp),
            str(out_s2),
            "--sentinel",
            str(sentinel),
        ],
        inputs={"inp": inp},
        outputs={"res": out_s2},
        cache_mode="reuse",
        allow_external_paths=True,
    )
    assert res2.is_success
    assert res2.run is not None
    assert not res2.run.meta.get("cache_hit")
    assert sentinel.read_text() == "2"
    assert out_s2.read_text() == "clean|scale=1"


def test_scenario_context_exec_check_false_failure_and_missing_output(
    tracker: Tracker,
    tmp_path: Path,
) -> None:
    with tracker.scenario("sc_check_false") as sc:
        res_fail = sc.exec(
            "fail_cmd",
            [sys.executable, "-c", "import sys; sys.exit(4)"],
            outputs={"out": tracker.run_dir / "missing1.txt"},
            check=False,
        )
        assert not res_fail.is_success
        assert res_fail.exit_code == 4
        assert res_fail.run is not None
        assert res_fail.run.status == "failed"
        assert "out" not in sc.coupler

        res_missing = sc.exec(
            "missing_out_cmd",
            [sys.executable, "-c", "pass"],
            outputs={"out": tracker.run_dir / "missing2.txt"},
            check=False,
        )
        assert not res_missing.is_success
        assert res_missing.exit_code != 0
        assert res_missing.run is not None
        assert res_missing.run.status == "failed"
        assert "out" not in sc.coupler


def test_command_env_secrets_hashed_and_not_persisted_in_meta_or_json(
    tracker: Tracker,
    tmp_path: Path,
) -> None:
    script = tmp_path / "tool.py"
    _write_env_copy_script(script)
    inp = tmp_path / "in.txt"
    inp.write_text("x", encoding="utf-8")
    out = tracker.run_dir / "secret_out.txt"
    sentinel = tmp_path / "sentinel.txt"

    secret_val = "super-secret-api-token-12345"  # pragma: allowlist secret
    res1 = tracker.exec(
        "secret_step",
        [sys.executable, str(script), str(inp), str(out), str(sentinel)],
        inputs={"inp": inp},
        outputs={"out": out},
        env={"API_TOKEN": secret_val},
        cache_mode="reuse",
    )
    res2 = tracker.exec(
        "secret_step",
        [sys.executable, str(script), str(inp), str(out), str(sentinel)],
        inputs={"inp": inp},
        outputs={"out": out},
        env={"API_TOKEN": "different-secret-99999"},  # pragma: allowlist secret
        cache_mode="reuse",
    )
    assert res1.run is not None and res2.run is not None

    # Secret must never appear in run.meta, identity_summary, or consist.json
    assert secret_val not in repr(res1.run.meta)
    assert secret_val not in repr(res1.run.identity_summary)
    consist_json = tracker.run_dir / "consist.json"
    if consist_json.exists():
        assert secret_val not in consist_json.read_text(encoding="utf-8")

    cmd_meta = res1.run.meta.get("code_identity_command")
    assert isinstance(cmd_meta, dict)
    assert "env" not in cmd_meta
    assert "API_TOKEN" in cmd_meta.get("env_hashes", {})

    miss_info = res2.run.meta.get("cache_miss_explanation")
    assert isinstance(miss_info, dict)
    env_diff = miss_info["details"]["command_env_changed"]
    assert "API_TOKEN" in env_diff["current"]
    assert secret_val not in repr(env_diff)


def test_scenario_context_exec_shell_true_quotes_special_paths(
    tracker: Tracker,
    tmp_path: Path,
) -> None:
    spaced_dir = tmp_path / "dir with spaces"
    spaced_dir.mkdir()
    inp = spaced_dir / "file;echo pwned.txt"
    inp.write_text("safe_content", encoding="utf-8")
    out = tracker.run_dir / "quoted_out.txt"
    script = tmp_path / "tool.py"
    _write_copy_script(script)

    with tracker.scenario("sc_shell_quote") as sc:
        res = sc.exec(
            "quoted_shell",
            f"{sys.executable} {script} {{input:inp}} {{output:out}}",
            inputs={"inp": inp},
            outputs={"out": out},
            shell=True,
            cache_options=CacheOptions(cache_mode="overwrite"),
        )
        assert res.is_success
        assert out.read_text() == "safe_content|scale=1"


def test_scenario_context_exec_rejects_relative_output_escape(
    tracker: Tracker,
) -> None:
    with tracker.scenario("sc_escape") as sc:
        with pytest.raises(ValueError, match="escapes run artifact directory"):
            sc.exec(
                "escape_step",
                [sys.executable, "-c", "pass"],
                outputs={"out": "../../../../outside.txt"},
            )


def test_command_execution_result_none_run_cache_properties() -> None:
    failed_result = CommandExecutionResult(run=None, exit_code=1)
    assert failed_result.is_cache_hit is False
    assert failed_result.cache_source_run_id is None

    cached_flag_only = CommandExecutionResult(run=None, cache_hit=True)
    assert cached_flag_only.is_cache_hit is True
    assert cached_flag_only.cache_source_run_id is None
