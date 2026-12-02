from __future__ import annotations

import json
import re
import sys
from pathlib import Path

import pytest
from typer.testing import CliRunner

from consist.cli import app

runner = CliRunner()


def test_cli_init_creates_project_structure(tmp_path: Path):
    res = runner.invoke(app, ["init", "--path", str(tmp_path)])
    assert res.exit_code == 0
    assert "Initialized Consist project" in res.output

    consist_dir = tmp_path / ".consist"
    runs_dir = tmp_path / "runs"
    db_file = consist_dir / "provenance.duckdb"

    assert consist_dir.is_dir()
    assert runs_dir.is_dir()
    assert db_file.is_file()


def test_cli_exec_basic(tmp_path: Path):
    # Initialize project in tmp_path
    init_res = runner.invoke(app, ["init", "--path", str(tmp_path)])
    assert init_res.exit_code == 0

    in_file = tmp_path / "data.txt"
    in_file.write_text("input content")
    out_file = tmp_path / "output.txt"

    cmd = [
        "exec",
        "--db-path",
        str(tmp_path / ".consist" / "provenance.duckdb"),
        "--run-dir",
        str(tmp_path / "runs"),
        "--name",
        "cli_basic_run",
        "-i",
        f"raw={in_file}",
        "-o",
        f"out={out_file}",
        "--",
        sys.executable,
        "-c",
        f"import pathlib; pathlib.Path('{out_file}').write_text('processed'); print('live streaming stdout')",
    ]

    res = runner.invoke(app, cmd)
    assert res.exit_code == 0
    assert "live streaming stdout" in res.stdout
    assert "Consist Exec Summary" in res.stdout
    assert "COMPLETED" in res.stdout
    assert out_file.read_text() == "processed"


def test_cli_exec_quiet_suppresses_stdout(tmp_path: Path):
    init_res = runner.invoke(app, ["init", "--path", str(tmp_path)])
    assert init_res.exit_code == 0

    cmd = [
        "exec",
        "--db-path",
        str(tmp_path / ".consist" / "provenance.duckdb"),
        "--run-dir",
        str(tmp_path / "runs"),
        "--name",
        "cli_quiet_run",
        "-q",
        "--",
        sys.executable,
        "-c",
        "print('child output')",
    ]

    res = runner.invoke(app, cmd)
    assert res.exit_code == 0
    assert "child output" in res.stdout
    assert "Consist Exec Summary" not in res.stdout
    assert "COMPLETED" not in res.stdout


def test_cli_exec_dry_run_and_json(tmp_path: Path):
    init_res = runner.invoke(app, ["init", "--path", str(tmp_path)])
    assert init_res.exit_code == 0

    in_file = tmp_path / "input.csv"
    in_file.write_text("a,b\n1,2\n")
    out_file = tmp_path / "out.csv"

    # 1. Dry run with --json
    cmd_dry = [
        "exec",
        "--db-path",
        str(tmp_path / ".consist" / "provenance.duckdb"),
        "--run-dir",
        str(tmp_path / "runs"),
        "--name",
        "dry_run_test",
        "-i",
        f"raw={in_file}",
        "-o",
        f"out={out_file}",
        "--dry-run",
        "--json",
        "--",
        sys.executable,
        "-c",
        "pass",
    ]

    res_dry = runner.invoke(app, cmd_dry)
    assert res_dry.exit_code == 0
    plan = json.loads(res_dry.stdout)
    assert plan["name"] == "dry_run_test"
    assert "raw" in plan["inputs"]
    assert "out" in plan["outputs"]
    assert plan["outputs"]["out"]["exists"] is False

    # 2. Real run with --json
    cmd_run = [
        "exec",
        "--db-path",
        str(tmp_path / ".consist" / "provenance.duckdb"),
        "--run-dir",
        str(tmp_path / "runs"),
        "--name",
        "json_run_test",
        "-i",
        f"raw={in_file}",
        "-o",
        f"out={out_file}",
        "--json",
        "--",
        sys.executable,
        "-c",
        f"import pathlib; pathlib.Path('{out_file}').write_text('json output')",
    ]

    res_run = runner.invoke(app, cmd_run)
    assert res_run.exit_code == 0
    result_data = json.loads(res_run.stdout)
    assert result_data["name"] == "json_run_test"
    assert result_data["exit_code"] == 0
    assert result_data["status"] == "completed"
    assert "raw" in result_data["inputs"]
    assert "out" in result_data["outputs"]
    assert "artifacts" in result_data
    assert len(result_data["artifacts"]) == 2
    art_keys = {a["key"] for a in result_data["artifacts"]}
    assert "raw" in art_keys
    assert "out" in art_keys


def test_cli_exec_command_not_found_exits_127(tmp_path: Path):
    init_res = runner.invoke(app, ["init", "--path", str(tmp_path)])
    assert init_res.exit_code == 0

    cmd = [
        "exec",
        "--db-path",
        str(tmp_path / ".consist" / "provenance.duckdb"),
        "--run-dir",
        str(tmp_path / "runs"),
        "--name",
        "missing_bin_run",
        "--",
        "nonexistent_command_binary_12345",
    ]

    res = runner.invoke(app, cmd)
    assert res.exit_code == 127
    assert "Command not found: nonexistent_command_binary_12345" in res.stdout


def test_cli_exec_non_zero_exit_propagates(tmp_path: Path):
    init_res = runner.invoke(app, ["init", "--path", str(tmp_path)])
    assert init_res.exit_code == 0

    cmd = [
        "exec",
        "--db-path",
        str(tmp_path / ".consist" / "provenance.duckdb"),
        "--run-dir",
        str(tmp_path / "runs"),
        "--name",
        "failing_run",
        "--",
        sys.executable,
        "-c",
        "import sys; sys.exit(7)",
    ]

    res = runner.invoke(app, cmd)
    assert res.exit_code == 7
    assert "FAILED" in res.stdout


def test_cli_exec_missing_declared_output_fails(tmp_path: Path):
    init_res = runner.invoke(app, ["init", "--path", str(tmp_path)])
    assert init_res.exit_code == 0

    missing_out = tmp_path / "never_created.csv"
    cmd = [
        "exec",
        "--db-path",
        str(tmp_path / ".consist" / "provenance.duckdb"),
        "--run-dir",
        str(tmp_path / "runs"),
        "--name",
        "missing_out_run",
        "-o",
        f"target={missing_out}",
        "--",
        sys.executable,
        "-c",
        "print('done without creating file')",
    ]

    res = runner.invoke(app, cmd)
    assert res.exit_code == 1
    assert "FAILED" in res.stdout
    cleaned = re.sub(r"\s*│\s*", "", res.stdout)
    assert "Declared output 'target'" in cleaned
    assert missing_out.name in cleaned
    assert "was not created" in cleaned


def test_cli_exec_upward_discovery(tmp_path: Path, monkeypatch):
    # Initialize project in tmp_path
    init_res = runner.invoke(app, ["init", "--path", str(tmp_path)])
    assert init_res.exit_code == 0

    # Create nested subdirectories
    nested_dir = tmp_path / "nested" / "sub" / "folder"
    nested_dir.mkdir(parents=True)

    monkeypatch.chdir(nested_dir)

    out_file = nested_dir / "out.txt"
    cmd = [
        "exec",
        "--name",
        "nested_run",
        "-o",
        f"out={out_file}",
        "--",
        sys.executable,
        "-c",
        f"import pathlib; pathlib.Path('{out_file}').write_text('nested done')",
    ]

    res = runner.invoke(app, cmd)
    assert res.exit_code == 0
    assert "COMPLETED" in res.stdout

    # Verify that the run was logged into the root .consist/provenance.duckdb
    from consist.core.tracker import Tracker

    db_file = tmp_path / ".consist" / "provenance.duckdb"
    tr = Tracker(db_path=str(db_file), run_dir=tmp_path / "runs")
    runs = tr.find_runs()
    model_names = [r.model_name for r in runs]
    assert "nested_run" in model_names


def test_cli_exec_upward_discovery_without_existing_db(tmp_path: Path, monkeypatch):
    # Only create the .consist directory, without initializing provenance.duckdb
    consist_dir = tmp_path / ".consist"
    consist_dir.mkdir()

    nested_dir = tmp_path / "sub" / "folder"
    nested_dir.mkdir(parents=True)

    monkeypatch.chdir(nested_dir)

    out_file = nested_dir / "out.txt"
    cmd = [
        "exec",
        "--name",
        "nested_uninit_run",
        "-o",
        f"out={out_file}",
        "--",
        sys.executable,
        "-c",
        f"import pathlib; pathlib.Path('{out_file}').write_text('done')",
    ]

    res = runner.invoke(app, cmd)
    assert res.exit_code == 0
    assert "COMPLETED" in res.stdout

    # Verify that the DB was created in parent's .consist and not in nested_dir
    db_file = consist_dir / "provenance.duckdb"
    assert db_file.is_file()
    assert not (nested_dir / "provenance.duckdb").exists()

    from consist.core.tracker import Tracker

    tr = Tracker(db_path=str(db_file), run_dir=tmp_path / "runs")
    runs = tr.find_runs()
    model_names = [r.model_name for r in runs]
    assert "nested_uninit_run" in model_names


def test_cli_exec_accept_suggested(tmp_path: Path):
    init_res = runner.invoke(app, ["init", "--path", str(tmp_path)])
    assert init_res.exit_code == 0

    in_file = tmp_path / "suggested_input.csv"
    in_file.write_text("1,2,3")
    out_file = tmp_path / "out.txt"

    cmd = [
        "exec",
        "--db-path",
        str(tmp_path / ".consist" / "provenance.duckdb"),
        "--run-dir",
        str(tmp_path / "runs"),
        "--name",
        "suggested_run",
        "--accept-suggested",
        "-o",
        f"out={out_file}",
        "--json",
        "--",
        sys.executable,
        "-c",
        f"import pathlib; pathlib.Path('{out_file}').write_text('done')",
        str(in_file),
    ]

    res = runner.invoke(app, cmd)
    assert res.exit_code == 0
    data = json.loads(res.stdout)
    assert data["exit_code"] == 0
    # Input was auto-admitted
    assert len(data["inputs"]) >= 1
    input_paths = [inp["path"] for inp in data["inputs"].values()]
    assert str(in_file.resolve()) in input_paths


def test_cli_exec_shell_compound_command(tmp_path: Path):
    init_res = runner.invoke(app, ["init", "--path", str(tmp_path)])
    assert init_res.exit_code == 0

    out_file = tmp_path / "piped.txt"
    cmd = [
        "exec",
        "--db-path",
        str(tmp_path / ".consist" / "provenance.duckdb"),
        "--run-dir",
        str(tmp_path / "runs"),
        "--shell",
        "-o",
        f"piped={out_file}",
        "--",
        f"{sys.executable} -c \"print('piped output')\" > {out_file}",
    ]
    res = runner.invoke(app, cmd)
    assert res.exit_code == 0
    assert "COMPLETED" in res.stdout
    assert out_file.read_text().strip() == "piped output"


def test_cli_exec_keyboard_interrupt(tmp_path: Path, monkeypatch):
    init_res = runner.invoke(app, ["init", "--path", str(tmp_path)])
    assert init_res.exit_code == 0

    from consist.core.tracker import Tracker

    def raise_interrupt(*args, **kwargs):
        raise KeyboardInterrupt()

    monkeypatch.setattr(Tracker, "exec", raise_interrupt)

    cmd = [
        "exec",
        "--db-path",
        str(tmp_path / ".consist" / "provenance.duckdb"),
        "--run-dir",
        str(tmp_path / "runs"),
        "--",
        sys.executable,
        "-c",
        "pass",
    ]
    res = runner.invoke(app, cmd)
    assert res.exit_code == 130


def test_cli_exec_quiet_error_to_stderr(tmp_path: Path):
    init_res = runner.invoke(app, ["init", "--path", str(tmp_path)])
    assert init_res.exit_code == 0

    missing_out = tmp_path / "not_created.txt"
    cmd = [
        "exec",
        "--db-path",
        str(tmp_path / ".consist" / "provenance.duckdb"),
        "--run-dir",
        str(tmp_path / "runs"),
        "--quiet",
        "-o",
        f"target={missing_out}",
        "--",
        sys.executable,
        "-c",
        "pass",
    ]
    res = runner.invoke(app, cmd)
    assert res.exit_code == 1
    assert "Consist Exec Summary" not in res.stdout
    assert "Error:" in res.stderr
    assert "not_created.txt" in res.stderr


def _init_exec_base(tmp_path: Path) -> tuple[Path, Path, list[str]]:
    init_res = runner.invoke(app, ["init", "--path", str(tmp_path)])
    assert init_res.exit_code == 0
    db_file = tmp_path / ".consist" / "provenance.duckdb"
    runs_dir = tmp_path / "runs"
    return db_file, runs_dir, ["--db-path", str(db_file), "--run-dir", str(runs_dir)]


def test_cli_exec_cache_hit_json_and_banner(tmp_path: Path):
    _, runs_dir, db_args = _init_exec_base(tmp_path)

    in_file = tmp_path / "input.txt"
    in_file.write_text("hello")
    out_file = runs_dir / "cached_out.txt"
    sentinel = tmp_path / "sentinel.txt"

    base_cmd = [
        "exec",
        *db_args,
        "--name",
        "cached_cli_run",
        "--cache",
        "-i",
        f"raw={in_file}",
        "-o",
        f"out={out_file}",
    ]
    child_script = (
        "import pathlib; "
        f"p = pathlib.Path('{sentinel}'); "
        "p.write_text(str(int(p.read_text()) + 1) if p.exists() else '1'); "
        f"pathlib.Path('{out_file}').parent.mkdir(parents=True, exist_ok=True); "
        f"pathlib.Path('{out_file}').write_text('cached payload')"
    )

    res1 = runner.invoke(
        app,
        [*base_cmd, "--json", "--", sys.executable, "-c", child_script],
    )
    assert res1.exit_code == 0, res1.output
    data1 = json.loads(res1.stdout)
    assert data1["cache_hit"] is False
    assert sentinel.read_text() == "1"

    # Second run with --json: cache hit, sentinel untouched
    res2 = runner.invoke(
        app,
        [*base_cmd, "--json", "--", sys.executable, "-c", child_script],
    )
    assert res2.exit_code == 0, res2.output
    data2 = json.loads(res2.stdout)
    assert data2["cache_hit"] is True
    assert sentinel.read_text() == "1"
    assert out_file.read_text() == "cached payload"

    # Third run without --json: summary banner surfaces Cache HIT
    res3 = runner.invoke(
        app,
        [*base_cmd, "--", sys.executable, "-c", child_script],
    )
    assert res3.exit_code == 0, res3.output
    assert "Consist Exec Summary" in res3.stdout
    assert "HIT" in res3.stdout
    assert sentinel.read_text() == "1"


def test_cli_exec_identity_invalidation(tmp_path: Path):
    _, runs_dir, db_args = _init_exec_base(tmp_path)

    in_file = tmp_path / "data.txt"
    in_file.write_text("data")
    cfg_file = tmp_path / "config.yaml"
    cfg_file.write_text("alpha: 1\n")
    out_file = runs_dir / "out.txt"
    sentinel = tmp_path / "runs_count.txt"

    cmd = [
        "exec",
        *db_args,
        "--name",
        "identity_cli_run",
        "--cache",
        "-i",
        f"data={in_file}",
        "--identity",
        f"config={cfg_file}",
        "-o",
        f"out={out_file}",
        "--json",
        "--",
        sys.executable,
        "-c",
        (
            "import pathlib; "
            f"p = pathlib.Path('{sentinel}'); "
            "p.write_text(str(int(p.read_text()) + 1) if p.exists() else '1'); "
            f"pathlib.Path('{out_file}').parent.mkdir(parents=True, exist_ok=True); "
            f"pathlib.Path('{out_file}').write_text('ok')"
        ),
    ]

    res1 = runner.invoke(app, cmd)
    assert res1.exit_code == 0, res1.output
    data1 = json.loads(res1.stdout)
    assert data1["cache_hit"] is False
    assert "config" not in data1["inputs"]
    assert sentinel.read_text() == "1"

    # Mutate identity file -> cache miss
    cfg_file.write_text("alpha: 2\n")
    res2 = runner.invoke(app, cmd)
    assert res2.exit_code == 0, res2.output
    data2 = json.loads(res2.stdout)
    assert data2["cache_hit"] is False
    assert sentinel.read_text() == "2"

    # Re-run unchanged -> cache hit
    res3 = runner.invoke(app, cmd)
    assert res3.exit_code == 0, res3.output
    data3 = json.loads(res3.stdout)
    assert data3["cache_hit"] is True
    assert sentinel.read_text() == "2"


def test_cli_exec_year_and_parent_run_id(tmp_path: Path):
    from consist.core.tracker import Tracker

    db_file, runs_dir, db_args = _init_exec_base(tmp_path)
    with Tracker(db_path=str(db_file), run_dir=runs_dir) as tr:
        with tr.start_run("parent_scenario_run", model="scenario_driver"):
            pass

    out_file = runs_dir / "year_out.txt"
    cmd = [
        "exec",
        *db_args,
        "--name",
        "year_parent_run",
        "--year",
        "2035",
        "--parent-run-id",
        "parent_scenario_run",
        "-o",
        f"out={out_file}",
        "--json",
        "--",
        sys.executable,
        "-c",
        (
            "import pathlib; "
            f"pathlib.Path('{out_file}').parent.mkdir(parents=True, exist_ok=True); "
            f"pathlib.Path('{out_file}').write_text('2035')"
        ),
    ]
    res = runner.invoke(app, cmd)
    assert res.exit_code == 0, res.output
    data = json.loads(res.stdout)

    with Tracker(db_path=str(db_file), run_dir=runs_dir) as tr:
        logged_run = tr.get_run(data["run_id"])
        assert logged_run is not None
        assert logged_run.year == 2035
        assert logged_run.parent_run_id == "parent_scenario_run"


def test_cli_exec_allow_external_paths_hydrates_outside_run_dir(tmp_path: Path):
    _, _, db_args = _init_exec_base(tmp_path)

    in_file = tmp_path / "in.txt"
    in_file.write_text("ext input")
    out_1 = tmp_path / "external_one" / "result.txt"
    out_2 = tmp_path / "external_two" / "result.txt"
    sentinel = tmp_path / "ext_sentinel.txt"

    def make_canonical_cmd(out_path: Path) -> list[str]:
        return [
            "exec",
            *db_args,
            "--name",
            "ext_cached_canonical",
            "--cache",
            "--allow-external-paths",
            "-i",
            f"inp={in_file}",
            "-o",
            f"res={out_path}",
            "--json",
            "--",
            sys.executable,
            "-c",
            (
                "import pathlib, sys; "
                f"p = pathlib.Path('{sentinel}'); "
                "p.write_text(str(int(p.read_text()) + 1) if p.exists() else '1'); "
                "out = pathlib.Path(sys.argv[1]); "
                "out.parent.mkdir(parents=True, exist_ok=True); "
                "out.write_text('external payload')"
            ),
            str(out_path),
        ]

    res_a = runner.invoke(app, make_canonical_cmd(out_1))
    assert res_a.exit_code == 0, res_a.output
    assert json.loads(res_a.stdout)["cache_hit"] is False
    assert sentinel.read_text() == "1"

    res_b = runner.invoke(app, make_canonical_cmd(out_2))
    assert res_b.exit_code == 0, res_b.output
    assert json.loads(res_b.stdout)["cache_hit"] is True
    assert sentinel.read_text() == "1"
    assert out_2.read_text() == "external payload"


@pytest.mark.parametrize(
    ("extra_args", "expected_substr"),
    [
        (["--cache", "--", sys.executable, "-c", "pass"], "outputs"),
        (
            [
                "--cache",
                "-o",
                "out={out_file}",
                "--outputs-dir",
                "{runs_dir}",
                "--",
                sys.executable,
                "-c",
                "pass",
            ],
            "outputs_dir",
        ),
        (
            ["--cache", "-o", "out={out_file}", "--shell", "--", "echo hi"],
            "shell",
        ),
        (
            [
                "--cache",
                "-o",
                "out={out_file}",
                "--accept-suggested",
                "--",
                sys.executable,
                "-c",
                "pass",
            ],
            "accept_suggested",
        ),
        (
            [
                "--identity",
                "missing_equals",
                "--",
                sys.executable,
                "-c",
                "pass",
            ],
            "--identity",
        ),
    ],
)
def test_cli_exec_cache_guardrails_exit_usage_error(
    tmp_path: Path,
    extra_args: list[str],
    expected_substr: str,
):
    _, runs_dir, db_args = _init_exec_base(tmp_path)
    out_file = runs_dir / "out.txt"
    formatted_args = [
        arg.format(out_file=out_file, runs_dir=runs_dir) for arg in extra_args
    ]
    res = runner.invoke(app, ["exec", *db_args, *formatted_args])
    assert res.exit_code == 2
    assert expected_substr in res.output.lower()


def test_cli_exec_cwd_with_relative_identity(tmp_path: Path):
    _, runs_dir, db_args = _init_exec_base(tmp_path)
    workdir = tmp_path / "workdir"
    workdir.mkdir()
    cfg_file = workdir / "settings.yaml"
    cfg_file.write_text("mode: fast\n")
    out_file = runs_dir / "cwd_out.txt"
    sentinel = tmp_path / "cwd_sentinel.txt"

    cmd = [
        "exec",
        *db_args,
        "--name",
        "cwd_rel_identity",
        "--cwd",
        str(workdir),
        "--cache",
        "--identity",
        "cfg=settings.yaml",
        "-o",
        f"out={out_file}",
        "--json",
        "--",
        sys.executable,
        "-c",
        (
            "import pathlib; "
            f"p = pathlib.Path('{sentinel}'); "
            "p.write_text(str(int(p.read_text()) + 1) if p.exists() else '1'); "
            f"pathlib.Path('{out_file}').parent.mkdir(parents=True, exist_ok=True); "
            f"pathlib.Path('{out_file}').write_text('done')"
        ),
    ]

    res1 = runner.invoke(app, cmd)
    assert res1.exit_code == 0, res1.output
    assert json.loads(res1.stdout)["cache_hit"] is False
    assert sentinel.read_text() == "1"

    res2 = runner.invoke(app, cmd)
    assert res2.exit_code == 0, res2.output
    assert json.loads(res2.stdout)["cache_hit"] is True
    assert sentinel.read_text() == "1"

    cfg_file.write_text("mode: accurate\n")
    res3 = runner.invoke(app, cmd)
    assert res3.exit_code == 0, res3.output
    assert json.loads(res3.stdout)["cache_hit"] is False
    assert sentinel.read_text() == "2"


def test_cli_exec_cache_nonzero_exit_and_missing_output(tmp_path: Path):
    _, runs_dir, db_args = _init_exec_base(tmp_path)
    out_file = runs_dir / "fail_out.txt"

    # 1. Non-zero exit with --cache and --json
    res_fail_json = runner.invoke(
        app,
        [
            "exec",
            *db_args,
            "--name",
            "cached_fail_run",
            "--cache",
            "-o",
            f"out={out_file}",
            "--json",
            "--",
            sys.executable,
            "-c",
            "import sys; sys.exit(5)",
        ],
    )
    assert res_fail_json.exit_code == 5
    fail_data = json.loads(res_fail_json.stdout)
    assert fail_data["exit_code"] == 5
    assert fail_data["cache_hit"] is False

    # 2. Non-zero exit with --cache and banner
    res_fail_banner = runner.invoke(
        app,
        [
            "exec",
            *db_args,
            "--name",
            "cached_fail_run",
            "--cache",
            "-o",
            f"out={out_file}",
            "--",
            sys.executable,
            "-c",
            "import sys; sys.exit(5)",
        ],
    )
    assert res_fail_banner.exit_code == 5
    assert "FAILED" in res_fail_banner.stdout
    assert "HIT" not in res_fail_banner.stdout

    # 3. Missing declared output with --cache
    res_missing = runner.invoke(
        app,
        [
            "exec",
            *db_args,
            "--name",
            "cached_missing_out",
            "--cache",
            "-o",
            f"out={out_file}",
            "--json",
            "--",
            sys.executable,
            "-c",
            "pass",
        ],
    )
    assert res_missing.exit_code == 1
    missing_data = json.loads(res_missing.stdout)
    assert missing_data["exit_code"] == 1
    assert missing_data["cache_hit"] is False


def test_cli_exec_explicit_no_cache_reexecutes(tmp_path: Path):
    _, runs_dir, db_args = _init_exec_base(tmp_path)
    out_file = runs_dir / "nocache_out.txt"
    sentinel = tmp_path / "nocache_sentinel.txt"
    child_script = (
        "import pathlib; "
        f"p = pathlib.Path('{sentinel}'); "
        "p.write_text(str(int(p.read_text()) + 1) if p.exists() else '1'); "
        f"pathlib.Path('{out_file}').parent.mkdir(parents=True, exist_ok=True); "
        f"pathlib.Path('{out_file}').write_text('ok')"
    )

    res1 = runner.invoke(
        app,
        [
            "exec",
            *db_args,
            "--name",
            "no_cache_run",
            "--cache",
            "-o",
            f"out={out_file}",
            "--json",
            "--",
            sys.executable,
            "-c",
            child_script,
        ],
    )
    assert res1.exit_code == 0, res1.output
    assert sentinel.read_text() == "1"

    res2 = runner.invoke(
        app,
        [
            "exec",
            *db_args,
            "--name",
            "no_cache_run",
            "--no-cache",
            "-o",
            f"out={out_file}",
            "--json",
            "--",
            sys.executable,
            "-c",
            child_script,
        ],
    )
    assert res2.exit_code == 0, res2.output
    data2 = json.loads(res2.stdout)
    assert data2["cache_hit"] is False
    assert sentinel.read_text() == "2"
