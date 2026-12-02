from __future__ import annotations

import copy
import io
import json
import signal
import subprocess
import sys
import time
from pathlib import Path
from unittest.mock import patch

import pytest

import consist
from consist.api import (
    CommandExecutionError as ApiCommandExecutionError,
    SubcommandResult as ApiSubcommandResult,
    run_subcommand as api_run_subcommand,
)
from consist.core.command_exec import (
    CommandExecutionError,
    SubcommandResult,
)
from consist.core.tracker import Tracker


def test_run_subcommand_exports() -> None:
    assert consist.run_subcommand is api_run_subcommand
    assert consist.SubcommandResult is SubcommandResult
    assert ApiSubcommandResult is SubcommandResult
    assert consist.CommandExecutionError is CommandExecutionError
    assert ApiCommandExecutionError is CommandExecutionError


def test_run_subcommand_inside_tracker_run_and_scenario_run(
    tracker: Tracker, tmp_path: Path
) -> None:
    out_file = tmp_path / "step_out.txt"

    def run_step() -> SubcommandResult:
        res = consist.run_subcommand(
            [
                sys.executable,
                "-c",
                (
                    "import os, pathlib; "
                    f"pathlib.Path('{out_file}').write_text(os.environ['MY_TEST_VAR']); "
                    "print('subcommand ok')"
                ),
            ],
            name="stage_a",
            cwd=tmp_path,
            env={"MY_TEST_VAR": "hello_world"},
        )
        return res

    run_result = tracker.run(
        fn=run_step,
        name="python_wrapper_step",
    )

    assert run_result.run.status == "completed"
    assert out_file.read_text() == "hello_world"

    runs = tracker.find_runs(model="python_wrapper_step")
    assert len(runs) == 1
    persisted = runs[0]
    assert persisted.id == run_result.run.id
    cmd_meta = persisted.meta["command"]
    assert cmd_meta["name"] == "stage_a"
    assert cmd_meta["exit_code"] == 0
    assert cmd_meta["process_exit_code"] == 0
    assert cmd_meta["cwd"] == str(tmp_path.resolve())
    assert len(cmd_meta["env_digest"]) == 64
    assert cmd_meta["stdout_path"] is not None
    assert cmd_meta["stderr_path"] is not None
    assert Path(cmd_meta["stdout_path"]).read_text().strip() == "subcommand ok"
    assert persisted.meta["commands"] == [cmd_meta]

    # Also verify inside ScenarioContext.run(...) and via tracker.run_subcommand(...)
    with tracker.scenario("subcmd_scenario") as sc:

        def scenario_step() -> None:
            res1 = consist.run_subcommand(
                [sys.executable, "-c", "print('from consist.run_subcommand')"],
                name="sc_one",
            )
            res2 = tracker.run_subcommand(
                [sys.executable, "-c", "print('from tracker.run_subcommand')"],
                name="sc_two",
            )
            assert isinstance(res1, SubcommandResult)
            assert isinstance(res2, SubcommandResult)
            assert res1.is_success
            assert res2.is_success

        sc_res = sc.run(fn=scenario_step, name="sc_wrapper")

    assert sc_res.run.status == "completed"
    sc_runs = tracker.find_runs(model="sc_wrapper")
    assert len(sc_runs) == 1
    assert len(sc_runs[0].meta["commands"]) == 2
    assert sc_runs[0].meta["commands"][0]["name"] == "sc_one"
    assert sc_runs[0].meta["commands"][1]["name"] == "sc_two"
    assert sc_runs[0].meta["command"]["name"] == "sc_two"


def test_run_subcommand_standalone_no_tracker_and_ephemeral_tracker(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)

    # 1. No active tracker, no log_dir -> pipe-only, no files created
    res_plain = consist.run_subcommand(
        [
            sys.executable,
            "-c",
            "import sys; print('plain out'); sys.stderr.write('plain err\\n')",
        ],
    )
    assert isinstance(res_plain, SubcommandResult)
    assert res_plain.exit_code == 0
    assert res_plain.process_exit_code == 0
    assert "plain out" in res_plain.stdout
    assert "plain err" in res_plain.stderr
    assert res_plain.stdout_path is None
    assert res_plain.stderr_path is None
    assert res_plain.cwd == tmp_path.resolve()
    assert len(res_plain.env_digest) == 64
    assert not list(tmp_path.iterdir())

    # 2. No active tracker, explicit log_dir -> writes stdout.log / stderr.log
    explicit_log_dir = tmp_path / "standalone_logs"
    res_logged = consist.run_subcommand(
        [
            sys.executable,
            "-c",
            "import sys; print('logged out'); sys.stderr.write('logged err\\n')",
        ],
        log_dir=explicit_log_dir,
    )
    assert res_logged.stdout_path == explicit_log_dir.resolve() / "stdout.log"
    assert res_logged.stderr_path == explicit_log_dir.resolve() / "stderr.log"
    assert res_logged.stdout_path.read_text().strip() == "logged out"
    assert res_logged.stderr_path.read_text().strip() == "logged err"

    # 3. Ephemeral Tracker() with log_dir=None -> no sidecars written in cwd
    ephemeral_cwd = tmp_path / "ephemeral_cwd"
    ephemeral_cwd.mkdir()
    monkeypatch.chdir(ephemeral_cwd)
    eph_tracker = Tracker()
    assert eph_tracker.is_ephemeral

    def eph_step() -> None:
        res = consist.run_subcommand(
            [sys.executable, "-c", "print('ephemeral stdout')"],
            name="eph_cmd",
        )
        assert res.stdout.strip() == "ephemeral stdout"
        assert res.stdout_path is None
        assert res.stderr_path is None

    eph_res = eph_tracker.run(fn=eph_step, name="eph_step")
    assert eph_res.run.status == "completed"
    assert eph_res.run.meta["command"]["name"] == "eph_cmd"
    assert eph_res.run.meta["command"]["stdout_path"] is None
    assert not list(ephemeral_cwd.iterdir())


def test_run_subcommand_suspends_duckdb_lock_and_flushes_pre_suspend_meta(
    tracker: Tracker,
) -> None:
    assert tracker.db is not None
    db_path = tracker.db.db_path

    child_code = (
        "import json, sys, duckdb; "
        "db_path, run_id = sys.argv[1], sys.argv[2]; "
        "con = duckdb.connect(db_path, read_only=True); "
        "row = con.execute('SELECT status, meta FROM run WHERE id = ?', [run_id]).fetchone(); "
        "con.close(); "
        "assert row is not None, 'active run missing in DB during subprocess'; "
        "meta = json.loads(row[1]) if isinstance(row[1], str) else row[1]; "
        "print(json.dumps({'status': row[0], 'cmd_name': meta['command']['name'], "
        "'has_started_at': bool(meta['command'].get('started_at')), "
        "'has_stdout_path': bool(meta['command'].get('stdout_path'))}))"
    )

    def probe_db_during_subcommand() -> None:
        active_run = tracker.current_consist.run
        res = consist.run_subcommand(
            [sys.executable, "-c", child_code, db_path, active_run.id],
            name="db_probe",
        )
        payload = json.loads(res.stdout.strip())
        assert payload["status"] == "running"
        assert payload["cmd_name"] == "db_probe"
        assert payload["has_started_at"] is True
        assert payload["has_stdout_path"] is True

    run_res = tracker.run(
        fn=probe_db_during_subcommand,
        name="duckdb_suspend_step",
    )
    assert run_res.run.status == "completed"
    assert run_res.run.meta["command"]["exit_code"] == 0


def test_run_subcommand_multi_command_log_disambiguation_and_metadata(
    tracker: Tracker,
) -> None:
    results: list[SubcommandResult] = []

    def multi_stage_step() -> None:
        results.append(
            consist.run_subcommand(
                [sys.executable, "-c", "print('first')"],
                name="prepare",
            )
        )
        results.append(
            consist.run_subcommand(
                [sys.executable, "-c", "print('second')"],
                name="resume",
            )
        )
        results.append(
            consist.run_subcommand(
                [sys.executable, "-c", "print('third')"],
                name="resume",
            )
        )
        results.append(
            consist.run_subcommand(
                [sys.executable, "-c", "print('fourth')"],
            )
        )

    run_res = tracker.run(
        fn=multi_stage_step,
        name="multi_subcommand_step",
    )

    assert len(results) == 4
    artifact_dir = tracker.run_artifact_dir(run_res.run)
    assert results[0].stdout_path == artifact_dir / "stdout.log"
    assert results[0].stderr_path == artifact_dir / "stderr.log"
    assert results[1].stdout_path == artifact_dir / "resume.stdout.log"
    assert results[1].stderr_path == artifact_dir / "resume.stderr.log"
    assert results[2].stdout_path == artifact_dir / "resume.2.stdout.log"
    assert results[2].stderr_path == artifact_dir / "resume.2.stderr.log"
    assert results[3].stdout_path == artifact_dir / "stdout.2.log"
    assert results[3].stderr_path == artifact_dir / "stderr.2.log"

    # Verify earlier logs were not overwritten
    assert results[0].stdout_path.read_text().strip() == "first"
    assert results[1].stdout_path.read_text().strip() == "second"
    assert results[2].stdout_path.read_text().strip() == "third"
    assert results[3].stdout_path.read_text().strip() == "fourth"

    commands = run_res.run.meta["commands"]
    assert [c["name"] for c in commands] == ["prepare", "resume", "resume", None]
    assert [c["stdout_path"] for c in commands] == [str(r.stdout_path) for r in results]
    assert run_res.run.meta["command"] == commands[-1]


def test_run_subcommand_bounded_memory_stream_output_and_record_meta_false(
    tracker: Tracker,
) -> None:
    fake_stdout = io.StringIO()

    def step() -> None:
        with patch("sys.stdout", fake_stdout):
            res = consist.run_subcommand(
                [sys.executable, "-c", "print('Z' * 256)"],
                name="bounded",
                stream_output=True,
                record_meta=False,
                max_memory_stream_bytes=32,
            )
        assert len(res.stdout.encode("utf-8")) <= 32
        assert res.stdout_path is not None
        assert res.stdout_path.read_text().strip() == "Z" * 256

    run_res = tracker.run(fn=step, name="no_meta_step")
    assert "Z" * 256 in fake_stdout.getvalue()
    assert "command" not in (run_res.run.meta or {})
    assert "commands" not in (run_res.run.meta or {})


def test_run_subcommand_error_handling_check_and_file_not_found(
    tracker: Tracker,
) -> None:
    failing_cmd = [
        sys.executable,
        "-c",
        "import sys; sys.stderr.write('boom\\n'); sys.exit(7)",
    ]

    # 1. check=False returns SubcommandResult
    def check_false_step() -> None:
        res = consist.run_subcommand(failing_cmd, name="soft_fail", check=False)
        assert isinstance(res, SubcommandResult)
        assert not res.is_success
        assert res.exit_code == 7
        assert res.process_exit_code == 7
        assert "boom" in res.stderr

    soft_run = tracker.run(fn=check_false_step, name="soft_fail_step")
    assert soft_run.run.status == "completed"
    assert soft_run.run.meta["command"]["exit_code"] == 7
    assert "Command failed with exit code 7" in soft_run.run.meta["command"]["error"]

    # 2. check=True raises CommandExecutionError with SubcommandResult
    def check_true_step() -> None:
        consist.run_subcommand(failing_cmd, name="hard_fail", check=True)

    with pytest.raises(CommandExecutionError) as exc_info:
        tracker.run(fn=check_true_step, name="hard_fail_step")

    assert exc_info.value.exit_code == 7
    assert isinstance(exc_info.value.result, SubcommandResult)
    assert "boom" in exc_info.value.result.stderr

    failed_runs = tracker.find_runs(model="hard_fail_step")
    assert len(failed_runs) == 1
    assert failed_runs[0].status == "failed"
    assert failed_runs[0].meta["command"]["exit_code"] == 7
    assert "Command failed with exit code 7" in failed_runs[0].meta["command"]["error"]

    # 3. FileNotFoundError -> 127
    res_missing = consist.run_subcommand(
        ["definitely_missing_binary_xyz_12345"],
        check=False,
    )
    assert res_missing.exit_code == 127
    assert res_missing.process_exit_code == 127

    with pytest.raises(CommandExecutionError) as missing_exc:
        consist.run_subcommand(["definitely_missing_binary_xyz_12345"], check=True)
    assert missing_exc.value.exit_code == 127
    assert isinstance(missing_exc.value.result, SubcommandResult)
    assert "Command not found" in str(missing_exc.value)


def test_run_subcommand_keyboard_interrupt_terminates_and_records_130(
    tracker: Tracker,
) -> None:
    with patch("subprocess.Popen") as mock_popen:
        mock_proc = mock_popen.return_value
        mock_proc.stdout = None
        mock_proc.stderr = None
        mock_proc.wait.side_effect = [
            KeyboardInterrupt,
            subprocess.TimeoutExpired(cmd="fake", timeout=2.0),
            0,
        ]

        def interrupted_step() -> None:
            consist.run_subcommand([sys.executable, "-c", "pass"], name="int_cmd")

        with pytest.raises(KeyboardInterrupt):
            tracker.run(
                fn=interrupted_step,
                name="interrupted_wrapper_step",
            )

    mock_proc.terminate.assert_called_once()
    mock_proc.kill.assert_called_once()

    runs = tracker.find_runs(model="interrupted_wrapper_step")
    assert len(runs) == 1
    cmd_meta = runs[0].meta["command"]
    assert cmd_meta["interrupted"] is True
    assert cmd_meta["exit_code"] == 130
    assert cmd_meta["process_exit_code"] == 130
    assert "SIGINT" in cmd_meta["error"]
    if tracker.current_consist is not None:
        tracker.end_run(
            status="failed",
            error=RuntimeError("Process interrupted by user (SIGINT)"),
        )


def test_run_subcommand_shell_and_empty_argv_and_tx_depth_guard(
    tracker: Tracker, tmp_path: Path
) -> None:
    out_file = tmp_path / "shell.txt"
    res = consist.run_subcommand(
        f"{sys.executable} -c \"print('shell subcommand')\" > {out_file}",
        shell=True,
    )
    assert res.exit_code == 0
    assert out_file.read_text().strip() == "shell subcommand"

    for empty_val in ([], "", "   ", [""]):
        with pytest.raises(ValueError, match="argv must not be empty"):
            consist.run_subcommand(empty_val)

    # Inside an active transaction (_tx_depth > 0), run_subcommand skips suspension cleanly
    assert tracker.db is not None
    with tracker.db.transaction():
        tx_res = tracker.run_subcommand([sys.executable, "-c", "print('in tx')"])
        assert tx_res.exit_code == 0
        assert tx_res.stdout.strip() == "in tx"


def test_run_subcommand_keyboard_interrupt_while_subprocess_holds_duckdb(
    tracker: Tracker, tmp_path: Path
) -> None:
    assert tracker.db is not None
    db_path = tracker.db.db_path
    ready_file = tmp_path / "child_ready.txt"
    child_code = (
        "import pathlib, sys, time, duckdb; "
        "db_path, ready_path = sys.argv[1], sys.argv[2]; "
        "con = duckdb.connect(db_path, read_only=True); "
        "con.execute('SELECT COUNT(*) FROM run').fetchone(); "
        "pathlib.Path(ready_path).write_text('ready'); "
        "time.sleep(30)"
    )

    spawned_procs: list[subprocess.Popen[bytes]] = []
    real_popen = subprocess.Popen
    real_wait = subprocess.Popen.wait

    def tracking_popen(*args, **kwargs):
        proc = real_popen(*args, **kwargs)
        spawned_procs.append(proc)
        return proc

    def interrupting_wait(self, timeout=None):
        if timeout is None and self in spawned_procs:
            deadline = time.monotonic() + 5.0
            while not ready_file.exists() and time.monotonic() < deadline:
                time.sleep(0.02)
            assert ready_file.exists()
            raise KeyboardInterrupt
        return real_wait(self, timeout=timeout)

    def interrupted_step() -> None:
        consist.run_subcommand(
            [sys.executable, "-c", child_code, db_path, str(ready_file)],
            name="real_db_interrupt",
        )

    with (
        patch.object(real_popen, "wait", interrupting_wait),
        patch("subprocess.Popen", side_effect=tracking_popen),
        pytest.raises(KeyboardInterrupt),
    ):
        tracker.run(fn=interrupted_step, name="kb_real_db_step")

    assert len(spawned_procs) == 1
    assert spawned_procs[0].poll() is not None

    if tracker.current_consist is not None:
        tracker.end_run(
            status="failed",
            error=RuntimeError("Process interrupted by user (SIGINT)"),
        )

    # Parent tracker and DuckDB remain usable after interrupt recovery
    runs = tracker.find_runs(model="kb_real_db_step")
    assert len(runs) == 1
    assert runs[0].meta["command"]["interrupted"] is True
    assert runs[0].meta["command"]["exit_code"] == 130

    followup = tracker.run(
        fn=lambda: consist.run_subcommand(
            [sys.executable, "-c", "print('recovered')"], name="after_int"
        ),
        name="followup_step",
    )
    assert followup.run.status == "completed"
    assert followup.run.meta["command"]["exit_code"] == 0


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX signals")
def test_run_subcommand_signal_termination_records_signal_and_128_plus_sig(
    tracker: Tracker,
) -> None:
    sig = signal.SIGTERM
    cmd = [
        sys.executable,
        "-c",
        f"import os, signal; os.kill(os.getpid(), {int(sig)})",
    ]

    def run_killed() -> None:
        res = consist.run_subcommand(cmd, name="sig_cmd", check=False)
        assert res.signal == int(sig)
        assert res.exit_code == 128 + int(sig)
        assert res.process_exit_code == 128 + int(sig)

    run_res = tracker.run(fn=run_killed, name="signal_step")
    assert run_res.run.status == "completed"
    cmd_meta = run_res.run.meta["command"]
    assert cmd_meta["signal"] == int(sig)
    assert cmd_meta["exit_code"] == 128 + int(sig)
    assert f"signal {int(sig)}" in cmd_meta["error"]


def test_run_subcommand_inside_cached_run_does_not_mutate_run_meta(
    tracker: Tracker,
) -> None:
    with tracker.trace("cached_trace_step", cache_mode="reuse"):
        assert not tracker.is_cached
        first_res = consist.run_subcommand(
            [sys.executable, "-c", "print('miss')"],
            name="initial_cmd",
        )
        assert first_res.exit_code == 0

    with tracker.trace("cached_trace_step", cache_mode="reuse"):
        assert tracker.is_cached
        assert tracker.current_consist is not None
        meta_before = copy.deepcopy(tracker.current_consist.run.meta)
        cached_res = consist.run_subcommand(
            [sys.executable, "-c", "print('hit')"],
            name="should_not_record",
        )
        assert cached_res.exit_code == 0
        assert cached_res.stdout.strip() == "hit"
        assert tracker.current_consist.run.meta == meta_before


def test_run_subcommand_use_tracker_fallback_and_permission_denied(
    tracker: Tracker,
) -> None:
    assert tracker.db is not None
    db_path = tracker.db.db_path

    # Default-tracker fallback via consist.use_tracker suspends DuckDB without an active run
    child_code = (
        "import sys, duckdb; "
        "con = duckdb.connect(sys.argv[1], read_only=True); "
        "con.execute('SELECT COUNT(*) FROM run').fetchone(); "
        "con.close(); "
        "print('default_tracker_ok')"
    )
    with consist.use_tracker(tracker):
        res = consist.run_subcommand([sys.executable, "-c", child_code, db_path])
    assert res.exit_code == 0
    assert res.stdout.strip() == "default_tracker_ok"
    assert res.stdout_path is None
    assert res.stderr_path is None

    # PermissionError -> exit code 126
    with patch("subprocess.Popen", side_effect=PermissionError("Permission denied")):
        res_perm = consist.run_subcommand(["/restricted/binary"], check=False)
        assert res_perm.exit_code == 126
        assert res_perm.process_exit_code == 126

        with pytest.raises(CommandExecutionError) as perm_exc:
            consist.run_subcommand(["/restricted/binary"], check=True)
        assert perm_exc.value.exit_code == 126
        assert isinstance(perm_exc.value.result, SubcommandResult)
        assert isinstance(perm_exc.value.__cause__, PermissionError)
        assert "Permission denied executing command" in str(perm_exc.value)
