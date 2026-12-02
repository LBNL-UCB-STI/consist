"""
Command Execution and Provenance Tracking.

This module provides low-overhead, process-level provenance instrumentation
for Consist. It allows executing external CLI commands and recording explicit
input/output boundaries, environment digests, execution timing, and process
exit status directly into DuckDB without refactoring code into Python callables.
"""

from __future__ import annotations

import hashlib
import io
import itertools
import json
import logging
import os
import shlex
import subprocess
import sys
import threading
import time
from contextlib import AbstractContextManager, nullcontext, suppress
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from pathlib import Path
from typing import (
    TYPE_CHECKING,
    Any,
    Iterable,
    Literal,
    Mapping,
    Optional,
    Sequence,
)

from pydantic import ConfigDict, Field as PydanticField

from consist.core.artifacts import _infer_driver_from_path
from consist.core.error_messages import MissingOutputError
from consist.core.run_invocation import use_command_identity
from consist.digest import compute_digest
from consist.models.artifact import Artifact
from consist.models.run import RunResult
from consist.types import (
    CacheOptions,
    ExecutionOptions,
    HashInput,
    IdentityInputs,
    OutputPolicyOptions,
)

if TYPE_CHECKING:
    from consist.core.config_canonicalization import ConfigAdapter
    from consist.core.tracker import Tracker


logger = logging.getLogger(__name__)

MAX_MEMORY_STREAM_BYTES = 4 * 1024 * 1024  # 4 MB max in-memory capture per stream
_STREAM_READ_SIZE = 65536
_STREAM_FLUSH_INTERVAL_S = 0.25
_DEFAULT_ENV_ALLOWLIST = frozenset(
    {
        "PATH",
        "LANG",
        "LC_ALL",
        "PYTHONPATH",
        "PYTHONHOME",
        "VIRTUAL_ENV",
        "CONDA_PREFIX",
        "JAVA_HOME",
        "R_HOME",
    }
)


class CommandExecutionResult(RunResult):
    """
    Structured result of a command execution tracked by Consist.
    """

    run: Any = None
    inputs: dict[str, Artifact] = PydanticField(default_factory=dict)
    outputs: dict[str, Artifact] = PydanticField(default_factory=dict)
    exit_code: int = 0
    stdout: str = ""
    stderr: str = ""
    stdout_path: Path | None = None
    stderr_path: Path | None = None
    duration: float = 0.0
    command: list[str] = PydanticField(default_factory=list)
    plan: dict[str, Any] | None = None
    dry_run: bool = False

    model_config = ConfigDict(arbitrary_types_allowed=True)

    @property
    def is_cache_hit(self) -> bool:
        """Whether this command result was satisfied from a prior cached run."""
        return bool(self.cache_hit or (self.run is not None and self.run.is_cache_hit))

    @property
    def cache_source_run_id(self) -> Optional[str]:
        """The run ID of the upstream cache source, if recorded."""
        return self.run.cache_source_run_id if self.run is not None else None

    @property
    def is_success(self) -> bool:
        """Return True if dry run or if process exited 0 and run completed."""
        if self.dry_run:
            return True
        return self.exit_code == 0 and (
            self.run is None or self.run.status == "completed"
        )

    @property
    def error(self) -> str | None:
        """Return the error message recorded on the run, if any."""
        if self.run and self.run.meta:
            cmd_meta = self.run.meta.get("command")
            if isinstance(cmd_meta, Mapping) and cmd_meta.get("error"):
                return str(cmd_meta["error"])
            if self.run.meta.get("error"):
                return str(self.run.meta["error"])
        return None

    @property
    def stdout_text(self) -> str:
        """Alias for stdout."""
        return self.stdout

    @property
    def stderr_text(self) -> str:
        """Alias for stderr."""
        return self.stderr


@dataclass(frozen=True)
class SubcommandResult:
    """
    Structured result of a subcommand execution via ``run_subcommand``.

    Attributes
    ----------
    command : list[str]
        Normalized command tokens executed.
    exit_code : int
        Normalized exit code (``128 + signal`` when terminated by a signal).
    process_exit_code : int
        Raw process exit code (or spawn error code such as 126/127).
    duration : float
        Wall-clock execution duration in seconds.
    stdout : str
        Captured stdout text, bounded by ``max_memory_stream_bytes``.
    stderr : str
        Captured stderr text, bounded by ``max_memory_stream_bytes``.
    stdout_path : Path | None
        Path to the persisted stdout log sidecar, if sidecar logging was active.
    stderr_path : Path | None
        Path to the persisted stderr log sidecar, if sidecar logging was active.
    cwd : Path
        Resolved working directory used for the subprocess.
    env_digest : str
        SHA-256 digest of the allowlisted/custom environment variables.
    signal : int | None
        Signal number if the child process was terminated by a signal.
    """

    command: list[str]
    exit_code: int
    process_exit_code: int
    duration: float
    stdout: str
    stderr: str
    stdout_path: Path | None
    stderr_path: Path | None
    cwd: Path
    env_digest: str
    signal: int | None = None

    @property
    def is_success(self) -> bool:
        """Return True if the subcommand exited with code 0."""
        return self.exit_code == 0

    @property
    def stdout_text(self) -> str:
        """Alias for stdout."""
        return self.stdout

    @property
    def stderr_text(self) -> str:
        """Alias for stderr."""
        return self.stderr


class CommandExecutionError(RuntimeError):
    """
    Raised when command execution fails and check=True is specified.
    """

    def __init__(
        self, message: str, result: CommandExecutionResult | SubcommandResult
    ) -> None:
        super().__init__(message)
        self.result = result
        self.exit_code = result.exit_code


def compute_env_digest(
    custom_env: Mapping[str, str] | None = None,
    allowlist: Iterable[str] | None = None,
) -> tuple[str, dict[str, str]]:
    """
    Compute a deterministic SHA-256 digest of relevant environment variables.
    """
    keys_to_check = set(allowlist or _DEFAULT_ENV_ALLOWLIST)
    if custom_env:
        keys_to_check.update(custom_env.keys())

    filtered_env: dict[str, str] = {}
    for key in sorted(keys_to_check):
        if custom_env and key in custom_env:
            filtered_env[key] = str(custom_env[key])
        elif key in os.environ:
            filtered_env[key] = os.environ[key]

    serialized = json.dumps(filtered_env, sort_keys=True)
    digest = hashlib.sha256(serialized.encode("utf-8")).hexdigest()
    return digest, filtered_env


def discover_suggested_inputs(
    argv: Sequence[str],
    base_dir: Path,
    declared_outputs: set[Path],
) -> list[tuple[str, Path]]:
    """
    Discover regular files mentioned in argv (skipping argv[0]) that are not declared outputs.
    """
    if len(argv) <= 1:
        return []

    suggested: list[tuple[str, Path]] = []
    seen_paths: set[Path] = set()

    for token in argv[1:]:
        if not token or token.startswith("-") or "://" in token:
            continue
        # Skip purely numeric arguments
        clean_num = token.replace(".", "", 1)
        if clean_num.isdigit():
            continue

        try:
            cand = Path(token)
            resolved = (
                (base_dir / cand).resolve()
                if not cand.is_absolute()
                else cand.resolve()
            )
            if (
                resolved.is_file()
                and resolved not in declared_outputs
                and resolved not in seen_paths
            ):
                seen_paths.add(resolved)
                try:
                    rel_name = str(resolved.relative_to(base_dir))
                except ValueError:
                    rel_name = resolved.name
                suggested.append((rel_name, resolved))
        except (ValueError, OSError):
            continue

    return suggested


def compare_with_baseline(
    tracker: "Tracker",
    model_name: str,
    current_run_id: str,
    current_command: list[str],
    current_inputs: dict[str, Artifact],
    current_outputs: dict[str, Artifact],
    current_duration: float,
) -> dict[str, Any] | None:
    """
    Compare the current run against the most recent completed run of the same model name.
    """
    if not tracker.db:
        return None

    try:
        recent_runs = tracker.db.find_runs(
            model=model_name,
            status="completed",
            limit=10,
        )
        baseline_run = next(
            (candidate for candidate in recent_runs if candidate.id != current_run_id),
            None,
        )
        if not baseline_run:
            return None

        baseline_id = baseline_run.id
        baseline_meta = baseline_run.meta or {}
        raw_cmd_meta = baseline_meta.get("command")
        baseline_cmd_meta: Mapping[str, Any] = (
            raw_cmd_meta if isinstance(raw_cmd_meta, Mapping) else {}
        )
        baseline_command = baseline_cmd_meta.get("argv", [])
        baseline_duration = baseline_cmd_meta.get("duration")
        if (
            baseline_duration is None
            and baseline_run.ended_at
            and baseline_run.started_at
        ):
            baseline_duration = (
                baseline_run.ended_at - baseline_run.started_at
            ).total_seconds()
    except Exception as exc:
        logger.debug("Error querying baseline run: %s", exc)
        return None

    try:
        baseline_artifacts = tracker.get_artifacts_for_run(baseline_id)
    except Exception as exc:
        logger.debug("Error querying baseline artifacts: %s", exc)
        return None

    command_changed = baseline_command != current_command

    curr_inp_keys = set(current_inputs.keys())
    base_inp_keys = set(baseline_artifacts.inputs.keys())
    added_inputs = sorted(curr_inp_keys - base_inp_keys)
    removed_inputs = sorted(base_inp_keys - curr_inp_keys)
    modified_inputs: list[str] = []
    unchanged_inputs: list[str] = []
    for k in sorted(curr_inp_keys.intersection(base_inp_keys)):
        if current_inputs[k].digest != baseline_artifacts.inputs[k].digest:
            modified_inputs.append(k)
        else:
            unchanged_inputs.append(k)

    curr_out_keys = set(current_outputs.keys())
    base_out_keys = set(baseline_artifacts.outputs.keys())
    added_outputs = sorted(curr_out_keys - base_out_keys)
    removed_outputs = sorted(base_out_keys - curr_out_keys)
    modified_outputs: list[str] = []
    unchanged_outputs: list[str] = []
    for k in sorted(curr_out_keys.intersection(base_out_keys)):
        if current_outputs[k].digest != baseline_artifacts.outputs[k].digest:
            modified_outputs.append(k)
        else:
            unchanged_outputs.append(k)

    duration_delta: float | None = None
    if baseline_duration is not None and current_duration is not None:
        duration_delta = round(current_duration - float(baseline_duration), 3)

    return {
        "baseline_run_id": baseline_id,
        "command_changed": command_changed,
        "baseline_command": baseline_command,
        "inputs": {
            "added": added_inputs,
            "removed": removed_inputs,
            "modified": modified_inputs,
            "unchanged": unchanged_inputs,
        },
        "outputs": {
            "added": added_outputs,
            "removed": removed_outputs,
            "modified": modified_outputs,
            "unchanged": unchanged_outputs,
        },
        "baseline_duration": baseline_duration,
        "duration_delta": duration_delta,
    }


def _safe_stream_write(stream: Any, chunk: bytes) -> None:
    """
    Safely write byte chunk to a stream target without disrupting pipe draining.
    Handles raw binary streams (.buffer) and text streams (e.g. StringIO / wrappers).
    """
    if stream is None or not chunk:
        return
    try:
        buf = stream.buffer if isinstance(stream, io.TextIOWrapper) else None
        if buf is None and not isinstance(stream, io.TextIOBase):
            try:
                buf = stream.buffer
            except AttributeError:
                buf = None
        if buf is not None:
            buf.write(chunk)
            buf.flush()
        else:
            text = chunk.decode("utf-8", errors="replace")
            stream.write(text)
            stream.flush()
    except Exception:
        # Never let stream display or pipe errors disrupt pipe draining
        pass


def _normalize_command_argv(
    argv: Sequence[str] | str,
    *,
    shell: bool,
) -> tuple[list[str], str | list[str]]:
    """Normalize argv into a display/metadata command list and Popen target."""
    if isinstance(argv, str):
        if not argv.strip():
            raise ValueError("argv must not be empty.")
        if shell:
            cmd_to_spawn: str | list[str] = argv
            cmd_list = [argv]
        else:
            cmd_list = shlex.split(argv)
            if not cmd_list or not any(x.strip() for x in cmd_list):
                raise ValueError("argv must not be empty.")
            cmd_to_spawn = cmd_list
    else:
        raw_cmd = [str(x) for x in argv]
        if not raw_cmd or not any(x.strip() for x in raw_cmd):
            raise ValueError("argv must not be empty.")
        cmd_list = raw_cmd
        if shell:
            cmd_to_spawn = raw_cmd[0] if len(raw_cmd) == 1 else " ".join(raw_cmd)
        else:
            cmd_to_spawn = raw_cmd
    return cmd_list, cmd_to_spawn


def _sanitize_log_prefix(name: str | None) -> str | None:
    """Sanitize a subcommand name into a filesystem-safe filename prefix."""
    if not name:
        return None
    cleaned = "".join(
        c if (c.isalnum() or c in ("-", "_", ".")) else "_" for c in name.strip()
    ).strip(".")
    return cleaned or None


def _resolve_subcommand_log_paths(
    log_dir: Path,
    name: str | None = None,
) -> tuple[Path, Path]:
    """
    Choose stdout/stderr log paths in ``log_dir`` without overwriting earlier logs.

    The first command in a directory writes ``stdout.log`` and ``stderr.log``;
    subsequent commands disambiguate using ``<name>.stdout.log`` /
    ``<name>.stderr.log`` or a numeric suffix.
    """
    default_out = log_dir / "stdout.log"
    default_err = log_dir / "stderr.log"
    if not default_out.exists() and not default_err.exists():
        return default_out, default_err

    existing = {entry.name for entry in os.scandir(log_dir)}
    safe_prefix = _sanitize_log_prefix(name)
    if safe_prefix is not None:
        named_out = f"{safe_prefix}.stdout.log"
        named_err = f"{safe_prefix}.stderr.log"
        if named_out not in existing and named_err not in existing:
            return log_dir / named_out, log_dir / named_err
        out_template = f"{safe_prefix}.{{idx}}.stdout.log"
        err_template = f"{safe_prefix}.{{idx}}.stderr.log"
    else:
        out_template = "stdout.{idx}.log"
        err_template = "stderr.{idx}.log"

    for idx in itertools.count(2):
        cand_out = out_template.format(idx=idx)
        cand_err = err_template.format(idx=idx)
        if cand_out not in existing and cand_err not in existing:
            return log_dir / cand_out, log_dir / cand_err
    raise AssertionError("unreachable")


def _stream_reader(
    pipe: Any,
    sink_chunks: list[bytes],
    sink_file: Any | None,
    target_stream: Any | None,
    max_memory_bytes: int,
) -> None:
    """Drain a subprocess pipe into bounded memory chunks, an optional log file, and stream."""
    if pipe is None:
        return
    accumulated_bytes = 0
    last_flush = time.monotonic()
    is_buffered = isinstance(pipe, io.BufferedIOBase)
    try:
        while True:
            chunk = (
                pipe.read1(_STREAM_READ_SIZE)
                if is_buffered
                else pipe.read(_STREAM_READ_SIZE)
            )
            if not chunk:
                break
            if accumulated_bytes < max_memory_bytes:
                allowed = max_memory_bytes - accumulated_bytes
                if len(chunk) <= allowed:
                    sink_chunks.append(chunk)
                    accumulated_bytes += len(chunk)
                else:
                    sink_chunks.append(chunk[:allowed])
                    accumulated_bytes = max_memory_bytes
            if sink_file is not None:
                with suppress(Exception):
                    sink_file.write(chunk)
                    now = time.monotonic()
                    if (
                        target_stream is not None
                        or len(chunk) >= _STREAM_READ_SIZE
                        or now - last_flush >= _STREAM_FLUSH_INTERVAL_S
                    ):
                        sink_file.flush()
                        last_flush = now
            if target_stream is not None:
                _safe_stream_write(target_stream, chunk)
    except Exception:
        pass
    finally:
        if sink_file is not None:
            with suppress(Exception):
                sink_file.flush()
        with suppress(Exception):
            pipe.close()


def _run_monitored_process(
    *,
    cmd_list: list[str],
    cmd_to_spawn: str | list[str],
    shell: bool,
    cwd: Path,
    env: Mapping[str, str] | None = None,
    env_digest: str | None = None,
    stream_output: bool = False,
    stdout_path: Path | None = None,
    stderr_path: Path | None = None,
    max_memory_stream_bytes: int = MAX_MEMORY_STREAM_BYTES,
    tracker: "Tracker | None" = None,
) -> tuple[SubcommandResult, str | None, Exception | None]:
    """
    Spawn and monitor a subprocess with bounded-memory streaming, optional log sidecars,
    DuckDB handle suspension, and graceful SIGINT cleanup.
    """
    resolved_env_digest = (
        env_digest if env_digest is not None else compute_env_digest(env)[0]
    )
    max_memory_stream_bytes = max(0, int(max_memory_stream_bytes))

    merged_env = os.environ.copy()
    if env:
        merged_env.update(env)

    start_time = time.monotonic()
    stdout_chunks: list[bytes] = []
    stderr_chunks: list[bytes] = []
    out_file: Any | None = None
    err_file: Any | None = None
    proc: subprocess.Popen[bytes] | None = None

    def _spawn_failure(
        exit_code: int, error_msg: str, exc: Exception
    ) -> tuple[SubcommandResult, str | None, Exception | None]:
        duration = round(time.monotonic() - start_time, 4)
        return (
            SubcommandResult(
                command=cmd_list,
                exit_code=exit_code,
                process_exit_code=exit_code,
                duration=duration,
                stdout="",
                stderr=str(exc),
                stdout_path=stdout_path,
                stderr_path=stderr_path,
                cwd=cwd,
                env_digest=resolved_env_digest,
                signal=None,
            ),
            error_msg,
            exc,
        )

    try:
        out_file = stdout_path.open("wb") if stdout_path is not None else None
        err_file = stderr_path.open("wb") if stderr_path is not None else None

        suspend_ctx: AbstractContextManager[None]
        if tracker is not None and tracker.db is not None:
            if tracker.db._tx_depth == 0:
                suspend_ctx = tracker.db.suspend_for_subprocesses()
            else:
                logger.warning(
                    "Cannot suspend DuckDB handles while inside an active transaction "
                    "(_tx_depth=%d); child process may encounter DB lock contention.",
                    tracker.db._tx_depth,
                )
                suspend_ctx = nullcontext()
        else:
            suspend_ctx = nullcontext()

        threads: list[threading.Thread] = []
        with suspend_ctx:
            try:
                proc = subprocess.Popen(
                    cmd_to_spawn,
                    shell=shell,
                    cwd=str(cwd),
                    env=merged_env,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                )

                stream_specs = (
                    (
                        proc.stdout,
                        stdout_chunks,
                        out_file,
                        sys.stdout if stream_output else None,
                    ),
                    (
                        proc.stderr,
                        stderr_chunks,
                        err_file,
                        sys.stderr if stream_output else None,
                    ),
                )
                threads = [
                    threading.Thread(
                        target=_stream_reader,
                        args=(
                            pipe,
                            chunks,
                            sink_file,
                            target,
                            max_memory_stream_bytes,
                        ),
                        daemon=True,
                    )
                    for pipe, chunks, sink_file, target in stream_specs
                ]
                for thread in threads:
                    thread.start()

                proc.wait()
                for thread in threads:
                    thread.join(timeout=3.0)

            except FileNotFoundError as exc:
                return _spawn_failure(127, f"Command not found: {cmd_list[0]}", exc)

            except PermissionError as exc:
                return _spawn_failure(
                    126, f"Permission denied executing command: {cmd_list[0]}", exc
                )

            except OSError as exc:
                return _spawn_failure(
                    127, f"Failed to execute command '{cmd_list[0]}': {exc}", exc
                )

            except KeyboardInterrupt:
                if proc is not None:
                    with suppress(ProcessLookupError, OSError):
                        proc.terminate()
                    try:
                        proc.wait(timeout=2.0)
                    except (subprocess.TimeoutExpired, KeyboardInterrupt):
                        with suppress(ProcessLookupError, OSError):
                            proc.kill()
                        with suppress(Exception, KeyboardInterrupt):
                            proc.wait(timeout=2.0)
                    except Exception:
                        pass
                for thread in threads:
                    with suppress(Exception, KeyboardInterrupt):
                        thread.join(timeout=1.0)
                raise

            except Exception as exc:
                return _spawn_failure(1, f"Unexpected execution error: {exc}", exc)
    finally:
        handles: tuple[Any, ...] = (
            (proc.stdout, proc.stderr, out_file, err_file)
            if proc is not None
            else (out_file, err_file)
        )
        for handle in handles:
            if handle is not None:
                with suppress(Exception):
                    handle.close()

    duration = round(time.monotonic() - start_time, 4)
    raw_code = proc.returncode if proc is not None else 1
    err_msg: str | None = None
    if raw_code < 0:
        sig: int | None = abs(raw_code)
        exit_code = 128 + sig
        err_msg = f"Command terminated by signal {sig} (exit code {exit_code})"
    else:
        sig = None
        exit_code = raw_code
        if exit_code != 0:
            err_msg = f"Command failed with exit code {exit_code}"

    stdout_str = b"".join(stdout_chunks).decode("utf-8", errors="replace")
    stderr_str = b"".join(stderr_chunks).decode("utf-8", errors="replace")

    return (
        SubcommandResult(
            command=cmd_list,
            exit_code=exit_code,
            process_exit_code=exit_code,
            duration=duration,
            stdout=stdout_str,
            stderr=stderr_str,
            stdout_path=stdout_path,
            stderr_path=stderr_path,
            cwd=cwd,
            env_digest=resolved_env_digest,
            signal=sig,
        ),
        err_msg,
        None,
    )


def canonicalize_command_argv(
    cmd_list: Sequence[str],
    *,
    cwd: Path,
    input_paths: Mapping[str, Path],
    output_paths: Mapping[str, Path],
) -> list[str]:
    """Replace declared input/output paths in ``cmd_list`` with ``{input:role}`` / ``{output:role}``."""
    path_to_token: dict[Path, str] = {}
    for role, path in input_paths.items():
        path_to_token.setdefault(path.resolve(), f"{{input:{role}}}")
    for role, path in output_paths.items():
        path_to_token.setdefault(path.resolve(), f"{{output:{role}}}")
    if not path_to_token:
        return list(cmd_list)

    lexical_to_token: dict[str, str] = {
        str(resolved_path): tok for resolved_path, tok in path_to_token.items()
    }
    cwd_str = os.fspath(cwd)

    def _match_path_token(raw: str) -> str | None:
        if not raw:
            return None
        lexical = (
            os.path.normpath(raw)
            if os.path.isabs(raw)
            else os.path.normpath(os.path.join(cwd_str, raw))
        )
        matched_lexical = lexical_to_token.get(lexical)
        if matched_lexical is not None:
            return matched_lexical
        if os.path.sep not in raw and (
            os.path.altsep is None or os.path.altsep not in raw
        ):
            return None
        cand = Path(raw)
        try:
            resolved = cand.resolve() if cand.is_absolute() else (cwd / cand).resolve()
        except OSError:
            return None
        return path_to_token.get(resolved)

    canonical: list[str] = []
    for token in cmd_list:
        if "{input:" in token or "{output:" in token:
            canonical.append(token)
            continue
        matched = _match_path_token(token)
        if matched is not None:
            canonical.append(matched)
            continue
        if "=" in token:
            flag, rhs = token.split("=", 1)
            rhs_matched = _match_path_token(rhs)
            if rhs_matched is not None:
                canonical.append(f"{flag}={rhs_matched}")
                continue
        canonical.append(token)
    return canonical


def validate_cached_command_guardrails(
    *,
    cache_mode: str,
    outputs: Mapping[str, Any] | None,
    outputs_dir: Path | str | None = None,
    shell: bool = False,
    accept_suggested: bool = False,
) -> None:
    """Enforce strict boundary guardrails when ``cache_mode='reuse'``."""
    if cache_mode != "reuse":
        return
    if not outputs:
        raise ValueError(
            "cache_mode='reuse' for command execution requires non-empty 'outputs'."
        )
    if outputs_dir is not None:
        raise ValueError(
            "cache_mode='reuse' for command execution does not support 'outputs_dir'."
        )
    if shell:
        raise ValueError(
            "cache_mode='reuse' for command execution does not support 'shell=True'."
        )
    if accept_suggested:
        raise ValueError(
            "cache_mode='reuse' for command execution does not support 'accept_suggested=True'."
        )


def build_command_cache_options(
    cache_options: Optional[CacheOptions],
    *,
    cache_mode: str,
) -> CacheOptions:
    """Resolve ``CacheOptions`` defaults for command execution."""
    effective_mode = (
        cache_options.cache_mode
        if cache_options is not None and cache_options.cache_mode is not None
        else cache_mode
    )
    default_hydration = "outputs-requested" if effective_mode != "overwrite" else None
    default_failure: Literal["warn", "miss"] = (
        "miss" if effective_mode != "overwrite" else "warn"
    )
    if cache_options is None:
        return CacheOptions(
            cache_mode=effective_mode,
            cache_hydration=default_hydration,
            cache_hydration_failure=default_failure,
            code_identity="command",
        )
    resolved_hydration = (
        cache_options.cache_hydration
        if cache_options.cache_hydration is not None
        else default_hydration
    )
    resolved_failure: Literal["warn", "miss"] = (
        "miss"
        if cache_options.cache_hydration is None and effective_mode != "overwrite"
        else cache_options.cache_hydration_failure
    )
    return replace(
        cache_options,
        cache_mode=effective_mode,
        cache_hydration=resolved_hydration,
        cache_hydration_failure=resolved_failure,
        code_identity=(
            cache_options.code_identity
            if cache_options.code_identity is not None
            else "command"
        ),
    )


def build_command_result_from_run(
    *,
    tracker: "Tracker",
    run_result: Optional[RunResult],
    sub_res: Optional[SubcommandResult],
    cmd_list: list[str],
    exit_code: int = 0,
) -> CommandExecutionResult:
    """Construct a ``CommandExecutionResult`` from a ``Tracker.run`` outcome."""
    last_record = tracker.last_run
    run = (
        run_result.run
        if run_result is not None
        else (last_record.run if last_record is not None else None)
    )
    inputs: dict[str, Artifact] = {}
    if last_record is not None:
        for idx, art in enumerate(last_record.inputs):
            key = art.key or f"input_{idx}"
            inputs[key] = art
    outputs = dict(run_result.outputs) if run_result is not None else {}
    return CommandExecutionResult(
        run=run,
        inputs=inputs,
        outputs=outputs,
        cache_hit=bool(run_result.cache_hit) if run_result is not None else False,
        exit_code=exit_code,
        stdout=sub_res.stdout if sub_res is not None else "",
        stderr=sub_res.stderr if sub_res is not None else "",
        stdout_path=sub_res.stdout_path if sub_res is not None else None,
        stderr_path=sub_res.stderr_path if sub_res is not None else None,
        duration=sub_res.duration if sub_res is not None else 0.0,
        command=cmd_list,
        dry_run=False,
    )


def run_command_with_tracker(
    *,
    tracker: "Tracker",
    run_fn: Any,
    name: str,
    cmd_list: list[str],
    canonical_argv: list[str],
    cwd: Path,
    env: Mapping[str, str] | None,
    shell: bool,
    stream_output: bool,
    log_dir: Path | str | None,
    check: bool,
    max_memory_stream_bytes: int,
    run_kwargs: Mapping[str, Any],
) -> CommandExecutionResult:
    """Execute ``cmd_list`` via ``run_fn`` (``Tracker.run`` or ``ScenarioContext.run``)."""
    sub_res_holder: list[SubcommandResult] = []

    def _exec_step() -> None:
        sub_res = run_subcommand(
            cmd_list,
            tracker=tracker,
            name=name,
            cwd=cwd,
            env=env,
            shell=shell,
            stream_output=stream_output,
            log_dir=log_dir,
            check=True,
            max_memory_stream_bytes=max_memory_stream_bytes,
        )
        sub_res_holder.append(sub_res)

    command_payload = {
        "canonical_argv": canonical_argv,
        "env": dict(env) if env is not None else {},
    }
    try:
        with use_command_identity(command_payload):
            run_result = run_fn(fn=_exec_step, **run_kwargs)
    except (CommandExecutionError, MissingOutputError, RuntimeError) as exc:
        if (
            isinstance(exc, RuntimeError)
            and not isinstance(exc, (CommandExecutionError, MissingOutputError))
            and "missing outputs:" not in str(exc)
        ):
            raise
        if isinstance(exc, CommandExecutionError) and isinstance(
            exc.result, SubcommandResult
        ):
            sub_res = exc.result
            failed_exit = sub_res.exit_code
        else:
            sub_res = sub_res_holder[0] if sub_res_holder else None
            failed_exit = (
                sub_res.exit_code
                if isinstance(exc, CommandExecutionError) and sub_res is not None
                else 1
            )
        cmd_res = build_command_result_from_run(
            tracker=tracker,
            run_result=None,
            sub_res=sub_res,
            cmd_list=cmd_list,
            exit_code=failed_exit,
        )
        if check:
            raise CommandExecutionError(str(exc), result=cmd_res) from exc
        return cmd_res

    sub_res = sub_res_holder[0] if sub_res_holder else None
    return build_command_result_from_run(
        tracker=tracker,
        run_result=run_result,
        sub_res=sub_res,
        cmd_list=cmd_list,
        exit_code=0,
    )


def _resolve_command_input_path(
    raw_path: Path | str,
    *,
    cwd_set: bool,
    resolved_cwd: Path,
    invocation_cwd: Path,
) -> Path:
    """Resolve a declared input or identity path against ``cwd`` or invocation CWD."""
    cand = Path(raw_path)
    if cand.is_absolute():
        return cand
    if cwd_set and (resolved_cwd / cand).exists():
        return (resolved_cwd / cand).resolve()
    if (invocation_cwd / cand).exists():
        return (invocation_cwd / cand).resolve()
    if (resolved_cwd / cand).exists():
        return (resolved_cwd / cand).resolve()
    return (
        (resolved_cwd / cand).resolve()
        if cwd_set
        else (invocation_cwd / cand).resolve()
    )


def execute_command(
    tracker: "Tracker",
    name: str,
    argv: Sequence[str] | str,
    *,
    inputs: Mapping[str, Path | str] | None = None,
    outputs: Mapping[str, Path | str] | None = None,
    outputs_dir: Path | str | None = None,
    cwd: Path | str | None = None,
    env: Mapping[str, str] | None = None,
    dry_run: bool = False,
    shell: bool = False,
    accept_suggested: bool = False,
    stream_output: bool = True,
    log_dir: Path | str | None = None,
    tags: list[str] | None = None,
    description: str | None = None,
    compare_baseline: bool = True,
    check: bool = False,
    run_id: str | None = None,
    max_memory_stream_bytes: int = MAX_MEMORY_STREAM_BYTES,
    cache_mode: Literal["overwrite", "reuse", "readonly"] = "overwrite",
    identity_inputs: IdentityInputs = None,
    adapter: Optional["ConfigAdapter"] = None,
    year: Optional[int] = None,
    config: Optional[Mapping[str, Any]] = None,
    parent_run_id: Optional[str] = None,
    cache_options: Optional[CacheOptions] = None,
    allow_external_paths: Optional[bool] = None,
    **kwargs: Any,
) -> CommandExecutionResult:
    """
    Execute an external command and record its provenance boundary in Consist.
    """
    invocation_cwd = Path.cwd().resolve()
    resolved_cwd = Path(cwd).resolve() if cwd is not None else invocation_cwd

    max_memory_stream_bytes = max(0, int(max_memory_stream_bytes))

    # Normalize argv
    cmd_list, cmd_to_spawn = _normalize_command_argv(argv, shell=shell)

    # Compute environment digest
    env_digest, filtered_env = compute_env_digest(env)

    # Resolve declared inputs
    resolved_inputs: dict[str, Path] = {}
    if inputs:
        for k, v in inputs.items():
            p = _resolve_command_input_path(
                v,
                cwd_set=cwd is not None,
                resolved_cwd=resolved_cwd,
                invocation_cwd=invocation_cwd,
            )

            if not p.exists():
                raise FileNotFoundError(
                    f"Declared input '{k}' at '{v}' does not exist on disk."
                )
            resolved_inputs[str(k)] = p

    # Resolve declared identity inputs
    resolved_identity_inputs: IdentityInputs = identity_inputs
    if identity_inputs is not None and not isinstance(identity_inputs, (str, Path)):
        resolved_items: list[HashInput] = []
        for item in identity_inputs:
            if isinstance(item, tuple) and len(item) == 2:
                label, path_val = item
                if isinstance(path_val, (str, Path)):
                    resolved_items.append(
                        (
                            label,
                            _resolve_command_input_path(
                                path_val,
                                cwd_set=cwd is not None,
                                resolved_cwd=resolved_cwd,
                                invocation_cwd=invocation_cwd,
                            ),
                        )
                    )
                else:
                    resolved_items.append(item)
            elif isinstance(item, (str, Path)):
                resolved_items.append(
                    _resolve_command_input_path(
                        item,
                        cwd_set=cwd is not None,
                        resolved_cwd=resolved_cwd,
                        invocation_cwd=invocation_cwd,
                    )
                )
            else:
                resolved_items.append(item)
        resolved_identity_inputs = resolved_items

    # Resolve declared outputs
    resolved_outputs: dict[str, Path] = {}
    if outputs:
        for k, v in outputs.items():
            cand = Path(v)
            if cand.is_absolute():
                p = cand
            elif resolved_cwd != invocation_cwd:
                p = (resolved_cwd / cand).resolve()
            else:
                p = (invocation_cwd / cand).resolve()
            resolved_outputs[str(k)] = p

    # Check input/output disjointness
    input_paths_set = set(resolved_inputs.values())
    output_paths_set = set(resolved_outputs.values())
    overlap = input_paths_set.intersection(output_paths_set)
    if overlap:
        overlap_str = ", ".join(str(p) for p in sorted(overlap))
        raise ValueError(
            f"Path cannot be declared as both an input and an output: {overlap_str}"
        )

    # Resolve outputs_dir
    resolved_outputs_dir: Path | None = None
    if outputs_dir:
        cand_out_dir = Path(outputs_dir)
        if cand_out_dir.is_absolute():
            resolved_outputs_dir = cand_out_dir
        elif cwd is not None:
            resolved_outputs_dir = (resolved_cwd / cand_out_dir).resolve()
        elif (invocation_cwd / cand_out_dir).exists():
            resolved_outputs_dir = (invocation_cwd / cand_out_dir).resolve()
        else:
            resolved_outputs_dir = (resolved_cwd / cand_out_dir).resolve()

    # Discover suggested inputs from argv (skip when shell=True)
    if shell:
        suggested: list[tuple[str, Path]] = []
    else:
        suggested = discover_suggested_inputs(
            cmd_list,
            base_dir=resolved_cwd,
            declared_outputs=output_paths_set,
        )

    if accept_suggested:
        for s_key, s_path in suggested:
            if s_path not in input_paths_set and s_path not in output_paths_set:
                final_key = s_key
                counter = 1
                while final_key in resolved_inputs:
                    final_key = f"{s_key}_{counter}"
                    counter += 1
                resolved_inputs[final_key] = s_path
                input_paths_set.add(s_path)

    # Dry-run handling
    if dry_run:
        input_fingerprints: dict[str, dict[str, Any]] = {}
        for k, p in resolved_inputs.items():
            fingerprint: dict[str, Any] = {
                "path": str(p),
                "hash": tracker.identity.compute_file_checksum(p),
            }
            if p.is_dir():
                fingerprint["type"] = "directory"
            input_fingerprints[k] = fingerprint

        output_inspection: dict[str, dict[str, Any]] = {}
        for k, p in resolved_outputs.items():
            output_inspection[k] = {
                "path": str(p),
                "exists": p.exists(),
            }

        unaccepted_suggested = [
            {"key": k, "path": str(p)} for k, p in suggested if p not in input_paths_set
        ]

        plan: dict[str, Any] = {
            "name": name,
            "command": cmd_list,
            "shell": shell,
            "cwd": str(resolved_cwd),
            "env_digest": env_digest,
            "inputs": input_fingerprints,
            "outputs": output_inspection,
            "outputs_dir": (
                str(resolved_outputs_dir) if resolved_outputs_dir else None
            ),
            "suggested_inputs": unaccepted_suggested,
        }

        return CommandExecutionResult(
            run=None,
            inputs={},
            outputs={},
            exit_code=0,
            stdout="",
            stderr="",
            duration=0.0,
            command=cmd_list,
            plan=plan,
            dry_run=True,
        )

    effective_cache_options = build_command_cache_options(
        cache_options,
        cache_mode=cache_mode,
    )
    effective_cache_mode = effective_cache_options.cache_mode or cache_mode
    validate_cached_command_guardrails(
        cache_mode=effective_cache_mode,
        outputs=resolved_outputs,
        outputs_dir=outputs_dir,
        shell=shell,
        accept_suggested=accept_suggested,
    )

    use_tracker_run = (
        effective_cache_mode != "overwrite"
        or adapter is not None
        or identity_inputs is not None
        or config is not None
        or year is not None
        or parent_run_id is not None
        or cache_options is not None
        or allow_external_paths is not None
    )
    if use_tracker_run:
        if outputs_dir is not None:
            raise ValueError(
                "outputs_dir is only supported with legacy cache_mode='overwrite' "
                "without caching, adapter, config, or identity_inputs."
            )
        canonical_argv = canonicalize_command_argv(
            cmd_list,
            cwd=resolved_cwd,
            input_paths=resolved_inputs,
            output_paths=resolved_outputs,
        )
        return run_command_with_tracker(
            tracker=tracker,
            run_fn=tracker.run,
            name=name,
            cmd_list=cmd_list,
            canonical_argv=canonical_argv,
            cwd=resolved_cwd,
            env=env,
            shell=shell,
            stream_output=stream_output,
            log_dir=log_dir,
            check=check,
            max_memory_stream_bytes=max_memory_stream_bytes,
            run_kwargs={
                "name": name,
                "run_id": run_id,
                "model": name,
                "description": description,
                "config": dict(config) if config is not None else None,
                "adapter": adapter,
                "inputs": resolved_inputs or None,
                "tags": tags,
                "identity_inputs": resolved_identity_inputs,
                "year": year,
                "parent_run_id": parent_run_id,
                "output_paths": resolved_outputs or None,
                "cache_options": effective_cache_options,
                "output_policy": OutputPolicyOptions(output_missing="error"),
                "execution_options": ExecutionOptions(
                    input_binding="none",
                    allow_external_paths=allow_external_paths,
                ),
                **kwargs,
            },
        )

    # Snapshot outputs_dir pre-execution
    outputs_dir_snapshot: dict[Path, tuple[int, int]] = {}
    if resolved_outputs_dir and resolved_outputs_dir.exists():
        for f in resolved_outputs_dir.rglob("*"):
            if f.is_file():
                try:
                    st = f.stat()
                    outputs_dir_snapshot[f.resolve()] = (st.st_mtime_ns, st.st_size)
                except OSError:
                    pass

    # Begin run in tracker
    effective_run_id = (
        run_id
        if run_id is not None
        else f"{name}_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}_{os.urandom(4).hex()}"
    )

    run = tracker.begin_run(
        run_id=effective_run_id,
        model=name,
        tags=tags,
        description=description,
        cache_mode=effective_cache_mode,
        allow_external_paths=allow_external_paths,
        **kwargs,
    )

    # Log declared inputs
    logged_inputs: dict[str, Artifact] = {}
    for k, p in resolved_inputs.items():
        effective_driver = "directory" if p.is_dir() else _infer_driver_from_path(p)
        if effective_driver in {"h5", "hdf5", "shapefile"}:
            effective_driver = "file"
        computed_digest = compute_digest(
            p,
            driver=effective_driver,
            options={"hashing_strategy": tracker.identity.hashing_strategy},
        )
        art = tracker.log_artifact(
            p,
            key=k,
            direction="input",
            digest=computed_digest,
            force_hash_override=True,
        )
        logged_inputs[k] = art

    # Determine log sidecar paths
    if log_dir is not None:
        effective_log_dir = Path(log_dir).resolve()
    else:
        effective_log_dir = tracker.run_artifact_dir(run)
    effective_log_dir.mkdir(parents=True, exist_ok=True)
    stdout_file_path = effective_log_dir / "stdout.log"
    stderr_file_path = effective_log_dir / "stderr.log"

    # Populate initial run metadata
    if run.meta is None:
        run.meta = {}
    command_meta: dict[str, Any] = {
        "argv": cmd_list,
        "shell": shell,
        "cwd": str(resolved_cwd),
        "env_digest": env_digest,
        "outputs_dir": (str(resolved_outputs_dir) if resolved_outputs_dir else None),
        "stdout_path": str(stdout_file_path),
        "stderr_path": str(stderr_file_path),
        "started_at": datetime.now(timezone.utc).isoformat(),
    }
    run.meta["command"] = command_meta

    try:
        sub_res, err_msg, raw_exc = _run_monitored_process(
            cmd_list=cmd_list,
            cmd_to_spawn=cmd_to_spawn,
            shell=shell,
            cwd=resolved_cwd,
            env=env,
            env_digest=env_digest,
            stream_output=stream_output,
            stdout_path=stdout_file_path,
            stderr_path=stderr_file_path,
            max_memory_stream_bytes=max_memory_stream_bytes,
            tracker=tracker,
        )
    except KeyboardInterrupt:
        if run.meta is None:
            run.meta = {}
        run.meta["command"] = command_meta
        command_meta["interrupted"] = True
        command_meta["exit_code"] = 130
        command_meta["process_exit_code"] = 130
        command_meta["error"] = "Process interrupted by user (SIGINT)"
        with suppress(Exception):
            tracker.end_run(
                status="failed",
                error=RuntimeError("Process interrupted by user (SIGINT)"),
            )
        raise

    duration = sub_res.duration
    exit_code = sub_res.exit_code
    stdout_str = sub_res.stdout
    stderr_str = sub_res.stderr
    if sub_res.signal is not None:
        command_meta["signal"] = sub_res.signal

    command_meta["exit_code"] = exit_code
    command_meta["process_exit_code"] = sub_res.process_exit_code
    command_meta["duration"] = duration

    logged_outputs: dict[str, Artifact] = {}

    # Check process exit code
    if exit_code != 0:
        effective_err_msg = err_msg or f"Command failed with exit code {exit_code}"
        end_run_err = (
            raw_exc if raw_exc is not None else RuntimeError(effective_err_msg)
        )
        command_meta["error"] = effective_err_msg
        tracker.end_run(status="failed", error=end_run_err)

        res = CommandExecutionResult(
            run=run,
            inputs=logged_inputs,
            outputs={},
            exit_code=exit_code,
            stdout=stdout_str,
            stderr=stderr_str,
            stdout_path=sub_res.stdout_path,
            stderr_path=sub_res.stderr_path,
            duration=duration,
            command=cmd_list,
            dry_run=False,
        )
        if check:
            if raw_exc is not None:
                raise CommandExecutionError(effective_err_msg, result=res) from raw_exc
            raise CommandExecutionError(effective_err_msg, result=res)
        return res

    # Verify declared outputs
    missing_outputs: list[tuple[str, Any]] = []
    for k, p in resolved_outputs.items():
        if not p.exists():
            missing_outputs.append((k, outputs[k] if (outputs and k in outputs) else p))

    if missing_outputs:
        first_key, first_path = missing_outputs[0]
        err_msg = f"Declared output '{first_key}' at '{first_path}' was not created."
        command_meta["exit_code"] = 1
        command_meta["error"] = err_msg
        tracker.end_run(status="failed", error=RuntimeError(err_msg))

        res = CommandExecutionResult(
            run=run,
            inputs=logged_inputs,
            outputs={},
            exit_code=1,
            stdout=stdout_str,
            stderr=stderr_str,
            stdout_path=stdout_file_path,
            stderr_path=stderr_file_path,
            duration=duration,
            command=cmd_list,
            dry_run=False,
        )
        if check:
            raise CommandExecutionError(err_msg, result=res)
        return res

    # Log verified declared outputs
    for k, p in resolved_outputs.items():
        art = tracker.log_artifact(p, key=k, direction="output")
        logged_outputs[k] = art

    # Scan outputs_dir for new/modified files
    if resolved_outputs_dir and resolved_outputs_dir.exists():
        declared_output_paths = {p.resolve() for p in resolved_outputs.values()}
        for f in resolved_outputs_dir.rglob("*"):
            if f.is_file():
                try:
                    f_res = f.resolve()
                    st = f.stat()
                    curr_tuple = (st.st_mtime_ns, st.st_size)
                    if (
                        f_res not in outputs_dir_snapshot
                        or curr_tuple != outputs_dir_snapshot[f_res]
                    ):
                        if f_res not in declared_output_paths:
                            rel_key = str(f.relative_to(resolved_outputs_dir))
                            final_key = rel_key
                            counter = 1
                            while final_key in logged_outputs:
                                final_key = f"{rel_key}_{counter}"
                                counter += 1
                            art = tracker.log_artifact(
                                f, key=final_key, direction="output"
                            )
                            logged_outputs[final_key] = art
                except OSError:
                    pass

    # Baseline comparison
    if compare_baseline and tracker.db:
        try:
            baseline_diff = compare_with_baseline(
                tracker=tracker,
                model_name=name,
                current_run_id=run.id,
                current_command=cmd_list,
                current_inputs=logged_inputs,
                current_outputs=logged_outputs,
                current_duration=duration,
            )
            if baseline_diff:
                command_meta["baseline_comparison"] = baseline_diff
        except Exception as exc:
            logger.debug("Failed to compute baseline comparison: %s", exc)

    # Complete the run
    tracker.end_run(status="completed")

    res = CommandExecutionResult(
        run=run,
        inputs=logged_inputs,
        outputs=logged_outputs,
        exit_code=0,
        stdout=stdout_str,
        stderr=stderr_str,
        stdout_path=stdout_file_path,
        stderr_path=stderr_file_path,
        duration=duration,
        command=cmd_list,
        dry_run=False,
    )
    return res


def run_subcommand(
    argv: Sequence[str] | str,
    *,
    tracker: "Tracker | None" = None,
    name: str | None = None,
    cwd: Path | str | None = None,
    env: Mapping[str, str] | None = None,
    shell: bool = False,
    stream_output: bool = False,
    log_dir: Path | str | None = None,
    check: bool = True,
    record_meta: bool = True,
    max_memory_stream_bytes: int = MAX_MEMORY_STREAM_BYTES,
) -> SubcommandResult:
    """
    Execute an external subcommand with DuckDB lock suspension, optional sidecar logs,
    bounded-memory streaming, and optional active-run metadata recording.

    Unlike ``execute_command``, ``run_subcommand`` never calls ``tracker.begin_run``
    or ``tracker.end_run`` and can be invoked inside an active Python step or outside
    any Consist run (including with ``tracker=None`` or an ephemeral ``Tracker()``).
    """
    invocation_cwd = Path.cwd().resolve()
    resolved_cwd = Path(cwd).resolve() if cwd is not None else invocation_cwd
    max_memory_stream_bytes = max(0, int(max_memory_stream_bytes))

    cmd_list, cmd_to_spawn = _normalize_command_argv(argv, shell=shell)
    env_digest, _ = compute_env_digest(env)

    active_consist = tracker.current_consist if tracker is not None else None
    active_run = active_consist.run if active_consist is not None else None
    is_cached = tracker.is_cached if tracker is not None else False

    effective_log_dir: Path | None
    if log_dir is not None:
        effective_log_dir = Path(log_dir).resolve()
    elif (
        tracker is not None
        and active_run is not None
        and not tracker.is_ephemeral
        and tracker.run_dir is not None
    ):
        effective_log_dir = tracker.run_artifact_dir(active_run)
    else:
        effective_log_dir = None

    if effective_log_dir is not None:
        effective_log_dir.mkdir(parents=True, exist_ok=True)
        stdout_file_path, stderr_file_path = _resolve_subcommand_log_paths(
            effective_log_dir, name=name
        )
    else:
        stdout_file_path = None
        stderr_file_path = None

    command_meta: dict[str, Any] | None = None
    if record_meta and tracker is not None and active_run is not None and not is_cached:
        if active_run.meta is None:
            active_run.meta = {}
        command_meta = {
            "name": name,
            "argv": cmd_list,
            "shell": shell,
            "cwd": str(resolved_cwd),
            "env_digest": env_digest,
            "stdout_path": (
                str(stdout_file_path) if stdout_file_path is not None else None
            ),
            "stderr_path": (
                str(stderr_file_path) if stderr_file_path is not None else None
            ),
            "started_at": datetime.now(timezone.utc).isoformat(),
        }
        existing_commands = active_run.meta.get("commands")
        if isinstance(existing_commands, list):
            commands_list = existing_commands
        elif isinstance(active_run.meta.get("command"), dict):
            commands_list = [active_run.meta["command"]]
        else:
            commands_list = []
        commands_list.append(command_meta)
        active_run.meta["commands"] = commands_list
        active_run.meta["command"] = command_meta

    def _sync_active_run() -> None:
        if tracker is not None and active_run is not None:
            tracker._flush_json()
            tracker._sync_run_to_db(active_run)

    will_suspend_db = (
        tracker is not None
        and tracker.db is not None
        and tracker.db._resolved_db_path is not None
        and tracker.db._tx_depth == 0
    )
    if command_meta is not None and will_suspend_db:
        _sync_active_run()

    start_time = time.monotonic()
    try:
        sub_res, err_msg, raw_exc = _run_monitored_process(
            cmd_list=cmd_list,
            cmd_to_spawn=cmd_to_spawn,
            shell=shell,
            cwd=resolved_cwd,
            env=env,
            env_digest=env_digest,
            stream_output=stream_output,
            stdout_path=stdout_file_path,
            stderr_path=stderr_file_path,
            max_memory_stream_bytes=max_memory_stream_bytes,
            tracker=tracker,
        )
    except KeyboardInterrupt:
        if command_meta is not None:
            command_meta["interrupted"] = True
            command_meta["exit_code"] = 130
            command_meta["process_exit_code"] = 130
            command_meta["duration"] = round(time.monotonic() - start_time, 4)
            command_meta["error"] = "Process interrupted by user (SIGINT)"
            with suppress(Exception):
                _sync_active_run()
        raise

    if command_meta is not None:
        command_meta["exit_code"] = sub_res.exit_code
        command_meta["process_exit_code"] = sub_res.process_exit_code
        command_meta["duration"] = sub_res.duration
        if sub_res.signal is not None:
            command_meta["signal"] = sub_res.signal
        if sub_res.exit_code != 0:
            command_meta["error"] = (
                err_msg or f"Command failed with exit code {sub_res.exit_code}"
            )
        _sync_active_run()

    if sub_res.exit_code != 0 and check:
        effective_err_msg = (
            err_msg or f"Command failed with exit code {sub_res.exit_code}"
        )
        if raw_exc is not None:
            raise CommandExecutionError(effective_err_msg, result=sub_res) from raw_exc
        raise CommandExecutionError(effective_err_msg, result=sub_res)

    return sub_res
