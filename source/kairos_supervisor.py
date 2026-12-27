# Copyright © 2026 Devin B. Royal. All Rights Reserved.
"""KAIROS: Kernel-Isolated Asynchronous Resiliency & Orchestration Sentinel.

A single-file, standard-library-only process supervisor for POSIX systems.

Subsystems
----------
* ProcessSupervisor : spawns the child in its own session / process group,
                      forwards SIGINT/SIGTERM, reaps leftovers, drives restarts.
* HeartbeatMonitor  : loopback TCP heartbeat server with active pings and
                      livelock / deadlock detection.
* BackoffEngine     : sliding-window crash-loop detection with jittered
                      exponential backoff.
* DiagnosticLogger  : structured JSON logging and pre-mortem reports.

Example
-------
    python3 kairos_supervisor.py --command "python3 my_app.py" \\
        --heartbeat-port 9999 --max-restarts 5 --backoff-base 2

Heartbeat protocol (newline-delimited JSON over TCP)
----------------------------------------------------
The child receives these environment variables:

    KAIROS_HEARTBEAT_HOST, KAIROS_HEARTBEAT_PORT, KAIROS_HEARTBEAT_TOKEN,
    KAIROS_HEARTBEAT_INTERVAL, KAIROS_HEARTBEAT_TIMEOUT, KAIROS_GENERATION

It connects to host:port and sends, at least once per interval:

    {"type": "heartbeat", "token": "<KAIROS_HEARTBEAT_TOKEN>"}\\n

The supervisor also sends {"type": "ping", "seq": N} lines; a reply of
{"type": "pong", "token": "..."} counts as a heartbeat too. Any message with
a wrong token is rejected and the connection is dropped.

Minimal child-side client (emit beats from the code path that does the real
work, so a deadlocked main loop is actually detected):

    import json, os, socket
    sock = socket.create_connection((os.environ["KAIROS_HEARTBEAT_HOST"],
                                     int(os.environ["KAIROS_HEARTBEAT_PORT"])))
    beat = (json.dumps({"type": "heartbeat",
                        "token": os.environ["KAIROS_HEARTBEAT_TOKEN"]}) + "\\n").encode()
    sock.sendall(beat)   # call this regularly from the work loop

Exit codes
----------
    0   child exited cleanly (and --restart-on-success not set), or orderly
        shutdown after SIGINT/SIGTERM
    1+  restart budget exhausted (last child exit code, or 1)
    2   invalid command-line arguments
    70  supervisor internal / startup error (e.g. heartbeat port unavailable)
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import logging
import os
import random
import secrets
import shlex
import signal
import sys
import time
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Deque, Dict, List, Optional, Set

__all__ = [
    "BackoffEngine",
    "CrashRecord",
    "DiagnosticLogger",
    "HeartbeatMonitor",
    "ProcessSupervisor",
    "SupervisorConfig",
    "main",
]

EX_SOFTWARE = 70


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


# --------------------------------------------------------------------------- #
# DiagnosticLogger
# --------------------------------------------------------------------------- #
class _JsonFormatter(logging.Formatter):
    """Render every log record as a single-line JSON object."""

    def format(self, record: logging.LogRecord) -> str:
        payload: Dict[str, Any] = {
            "ts": _utc_now_iso(),
            "level": record.levelname,
            "component": "kairos",
            "message": record.getMessage(),
        }
        fields = getattr(record, "fields", None)
        if isinstance(fields, dict):
            payload.update(fields)
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str, ensure_ascii=False)


class DiagnosticLogger:
    """Structured JSON event logging plus pre-mortem crash reports."""

    def __init__(self, log_file: Optional[str] = None, level: str = "INFO") -> None:
        self._logger = logging.getLogger("kairos")
        self._logger.setLevel(getattr(logging, level.upper(), logging.INFO))
        self._logger.propagate = False
        for handler in list(self._logger.handlers):
            self._logger.removeHandler(handler)
            handler.close()

        handler: logging.Handler
        fallback_error: Optional[str] = None
        if log_file:
            try:
                handler = logging.FileHandler(log_file, encoding="utf-8")
            except OSError as exc:
                fallback_error = f"cannot open log file {log_file!r}: {exc}"
                handler = logging.StreamHandler(sys.stderr)
        else:
            handler = logging.StreamHandler(sys.stderr)
        handler.setFormatter(_JsonFormatter())
        self._logger.addHandler(handler)
        if fallback_error:
            self.event("log_file_unavailable", level=logging.WARNING, error=fallback_error)

    def event(self, name: str, level: int = logging.INFO, **fields: Any) -> None:
        """Emit one structured event."""
        self._logger.log(level, name, extra={"fields": {"event": name, **fields}})

    def exception(self, name: str, **fields: Any) -> None:
        """Emit an ERROR event including the active exception traceback."""
        self._logger.error(
            name, exc_info=True, extra={"fields": {"event": name, **fields}}
        )

    def premortem(self, report: Dict[str, Any]) -> None:
        """Emit a pre-mortem diagnostic report for an abnormal child end."""
        self._logger.error(
            "pre_mortem_report",
            extra={"fields": {"event": "pre_mortem_report", "report": report}},
        )

    def close(self) -> None:
        for handler in list(self._logger.handlers):
            with contextlib.suppress(Exception):
                handler.flush()
                handler.close()
            self._logger.removeHandler(handler)


# --------------------------------------------------------------------------- #
# BackoffEngine
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class CrashRecord:
    """One abnormal child termination."""

    wall_time: str
    monotonic: float
    exit_code: Optional[int]
    signal_name: Optional[str]
    runtime: float
    reason: str

    def as_dict(self) -> Dict[str, Any]:
        return {
            "time": self.wall_time,
            "exit_code": self.exit_code,
            "signal": self.signal_name,
            "runtime_seconds": round(self.runtime, 3),
            "reason": self.reason,
        }


class BackoffEngine:
    """Crash-loop detector with jittered exponential backoff.

    A crash loop is declared when ``threshold`` crashes land inside a sliding
    ``window`` of seconds. Once latched, every further consecutive crash
    escalates the delay as ``base ** (n - threshold + 1)`` (capped at
    ``max_delay``) with "equal jitter" (half fixed, half random). The latch and
    the consecutive-failure counter reset after a run lasting at least
    ``stable_after`` seconds.
    """

    def __init__(
        self,
        base: float = 2.0,
        max_delay: float = 60.0,
        threshold: int = 3,
        window: float = 30.0,
        stable_after: float = 60.0,
        restart_delay: float = 0.5,
        max_restarts: int = 5,
        rng: Optional[random.Random] = None,
        history_size: int = 64,
    ) -> None:
        if base < 1.0:
            raise ValueError("backoff base must be >= 1")
        if threshold < 1:
            raise ValueError("crash threshold must be >= 1")
        if window <= 0 or max_delay < 0 or stable_after < 0 or restart_delay < 0:
            raise ValueError("window must be > 0; delays must be >= 0")
        self.base = base
        self.max_delay = max_delay
        self.threshold = threshold
        self.window = window
        self.stable_after = stable_after
        self.restart_delay = restart_delay
        self.max_restarts = max_restarts
        self._rng = rng or random.Random()
        self._history: Deque[CrashRecord] = deque(maxlen=history_size)
        self._consecutive_failures = 0
        self._flapping = False

    # -- state ------------------------------------------------------------- #
    @property
    def consecutive_failures(self) -> int:
        return self._consecutive_failures

    @property
    def flapping(self) -> bool:
        return self._flapping

    @property
    def exhausted(self) -> bool:
        """True when the restart budget (``max_restarts``; <0 = unlimited) is spent."""
        return self.max_restarts >= 0 and self._consecutive_failures > self.max_restarts

    def recent_crashes(self, now: Optional[float] = None) -> List[CrashRecord]:
        """Crashes that fall inside the sliding window."""
        now = time.monotonic() if now is None else now
        return [c for c in self._history if now - c.monotonic <= self.window]

    def history(self) -> List[Dict[str, Any]]:
        return [c.as_dict() for c in self._history]

    # -- transitions ------------------------------------------------------- #
    def record_crash(
        self,
        exit_code: Optional[int],
        signal_name: Optional[str],
        runtime: float,
        reason: str,
    ) -> CrashRecord:
        """Register an abnormal exit and update flapping state."""
        if runtime >= self.stable_after:
            self._consecutive_failures = 0
            self._flapping = False
        now = time.monotonic()
        record = CrashRecord(_utc_now_iso(), now, exit_code, signal_name, runtime, reason)
        self._history.append(record)
        self._consecutive_failures += 1
        if len(self.recent_crashes(now)) >= self.threshold:
            self._flapping = True
        return record

    def record_clean_exit(self, runtime: float) -> None:
        """Register a clean exit; a long enough run clears failure state."""
        if runtime >= self.stable_after:
            self._consecutive_failures = 0
            self._flapping = False

    def next_delay(self) -> float:
        """Delay (seconds) before the next restart."""
        if not self._flapping:
            return self.restart_delay
        exponent = max(1, self._consecutive_failures - self.threshold + 1)
        try:
            raw = self.base ** exponent
        except OverflowError:
            raw = self.max_delay
        capped = min(self.max_delay, raw)
        half = capped / 2.0
        return half + self._rng.uniform(0.0, half)


# --------------------------------------------------------------------------- #
# HeartbeatMonitor
# --------------------------------------------------------------------------- #
class HeartbeatMonitor:
    """Loopback TCP heartbeat server with livelock / deadlock detection."""

    _ACCEPTED_TYPES = frozenset({"heartbeat", "pong", "hello"})

    def __init__(
        self,
        host: str,
        port: int,
        interval: float,
        timeout: float,
        startup_grace: float,
        diag: DiagnosticLogger,
    ) -> None:
        self.host = host
        self.port = port
        self.interval = interval
        self.timeout = timeout
        self.startup_grace = startup_grace
        self._diag = diag
        self._server: Optional[asyncio.AbstractServer] = None
        self._writers: Set[asyncio.StreamWriter] = set()
        self._token: Optional[str] = None
        self._generation = 0
        self._armed_at = 0.0
        self._last_beat: Optional[float] = None
        self._beat_count = 0
        self._rejected = 0

    async def start(self) -> None:
        self._server = await asyncio.start_server(
            self._on_client, self.host, self.port, limit=65536
        )
        sockets = self._server.sockets or []
        if sockets:
            self.port = int(sockets[0].getsockname()[1])
        self._diag.event("heartbeat_server_listening", host=self.host, port=self.port)

    async def stop(self) -> None:
        self.disarm()
        if self._server is not None:
            self._server.close()
            with contextlib.suppress(Exception):
                await self._server.wait_closed()
            self._server = None

    def arm(self, generation: int, token: str) -> None:
        """Begin monitoring a freshly spawned child generation."""
        self._close_clients()
        self._generation = generation
        self._token = token
        self._armed_at = time.monotonic()
        self._last_beat = None
        self._beat_count = 0
        self._rejected = 0

    def disarm(self) -> None:
        self._token = None
        self._close_clients()

    def evaluate(self) -> Optional[str]:
        """Return a failure reason if the armed child is unresponsive, else None."""
        if self._token is None:
            return None
        now = time.monotonic()
        if self._last_beat is None:
            if now - self._armed_at > self.startup_grace:
                return "no_initial_heartbeat"
            return None
        if now - self._last_beat > self.timeout:
            return "heartbeat_timeout"
        return None

    def stats(self) -> Dict[str, Any]:
        now = time.monotonic()
        return {
            "beats_received": self._beat_count,
            "rejected_messages": self._rejected,
            "seconds_since_last_beat": (
                None if self._last_beat is None else round(now - self._last_beat, 3)
            ),
            "seconds_since_armed": round(now - self._armed_at, 3) if self._token else None,
        }

    # -- internals --------------------------------------------------------- #
    def _close_clients(self) -> None:
        for writer in list(self._writers):
            with contextlib.suppress(Exception):
                writer.close()
        self._writers.clear()

    def _accept(self, line: bytes) -> bool:
        token = self._token
        if token is None:
            return False
        try:
            message = json.loads(line.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            return False
        if not isinstance(message, dict):
            return False
        if message.get("type") not in self._ACCEPTED_TYPES:
            return False
        supplied = message.get("token")
        if not isinstance(supplied, str):
            return False
        if not secrets.compare_digest(supplied.encode("utf-8"), token.encode("utf-8")):
            return False
        self._last_beat = time.monotonic()
        self._beat_count += 1
        return True

    async def _ping_loop(self, writer: asyncio.StreamWriter) -> None:
        seq = 0
        try:
            while True:
                await asyncio.sleep(self.interval)
                seq += 1
                writer.write(
                    (json.dumps({"type": "ping", "seq": seq, "gen": self._generation}) + "\n").encode()
                )
                await writer.drain()
        except (ConnectionError, OSError, RuntimeError):
            return

    async def _on_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        self._writers.add(writer)
        pinger = asyncio.create_task(self._ping_loop(writer))
        try:
            while True:
                line = await reader.readline()
                if not line:
                    break
                if not self._accept(line):
                    self._rejected += 1
                    self._diag.event(
                        "heartbeat_rejected",
                        level=logging.WARNING,
                        generation=self._generation,
                    )
                    break
                with contextlib.suppress(Exception):
                    message = json.loads(line.decode("utf-8"))
                    if message.get("type") == "heartbeat":
                        writer.write(b'{"type": "ack"}\n')
                        await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionError, ValueError, OSError):
            pass
        finally:
            pinger.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await pinger
            self._writers.discard(writer)
            with contextlib.suppress(Exception):
                writer.close()


# --------------------------------------------------------------------------- #
# ProcessSupervisor
# --------------------------------------------------------------------------- #
@dataclass
class SupervisorConfig:
    argv: List[str]
    stop_timeout: float = 10.0
    restart_on_success: bool = False
    heartbeat_enabled: bool = True
    reject_exhausted_start: bool = False


@dataclass
class _Outcome:
    reason: str
    pid: int
    generation: int
    returncode: Optional[int]
    runtime: float
    signal_name: Optional[str] = None
    proc_snapshot: Dict[str, Any] = field(default_factory=dict)
    error: Optional[str] = None


class ProcessSupervisor:
    """Spawns, watches, and restarts the supervised child."""

    def __init__(
        self,
        config: SupervisorConfig,
        monitor: HeartbeatMonitor,
        backoff: BackoffEngine,
        diag: DiagnosticLogger,
        state: Any = None,
        app_id: Optional[str] = None,
    ) -> None:
        self._cfg = config
        self._monitor = monitor
        self._backoff = backoff
        self._diag = diag
        self._shutdown = asyncio.Event()
        self._shutdown_signal: Optional[int] = None
        self._pgid: Optional[int] = None
        self._forwarded: Set[int] = set()
        self._generation = 0
        self._restart_count = 0
        self._last_returncode: Optional[int] = None
        # Durable operational state (directive §6). When set, the budget /
        # circuit-breaker state is rehydrated from this store on startup and
        # mirrored on every crash, so an exhausted budget is NOT silently reset
        # when the supervisor itself terminates and is restarted. When unset,
        # behavior is unchanged (in-memory only).
        self._state = state
        self._app_id = app_id

    # -- durable state (§6) ------------------------------------------------- #
    def _register_in_state(self) -> None:
        """Register the supervised app in the durable store (idempotent upsert)."""
        from durable_state import AppRegistration
        reg = AppRegistration(
            app_id=self._app_id, component="kairos-app", instance_id=self._app_id,
            version="1.0", argv=list(self._cfg.argv),
            policy_id=f"kairos:{self._app_id}", policy_version="1.0",
            max_restarts=self._backoff.max_restarts, window_seconds=self._backoff.window,
            recovery_level=3, requires_authz=False,
        )
        self._state.register_application(reg)

    def _rehydrate_from_state(self) -> None:
        """Seed the in-memory backoff from durable state so a restarted
        supervisor does NOT silently reset an exhausted budget (directive §6)."""
        self._register_in_state()
        snap = self._state.snapshot(self._app_id)
        self._backoff._consecutive_failures = snap.consecutive_failures
        if snap.circuit_open:
            self._backoff._flapping = True
        self._diag.event(
            "durable_state_rehydrated",
            app_id=self._app_id,
            consecutive_failures=snap.consecutive_failures,
            budget_remaining=snap.budget_remaining,
            circuit_open=snap.circuit_open,
        )

    # -- signals ----------------------------------------------------------- #
    def _install_signal_handlers(self, loop: asyncio.AbstractEventLoop) -> None:
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, self._on_signal, sig)

    def _remove_signal_handlers(self, loop: asyncio.AbstractEventLoop) -> None:
        for sig in (signal.SIGINT, signal.SIGTERM):
            with contextlib.suppress(Exception):
                loop.remove_signal_handler(sig)

    def _on_signal(self, signum: int) -> None:
        name = signal.Signals(signum).name
        if self._shutdown.is_set():
            self._diag.event("second_signal_force_kill", level=logging.WARNING, signal=name)
            if self._pgid is not None:
                self._signal_group(self._pgid, signal.SIGKILL)
            return
        self._diag.event("shutdown_requested", signal=name)
        self._shutdown_signal = signum
        self._shutdown.set()
        if self._pgid is not None:
            self._forward(self._pgid, signum)

    def _forward(self, pgid: int, signum: int) -> None:
        self._forwarded.add(pgid)
        self._signal_group(pgid, signum)

    def _signal_group(self, pgid: int, signum: int) -> bool:
        try:
            os.killpg(pgid, signum)
            return True
        except ProcessLookupError:
            return False
        except OSError as exc:
            self._diag.event(
                "signal_delivery_failed",
                level=logging.WARNING,
                pgid=pgid,
                signal=int(signum),
                error=str(exc),
            )
            return False

    # -- diagnostics ------------------------------------------------------- #
    @staticmethod
    def _proc_snapshot(pid: int) -> Dict[str, Any]:
        """Best-effort /proc inspection of a still-running (hung) process."""
        snap: Dict[str, Any] = {}
        try:
            with open(f"/proc/{pid}/status", "r", encoding="utf-8", errors="replace") as fh:
                for line in fh:
                    key, _, value = line.partition(":")
                    if key in {"State", "VmRSS", "VmSize", "Threads",
                               "voluntary_ctxt_switches", "nonvoluntary_ctxt_switches"}:
                        snap[key] = value.strip()
        except OSError:
            return snap
        try:
            with open(f"/proc/{pid}/stat", "r", encoding="utf-8", errors="replace") as fh:
                rest = fh.read().rsplit(")", 1)[1].split()
            ticks = os.sysconf("SC_CLK_TCK")
            snap["cpu_seconds"] = round((int(rest[11]) + int(rest[12])) / ticks, 3)
        except (OSError, IndexError, ValueError):
            pass
        try:
            with open(f"/proc/{pid}/wchan", "r", encoding="utf-8", errors="replace") as fh:
                snap["wchan"] = fh.read().strip() or "0"
        except OSError:
            pass
        return snap

    @staticmethod
    def _decode_returncode(returncode: Optional[int]) -> "tuple[Optional[int], Optional[str]]":
        if returncode is None:
            return None, None
        if returncode >= 0:
            return returncode, None
        try:
            return None, signal.Signals(-returncode).name
        except ValueError:
            return None, f"SIG{-returncode}"

    def _emit_premortem(self, outcome: _Outcome) -> None:
        exit_code, sig_name = self._decode_returncode(outcome.returncode)
        report: Dict[str, Any] = {
            "timestamp": _utc_now_iso(),
            "reason": outcome.reason,
            "pid": outcome.pid,
            "generation": outcome.generation,
            "exit_code": exit_code,
            "signal": sig_name or outcome.signal_name,
            "raw_returncode": outcome.returncode,
            "runtime_seconds": round(outcome.runtime, 3),
            "restart_count": self._restart_count,
            "consecutive_failures": self._backoff.consecutive_failures,
            "flapping": self._backoff.flapping,
            "command": self._cfg.argv,
            "heartbeat": self._monitor.stats() if self._cfg.heartbeat_enabled else None,
            "process_snapshot": outcome.proc_snapshot or None,
            "recent_crashes": [c.as_dict() for c in self._backoff.recent_crashes()],
            "error": outcome.error,
        }
        self._diag.premortem(report)

    # -- one child generation --------------------------------------------- #
    async def _watchdog(self) -> str:
        period = max(0.05, min(self._monitor.interval, self._monitor.timeout) / 4.0)
        while True:
            await asyncio.sleep(period)
            reason = self._monitor.evaluate()
            if reason:
                return reason

    async def _stop_child(self, proc: asyncio.subprocess.Process, pgid: int) -> None:
        """Graceful stop: forwarded signal, then SIGKILL after stop_timeout."""
        if proc.returncode is None and pgid not in self._forwarded:
            self._forward(pgid, self._shutdown_signal or signal.SIGTERM)
        try:
            await asyncio.wait_for(proc.wait(), timeout=self._cfg.stop_timeout)
        except asyncio.TimeoutError:
            self._diag.event(
                "stop_timeout_escalating_to_sigkill",
                level=logging.WARNING,
                pid=proc.pid,
                timeout=self._cfg.stop_timeout,
            )
            self._signal_group(pgid, signal.SIGKILL)
            await proc.wait()

    async def _run_generation(self) -> _Outcome:
        self._generation += 1
        generation = self._generation
        token = secrets.token_hex(16)
        env = os.environ.copy()
        env.update(
            {
                "KAIROS_HEARTBEAT_HOST": self._monitor.host,
                "KAIROS_HEARTBEAT_PORT": str(self._monitor.port),
                "KAIROS_HEARTBEAT_TOKEN": token,
                "KAIROS_HEARTBEAT_INTERVAL": str(self._monitor.interval),
                "KAIROS_HEARTBEAT_TIMEOUT": str(self._monitor.timeout),
                "KAIROS_GENERATION": str(generation),
            }
        )
        started = time.monotonic()
        try:
            proc = await asyncio.create_subprocess_exec(
                *self._cfg.argv, env=env, start_new_session=True
            )
        except (OSError, ValueError) as exc:
            return _Outcome("spawn_failure", 0, generation, None, 0.0, error=str(exc))

        pgid = proc.pid
        self._pgid = pgid
        self._diag.event(
            "child_spawned",
            pid=proc.pid,
            generation=generation,
            restart_count=self._restart_count,
            command=self._cfg.argv,
        )
        if self._cfg.heartbeat_enabled:
            self._monitor.arm(generation, token)

        wait_task = asyncio.create_task(proc.wait())
        shutdown_task = asyncio.create_task(self._shutdown.wait())
        pending: List["asyncio.Task[Any]"] = [wait_task, shutdown_task]
        watchdog_task: Optional["asyncio.Task[str]"] = None
        if self._cfg.heartbeat_enabled:
            watchdog_task = asyncio.create_task(self._watchdog())
            pending.append(watchdog_task)

        reason = "exit"
        snapshot: Dict[str, Any] = {}
        try:
            await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
            if wait_task.done():
                reason = "exit"
            elif watchdog_task is not None and watchdog_task.done():
                reason = watchdog_task.result()
                snapshot = self._proc_snapshot(proc.pid)
                self._diag.event(
                    "livelock_detected",
                    level=logging.ERROR,
                    pid=proc.pid,
                    reason=reason,
                    heartbeat=self._monitor.stats(),
                )
                self._signal_group(pgid, signal.SIGKILL)
                await proc.wait()
            else:
                reason = "shutdown"
                await self._stop_child(proc, pgid)
        finally:
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
            self._monitor.disarm()
            # Reap any stragglers left in the child's process group.
            self._signal_group(pgid, signal.SIGKILL)
            self._pgid = None
            self._forwarded.discard(pgid)

        runtime = time.monotonic() - started
        returncode = proc.returncode
        _, sig_name = self._decode_returncode(returncode)
        return _Outcome(reason, proc.pid, generation, returncode, runtime, sig_name, snapshot)

    # -- main loop --------------------------------------------------------- #
    async def _interruptible_sleep(self, delay: float) -> None:
        if delay <= 0:
            return
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(self._shutdown.wait(), timeout=delay)

    async def run(self) -> int:
        loop = asyncio.get_running_loop()
        self._install_signal_handlers(loop)
        exit_status = 0
        try:
            if self._cfg.reject_exhausted_start and (self._state is None or self._app_id is None):
                raise RuntimeError('durable start gate requires state and an application id')
            if self._cfg.heartbeat_enabled:
                await self._monitor.start()
            if self._state is not None and self._app_id is not None:
                self._rehydrate_from_state()
                if self._cfg.reject_exhausted_start:
                    snapshot = self._state.snapshot(self._app_id)
                    if snapshot.budget_exhausted or snapshot.circuit_open:
                        self._diag.event('durable_start_refused', level=logging.CRITICAL,
                                         app_id=self._app_id, budget_remaining=snapshot.budget_remaining,
                                         circuit_open=snapshot.circuit_open)
                        return 1
            while not self._shutdown.is_set():
                outcome = await self._run_generation()
                self._last_returncode = outcome.returncode

                if outcome.reason == "shutdown":
                    self._diag.event(
                        "child_stopped_for_shutdown",
                        pid=outcome.pid,
                        returncode=outcome.returncode,
                        runtime_seconds=round(outcome.runtime, 3),
                    )
                    break

                exit_code, sig_name = self._decode_returncode(outcome.returncode)
                clean = outcome.reason == "exit" and outcome.returncode == 0
                if clean:
                    self._diag.event(
                        "child_exited_cleanly",
                        pid=outcome.pid,
                        runtime_seconds=round(outcome.runtime, 3),
                    )
                    self._backoff.record_clean_exit(outcome.runtime)
                    # A stable-enough clean run resets the durable budget (§6),
                    # matching the in-memory BackoffEngine.stable_after rule.
                    if (self._state is not None and self._app_id is not None
                            and outcome.runtime >= self._backoff.stable_after):
                        self._state.reset_budget(self._app_id, stable_runtime=True)
                    if not self._cfg.restart_on_success:
                        break
                else:
                    self._backoff.record_crash(
                        exit_code, sig_name, outcome.runtime, outcome.reason
                    )
                    self._emit_premortem(outcome)
                    # The durable store is authoritative for the budget when set;
                    # an exhausted budget / open circuit must NOT be silently reset
                    # across a supervisor restart (directive §6).
                    give_up = self._backoff.exhausted
                    if self._state is not None and self._app_id is not None:
                        snap = self._state.record_crash(
                            self._app_id, exit_code, sig_name, outcome.runtime,
                            outcome.reason, outcome.generation,
                        )
                        give_up = snap.budget_exhausted or snap.circuit_open
                        self._backoff._consecutive_failures = snap.consecutive_failures
                    if give_up:
                        self._diag.event(
                            "restart_budget_exhausted",
                            level=logging.CRITICAL,
                            max_restarts=self._backoff.max_restarts,
                            consecutive_failures=self._backoff.consecutive_failures,
                            crash_history=self._backoff.history(),
                        )
                        exit_status = (
                            exit_code if exit_code not in (None, 0) else 1
                        )
                        break

                delay = self._backoff.next_delay()
                self._restart_count += 1
                if self._state is not None and self._app_id is not None:
                    self._state.record_restart_attempt(self._app_id)
                self._diag.event(
                    "restart_scheduled",
                    delay_seconds=round(delay, 3),
                    restart_count=self._restart_count,
                    flapping=self._backoff.flapping,
                    consecutive_failures=self._backoff.consecutive_failures,
                )
                await self._interruptible_sleep(delay)
        finally:
            self._remove_signal_handlers(loop)
            await self._monitor.stop()
        return exit_status


# --------------------------------------------------------------------------- #
# CLI
# --------------------------------------------------------------------------- #
def _positive_float(value: str) -> float:
    number = float(value)
    if number <= 0:
        raise argparse.ArgumentTypeError("must be > 0")
    return number


def _non_negative_float(value: str) -> float:
    number = float(value)
    if number < 0:
        raise argparse.ArgumentTypeError("must be >= 0")
    return number


def _port(value: str) -> int:
    number = int(value)
    if not 0 <= number <= 65535:
        raise argparse.ArgumentTypeError("must be between 0 and 65535")
    return number


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="kairos_supervisor.py",
        description="KAIROS: independent process supervisor with heartbeat "
        "livelock detection and crash-loop backoff.",
    )
    p.add_argument("--command", required=True,
                   help='command to supervise, e.g. "python3 my_app.py"')
    p.add_argument("--heartbeat-host", default="127.0.0.1",
                   help="heartbeat bind address (default: 127.0.0.1)")
    p.add_argument("--heartbeat-port", type=_port, default=9999,
                   help="heartbeat TCP port; 0 picks a free port (default: 9999)")
    p.add_argument("--heartbeat-interval", type=_positive_float, default=2.0,
                   help="seconds between supervisor pings / expected beats (default: 2)")
    p.add_argument("--heartbeat-timeout", type=_positive_float, default=10.0,
                   help="seconds without a valid beat before SIGKILL (default: 10)")
    p.add_argument("--startup-grace", type=_positive_float, default=30.0,
                   help="seconds allowed for the first heartbeat (default: 30)")
    p.add_argument("--no-heartbeat", action="store_true",
                   help="disable heartbeat monitoring (process-exit supervision only)")
    p.add_argument("--max-restarts", type=int, default=5,
                   help="max consecutive restarts before giving up; <0 = unlimited (default: 5)")
    p.add_argument("--backoff-base", type=float, default=2.0,
                   help="exponential backoff base, >= 1 (default: 2)")
    p.add_argument("--backoff-max", type=_non_negative_float, default=60.0,
                   help="maximum backoff delay in seconds (default: 60)")
    p.add_argument("--crash-threshold", type=int, default=3,
                   help="crashes inside the window that declare a crash loop (default: 3)")
    p.add_argument("--crash-window", type=_positive_float, default=30.0,
                   help="crash-loop sliding window in seconds (default: 30)")
    p.add_argument("--stable-after", type=_non_negative_float, default=60.0,
                   help="uptime in seconds that resets failure counters (default: 60)")
    p.add_argument("--restart-delay", type=_non_negative_float, default=0.5,
                   help="delay before restart when not flapping (default: 0.5)")
    p.add_argument("--restart-on-success", action="store_true",
                   help="restart the child even after a clean exit (code 0)")
    p.add_argument("--stop-timeout", type=_positive_float, default=10.0,
                   help="grace seconds after SIGTERM/SIGINT before SIGKILL (default: 10)")
    p.add_argument("--log-file", default=None,
                   help="write JSON logs to this file instead of stderr")
    p.add_argument("--log-level", default="INFO",
                   choices=["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"],
                   help="log verbosity (default: INFO)")
    p.add_argument("--state-db", default=None,
                   help="path to a SQLite durable-state file (directive §6). When "
                        "set, restart budgets / crash history / circuit-breaker "
                        "state persist across supervisor restarts and are NOT "
                        "silently reset. When unset, behavior is in-memory only.")
    p.add_argument("--reject-exhausted-start", action="store_true",
                   help="with durable state, refuse initial launch if its budget/circuit is exhausted")
    p.add_argument("--app-id", default=None,
                   help="stable application id for the durable store. If omitted "
                        "with --state-db, it is derived from --command.")
    return p


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if os.name != "posix":
        print("kairos_supervisor.py requires a POSIX operating system.", file=sys.stderr)
        return EX_SOFTWARE
    try:
        child_argv = shlex.split(args.command)
    except ValueError as exc:
        parser.error(f"invalid --command: {exc}")
    if not child_argv:
        parser.error("--command must not be empty")
    if args.backoff_base < 1.0:
        parser.error("--backoff-base must be >= 1")
    if args.crash_threshold < 1:
        parser.error("--crash-threshold must be >= 1")
    if args.heartbeat_timeout < args.heartbeat_interval:
        parser.error("--heartbeat-timeout must be >= --heartbeat-interval")

    if args.reject_exhausted_start and not args.state_db:
        parser.error("--reject-exhausted-start requires --state-db")

    diag = DiagnosticLogger(args.log_file, args.log_level)
    # Optional durable operational state (directive §6). When provided, the
    # supervisor persists crash/budget/circuit state here and rehydrates on
    # startup; without it, behavior is the original in-memory-only mode.
    state = None
    app_id = args.app_id
    if args.state_db:
        try:
            from durable_state import DurableState
            state = DurableState(args.state_db)
            if app_id is None:
                import hashlib
                app_id = "app:" + hashlib.sha256(args.command.encode()).hexdigest()[:12]
        except Exception as exc:  # noqa: BLE001 - logged; fall back to in-memory
            diag.exception("durable_state_open_failed", error=str(exc))
            state = None
    try:
        backoff = BackoffEngine(
            base=args.backoff_base,
            max_delay=args.backoff_max,
            threshold=args.crash_threshold,
            window=args.crash_window,
            stable_after=args.stable_after,
            restart_delay=args.restart_delay,
            max_restarts=args.max_restarts,
        )
        monitor = HeartbeatMonitor(
            args.heartbeat_host,
            args.heartbeat_port,
            args.heartbeat_interval,
            args.heartbeat_timeout,
            args.startup_grace,
            diag,
        )
        config = SupervisorConfig(
            argv=child_argv,
            stop_timeout=args.stop_timeout,
            restart_on_success=args.restart_on_success,
            heartbeat_enabled=not args.no_heartbeat,
            reject_exhausted_start=args.reject_exhausted_start,
        )
        supervisor = ProcessSupervisor(config, monitor, backoff, diag,
                                        state=state, app_id=app_id)
        diag.event(
            "kairos_starting",
            pid=os.getpid(),
            command=child_argv,
            heartbeat_enabled=config.heartbeat_enabled,
            max_restarts=args.max_restarts,
            backoff_base=args.backoff_base,
        )
        return asyncio.run(supervisor.run())
    except OSError as exc:
        diag.exception("supervisor_startup_failed", error=str(exc))
        return EX_SOFTWARE
    except KeyboardInterrupt:
        diag.event("interrupted", level=logging.WARNING)
        return 0
    except Exception:  # noqa: BLE001 - last-resort guard, fully logged
        diag.exception("supervisor_internal_error")
        return EX_SOFTWARE
    finally:
        if state is not None:
            with contextlib.suppress(Exception):
                state.close()
        diag.close()


if __name__ == "__main__":
    sys.exit(main())
