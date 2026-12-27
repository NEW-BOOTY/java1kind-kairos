# Copyright © 2026 Devin B. Royal. All Rights Reserved.
"""Phase 2c: the KAIROS asyncio supervisor persists its own budget (directive §6).

Runs the REAL supervisor as a subprocess against a real SQLite --state-db:
  Run A: supervise a child that always crashes. It restarts up to the budget,
         exhausts it, and exits non-zero.
  Kill/restart the supervisor (simulate supervisor termination + restart, §7
  Level 3 / §17 step 15).
  Run B: same --state-db. The supervisor rehydrates the exhausted budget and
         does NOT silently reset it — it gives up on the first crash with NO
         restart, proving budgets survive supervisor termination (§6).

This is the standalone-supervisor counterpart to the RecoveryController demo:
the supervisor itself now persists, not just the integration layer.

Copyright © 2026 Devin B. Royal. All Rights Reserved.
"""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest

_SUPERVISOR = Path(__file__).resolve().parent.parent / "kairos_supervisor.py"
_CRASH_CHILD = f"{sys.executable} -c 'import sys; sys.exit(1)'"


def _count_events(log_path: Path) -> dict[str, int]:
    counts: dict[str, int] = {}
    if not log_path.exists():
        return counts
    for line in log_path.read_text().splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            evt = json.loads(line)
        except ValueError:
            continue
        name = evt.get("event") or evt.get("message")
        if name:
            counts[name] = counts.get(name, 0) + 1
    return counts


def _run_supervisor(db_path: str, log_path: str, app_id: str,
                    timeout: float = 30.0, reject_exhausted_start: bool = False) -> int:
    args = [
        sys.executable, str(_SUPERVISOR),
        "--command", _CRASH_CHILD,
        "--no-heartbeat",
        "--max-restarts", "1",
        "--restart-delay", "0.05",
        "--stop-timeout", "1",
        "--state-db", db_path,
        "--app-id", app_id,
        "--log-file", log_path,
    ]
    if reject_exhausted_start:
        args.append("--reject-exhausted-start")
    proc = subprocess.run(args, timeout=timeout,
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    return proc.returncode


def test_supervisor_budget_persists_across_supervisor_restart(tmp_path):
    db = str(tmp_path / "kairos.db")
    log_a = str(tmp_path / "runA.log")
    log_b = str(tmp_path / "runB.log")
    app_id = "crasher-1"

    # Run A: budget=1 -> spawns, crashes, restarts once, crashes, exhausts.
    rc_a = _run_supervisor(db, log_a, app_id)
    events_a = _count_events(Path(log_a))
    assert rc_a != 0, "supervisor should exit non-zero when budget exhausts"
    assert events_a.get("restart_scheduled", 0) == 1, "run A should restart exactly once"
    assert events_a.get("restart_budget_exhausted", 0) == 1
    assert events_a.get("child_spawned", 0) == 2  # initial + 1 restart

    # Run B: SAME durable store. The supervisor rehydrates the exhausted budget.
    rc_b = _run_supervisor(db, log_b, app_id)
    events_b = _count_events(Path(log_b))

    # §6 invariant: the budget was NOT silently reset on supervisor restart.
    # Run B rehydrated consecutive_failures from the durable store ...
    assert events_b.get("durable_state_rehydrated", 0) == 1
    # ... so it gives up on the FIRST crash, with NO restart (budget exhausted).
    assert events_b.get("restart_scheduled", 0) == 0, (
        "an exhausted budget must NOT silently reset: run B must not restart"
    )
    assert events_b.get("restart_budget_exhausted", 0) == 1
    assert events_b.get("child_spawned", 0) == 1  # only the initial generation
    assert rc_b != 0


def test_supervisor_without_state_db_is_in_memory_only(tmp_path):
    """No --state-db: original in-memory behavior is unchanged (backward compat)."""
    log = str(tmp_path / "nominal.log")
    args = [
        sys.executable, str(_SUPERVISOR),
        "--command", _CRASH_CHILD,
        "--no-heartbeat", "--max-restarts", "0", "--restart-delay", "0.05",
        "--stop-timeout", "1", "--log-file", log,
    ]
    rc = subprocess.run(args, timeout=30.0, stdout=subprocess.DEVNULL,
                        stderr=subprocess.DEVNULL).returncode
    events = _count_events(Path(log))
    assert events.get("restart_scheduled", 0) == 0  # max-restarts 0 -> no restart
    assert events.get("restart_budget_exhausted", 0) == 1
    assert rc != 0


# Copyright © 2026 Devin B. Royal. All Rights Reserved.


def test_opt_in_exhausted_start_gate_refuses_before_launch(tmp_path):
    db = str(tmp_path / 'guarded.db')
    assert _run_supervisor(db, str(tmp_path / 'first.log'), 'guarded-app') != 0
    guarded = tmp_path / 'guarded.log'
    assert _run_supervisor(db, str(guarded), 'guarded-app', reject_exhausted_start=True) != 0
    events = _count_events(guarded)
    assert events.get('durable_state_rehydrated') == 1
    assert events.get('durable_start_refused') == 1
    assert events.get('child_spawned', 0) == 0
    assert events.get('restart_scheduled', 0) == 0


def test_durable_start_gate_never_uses_in_memory_fallback(tmp_path):
    log = tmp_path / 'refused.log'
    # A directory cannot be opened as a SQLite database. Opt-in must fail before
    # any child launch, rather than use the standalone CLI's legacy fallback.
    result = subprocess.run([sys.executable, str(_SUPERVISOR), '--command', _CRASH_CHILD,
        '--no-heartbeat', '--state-db', str(tmp_path), '--app-id', 'unavailable',
        '--reject-exhausted-start', '--log-file', str(log)], timeout=30,
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    assert result.returncode != 0
    assert _count_events(log).get('child_spawned', 0) == 0
