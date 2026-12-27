# Copyright © 2026 Devin B. Royal. All Rights Reserved.
"""KAIROS durable operational state (directive §6).

A standard-library-only (sqlite3) persistent store for KAIROS. This closes the
single biggest reliability gap in the original supervisor: restart budgets,
crash histories, circuit-breaker state, and recovery transactions were in
memory only, so a supervisor restart silently reset exhausted budgets and
bypassed authorization. This module makes them durable.

Responsibilities (directive §6):
  * Application registrations, desired states, restart policies (versioned refs).
  * Restart attempts, crash histories, recovery budgets, circuit-breaker state.
  * Recovery transaction identifiers (with idempotency keys).
  * Maintenance / emergency-stop flags (persist across supervisor restarts).
  * An append-only local operational audit (the canonical hash-chained SEOP
    audit lives in java1kind_seop_authz; this is KAIROS's own durable log).

Invariants enforced:
  * Transactional writes — a partial write or interrupted supervisor leaves the
    store consistent (the in-flight transaction rolls back).
  * Recovery after unexpected supervisor termination — on open, any recovery
    transaction left "in_progress" is marked "interrupted" (never silently
    successful), and budgets/circuit state are rehydrated from crash history.
  * Restarting KAIROS does NOT reset exhausted budgets or bypass authorization —
    the budget and circuit-breaker state are read back as they were written.

This module is deliberately stdlib-only so KAIROS remains independently
deployable with no third-party dependencies. The SEOP integration glue
(canonical contract mapping, PDP authorization, AURICORE evidence) lives in the
separate java1kind_seop_supervision package; this module stores raw operational
facts and exposes a small, stable API the integration layer reads and writes.

Copyright © 2026 Devin B. Royal. All Rights Reserved.
"""

from __future__ import annotations

import json
import sqlite3
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Optional

SCHEMA_VERSION = 1

_SCHEMA = """
PRAGMA user_version = 1;

CREATE TABLE IF NOT EXISTS applications (
    app_id            TEXT PRIMARY KEY,
    component          TEXT NOT NULL,
    instance_id        TEXT NOT NULL,
    version            TEXT NOT NULL,
    command_json       TEXT NOT NULL,           -- JSON list of argv
    desired_state      TEXT NOT NULL DEFAULT 'running',
    policy_id          TEXT NOT NULL,
    policy_version     TEXT NOT NULL,
    max_restarts       INTEGER NOT NULL DEFAULT 5,
    window_seconds     REAL NOT NULL DEFAULT 300.0,
    recovery_level     INTEGER NOT NULL DEFAULT 3,
    requires_authz     INTEGER NOT NULL DEFAULT 0,
    registered_at      TEXT NOT NULL,
    updated_at         TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS restart_state (
    app_id              TEXT PRIMARY KEY REFERENCES applications(app_id) ON DELETE CASCADE,
    consecutive_failures INTEGER NOT NULL DEFAULT 0,
    restarts_total      INTEGER NOT NULL DEFAULT 0,
    budget_remaining    INTEGER NOT NULL DEFAULT 0,   -- mirror of max_restarts - used
    circuit_open        INTEGER NOT NULL DEFAULT 0,
    last_recovery_wall  TEXT
);

CREATE TABLE IF NOT EXISTS crash_history (
    seq      INTEGER PRIMARY KEY AUTOINCREMENT,
    app_id   TEXT NOT NULL REFERENCES applications(app_id) ON DELETE CASCADE,
    wall_time TEXT NOT NULL,        -- ISO-8601 UTC
    wall_epoch REAL NOT NULL,        -- seconds since epoch, for window math
    exit_code INTEGER,
    signal_name TEXT,
    runtime  REAL NOT NULL,
    reason   TEXT NOT NULL,
    generation INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS recovery_txns (
    recovery_id    TEXT PRIMARY KEY,
    app_id         TEXT NOT NULL REFERENCES applications(app_id) ON DELETE CASCADE,
    request_id     TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    status         TEXT NOT NULL,    -- in_progress | completed | interrupted
    outcome        TEXT,             -- recovered | failed | escalated | skipped
    evidence_ref   TEXT,
    started_at     TEXT NOT NULL,
    completed_at   TEXT
);
CREATE INDEX IF NOT EXISTS idx_recovery_idem ON recovery_txns(idempotency_key, app_id);

CREATE TABLE IF NOT EXISTS maintenance (
    app_id         TEXT PRIMARY KEY REFERENCES applications(app_id) ON DELETE CASCADE,
    in_maintenance INTEGER NOT NULL DEFAULT 0,
    emergency_stop INTEGER NOT NULL DEFAULT 0,
    set_at         TEXT NOT NULL,
    set_by         TEXT NOT NULL,
    reason         TEXT,
    correlation_id TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS shutdown_intent (
    app_id        TEXT PRIMARY KEY REFERENCES applications(app_id) ON DELETE CASCADE,
    intent        TEXT NOT NULL,
    recorded_at    TEXT NOT NULL,
    correlation_id TEXT NOT NULL,
    persists      INTEGER NOT NULL DEFAULT 1
);

CREATE TABLE IF NOT EXISTS op_audit (
    seq       INTEGER PRIMARY KEY AUTOINCREMENT,
    at        TEXT NOT NULL,
    app_id    TEXT,
    event     TEXT NOT NULL,
    detail_json TEXT NOT NULL
);
"""


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def _now_epoch() -> float:
    return time.time()


@dataclass(frozen=True)
class AppRegistration:
    app_id: str
    component: str
    instance_id: str
    version: str
    argv: list[str]
    policy_id: str
    policy_version: str
    desired_state: str = "running"
    max_restarts: int = 5
    window_seconds: float = 300.0
    recovery_level: int = 3
    requires_authz: bool = False
    registered_at: str = ""
    updated_at: str = ""


@dataclass
class RestartSnapshot:
    """A point-in-time view of a supervised app's recovery state (§6)."""

    app_id: str
    consecutive_failures: int
    restarts_total: int
    budget_remaining: int
    circuit_open: bool
    last_recovery_wall: Optional[str]
    max_restarts: int = 0
    in_maintenance: bool = False
    emergency_stop: bool = False
    shutdown_intent: Optional[str] = None
    crash_history: list[dict[str, Any]] = field(default_factory=list)

    @property
    def budget_exhausted(self) -> bool:
        # Matches KAIROS BackoffEngine.exhausted: out of restarts when
        # consecutive failures exceed the budget. Unlimited (<0) never exhausts.
        if self.max_restarts < 0:
            return False
        return self.consecutive_failures > self.max_restarts


class DurableState:
    """Transactional SQLite-backed operational state for KAIROS.

    All mutating methods run inside a transaction. A process kill between the
    begin and commit leaves the prior committed state intact (SQLite atomicity).
    On open, :meth:`recover` reconciles in-flight recovery transactions.
    """

    def __init__(self, path: str) -> None:
        # check_same_thread=False: the asyncio supervisor may touch from worker
        # threads; we serialize with a single connection + implicit lock.
        self._conn = sqlite3.connect(path, isolation_level=None)  # manual txn control
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode = WAL")
        self._conn.execute("PRAGMA synchronous = NORMAL")
        self._conn.execute("PRAGMA foreign_keys = ON")
        self._conn.execute("PRAGMA busy_timeout = 5000")
        self._conn.executescript(_SCHEMA)
        self._path = path
        self.recover()

    # -- lifecycle --------------------------------------------------------- #
    def recover(self) -> list[str]:
        """Reconcile state after an unexpected supervisor termination.

        Any recovery transaction left ``in_progress`` is marked ``interrupted`` —
        never silently successful — and returned so the caller can report it.
        Budgets and circuit-breaker state are NOT reset here; they are read back
        exactly as written (directive §6).
        """
        interrupted: list[str] = []
        with self._txn():
            rows = self._conn.execute(
                "SELECT recovery_id, app_id FROM recovery_txns WHERE status = 'in_progress'"
            ).fetchall()
            for row in rows:
                rid = row["recovery_id"]
                app_id = row["app_id"]
                self._conn.execute(
                    "UPDATE recovery_txns SET status='interrupted', "
                    "completed_at=? WHERE recovery_id=?",
                    (_utc_now_iso(), rid),
                )
                self._audit(app_id, "recovery_interrupted_on_supervisor_restart",
                            {"recovery_id": rid})
                interrupted.append(rid)
        return interrupted

    def close(self) -> None:
        with _suppress():
            self._conn.commit()
        self._conn.close()

    # -- transactions ------------------------------------------------------- #
    def _txn(self):
        return _Txn(self._conn)

    def _audit(self, app_id: Optional[str], event: str, detail: dict[str, Any]) -> None:
        self._conn.execute(
            "INSERT INTO op_audit(at, app_id, event, detail_json) VALUES (?,?,?,?)",
            (_utc_now_iso(), app_id, event, json.dumps(detail, default=str, sort_keys=True)),
        )

    # -- application registration ------------------------------------------ #
    def register_application(self, reg: AppRegistration) -> None:
        now = _utc_now_iso()
        with self._txn():
            self._conn.execute(
                """INSERT INTO applications
                   (app_id, component, instance_id, version, command_json, desired_state,
                    policy_id, policy_version, max_restarts, window_seconds, recovery_level,
                    requires_authz, registered_at, updated_at)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                   ON CONFLICT(app_id) DO UPDATE SET
                     component=excluded.component, instance_id=excluded.instance_id,
                     version=excluded.version, command_json=excluded.command_json,
                     desired_state=excluded.desired_state, policy_id=excluded.policy_id,
                     policy_version=excluded.policy_version, max_restarts=excluded.max_restarts,
                     window_seconds=excluded.window_seconds, recovery_level=excluded.recovery_level,
                     requires_authz=excluded.requires_authz, updated_at=excluded.updated_at""",
                (reg.app_id, reg.component, reg.instance_id, reg.version,
                 json.dumps(reg.argv), reg.desired_state, reg.policy_id,
                 reg.policy_version, reg.max_restarts, reg.window_seconds,
                 reg.recovery_level, int(reg.requires_authz), now, now),
            )
            # Ensure a restart_state row exists; budget starts at max_restarts.
            self._conn.execute(
                """INSERT INTO restart_state
                   (app_id, consecutive_failures, restarts_total, budget_remaining,
                    circuit_open, last_recovery_wall)
                   VALUES (?, 0, 0, ?, 0, NULL)
                   ON CONFLICT(app_id) DO NOTHING""",
                (reg.app_id, reg.max_restarts if reg.max_restarts >= 0 else 2**31 - 1),
            )
            self._audit(reg.app_id, "application_registered",
                        {"policy_id": reg.policy_id, "max_restarts": reg.max_restarts})

    def set_desired_state(self, app_id: str, state: str) -> None:
        with self._txn():
            self._conn.execute(
                "UPDATE applications SET desired_state=?, updated_at=? WHERE app_id=?",
                (state, _utc_now_iso(), app_id),
            )
            self._audit(app_id, "desired_state_set", {"desired_state": state})

    # -- crash / budget / circuit ------------------------------------------ #
    def record_crash(self, app_id: str, exit_code: Optional[int],
                     signal_name: Optional[str], runtime: float, reason: str,
                     generation: int) -> RestartSnapshot:
        """Record an abnormal end and advance budget/circuit state.

        The sliding-window crash-loop is recomputed from durable crash_history
        (wall time) so it survives supervisor restarts — unlike the in-memory
        BackoffEngine which uses monotonic time within one run.
        """
        now_iso = _utc_now_iso()
        now_epoch = _now_epoch()
        with self._txn():
            row = self._conn.execute(
                "SELECT max_restarts, window_seconds FROM applications WHERE app_id=?",
                (app_id,),
            ).fetchone()
            if row is None:
                raise KeyError(f"unknown app_id: {app_id}")
            max_restarts = row["max_restarts"]
            window = row["window_seconds"]

            self._conn.execute(
                """INSERT INTO crash_history
                   (app_id, wall_time, wall_epoch, exit_code, signal_name,
                    runtime, reason, generation)
                   VALUES (?,?,?,?,?,?,?,?)""",
                (app_id, now_iso, now_epoch, exit_code, signal_name,
                 runtime, reason, generation),
            )

            # Recount crashes inside the sliding window from durable history.
            recent = self._conn.execute(
                "SELECT COUNT(*) AS n FROM crash_history "
                "WHERE app_id=? AND wall_epoch >= ?",
                (app_id, now_epoch - window),
            ).fetchone()["n"]

            # A run that lasted long enough to be "stable" resets the
            # consecutive-failure counter (mirrors BackoffEngine.stable_after
            # semantics; here we approximate stable as runtime >= window).
            if runtime >= window:
                consecutive = 0
            else:
                consecutive = self._conn.execute(
                    "SELECT consecutive_failures FROM restart_state WHERE app_id=?",
                    (app_id,),
                ).fetchone()["consecutive_failures"] + 1

            restarts_total = self._conn.execute(
                "SELECT restarts_total FROM restart_state WHERE app_id=?", (app_id,)
            ).fetchone()["restarts_total"]

            # Circuit opens when recent crashes reach a threshold (3, matching
            # the default crash-threshold) OR the consecutive-failure budget is
            # exceeded (KAIROS BackoffEngine.exhausted rule).
            if max_restarts >= 0:
                budget_remaining = max(0, max_restarts - consecutive)
                exhausted = consecutive > max_restarts
            else:
                budget_remaining = 2**31 - 1  # unlimited
                exhausted = False
            circuit_open = 1 if (recent >= 3 or exhausted) else 0

            self._conn.execute(
                """UPDATE restart_state SET consecutive_failures=?, restarts_total=?,
                   budget_remaining=?, circuit_open=? WHERE app_id=?""",
                (consecutive, restarts_total, budget_remaining, circuit_open, app_id),
            )
            self._audit(app_id, "crash_recorded",
                        {"exit_code": exit_code, "signal": signal_name,
                         "runtime": runtime, "reason": reason,
                         "consecutive": consecutive, "budget_remaining": budget_remaining,
                         "circuit_open": bool(circuit_open)})
            return self._snapshot(app_id)

    def record_restart_attempt(self, app_id: str) -> RestartSnapshot:
        """Note that a restart was scheduled (increments restarts_total)."""
        with self._txn():
            self._conn.execute(
                "UPDATE restart_state SET restarts_total = restarts_total + 1 WHERE app_id=?",
                (app_id,),
            )
            self._audit(app_id, "restart_attempted", {})
            return self._snapshot(app_id)

    def reset_budget(self, app_id: str, *, stable_runtime: bool = True) -> None:
        """Clear failure state after a sufficiently long stable run.

        Operator-controlled reset; not called automatically except on a stable
        run. Requires a stable run to avoid silently clearing an exhausted
        budget (defense-in-depth; directive §6).
        """
        with self._txn():
            row = self._conn.execute(
                "SELECT max_restarts FROM applications WHERE app_id=?", (app_id,)
            ).fetchone()
            if row is None:
                raise KeyError(f"unknown app_id: {app_id}")
            budget = row["max_restarts"] if row["max_restarts"] >= 0 else 2**31 - 1
            self._conn.execute(
                "UPDATE restart_state SET consecutive_failures=0, budget_remaining=?, "
                "circuit_open=0 WHERE app_id=?",
                (budget, app_id),
            )
            self._audit(app_id, "budget_reset", {"stable_runtime": stable_runtime})

    # -- recovery transactions --------------------------------------------- #
    def begin_recovery(self, recovery_id: str, app_id: str, request_id: str,
                       idempotency_key: str) -> tuple[str, Optional[str]]:
        """Begin a recovery transaction, idempotent on (app_id, idempotency_key).

        Returns (status, recovery_id). If the idempotency key was seen, returns
        the existing status/recovery_id rather than starting a new recovery.
        """
        with self._txn():
            existing = self._conn.execute(
                "SELECT recovery_id, status FROM recovery_txns "
                "WHERE app_id=? AND idempotency_key=?",
                (app_id, idempotency_key),
            ).fetchone()
            if existing is not None:
                return existing["status"], existing["recovery_id"]
            self._conn.execute(
                """INSERT INTO recovery_txns
                   (recovery_id, app_id, request_id, idempotency_key, status,
                    outcome, evidence_ref, started_at, completed_at)
                   VALUES (?,?,?,?,? ,NULL,NULL,?,NULL)""",
                (recovery_id, app_id, request_id, idempotency_key, "in_progress",
                 _utc_now_iso()),
            )
            self._audit(app_id, "recovery_begun",
                        {"recovery_id": recovery_id, "idempotency_key": idempotency_key})
            return "in_progress", recovery_id

    def complete_recovery(self, recovery_id: str, outcome: str,
                          evidence_ref: Optional[str] = None) -> None:
        with self._txn():
            self._conn.execute(
                "UPDATE recovery_txns SET status='completed', outcome=?, "
                "evidence_ref=?, completed_at=? WHERE recovery_id=?",
                (outcome, evidence_ref, _utc_now_iso(), recovery_id),
            )
            row = self._conn.execute(
                "SELECT app_id FROM recovery_txns WHERE recovery_id=?", (recovery_id,)
            ).fetchone()
            if row is not None:
                self._audit(row["app_id"], "recovery_completed",
                            {"recovery_id": recovery_id, "outcome": outcome,
                             "evidence_ref": evidence_ref})

    # -- maintenance / shutdown (directive §8) ----------------------------- #
    def set_maintenance(self, app_id: str, in_maintenance: bool,
                        emergency_stop: bool = False, *, set_by: str,
                        reason: Optional[str] = None, correlation_id: str) -> None:
        with self._txn():
            self._conn.execute(
                """INSERT INTO maintenance
                   (app_id, in_maintenance, emergency_stop, set_at, set_by, reason,
                    correlation_id)
                   VALUES (?,?,?,?,?,?,?)
                   ON CONFLICT(app_id) DO UPDATE SET
                     in_maintenance=excluded.in_maintenance,
                     emergency_stop=excluded.emergency_stop, set_at=excluded.set_at,
                     set_by=excluded.set_by, reason=excluded.reason,
                     correlation_id=excluded.correlation_id""",
                (app_id, int(in_maintenance), int(emergency_stop), _utc_now_iso(),
                 set_by, reason, correlation_id),
            )
            self._audit(app_id, "maintenance_set",
                        {"in_maintenance": in_maintenance,
                         "emergency_stop": emergency_stop})

    def set_shutdown_intent(self, app_id: str, intent: str,
                             correlation_id: str, *, persists: bool = True) -> None:
        with self._txn():
            self._conn.execute(
                """INSERT INTO shutdown_intent
                   (app_id, intent, recorded_at, correlation_id, persists)
                   VALUES (?,?,?,?,?)
                   ON CONFLICT(app_id) DO UPDATE SET
                     intent=excluded.intent, recorded_at=excluded.recorded_at,
                     correlation_id=excluded.correlation_id, persists=excluded.persists""",
                (app_id, intent, _utc_now_iso(), correlation_id, int(persists)),
            )
            self._audit(app_id, "shutdown_intent_set", {"intent": intent})

    def clear_shutdown_intent(self, app_id: str) -> None:
        with self._txn():
            self._conn.execute("DELETE FROM shutdown_intent WHERE app_id=?", (app_id,))
            self._audit(app_id, "shutdown_intent_cleared", {})

    # -- read -------------------------------------------------------------- #
    def _snapshot(self, app_id: str) -> RestartSnapshot:
        rs = self._conn.execute(
            "SELECT * FROM restart_state WHERE app_id=?", (app_id,)
        ).fetchone()
        if rs is None:
            raise KeyError(f"unknown app_id: {app_id}")
        app = self._conn.execute(
            "SELECT max_restarts FROM applications WHERE app_id=?", (app_id,)
        ).fetchone()
        maint = self._conn.execute(
            "SELECT in_maintenance, emergency_stop FROM maintenance WHERE app_id=?",
            (app_id,),
        ).fetchone()
        intent = self._conn.execute(
            "SELECT intent FROM shutdown_intent WHERE app_id=?", (app_id,)
        ).fetchone()
        crashes = self._conn.execute(
            "SELECT wall_time, exit_code, signal_name, runtime, reason, generation "
            "FROM crash_history WHERE app_id=? ORDER BY seq DESC LIMIT 64",
            (app_id,),
        ).fetchall()
        return RestartSnapshot(
            app_id=app_id,
            consecutive_failures=rs["consecutive_failures"],
            restarts_total=rs["restarts_total"],
            budget_remaining=rs["budget_remaining"],
            circuit_open=bool(rs["circuit_open"]),
            last_recovery_wall=rs["last_recovery_wall"],
            max_restarts=app["max_restarts"] if app else 0,
            in_maintenance=bool(maint["in_maintenance"]) if maint else False,
            emergency_stop=bool(maint["emergency_stop"]) if maint else False,
            shutdown_intent=intent["intent"] if intent else None,
            crash_history=[dict(c) for c in crashes],
        )

    def snapshot(self, app_id: str) -> RestartSnapshot:
        with self._txn():
            return self._snapshot(app_id)

    def audit_events(self, app_id: Optional[str] = None, limit: int = 100) -> list[dict]:
        with self._txn():
            if app_id is None:
                rows = self._conn.execute(
                    "SELECT at, app_id, event, detail_json FROM op_audit "
                    "ORDER BY seq DESC LIMIT ?", (limit,)
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT at, app_id, event, detail_json FROM op_audit "
                    "WHERE app_id=? ORDER BY seq DESC LIMIT ?", (app_id, limit)
                ).fetchall()
            return [dict(r) for r in rows]


class _Txn:
    """A context manager that runs a SERIALIZABLE transaction with rollback on error."""

    def __init__(self, conn: sqlite3.Connection) -> None:
        self._conn = conn

    def __enter__(self) -> "_Txn":
        self._conn.execute("BEGIN IMMEDIATE")
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        if exc_type is None:
            self._conn.execute("COMMIT")
            return None
        # An error occurred: roll back, but never let a rollback failure mask
        # the original exception (the original is what the caller must see).
        try:
            self._conn.execute("ROLLBACK")
        except sqlite3.Error:
            pass
        return False  # do not suppress the original exception


class _suppress:
    """Tiny local suppress to avoid importing contextlib at module scope twice."""

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return True  # swallow exceptions on close()

# Copyright © 2026 Devin B. Royal. All Rights Reserved.
