# Copyright © 2026 Devin B. Royal. All Rights Reserved.
"""kairos status — operator CLI for the KAIROS durable state store.

Standard-library only. Reads the SQLite state produced by
kairos_supervisor.py --state-db and prints a human-readable status
table plus optional JSON detail and recent audit events.

Usage
-----
    python3 kairos_status.py --state-db /var/lib/kairos/kairos.db
    python3 kairos_status.py --state-db kairos.db --json
    python3 kairos_status.py --state-db kairos.db --audit 20
    python3 kairos_status.py --state-db kairos.db --app-id my-app

Exit codes
----------
    0   all supervised apps are running (or desired-stopped) — healthy
    1   one or more apps have circuit_open, budget_exhausted, maintenance,
        or emergency_stop set — needs attention
    2   argument / startup error
    70  state-db could not be opened

Copyright © 2026 Devin B. Royal. All Rights Reserved.
"""

from __future__ import annotations

import argparse
import json
import sys
from typing import Optional

EX_UNAVAILABLE = 70


def _col(text: str, width: int) -> str:
    """Left-pad a column to exactly `width` characters, truncating if longer."""
    s = str(text)
    if len(s) > width:
        s = s[: width - 1] + "…"
    return s.ljust(width)


def _flag(value: bool, label: str) -> str:
    return f"[{label}]" if value else ""


def _status_line(snap) -> str:
    flags = " ".join(filter(None, [
        _flag(snap.circuit_open, "CIRCUIT-OPEN"),
        _flag(snap.budget_exhausted, "BUDGET-EXHAUSTED"),
        _flag(snap.in_maintenance, "MAINTENANCE"),
        _flag(snap.emergency_stop, "EMERGENCY-STOP"),
    ]))
    if flags:
        return f"⚠  {flags}"
    if snap.shutdown_intent and snap.shutdown_intent not in ("unexpected", None):
        return f"○  {snap.shutdown_intent.upper()}"
    return "●  OK"


def _print_table(snaps: list) -> bool:
    """Print the status table. Returns True if any app needs attention."""
    header = (
        f"{'APP-ID':<24}  {'FAILURES':>8}  {'RESTARTS':>8}  "
        f"{'BUDGET':>6}  {'STATUS':<40}  LAST-CRASH"
    )
    sep = "-" * len(header)
    print(header)
    print(sep)
    needs_attention = False
    for snap in snaps:
        status = _status_line(snap)
        if "⚠" in status:
            needs_attention = True
        last = (snap.last_recovery_wall or "—")[:19]
        print(
            f"{_col(snap.app_id, 24)}  "
            f"{snap.consecutive_failures:>8}  "
            f"{snap.restarts_total:>8}  "
            f"{snap.budget_remaining:>6}  "
            f"{_col(status, 40)}  "
            f"{last}"
        )
    print(sep)
    return needs_attention


def _print_crash_history(snap, limit: int = 5) -> None:
    history = snap.crash_history[:limit]
    if not history:
        print("  (no crash history)")
        return
    for c in history:
        t = str(c.get("wall_time", "?"))[:19]
        reason = c.get("reason", "?")
        ec = c.get("exit_code")
        sig = c.get("signal_name")
        gen = c.get("generation", "?")
        rt = round(float(c.get("runtime", 0)), 1)
        detail = f"exit={ec}" if ec is not None else f"signal={sig}"
        print(f"    {t}  gen={gen}  {detail}  runtime={rt}s  reason={reason}")


def main(argv: Optional[list[str]] = None) -> int:
    p = argparse.ArgumentParser(
        prog="kairos_status",
        description="Query KAIROS durable operational state. "
                    "Exit 0 = healthy, 1 = needs attention, 70 = store unavailable.",
    )
    p.add_argument(
        "--state-db", required=True,
        help="path to the SQLite durable-state file (kairos --state-db value)",
    )
    p.add_argument(
        "--app-id", default=None,
        help="show detail for a single app instead of the summary table",
    )
    p.add_argument(
        "--json", action="store_true", dest="as_json",
        help="emit machine-readable JSON instead of the table",
    )
    p.add_argument(
        "--audit", metavar="N", type=int, default=0,
        help="also print the N most recent audit events (default: 0 = off)",
    )
    p.add_argument(
        "--crash-history", metavar="N", type=int, default=3,
        dest="crash_history",
        help="number of recent crashes to show per app in detail mode (default: 3)",
    )
    args = p.parse_args(argv)

    try:
        from durable_state import DurableState
    except ImportError:
        print(
            "error: durable_state module not found. "
            "Run from the KAIROS directory or add it to PYTHONPATH.",
            file=sys.stderr,
        )
        return 2

    try:
        state = DurableState(args.state_db)
    except Exception as exc:  # noqa: BLE001
        print(f"error: cannot open state-db {args.state_db!r}: {exc}", file=sys.stderr)
        return EX_UNAVAILABLE

    try:
        # Collect all registered app IDs from the applications table.
        rows = state._conn.execute(
            "SELECT app_id FROM applications ORDER BY app_id"
        ).fetchall()
        app_ids = [r["app_id"] for r in rows]

        if not app_ids:
            print("No applications registered in the state store.")
            return 0

        if args.app_id:
            if args.app_id not in app_ids:
                print(
                    f"error: app-id {args.app_id!r} not found. "
                    f"Known apps: {', '.join(app_ids)}",
                    file=sys.stderr,
                )
                return 2
            app_ids = [args.app_id]

        snaps = [state.snapshot(aid) for aid in app_ids]

        # ── JSON output ──────────────────────────────────────────────────── #
        if args.as_json:
            output = []
            for snap in snaps:
                d = {
                    "app_id": snap.app_id,
                    "consecutive_failures": snap.consecutive_failures,
                    "restarts_total": snap.restarts_total,
                    "budget_remaining": snap.budget_remaining,
                    "max_restarts": snap.max_restarts,
                    "circuit_open": snap.circuit_open,
                    "budget_exhausted": snap.budget_exhausted,
                    "in_maintenance": snap.in_maintenance,
                    "emergency_stop": snap.emergency_stop,
                    "shutdown_intent": snap.shutdown_intent,
                    "last_recovery_wall": snap.last_recovery_wall,
                    "recent_crashes": snap.crash_history[: args.crash_history],
                }
                output.append(d)
            print(json.dumps(output if len(output) > 1 else output[0],
                             indent=2, default=str))
            if args.audit:
                events = state.audit_events(
                    app_id=args.app_id if args.app_id else None,
                    limit=args.audit,
                )
                print(json.dumps(events, indent=2, default=str))
            needs = any(
                s.circuit_open or s.budget_exhausted or s.in_maintenance or s.emergency_stop
                for s in snaps
            )
            return 1 if needs else 0

        # ── Human-readable table ─────────────────────────────────────────── #
        print(f"\nKAIROS Durable State  ·  {args.state_db}\n")
        needs_attention = _print_table(snaps)

        # Detail block for single-app or --crash-history
        if args.app_id or args.crash_history > 0:
            for snap in snaps:
                if snap.crash_history:
                    print(f"\n  Recent crashes — {snap.app_id}:")
                    _print_crash_history(snap, limit=args.crash_history)

        if args.audit:
            events = state.audit_events(
                app_id=args.app_id if args.app_id else None,
                limit=args.audit,
            )
            print(f"\n  Last {len(events)} audit events:")
            for ev in events:
                detail = ev.get("detail_json", "{}")
                try:
                    detail = json.dumps(json.loads(detail), separators=(",", ":"))
                except Exception:  # noqa: BLE001
                    pass
                print(f"    {ev['at'][:19]}  {ev['event']:<40}  {detail[:80]}")

        if needs_attention:
            print(
                "\n  ⚠  One or more apps need attention "
                "(circuit open / budget exhausted / maintenance / emergency stop)."
            )

        return 1 if needs_attention else 0

    finally:
        state.close()


if __name__ == "__main__":
    sys.exit(main())

# Copyright © 2026 Devin B. Royal. All Rights Reserved.
