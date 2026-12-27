<!-- Copyright © 2026 Devin B. Royal. All Rights Reserved. -->
# KAIROS — Build & Deploy Report (2026-12-12)

**Live:** https://kairos.java1kind.xyz/ · Worker `j1k-kairos` · route `kairos.java1kind.xyz/*`
**What KAIROS is:** **Kernel-Isolated Asynchronous Resiliency & Orchestration
Sentinel** — independent process supervisor (heartbeat livelock detection,
crash-loop backoff, restart budget, durable state). Source archive supplied
by Devin 2026-12-12, SHA-256
`b325e1375ca4051186bc9987db7b2755fbcf7a55dab1641a32cd2306e2c12f04`; see AUDIT.md.
**Workflow:** register → submit supervision scenario (app, crash runtimes,
threshold/window/base/cap/stable/budget, heartbeat age/timeout) →
BackoffEngine-mirroring evaluation (flapping latch, equal-jitter delay range,
budget exhaustion, livelock verdict) → saved per tenant with audit trail.
Unique original SVG hero (sentinel dial + heartbeat trace), black/gold/
silver + red accent. Auth: PBKDF2, hashed sessions, HttpOnly Secure
SameSite=Lax, CSRF, login throttling, tenant isolation by user_id.

## Source tests
Extracted safely (35 entries checked, no traversal/symlinks; caches skipped;
no hooks/lifecycle scripts; no secret-looking files). Existing suite in
isolated venv: **17 passed** (durable state + supervisor durable state).

## D1 sharing
`kairos_`-prefixed tables in shared D1 `j1k-ai-bridge`
(58d33597-3961-4ebb-9952-b5b03ff490b4); account 10-database cap already
reached; no D1 deleted. Deployed via `deploy_shared.py`; DNS + route created.

## Tests
`node tests.mjs` — **14/14 pass**: restart, flapping latch, backoff
escalation/cap, budget exhaustion, stable reset, window behavior, livelock,
healthy heartbeat, error cases, parsing, PBKDF2.

## Live verification evidence (2026-12-12 ~10:34 UTC, curl-equivalent client, browser UA)
- GET /health → 200 {status:ok, service:kairos}; external fetch confirms same
- Homepage 200, 9,411 bytes, copyright footer present
- Register client 1 → 200
- Crash runtimes 5,8,12 + stale heartbeat → **CRASH_LOOP_BACKOFF** — saved
- Errors: missing app → 400; missing CSRF → 403
- Logout → records 401; login again → 1 record persisted
- Audit trail: register, workflow_run, logout, login
- Isolation: client 2 registers, sees 0 records
- Note: VM egress proxy intermittently truncated homepage reads during
  verification (IncompleteRead); retries + external fetch confirm live.

## Limitations (truthful, also in UI)
Hosted evaluation of supervision rules only — nothing spawned, signalled, or
restarted; jitter reported as range. Functional prototype / TECHNICAL_BETA,
not production-qualified or certified; no independent security review.
Shared-D1 storage as above. $0 spend; no external sends; main site untouched;
no pricing/live payments.

Copyright © 2026 Devin B. Royal. All Rights Reserved.
