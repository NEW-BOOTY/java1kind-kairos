# KAIROS™

Created by Devin B. Royal

Copyright © 2026 Devin B. Royal. All Rights Reserved.

## Proprietary source snapshot

This repository contains proprietary JAVA1KIND™ source code created by Devin B. Royal. Publication of this source does not grant a licence to use, copy, modify, distribute, or create derivative works, except where a separate licence file in this repository expressly grants those rights.

Repository visibility at publication: **public**.

### Included source components

- `.` — source component `functional-platforms-20261212/projects/kairos` (19 files)

Runtime state, credentials, private keys, environment files, dependency directories, databases, logs, backups, and generated build caches were excluded from this snapshot.

---

## Project README

<!-- Copyright © 2026 Devin B. Royal. All Rights Reserved. -->
# JAVA1KIND KAIROS — Functional Client Platform

Live: https://kairos.java1kind.xyz/

Kernel-Isolated Asynchronous Resiliency & Orchestration Sentinel: hosted
evaluation of the KAIROS supervision rules (crash-loop detection, jittered
exponential backoff, restart budget, heartbeat livelock) with signup/login,
tenant-isolated saved evaluations, audit trail, and /health. It does not
spawn, signal, or restart real processes.

Storage: `kairos_`-prefixed tables in shared D1 `j1k-ai-bridge`
(account 10-database free cap reached 2026-12-12; no D1 deleted).

Run locally (no Docker required):
- `node tests.mjs` — platform tests, plain Node.
- `./start.sh` — tests + `npx wrangler dev --local`.

Copyright © 2026 Devin B. Royal. All Rights Reserved.

---

Created by Devin B. Royal

Copyright © 2026 Devin B. Royal. All Rights Reserved.
