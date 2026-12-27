#!/usr/bin/env bash
# Copyright © 2026 Devin B. Royal. All Rights Reserved.
# No-Docker local run: plain node tests + wrangler dev with local D1.
set -euo pipefail
cd "$(dirname "$0")"
node tests.mjs
npx wrangler dev --local
# Copyright © 2026 Devin B. Royal. All Rights Reserved.
