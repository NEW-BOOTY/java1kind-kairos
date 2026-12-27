# Opt-in durable start gate

Copyright © Devin B. Royal. All Rights Reserved.

The standalone supervisor's existing behavior preserves restart counters but permits one initial child launch after the supervisor itself restarts. Its established default is unchanged.

`--reject-exhausted-start`, or `SupervisorConfig(reject_exhausted_start=True)`, adds a stricter governed-service contract: a persisted exhausted budget or open circuit refuses the initial child launch. The option requires usable durable state and an application identifier; a failed database open never falls back to in-memory execution with this option enabled. Refusal emits `durable_start_refused`, returns nonzero, creates no child, and leaves the existing recovery state intact.

The TrustStack inventory integration profile enables this option. Its startup grace (8 seconds), heartbeat timeout (4 seconds), stop timeout (3 seconds), configurable restart budget (0–5) and readiness-only heartbeat remain unchanged. The original AURICORE profile retains its existing semantics. Restoring or changing persistent restart policy is a separate operator action; starting another supervisor instance does not clear an exhausted TrustStack circuit.

Tests retain the original standalone-default assertions and add subprocess tests for the opt-in no-launch gate and unavailable durable state. Platform tests additionally exercise the real installed authenticated API, SIGKILL attribution, data persistence, credential revocation, graceful cleanup, and durable budget refusal across supervisor restarts. This is local engineering qualification, not fleet/host-boot or production acceptance.
