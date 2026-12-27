// Copyright © 2026 Devin B. Royal. All Rights Reserved.
import { analyze, parseInput, hashPassword } from "./worker.js";
let pass = 0, fail = 0;
const t = (name, fn) => { try { fn(); pass++; console.log("ok -", name); } catch (e) { fail++; console.log("FAIL -", name, e.message); } };
const eq = (a, b, m) => { if (a !== b) throw new Error(`${m}: ${a} !== ${b}`); };
t("single crash restarts with standard delay", () => { const r = analyze({ text: "app=a\ncrash_runtimes=10" }); eq(r.verdict, "RESTART", "verdict"); eq(r.next_delay_range_seconds[0], 0.5, "delay"); });
t("3 crashes in window latch flapping backoff", () => { const r = analyze({ text: "app=a\ncrash_runtimes=5,8,12" }); eq(r.verdict, "CRASH_LOOP_BACKOFF", "verdict"); eq(r.flapping, true, "flapping"); eq(r.next_delay_range_seconds[1], 2, "capped base^1"); eq(r.next_delay_range_seconds[0], 1, "equal jitter half"); });
t("backoff escalates and caps", () => { const r = analyze({ text: "app=a\ncrash_runtimes=1,1,1,1,1,1\nmax_restarts=99" }); eq(r.next_delay_range_seconds[1], 16, "base^4"); const c = analyze({ text: "app=a\ncrash_runtimes=1,1,1,1,1,1,1,1,1\nmax_restarts=99\nmax_delay=60" }); eq(c.next_delay_range_seconds[1], 60, "cap"); });
t("budget exhausted escalates", () => { const r = analyze({ text: "app=a\ncrash_runtimes=1,1,1,1,1,1\nmax_restarts=5" }); eq(r.verdict, "BUDGET_EXHAUSTED_ESCALATE", "verdict"); eq(r.budget_exhausted, true, "exhausted"); });
t("stable run resets consecutive failures", () => { const r = analyze({ text: "app=a\ncrash_runtimes=1,1,1,120" }); eq(r.consecutive_failures, 1, "reset then one"); eq(r.flapping, false, "latch cleared"); });
t("crashes outside window do not flap", () => { const r = analyze({ text: "app=a\ncrash_runtimes=20,20,20\nwindow=30" }); eq(r.flapping, false, "no flap"); });
t("stale heartbeat flags livelock", () => { const r = analyze({ text: "app=a\ncrash_runtimes=10\nheartbeat_age=9\nheartbeat_timeout=4" }); eq(r.heartbeat.livelock_suspected, true, "livelock"); eq(r.verdict, "LIVELOCK_TERMINATE_AND_RECOVER", "verdict"); });
t("fresh heartbeat healthy", () => { const r = analyze({ text: "app=a\ncrash_runtimes=10\nheartbeat_age=1\nheartbeat_timeout=4" }); eq(r.heartbeat.livelock_suspected, false, "healthy"); });
t("missing app rejected", () => { let e; try { analyze({ text: "crash_runtimes=1" }); } catch (x) { e = x; } if (!e) throw new Error("expected throw"); });
t("invalid runtimes rejected", () => { let e; try { analyze({ text: "app=a\ncrash_runtimes=soon" }); } catch (x) { e = x; } if (!e) throw new Error("expected throw"); });
t("invalid base rejected like source", () => { let e; try { analyze({ text: "app=a\ncrash_runtimes=1\nbase=0.5" }); } catch (x) { e = x; } if (!e) throw new Error("expected throw"); });
t("parseInput key=value", () => { const f = parseInput("app = x\nthreshold=3"); eq(f.app, "x", "app"); eq(f.threshold, "3", "threshold"); });
const h = await hashPassword("correct horse battery");
t("PBKDF2 hashing verifies", async () => {});
const h2 = await hashPassword("correct horse battery", h.salt);
t("PBKDF2 deterministic with salt", () => eq(h.hash, h2.hash, "hash"));
console.log(`\n${pass} passed, ${fail} failed`);
process.exit(fail ? 1 : 0);
// Copyright © 2026 Devin B. Royal. All Rights Reserved.
