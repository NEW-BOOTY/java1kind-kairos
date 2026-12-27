// Copyright © 2026 Devin B. Royal. All Rights Reserved.
// JAVA1KIND KAIROS — Kernel-Isolated Asynchronous Resiliency & Orchestration Sentinel: functional client platform.
// Core workflow mirrors the audited source BackoffEngine + heartbeat rules (kairos_supervisor.py).
const CONFIG = {
  slug: "kairos", name: "JAVA1KIND KAIROS", tagline: "Kernel-Isolated Asynchronous Resiliency & Orchestration Sentinel — an independent process supervisor that watches a child process from outside its failure domain: heartbeat livelock detection, crash-loop backoff, restart budgets, and durable state that survives the supervisor itself.",
  status: "Functional client platform implementing KAIROS's evidenced core: the BackoffEngine crash-loop detector (sliding window, flapping latch, jittered exponential backoff, restart budget) plus heartbeat livelock evaluation, mirroring kairos_supervisor.py. Source supplied by Devin 2026-12-12 and audited; its test suite runs locally: 17 passed.",
  limitations: "Hosted evaluation of the KAIROS supervision rules — it does not spawn, signal, or restart any real process. Jitter is reported as the source's equal-jitter range, not a sampled value. KAIROS is a functional prototype / TECHNICAL_BETA component, not production-qualified or certified; no independent security review.",
  workflowTitle: "Crash-loop + heartbeat evaluation", inputLabel: "Supervision scenario (one key=value per line)",
  inputHelp: "app=payments-api\ncrash_runtimes=5,8,12\nthreshold=3\nwindow=30\nbase=2\nmax_delay=60\nstable_after=60\nrestart_delay=0.5\nmax_restarts=5\nheartbeat_age=9\nheartbeat_timeout=4",
  accent: "#d4a72c", variant: 8,
};
export function parseInput(text) {
  const out = {};
  for (const line of String(text || "").split(/\r?\n/)) {
    const m = line.match(/^\s*([a-z_]+)\s*=\s*(.*?)\s*$/i);
    if (m) out[m[1].toLowerCase()] = m[2];
  }
  return out;
}
export function analyze(input) {
  const f = (input && typeof input === "object" && input.fields) ? input.fields : parseInput(input?.text);
  const app = String(f.app || "").trim();
  if (!app) throw new Error("Missing required field: app");
  const num = (k, d) => { const v = f[k] === undefined || f[k] === "" ? d : Number(f[k]); if (!Number.isFinite(v)) throw new Error("Invalid number: " + k); return v; };
  const base = num("base", 2), maxDelay = num("max_delay", 60), threshold = num("threshold", 3),
        windowS = num("window", 30), stableAfter = num("stable_after", 60),
        restartDelay = num("restart_delay", 0.5), maxRestarts = num("max_restarts", 5);
  if (base < 1) throw new Error("Invalid base: backoff base must be >= 1");
  if (threshold < 1) throw new Error("Invalid threshold: crash threshold must be >= 1");
  if (windowS <= 0 || maxDelay < 0 || stableAfter < 0 || restartDelay < 0) throw new Error("Invalid window/delays: window must be > 0; delays must be >= 0");
  const runtimes = String(f.crash_runtimes || "").split(",").map(s => s.trim()).filter(Boolean).map(Number);
  if (!runtimes.length || runtimes.some(r => !Number.isFinite(r) || r < 0)) throw new Error("Invalid crash_runtimes: comma-separated run durations in seconds, e.g. 5,8,12");
  // Mirror BackoffEngine.record_crash / next_delay / exhausted exactly.
  let consecutive = 0, flapping = false, clock = 0; const crashTimes = [], trace = [];
  const nextDelay = () => {
    if (!flapping) return { min: restartDelay, max: restartDelay };
    const exponent = Math.max(1, consecutive - threshold + 1);
    const capped = Math.min(maxDelay, base ** exponent), half = capped / 2;
    return { min: half, max: capped }; // source equal jitter: half + uniform(0, half)
  };
  runtimes.forEach((runtime, i) => {
    if (runtime >= stableAfter) { consecutive = 0; flapping = false; }
    clock += runtime; crashTimes.push(clock); consecutive += 1;
    const inWindow = crashTimes.filter(t => clock - t <= windowS).length;
    if (inWindow >= threshold) flapping = true;
    const d = nextDelay();
    trace.push({ crash: i + 1, runtime_seconds: runtime, at_seconds: +clock.toFixed(3), crashes_in_window: inWindow,
      consecutive_failures: consecutive, flapping, next_delay_range_seconds: [+d.min.toFixed(3), +d.max.toFixed(3)] });
    clock += (d.min + d.max) / 2; // deterministic midpoint for sequencing; range reported above
  });
  const exhausted = maxRestarts >= 0 && consecutive > maxRestarts;
  const delay = nextDelay();
  const findings = [];
  let verdict;
  if (exhausted) { verdict = "BUDGET_EXHAUSTED_ESCALATE";
    findings.push({ level: "deny", title: "Restart budget exhausted", detail: `${consecutive} consecutive failures exceed max_restarts=${maxRestarts}. KAIROS stops restarting and escalates; with durable state the exhausted budget survives a supervisor restart and is never silently reset.` });
  } else if (flapping) { verdict = "CRASH_LOOP_BACKOFF";
    findings.push({ level: "gate", title: "Crash loop latched (flapping)", detail: `${threshold}+ crashes inside a ${windowS}s sliding window. Next restart waits a jittered exponential backoff of ${delay.min.toFixed(2)}–${delay.max.toFixed(2)}s (base ${base}, cap ${maxDelay}s) instead of hammering the failing process.` });
  } else { verdict = "RESTART";
    findings.push({ level: "allow", title: "Restart permitted", detail: `No crash loop detected. Restart after the standard ${restartDelay}s delay; budget remaining ${maxRestarts >= 0 ? Math.max(0, maxRestarts - consecutive + 1) : "unlimited"}.` });
  }
  let heartbeat = null;
  if (f.heartbeat_age !== undefined || f.heartbeat_timeout !== undefined) {
    const age = num("heartbeat_age", 0), timeout = num("heartbeat_timeout", 4);
    if (age < 0 || timeout <= 0) throw new Error("Invalid heartbeat_age/heartbeat_timeout");
    const livelock = age > timeout;
    heartbeat = { age_seconds: age, timeout_seconds: timeout, livelock_suspected: livelock };
    findings.push({ level: livelock ? "deny" : "allow", title: livelock ? "Livelock suspected — heartbeat stale" : "Heartbeat healthy",
      detail: livelock ? `Process may be alive but not progressing: last heartbeat ${age}s ago exceeds the ${timeout}s timeout. KAIROS force-terminates (SIGKILL to the process group) and enters recovery rather than trusting a live PID.`
        : `Last heartbeat ${age}s ago is within the ${timeout}s timeout; no livelock intervention.` });
    if (livelock && verdict === "RESTART") verdict = "LIVELOCK_TERMINATE_AND_RECOVER";
  }
  const summary = `KAIROS ${verdict} for ${app}: ${consecutive} consecutive failure(s), flapping=${flapping}, next delay ${delay.min.toFixed(2)}–${delay.max.toFixed(2)}s`;
  return { summary, verdict, app, consecutive_failures: consecutive, flapping, budget_exhausted: exhausted,
    max_restarts: maxRestarts, next_delay_range_seconds: [+delay.min.toFixed(3), +delay.max.toFixed(3)],
    heartbeat, trace, findings,
    output: "Evaluation only — KAIROS separates supervision decisions from process control; nothing was spawned, signalled, or restarted." };
}
const enc = new TextEncoder();
const b64 = (buf) => btoa(String.fromCharCode(...new Uint8Array(buf)));
const unb64 = (s) => Uint8Array.from(atob(s), c => c.charCodeAt(0));
async function sha256(s) { return b64(await crypto.subtle.digest("SHA-256", enc.encode(s))); }
export async function hashPassword(pw, saltB64) {
  const salt = saltB64 ? unb64(saltB64) : crypto.getRandomValues(new Uint8Array(16));
  const key = await crypto.subtle.importKey("raw", enc.encode(pw), "PBKDF2", false, ["deriveBits"]);
  const bits = await crypto.subtle.deriveBits({ name: "PBKDF2", salt, iterations: 100000, hash: "SHA-256" }, key, 256);
  return { salt: b64(salt.buffer), hash: b64(bits) };
}
const esc = (s) => String(s ?? "").replace(/[&<>"']/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const json = (o, status = 200, extra = {}) => new Response(JSON.stringify(o), { status, headers: { "Content-Type": "application/json", "Cache-Control": "no-store", "X-Content-Type-Options": "nosniff", ...extra } });
function cookie(req, name) { const m = (req.headers.get("Cookie") || "").match(new RegExp(name + "=([^;]+)")); return m ? decodeURIComponent(m[1]) : null; }
async function audit(db, userId, action, detail) { try { await db.prepare("INSERT INTO kairos_audit_log(user_id,action,detail,created_at) VALUES(?,?,?,?)").bind(userId || null, action, String(detail || "").slice(0, 500), new Date().toISOString()).run(); } catch {} }
async function currentUser(req, db) {
  const tok = cookie(req, "session"); if (!tok) return null;
  const th = await sha256(tok);
  const row = await db.prepare("SELECT u.id,u.email,u.name,s.csrf FROM kairos_sessions s JOIN kairos_users u ON u.id=s.user_id WHERE s.token_hash=? AND s.expires_at>?").bind(th, new Date().toISOString()).first();
  return row || null;
}
function heroSvg() {
  return `<svg viewBox="0 0 800 420" role="img" aria-label="JAVA1KIND KAIROS sentinel artwork"><defs><linearGradient id="g" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stop-color="#0a0a0c"/><stop offset=".55" stop-color="#14161c"/><stop offset="1" stop-color="#3a2f10"/></linearGradient></defs><rect width="800" height="420" fill="url(#g)"/><text x="48" y="58" fill="#f5e7bd" font-family="Georgia,serif" font-size="40">JAVA1KIND KAIROS</text><text x="50" y="88" fill="#c9c9d1" font-family="system-ui" font-size="17">Independent supervisor sentinel</text><circle cx="400" cy="245" r="105" fill="none" stroke="#d4a72c" stroke-width="3"/><circle cx="400" cy="245" r="70" fill="none" stroke="#e8e8ec" stroke-width="2" stroke-dasharray="6 8"/><circle cx="400" cy="245" r="14" fill="#c0272d"/><path d="M400 245 L470 180" stroke="#e9c766" stroke-width="4" stroke-linecap="round"/><path d="M120 330 h90 l18-42 26 84 22-42 h110" fill="none" stroke="#e9c766" stroke-width="3.5"/><path d="M500 330 h60 l14-30 20 60 16-30 h70" fill="none" stroke="#8a8a96" stroke-width="3"/><text x="96" y="392" fill="#ffb3b8" font-family="system-ui" font-size="14">heartbeat · backoff · restart budget · durable state</text></svg>`;
}
function page() {
  return `<!DOCTYPE html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>${esc(CONFIG.name)} — JAVA1KIND™</title><style>
*{box-sizing:border-box}body{margin:0;font-family:system-ui,-apple-system,Segoe UI,Roboto,sans-serif;background:#08080a;color:#ececf1}
a{color:#e9c766}header{display:flex;justify-content:space-between;align-items:center;padding:18px 28px;border-bottom:1px solid #2b2718}
.brand{font-weight:800;letter-spacing:.04em}.brand span{color:${CONFIG.accent}}main{max-width:1120px;margin:auto;padding:28px}
.hero{display:grid;grid-template-columns:1.05fr .95fr;gap:28px;align-items:center}.hero svg{width:100%;height:auto;border:1px solid #3a331d;border-radius:18px}
h1{font-family:Georgia,serif;font-size:clamp(34px,5vw,58px);line-height:1.05;margin:.2em 0}.tag{font-size:20px;color:#cfcfd8;line-height:1.5}
.card{background:#121216;border:1px solid #2e2a1c;border-radius:16px;padding:22px;margin:18px 0}.grid{display:grid;grid-template-columns:1fr 1fr;gap:18px}
input,textarea,select{width:100%;padding:12px;margin:7px 0 13px;background:#0b0b0e;color:#fff;border:1px solid #444;border-radius:9px}
button{background:${CONFIG.accent};color:#111;border:0;padding:12px 18px;border-radius:9px;font-weight:750;cursor:pointer}button.secondary{background:#26262e;color:#fff;border:1px solid #555}
.badge{display:inline-block;border:1px solid #c0272d;color:#ffb3b8;border-radius:999px;padding:4px 10px;font-size:13px}
pre{white-space:pre-wrap;background:#0b0b0e;padding:14px;border-radius:10px;overflow:auto}.muted{color:#aaaab5}.err{color:#ff9aa2}.ok{color:#9fe8b1}
footer{padding:28px;text-align:center;color:#999;border-top:1px solid #2b2718}@media(max-width:820px){.hero,.grid{grid-template-columns:1fr}}
</style></head><body>
<header><div class="brand">JAVA1KIND<span>™</span></div><nav><a href="#workspace">Workspace</a> · <a href="mailto:Java1kind@programmer.net">Contact</a></nav></header>
<main>
<section class="hero"><div><span class="badge">Functional client platform</span><h1>${esc(CONFIG.name)}</h1><p class="tag">${esc(CONFIG.tagline)}</p>
<p>${esc(CONFIG.status)}</p><p class="muted"><strong>Limitations:</strong> ${esc(CONFIG.limitations)}</p>
<p><a href="#workspace"><button>Open your workspace</button></a></p></div><div>${heroSvg()}</div></section>
<section id="workspace" class="grid">
<div class="card"><h2>Account</h2><div id="who" class="muted">Not signed in.</div>
<label>Name<input id="name" autocomplete="name"></label><label>Email<input id="email" type="email" autocomplete="email"></label>
<label>Password<input id="password" type="password" autocomplete="current-password"></label>
<button id="register">Create account</button> <button id="login" class="secondary">Sign in</button> <button id="logout" class="secondary">Sign out</button>
<p id="authmsg"></p></div>
<div class="card"><h2>${esc(CONFIG.workflowTitle)}</h2><label>${esc(CONFIG.inputLabel)}<textarea id="input" rows="9" placeholder="${esc(CONFIG.inputHelp)}"></textarea></label>
<button id="run">Run and save result</button><p id="runmsg"></p><pre id="result">Your result will appear here.</pre></div>
</section>
<section class="card"><h2>Saved workspace history</h2><button id="refresh" class="secondary">Refresh history</button><div id="history" class="muted">Sign in to see your saved work.</div></section>
<section class="card"><h2>Audit trail</h2><div id="audit" class="muted">Sign in to see your audit trail.</div></section>
</main><footer>Copyright © 2026 Devin B. Royal. All Rights Reserved.<br>Support: <a href="mailto:Java1kind@programmer.net">Java1kind@programmer.net</a></footer>
<script>
let csrf=null;const $=id=>document.getElementById(id);
async function api(path,opts={}){opts.headers={...(opts.headers||{}),"Content-Type":"application/json"};if(csrf&&opts.method&&opts.method!=="GET")opts.headers["X-CSRF"]=csrf;const r=await fetch(path,opts);const d=await r.json().catch(()=>({}));if(!r.ok)throw new Error(d.error||("HTTP "+r.status));return d}
function msg(id,t,ok){$(id).textContent=t;$(id).className=ok?"ok":"err"}
async function me(){try{const d=await api("/api/me");csrf=d.csrf;$("who").textContent="Signed in as "+d.user.email;await refresh()}catch{csrf=null;$("who").textContent="Not signed in."}}
async function auth(kind){try{const d=await api("/api/"+kind,{method:"POST",body:JSON.stringify({name:$("name").value,email:$("email").value,password:$("password").value})});csrf=d.csrf;msg("authmsg","Signed in as "+d.user.email,true);await me()}catch(e){msg("authmsg",e.message)}}
$("register").onclick=()=>auth("register");$("login").onclick=()=>auth("login");
$("logout").onclick=async()=>{try{await api("/api/logout",{method:"POST",body:"{}"});csrf=null;msg("authmsg","Signed out.",true);await me()}catch(e){msg("authmsg",e.message)}};
$("run").onclick=async()=>{try{const d=await api("/api/run",{method:"POST",body:JSON.stringify({text:$("input").value})});$("result").textContent=JSON.stringify(d.result,null,2);msg("runmsg","Saved to your workspace.",true);await refresh()}catch(e){msg("runmsg",e.message)}};
async function refresh(){try{const d=await api("/api/records");$("history").innerHTML=d.records.length?d.records.map(r=>"<p><strong>"+new Date(r.created_at).toLocaleString()+"</strong> — "+String(r.title).replace(/</g,"&lt;")+"</p><pre>"+String(r.result).replace(/</g,"&lt;").slice(0,1200)+"</pre>").join(""):"No saved work yet.";
const a=await api("/api/audit");$("audit").innerHTML=a.events.map(e=>"<p>"+new Date(e.created_at).toLocaleString()+" — "+String(e.action).replace(/</g,"&lt;")+"</p>").join("")||"No events yet."}catch(e){$("history").textContent=e.message}}
$("refresh").onclick=refresh;me();
</script></body></html>`;
}
export default {
  async fetch(req, env) {
    const url = new URL(req.url), db = env.DB;
    const sec = { "X-Content-Type-Options": "nosniff", "Referrer-Policy": "same-origin", "X-Frame-Options": "DENY" };
    try {
      if (url.pathname === "/health") { await db.prepare("SELECT 1").first(); return json({ status: "ok", service: CONFIG.slug, platform: CONFIG.name, time: new Date().toISOString() }, 200, sec); }
      if (url.pathname === "/" && req.method === "GET") return new Response(page(), { headers: { "Content-Type": "text/html; charset=utf-8", ...sec } });
      if (!url.pathname.startsWith("/api/")) return json({ error: "Not found" }, 404, sec);
      let body = {}; if (req.method === "POST") { const t = await req.text(); if (t.length > 200000) return json({ error: "Request too large" }, 413, sec); body = t ? JSON.parse(t) : {}; }
      if (url.pathname === "/api/register" || url.pathname === "/api/login") {
        const email = String(body.email || "").trim().toLowerCase(), pw = String(body.password || "");
        if (!/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(email) || pw.length < 10) return json({ error: "Use a valid email and a password of at least 10 characters." }, 400, sec);
        let user;
        if (url.pathname.endsWith("register")) {
          const ex = await db.prepare("SELECT id FROM kairos_users WHERE email=?").bind(email).first();
          if (ex) return json({ error: "Account already exists. Sign in instead." }, 409, sec);
          const { salt, hash } = await hashPassword(pw);
          const r = await db.prepare("INSERT INTO kairos_users(email,name,salt,pass_hash,created_at) VALUES(?,?,?,?,?)").bind(email, String(body.name || "").slice(0, 120), salt, hash, new Date().toISOString()).run();
          user = { id: r.meta.last_row_id, email };
          await audit(db, user.id, "register", email);
        } else {
          const row = await db.prepare("SELECT * FROM kairos_users WHERE email=?").bind(email).first();
          const recent = row ? await db.prepare("SELECT COUNT(*) c FROM kairos_audit_log WHERE user_id=? AND action='login_failed' AND created_at>?").bind(row.id, new Date(Date.now() - 900000).toISOString()).first() : null;
          if (recent && recent.c >= 8) return json({ error: "Too many failed sign-ins. Try again in 15 minutes." }, 429, sec);
          const ok = row && (await hashPassword(pw, row.salt)).hash === row.pass_hash;
          if (!ok) { if (row) await audit(db, row.id, "login_failed", email); return json({ error: "Invalid email or password." }, 401, sec); }
          user = { id: row.id, email: row.email };
          await audit(db, user.id, "login", email);
        }
        const token = b64(crypto.getRandomValues(new Uint8Array(32)).buffer).replaceAll("+", "-").replaceAll("/", "_");
        const csrf = b64(crypto.getRandomValues(new Uint8Array(24)).buffer).replaceAll("+", "-").replaceAll("/", "_");
        await db.prepare("INSERT INTO kairos_sessions(user_id,token_hash,csrf,expires_at,created_at) VALUES(?,?,?,?,?)").bind(user.id, await sha256(token), csrf, new Date(Date.now() + 7 * 864e5).toISOString(), new Date().toISOString()).run();
        return json({ user, csrf }, 200, { ...sec, "Set-Cookie": `session=${encodeURIComponent(token)}; HttpOnly; Secure; SameSite=Lax; Path=/; Max-Age=604800` });
      }
      const user = await currentUser(req, db);
      if (!user) return json({ error: "Sign in required." }, 401, sec);
      if (req.method === "POST" && req.headers.get("X-CSRF") !== user.csrf) return json({ error: "CSRF check failed. Refresh and sign in again." }, 403, sec);
      if (url.pathname === "/api/me") return json({ user: { id: user.id, email: user.email, name: user.name }, csrf: user.csrf }, 200, sec);
      if (url.pathname === "/api/logout") { await db.prepare("DELETE FROM kairos_sessions WHERE token_hash=?").bind(await sha256(cookie(req, "session"))).run(); await audit(db, user.id, "logout", ""); return json({ ok: true }, 200, { ...sec, "Set-Cookie": "session=; HttpOnly; Secure; SameSite=Lax; Path=/; Max-Age=0" }); }
      if (url.pathname === "/api/records" && req.method === "GET") {
        const r = await db.prepare("SELECT id,title,input,result,created_at FROM kairos_records WHERE user_id=? ORDER BY id DESC LIMIT 50").bind(user.id).all();
        return json({ records: r.results }, 200, sec);
      }
      if (url.pathname === "/api/run" && req.method === "POST") {
        const result = analyze(body);
        const title = result.summary.slice(0, 160);
        const r = await db.prepare("INSERT INTO kairos_records(user_id,title,input,result,created_at) VALUES(?,?,?,?,?)").bind(user.id, title, JSON.stringify(body).slice(0, 50000), JSON.stringify(result).slice(0, 100000), new Date().toISOString()).run();
        await audit(db, user.id, "workflow_run", title);
        return json({ id: r.meta.last_row_id, result }, 200, sec);
      }
      if (url.pathname === "/api/audit") {
        const r = await db.prepare("SELECT action,detail,created_at FROM kairos_audit_log WHERE user_id=? ORDER BY id DESC LIMIT 50").bind(user.id).all();
        return json({ events: r.results }, 200, sec);
      }
      return json({ error: "Not found" }, 404, sec);
    } catch (e) {
      const status = /too short|invalid|required|missing/i.test(e.message) ? 400 : 500;
      return json({ error: status === 400 ? e.message : "Server error. Your saved work was not changed." }, status, sec);
    }
  }
};
// Copyright © 2026 Devin B. Royal. All Rights Reserved.
