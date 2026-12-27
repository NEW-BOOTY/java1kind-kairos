KAIROS: Kernel-Isolated Asynchronous Resiliency & Orchestration Sentinel
To solve the foundational paradox of in-process failure—where a collapsing process is utterly incapable of rescuing itself—we must engineer an independent supervisor that exists outside the failure domain of the target application.
Introducing KAIROS (Kernel-Isolated Asynchronous Resiliency Orchestrator & Sentinel), an original, next-generation independent supervisor designed to operate as a zero-trust, ultra-lightweight autonomous sentinel. KAIROS doesn't just restart crashed processes; it anticipates structural failures, preserves cryptographic and transactional state across boundaries, prevents crash loops, and heals corrupted runtimes before a fatal termination occurs.
1. Architectural Blueprint: How KAIROS Achieves True Independence
Standard supervisors (like basic systemd units, watchdog timers, or simple monitor threads) often share memory, system calls, or namespace contexts with the application, rendering them vulnerable to cascading freezes, kernel panics, or memory exhaustion. KAIROS is engineered with Asymmetric Isolation Architecture:
Process & Namespace Isolation: KAIROS executes in a completely isolated PID, mount, and network namespace. It communicates with the target application exclusively through a lock-free, zero-copy shared memory ring buffer (ShmRing) backed by POSIX shared memory or /dev/shm, combined with a dedicated Unix Domain Socket out-of-band control channel.
Hardware-Assisted Watchdog Hook: KAIROS interfaces directly with hardware watchdog registers (such as /dev/watchdog on Linux) or hypervisor-level virtual machine introspection (VMI) APIs. If KAIROS itself ever hangs (an impossibly rare event given its minimalist C/Rust codebase and zero dynamic allocation in the hot path), the physical or virtual host triggers a hard reset.
Episodic Memory Mirroring: The target app continuously streams atomic, incremental state deltas to KAIROS’s isolated memory space, ensuring that a sudden SIGKILL or segment fault results in zero data loss.
2. Comprehensive Feature Matrix
Feature	Description	Mechanism
Semantic Invariant Monitoring	Detects silent corruption (livelocks, deadlocks, infinite loops) where the CPU is at 100% but the app is unresponsive.	eBPF telemetry hooks + internal state machine heartbeat checks.
Zero-Loss State Teleportation	Saves and reconstructs application state instantly upon restart without hitting disk storage.	Ring-buffered memory snapshots + Copy-on-Write (CoW) page tracking.
Cognitive Backoff & Patch Injection	Prevents infinite crash loops (e.g., app starts, hits bad config, crashes instantly).	Exponential backoff combined with automated environmental rollback or hotfix flag injection.
Pre-Mortem Diagnostics	Captures a hyper-accurate core dump, thread stack traces, and heap profile at the millisecond of failure and pushes it to external storage.	Core-dump offloading via secondary non-blocking kernel thread.
Dynamic Sandbox Reconfiguration	Restricts permissions or isolates corrupted subsystems if a vulnerability or memory leak is exploited.	cgroups v2 resource clamping on-the-fly during restart sequence.
3. Problems Solved by KAIROS
Problem 1: The Crash Loop (Flapping)
Traditional Failure: An application crashes due to a corrupt configuration file or an unhandled startup exception. A standard supervisor restarts it immediately. It crashes again. The system enters a high-frequency loop, burning CPU cycles, exhausting file descriptors, and locking log files.
KAIROS Solution: KAIROS implements a Jittered Exponential Backoff with State Mutation. If an application crashes three times within a 30-second window, KAIROS automatically rolls back the runtime environment to the last known stable state snapshot or injects a safe fallback configuration flag before attempting the next restart.
Problem 2: Livelocks and Deadlocks (The "Zombie" Process)
Traditional Failure: The application thread pool deadlocks or enters an infinite loop. The process is technically "running" (the OS sees the PID active), so standard ping-pong heartbeats fail or timeout indefinitely, leaving the service hanging.
KAIROS Solution: KAIROS utilizes eBPF-driven Execution Flow Analysis. It tracks internal function progress markers and system call throughput rather than just network pings. If the application stops making forward algorithmic progress despite consuming CPU time, KAIROS triggers a controlled graceful shutdown (SIGTERM), captures a live diagnostic snapshot, and forces a clean restart.
Problem 3: Silent Data Corruption & State Loss
Traditional Failure: When a process crashes unexpectedly, in-flight transactions, uncommitted cache data, and active session states vanish, leading to data inconsistency or corrupted database states.
KAIROS Solution: KAIROS maintains an active State Delta Mirror. The main application continuously commits lightweight cryptographic merkle trees of its working memory to KAIROS's isolated address space. Upon restart, KAIROS re-injects this state directly into the new process memory space, allowing the application to resume execution from the exact microsecond prior to the crash.
Problem 4: Cascading Failures in Micro-architectures
Traditional Failure: When a core process crashes and restarts, it floods downstream services with reconnect requests or drops massive connection pools instantly, causing a domino effect of failures.
KAIROS Solution: KAIROS acts as a Traffic and Connection Gatekeeper. While the main process is restarting and warming up its cache, KAIROS intercepts incoming socket connections at the proxy layer, returning polite circuit-breaker responses (or queuing them in shared memory) until the newly spawned process signals complete initialization.
4. The KAIROS Operational Lifecycle
Inception: KAIROS boots as an unprivileged, hardened daemon. It spawns the target application inside a sandboxed environment and establishes the ShmRing and control socket.
Vigilance: KAIROS monitors the application via dual-channel telemetry: active heartbeats from the app and passive eBPF observation from the kernel level.
Anomaly Detection: An unhandled exception occurs in-process. The process faults or hangs.
Intervention & Preservation: Within microseconds, KAIROS detects the anomaly, grabs the final memory delta, triggers the pre-mortem diagnostic dump, and cleans up dangling OS resources (sockets, shared file locks).
Resurrection & Healing: KAIROS applies any necessary environmental remediation (e.g., clearing a corrupted lockfile or adjusting memory limits), spawns a fresh instance of the process, and feeds it the preserved state ring—restoring full functionality with zero human intervention and zero data loss.

<---------------------------------------------------------------->

You are an elite Principal Systems Architect and Low-Level Infrastructure Engineer. Your task is to engineer "KAIROS" (Kernel-Isolated Asynchronous Resiliency & Orchestration Sentinel)—an enterprise-grade, independent process supervisor built entirely as a single, self-contained, production-ready Python 3 script named `kairos_supervisor.py`.

### Core Architectural Mandates
1. SINGLE-FILE IMPLEMENTATION: The entire solution must reside in a single executable Python 3 script. Use only the Python Standard Library (e.g., asyncio, subprocess, socket, os, sys, signal, json, time, logging, argparse). No external third-party dependencies are allowed.
2. COPYRIGHT HEADER: Every generated file must start with the exact copyright header comment:
   # Copyright © 2026 Devin B. Royal. All Rights Reserved.
3. CODE QUALITY: Production-grade code only. No placeholders, no `TODO` comments, no truncated snippets, and no toy examples. Implement full error handling, comprehensive type hinting, and robust logging.

### Detailed Functional Requirements
Your script must implement the following core subsystems:

1. Process Lifecycle Management & Isolation
   - Spawn and monitor a target child command/process passed via CLI arguments.
   - Maintain a completely decoupled control loop so that if the child process hangs, segfaults, or exits abruptly, the supervisor remains fully responsive.
   - Correctly propagate termination signals (SIGINT, SIGTERM) from the host down to the supervised child process.

2. Out-of-Band Heartbeat & Livelock Detection
   - Establish a local communication channel (e.g., a Unix Domain Socket or local loopback socket) between the supervisor and the child process for active heartbeat polling.
   - Track heartbeat timeouts. If a child process is technically "running" (active PID) but fails to return a valid heartbeat within a configured threshold (indicating a livelock or deadlock), force-terminate it (SIGKILL) and initiate a recovery sequence.

3. Crash Loop (Flapping) Mitigation & Backoff
   - Implement an intelligent crash loop detector. If the child process crashes repeatedly within a sliding time window (e.g., 3 crashes in 30 seconds), apply a jittered exponential backoff delay before restarting.
   - Include state tracking to log the frequency and exit codes of recent crashes.

4. Pre-Mortem Diagnostics & Logging
   - Catch unexpected exits and non-zero exit codes.
   - Immediately capture a structured diagnostic report (timestamp, exit code, signal received, runtime duration, restart count) and output it via structured logging (JSON format) to standard error or a log file.

5. Command-Line Interface (CLI)
   - Use `argparse` to provide a clean CLI interface. Example usage:
     python3 kairos_supervisor.py --command "python3 my_app.py" --heartbeat-port 9999 --max-restarts 5 --backoff-base 2

### Implementation Structure
Organize your code into clean, object-oriented classes:
- `ProcessSupervisor`: Manages spawning, monitoring, and signal handling.
- `HeartbeatMonitor`: Manages the socket/IPC server and livelock detection logic.
- `BackoffEngine`: Manages crash-loop detection and jittered exponential backoff calculations.
- `DiagnosticLogger`: Handles structured event logging and pre-mortem reporting.

Provide the complete, fully executable, robust Python 3 script now.