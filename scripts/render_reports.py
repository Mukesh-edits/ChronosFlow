"""Regenerate documentation from measured benchmark samples and JUnit evidence."""

import json
import xml.etree.ElementTree as ET
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def main():
    report = json.loads((ROOT / "benchmarks/results.json").read_text(encoding="utf-8"))
    summary, failover = report["summary"], report["failover"]
    suites = ET.parse(ROOT / "evidence/test-results.xml").getroot()
    tests = sum(int(s.get("tests", "0")) for s in suites.iter("testsuite"))
    failures = sum(
        int(s.get("failures", "0")) + int(s.get("errors", "0")) for s in suites.iter("testsuite")
    )
    skipped = sum(int(s.get("skipped", "0")) for s in suites.iter("testsuite"))
    if (
        not tests
        or failures
        or skipped
        or summary["errors"]
        or summary["duplicate_effects"]
        or summary["missing_effects"]
    ):
        raise RuntimeError("Refusing to publish success documentation for failed measurements")
    latency, e2e = summary["execution_latency_ms"], summary["end_to_end_latency_ms"]
    table = f"""| Measured quantity | Result |
|---|---:|
| Submitted jobs / concurrent submissions | {summary["jobs_requested"]:,} / {summary["concurrency"]:,} |
| Successful jobs / errors | {summary["completed"]:,} / {summary["errors"]} |
| Completion throughput | **{summary["throughput_jobs_per_second"]:.2f} jobs/sec** |
| Total load interval | {summary["elapsed_seconds"]:.3f} sec |
| Execution latency p50 / p95 / p99 | **{latency["p50"]:.2f} / {latency["p95"]:.2f} / {latency["p99"]:.2f} ms** |
| End-to-end latency p50 / p95 / p99 | {e2e["p50"]:.2f} / {e2e["p95"]:.2f} / {e2e["p99"]:.2f} ms |
| Worker failover recovery | **{failover["recovery_ms"]:.2f} ms** |
| Completion after crash request | {failover["completion_after_kill_ms"]:.2f} ms |
| Duplicate / missing durable effects | **0 / 0** |
| Automated tests | **{tests} passed; 0 failures** |"""
    readme = f"""# ChronosFlow

**A distributed workflow engine that makes failure visible and recovery measurable.** ChronosFlow runs dependency-aware tasks across independent workers, survives hard process crashes through fenced leases, and exposes every recovery in a live control plane.

![Python](https://img.shields.io/badge/Python-3.12%2B-3776AB?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/API-FastAPI-009688?logo=fastapi&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/State-PostgreSQL-4169E1?logo=postgresql&logoColor=white)
![Redis](https://img.shields.io/badge/Dispatch-Redis-DC382D?logo=redis&logoColor=white)
![Tests](https://img.shields.io/badge/tests-{tests}%20passed-2ea44f)
![License](https://img.shields.io/badge/license-MIT-blue)
[![CI](https://github.com/Mukesh-edits/ChronosFlow/actions/workflows/ci.yml/badge.svg)](https://github.com/Mukesh-edits/ChronosFlow/actions/workflows/ci.yml)

## Dashboard

![Live ChronosFlow dashboard showing a completed order workflow](docs/screenshots/overview.jpg)

[View the full dashboard](docs/screenshots/dashboard.jpg), including the worker fleet, event stream and dead-letter queue. These are real screenshots from the local Docker demo. Its tasks deliberately take seconds so the DAG transitions are visible; the benchmark below uses 20 ms tasks.

## Project team

Maintainer: [Mukesh](https://github.com/Mukesh-edits) · Project partner: [Monish Kumar G](https://github.com/Monish-kumar-G-21).

## Try it in one command

With Docker Desktop or Docker Engine running:

```sh
git clone https://github.com/Mukesh-edits/ChronosFlow.git
cd ChronosFlow
docker compose up --build
```

On Windows, double-click **START_DOCKER.cmd** to build the stack, wait for readiness and open the dashboard.

Open **[the dashboard](http://localhost:8081)** or **[the API reference](http://localhost:8000/docs)**. The stack starts PostgreSQL, Redis, the API/coordinator, **three separate worker containers**, and an nginx dashboard. No Node build or hosted account is required.

1. Click **Run demo workflow**. A payment task releases inventory and invoice tasks in parallel; email waits for both.
2. While a worker shows an active slot, click **Simulate Crash**. The worker performs `os._exit(137)` without cleanup. Its lease expires, another worker retries the task, and the recovery counter increments.
3. Click **Create failure demo**. The payment handler deliberately fails three attempts and enters the DLQ. Click **Retry from DLQ** to extend its retry budget and resume cancelled descendants.
4. Restore crashed workers with `docker compose start worker-1 worker-2 worker-3`.

Workers deliberately stay down after a chaos crash in the demo, making reassignment to another process visible. A deployment that should automatically replenish capacity can set worker restart policies to `unless-stopped`. Existing tasks still recover without a container restart.

**Correctness boundary:** computation and delivery are at least once. Accepted task results and the built-in SQL effect ledger commit once per task, atomically. The e-commerce demonstration records local ledger effects; it does not charge a payment provider, reserve real warehouse stock, or send email. External integrations must also use the stable task ID as the provider's idempotency key. Arbitrary external effects cannot be made exactly once by a lease alone.

## What is implemented

- DAG validation with cycle, unknown dependency, duplicate name, and duplicate edge rejection.
- Concurrent submission deduplication with a PostgreSQL unique key and canonical request fingerprint; mismatched key reuse returns HTTP 409.
- Redis Sorted Sets with an atomic Lua due-pop; workers do not poll PostgreSQL for new jobs.
- Transactional dispatch outbox, durable retries with exponential backoff and deterministic jitter, and reconciliation after Redis data loss or a pop-before-claim crash.
- Worker sessions, heartbeats, database-clock leases, monotonically increasing task fences, and automatic zombie-task recovery.
- Bounded retries, an inspectable DLQ, replay with a new retry budget, and dependency cancellation/restoration.
- SSE telemetry: fleet heartbeats, queue depth, recent transitions, rolling execution quantiles, throughput and recovery counts.
- Versioned SQL migrations, graceful shutdown, structured worker logs, readiness checks, bounded request bodies, optional bearer authentication and same-origin mutation checks.

The dashboard uses the MIT-licensed [Tabler](https://tabler.io/admin-template) 1.7.5 UI kit with a custom dark operations theme. Assets are vendored locally; attribution and provenance are in `THIRD_PARTY_NOTICES.txt` and `dashboard/vendor/tabler/`.

## System architecture

```mermaid
flowchart LR
    U[Dashboard / HTTP clients] -->|POST + Idempotency-Key| A[FastAPI]
    A -->|workflow + tasks + outbox, one transaction| P[(PostgreSQL)]
    A --> C[Coordinator]
    C -->|drain outbox / repair dispatch| R[(Redis Sorted Set)]
    R -->|atomic due-pop| W1[Worker 1]
    R -->|atomic due-pop| W2[Worker 2]
    R -->|atomic due-pop| W3[Worker 3]
    W1 & W2 & W3 -->|claim + fence + lease| P
    W1 & W2 & W3 -->|fenced result + unique ledger effect| P
    C -->|expired leases / retry / DLQ| P
    P --> T[Shared telemetry snapshot]
    T -->|SSE each second| U
```

```mermaid
sequenceDiagram
    participant W1 as Worker 1
    participant DB as PostgreSQL
    participant C as Coordinator
    participant R as Redis
    participant W2 as Worker 2
    W1->>DB: Claim task, fence=1, lease=now+5s
    W1->>DB: Renew lease while heartbeat remains healthy
    Note over W1: Hard process exit, no cleanup
    C->>DB: Find expired lease and lock workflow/task
    C->>DB: Record recovery, schedule backoff, insert outbox
    C->>R: Publish due dispatch
    W2->>R: Atomic pop
    W2->>DB: Claim task, fence=2
    W2->>DB: Commit result + unique effect + unlock children
    Note over W1,DB: A resumed stale worker's fence=1 completion is rejected
```

## Measured performance

These are **one actual run**, not an estimate or a capacity guarantee. The committed [raw report](benchmarks/results.json) contains all {summary["jobs_requested"]:,} per-job measurements and the failover audit. Measured at `{report["measured_at_utc"]}`.

{table}

**Environment:** {report["environment"]["label"]}. Python {report["environment"]["python"]}, {report["environment"]["logical_cpus"]} host logical CPUs, {report["environment"]["workers"]} worker processes, {report["environment"]["slots"]} total execution slots. Each job is one workflow with one {summary["handler_duration_ms"]} ms cooperative compute task and a real SQL ledger commit. Services were already running; there was no warm-up load.

Execution latency measures the database timestamp at claim through the timestamp immediately before the result transition. It includes handler and lock-wait time, but excludes queue wait and final commit I/O. End-to-end latency includes HTTP submission, queueing, execution, and the client's observation delay. The burst intentionally saturates the admission path; its end-to-end numbers are much larger than execution time. Throughput uses the whole load interval, including admission and terminal observation. Polling intervals are 250 ms for load completion and 50 ms for failover. Quantiles use nearest rank.

The crash measurement starts when the chaos HTTP request is sent and ends when a replacement claim is first observed. It includes heartbeat command pickup, the remaining lease, backoff, coordinator scheduling and polling. The default lease is 5 seconds, heartbeat 1 second, and coordinator interval 200 ms. One sample is not a recovery SLO.

Reproduce and regenerate the measured documentation:

```sh
python -m pip install -r requirements-dev.lock
python benchmarks/load_test.py --jobs 1000 --concurrency 1000
# Run tests with an isolated database before regenerating the evidence sections.
python -m pytest --junitxml=evidence/test-results.xml
python scripts/render_reports.py
```

The benchmark kills one worker. Restore it before another benchmark. The Docker stack has been checked through nginx on port 8081: the dashboard, live SSE, three workers and a four-task DAG all worked. The full test suite and benchmark were run in the native environment described above. [Verification details](evidence/VERIFICATION.md) record the scope of each check. GitHub Actions also builds and tests the container stack on Linux.

## Run without Docker

### Windows launcher with real Redis

On a Windows host with Python 3.12+, PostgreSQL 17+ and 7-Zip installed:

```powershell
python -m pip install -r requirements-dev.lock
python scripts/windows_demo.py
```

This tested launcher downloads QEMU and Alpine's Redis packages on its first run, builds a small Linux Redis VM, initializes an isolated PostgreSQL cluster, and starts the API and three workers. QEMU uses software emulation, so hardware virtualization is unnecessary. The QEMU installer is approximately 210 MB, plus Linux packages; extracted tools need roughly 1.3 GB. Runtime files and logs stay in the Git-ignored `.runtime/` directory. Subsequent starts reuse the cached tools and database.

The launcher prints the dashboard URL and chooses free ports if its preferred ports are occupied. Press Ctrl+C to stop its owned processes. The local PostgreSQL demo uses loopback-only trust authentication; this is a development convenience. Its SQL data persists across starts; Redis is ephemeral and pending dispatches are reconstructed from SQL. See [the Windows launcher smoke result](evidence/windows-launcher-smoke.json) for executed HTTP/SSE, DAG, DLQ and hard-crash verification.

### Existing native services

Install Python 3.12+, PostgreSQL 17+, and Redis 7.4+ using your platform's supported packages. Create the `chronos` and `chronos_test` databases with a role that owns their schemas. Then, from this repository:

```sh
python -m venv .venv
# macOS/Linux:
. .venv/bin/activate
# Windows PowerShell alternative: .venv\\Scripts\\Activate.ps1
python -m pip install -r requirements-dev.lock
cp .env.example .env
# Set CF_DATABASE_URL and CF_REDIS_URL in .env for your services.
python scripts/local.py
```

The native supervisor exposes the same dashboard at **[127.0.0.1:8000](http://127.0.0.1:8000)** and starts three independent worker processes. `python scripts/local.py --port 8100` handles a busy API port. It leaves a crashed worker down for observation; restart the supervisor to replenish the fleet. On Windows, `Copy-Item .env.example .env` is equivalent to the `cp` step.

## Tests and CI

```sh
# Isolated real services managed by Compose:
docker compose --profile test run --build --rm tests

# Native services: set these environment variables for an isolated test database.
export CF_TEST_DATABASE_URL=postgresql+asyncpg://chronos:chronos@127.0.0.1:5432/chronos_test
export CF_TEST_REDIS_URL=redis://127.0.0.1:6379/15
python -m pytest --junitxml=evidence/test-results.xml
ruff check .
ruff format --check .
```

On PowerShell use `$env:CF_TEST_DATABASE_URL='...'` and `$env:CF_TEST_REDIS_URL='...'`. Each integration test creates and drops its own random `test_...` schema and removes only its own Redis namespace. Tests never truncate shared application tables or flush a Redis database. Missing service configuration fails explicitly; integration tests are not silently skipped.

The suite exercises concurrent duplicate submission, atomic claims, competing completions, fan-out/fan-in, stale fences, lease expiry, non-resurrection, multiple coordinators, exponential retry budgets, real broker authentication failure, Redis queue loss, DLQ replay, validation, HTTP auth and request limits. Chaos tests launch real subprocesses, kill a task-owning worker with both OS kill and the HTTP chaos control, and assert that a different process completes exactly one durable effect. The JUnit evidence contains **{tests} passing tests**.

GitHub Actions runs lint, formatting, unit/integration/chaos tests against PostgreSQL and Redis on Python 3.12 and 3.13, checks JavaScript and Compose syntax, builds the runtime Docker image, and boots Compose for an HTTP/SSE/DLQ/chaos smoke test through nginx. The [first hosted run](https://github.com/Mukesh-edits/ChronosFlow/actions/runs/46581135759) passed all three jobs: Python 3.12, Python 3.13 and the Docker Compose smoke check.

## Architecture Decisions & Trade-offs

| Decision | Why it exists | Cost / boundary |
|---|---|---|
| PostgreSQL is authoritative | Submission deduplication, DAG transitions, effects and recovery share transactional state. | Database availability is required for new claims and completions. |
| Redis Sorted Sets | Due timestamps support delayed retries directly; Lua makes selection/removal atomic. Workers issue lightweight Redis polls instead of querying SQL for jobs. | A pop is not an acknowledgement. Durable reconciliation repairs the pop-before-SQL-claim gap. |
| Transactional outbox | Workflow admission or task completion cannot commit without also recording required dispatch. | A crash after Redis publication but before outbox deletion may duplicate delivery; SQL claim guards make it harmless. |
| Relative clock translation | PostgreSQL due times become relative Redis delays; leases use PostgreSQL time exclusively. | Large clock drift can delay dispatch; SQL still rejects premature claims, and reconciliation re-publishes pending work. |
| Leases plus fences | Recovery proceeds after expiry; the current fence and lease must match under a task row lock to commit. | A partitioned old worker may continue computing. Only its stale commit is rejected. External effects need provider idempotency. |
| Per-workflow row lock | Simultaneous branch completion cannot release a join twice. | Large, highly parallel DAGs serialize completion bookkeeping on one workflow row. |
| Unique key + fingerprint | Retrying a submission reuses the same workflow and task IDs. Reusing the key for changed input is rejected. | Different client keys are separate work, even if their business payloads happen to match. |
| SQL effect ledger | Result, effect and dependency release commit together; `effects.task_id` is unique. | No distributed transaction with a payment network. Pass task ID to its idempotency API and reconcile uncertain outcomes. |
| Bounded backoff + DLQ | Poison jobs and repeated crashes stop consuming unbounded attempts. | Operators must investigate before replay; replay extends the budget and preserves attempt/fence history. |
| Shared SSE snapshots | Browsers get worker state and bounded event history without a database poll per connected client. | This is a current-state feed with the latest 60 events, not a durable cursor-based event subscription. |

The coordinator intentionally polls PostgreSQL for the outbox, expired leases and reconciliation. The architectural benefit is eliminating per-worker SQL queue polling, not eliminating all SQL polling. Redis Streams are another valid choice when consumer-group acknowledgement and replay are the main primitives; a separate delayed-delivery mechanism would still be needed for retries. PostgreSQL [row locking and SKIP LOCKED](https://www.postgresql.org/docs/current/sql-select.html) supply the concurrency primitives, and Redis documents the alternative [Streams consumer-group model](https://redis.io/docs/latest/develop/data-types/streams/).

## Operations and deployment boundary

The default Compose configuration is a local demonstration: host ports bind to loopback, database/broker ports stay internal, chaos is explicitly enabled, and the sample database password is public. For an exposed deployment, supply a strong `POSTGRES_PASSWORD` and `CF_API_TOKEN`, disable `CF_ENABLE_CHAOS`, terminate TLS at an ingress, and use distinct least-privilege database roles after migrations. The dashboard's **API access** dialog keeps the token in page memory and sends it in an Authorization header, never a URL.

PostgreSQL persists its data volume; Redis uses AOF with `everysec`. Even complete Redis queue loss is recoverable from SQL pending tasks. Never remove the PostgreSQL volume to recover a queue. `docker compose down` preserves volumes. Back up PostgreSQL and test restoration; database HA, disaster recovery, quotas, tenancy/RBAC, event retention/partitioning and external-provider adapters are deployment work outside this reference implementation. The event log and idempotency keys are retained indefinitely; provision storage and define retention before operating at sustained volume.

New work requires both services. During a broker outage, committed outbox rows wait for retry. During a database outage, workers cannot renew leases or commit and recovery resumes when SQL is available. Reconciliation repairs up to 5,000 earliest pending tasks per pass; recovery processes up to 200 expired tasks per tick. These are bounded maintenance batches, not exactly timed recovery guarantees.

Configuration lives in [backend/config.py](backend/config.py); the invariants and commands are in [AGENTS.md](AGENTS.md). See [PORTFOLIO_KIT.md](PORTFOLIO_KIT.md) for resume bullets, a 45-second demo and ten interview answers. [FILE_TREE.txt](FILE_TREE.txt) lists the exact deliverable tree.
"""
    portfolio = f"""# ChronosFlow portfolio kit

Use these statements for work you can explain and demonstrate. These numbers are from the committed [actual benchmark](benchmarks/results.json), using {report["environment"]["workers"]} workers and {report["environment"]["slots"]} execution slots on a local Windows host with PostgreSQL and a Linux Redis VM. They are not production traffic or customer impact.

## Three STAR resume bullets

- **Built** a distributed DAG engine to make task execution survive process failure; implemented PostgreSQL-backed state, Redis dispatch, a transactional outbox and async workers, completing **{summary["completed"]:,} concurrently submitted jobs at {summary["throughput_jobs_per_second"]:.2f} jobs/sec with zero errors** in a measured local burst test.
- **Prevented duplicate durable effects under retries and crashes** by combining canonical idempotency fingerprints, unique SQL constraints, fenced leases and atomic result/effect commits; validated **zero duplicate ledger effects across {summary["completed"]:,} jobs** and **{tests} passing unit, integration and chaos tests**.
- **Made worker failover observable and testable** with a live SSE dashboard, hard-crash control, exponential retries and DLQ replay; measured **{failover["recovery_ms"]:.2f} ms replacement-worker recovery** and **{latency["p95"]:.2f} ms p95 / {latency["p99"]:.2f} ms p99 execution latency**, with the recovered task committed once.

Each bullet includes the situation/task, engineering action and measured result. Explain that execution latency excludes queueing; the burst's p95 end-to-end latency was **{e2e["p95"]:.2f} ms**. Do not present a local benchmark as a production SLO or claim arbitrary external effects execute exactly once.

## 45-second LinkedIn demo script

Before recording: run `docker compose up --build`, open localhost:8081, and restore any previously crashed workers. Keep three live workers visible. Run the failure demo beforehand if you want an immediately available DLQ item near the end of the video. The built-in handlers only write local ledger records.

| Time | On screen | Narration |
|---|---|---|
| 0–5 sec | Show dashboard and three online workers. | “I built ChronosFlow, a distributed task engine where failure recovery is visible.” |
| 5–10 sec | Click **Run demo workflow**; point at the DAG. | “A payment releases inventory and invoice in parallel. Email waits for both.” |
| 10–14 sec | On a worker with an active slot, click **Simulate Crash**. | “This hard-exits the worker process while it owns a task.” |
| 14–24 sec | Show offline heartbeat, recovered counter and the new task attempt. | “The lease expires. Another worker takes ownership with a new fencing token, and the old token cannot commit.” |
| 24–31 sec | Show the completed graph and event stream. | “The workflow finishes, with one committed ledger effect for each task.” |
| 31–38 sec | Show an existing DLQ item; click **Retry from DLQ**. | “Repeated failures exhaust a bounded retry budget. Replay resumes the dependent steps.” |
| 38–45 sec | Show the README benchmark table, including environment and both latency rows. | “I measured {summary["completed"]:,} jobs at {summary["throughput_jobs_per_second"]:.2f} jobs per second and {failover["recovery_ms"] / 1000:.2f}-second failover. The repository includes {tests} passing tests and the raw measurements.” |

Suggested caption: “Built ChronosFlow to study failure boundaries in distributed systems: DAG scheduling, transactional outbox, fenced leases, idempotent commits and live chaos observability. Includes reproducible local benchmarks and real process-kill tests.” Published: [GitHub repository](https://github.com/Mukesh-edits/ChronosFlow) · [LinkedIn announcement](https://www.linkedin.com/posts/mukesh-kumar-35b04b344_distributedsystems-python-backenddevelopment-share-7533501009877352448-xD4y/). The repository is pinned on the maintainer's GitHub profile and the announcement is featured on LinkedIn.

## Ten technical interview questions

**1. Does this guarantee exactly-once execution?**

No. A worker can compute and then die before committing, so computation is at least once. The accepted result and built-in SQL ledger effect are exactly once per task because the fence check, unique effect insert and state transition share a transaction. For external payment calls, use the task ID as the provider's idempotency key and reconcile uncertain responses.

**2. Why use Redis if PostgreSQL already stores all tasks?**

Redis makes due-job dispatch inexpensive and avoids every worker polling SQL for work. PostgreSQL retains authority for correctness. The extra operational dependency is justified here as a systems trade-off to study; a smaller workload could use a SQL queue alone. The coordinator still polls SQL for maintenance and outbox delivery.

**3. Why Sorted Sets instead of Streams?**

Sorted Sets naturally encode retry deadlines, and a Lua script atomically removes one due member. Streams offer pending lists, acknowledgements and consumer groups, but delayed retries require another scheduling mechanism. Here the SQL outbox, task leases and reconciliation cover durability around the Redis pop.

**4. What if the process crashes between PostgreSQL commit and Redis publication?**

The task and its outbox record commit together. The coordinator publishes later. If publication succeeds but deleting the outbox record fails, delivery repeats; the SQL claim/state guard prevents a second accepted attempt. If a worker pops and dies before SQL claim, reconciliation republishes the still-pending task.

**5. How do leases prevent split brain?**

They do not prevent two machines from computing simultaneously after a partition. They bound ownership, and monotonically increasing fences prevent the stale attempt from committing. Completion locks the task and verifies running state, session, fence and unexpired database-clock lease. External systems must enforce idempotency or a fence too.

**6. Why lock the workflow row when branches finish?**

The lock serializes dependency checks and join release. Otherwise, two completing parents could independently enqueue the same child or miss a transition. Independent workflows remain concurrent. A very large DAG can contend on its workflow row; conditional per-node counters would be a possible next design.

**7. How do you handle clocks and late heartbeats?**

PostgreSQL is the authority for leases. The broker translates due times into relative delays on Redis's clock. Heartbeats lock available task rows without waiting, then read fresh database time; they skip locked or expired tasks. Recovery and completion recheck ownership after acquiring locks.

**8. What makes the chaos test convincing?**

It launches separate OS processes, waits until the victim owns a real task, and kills that process rather than just changing a status. A different process claims a higher fence and finishes. Assertions check one recovery, one success event and one SQL effect. A second path exercises the real chaos endpoint's `os._exit(137)`.

**9. What do your performance numbers actually measure?**

{summary["completed"]:,} one-task workflows were submitted with concurrency {summary["concurrency"]:,}; each handler had a {summary["handler_duration_ms"]} ms cooperative delay. Completion throughput was {summary["throughput_jobs_per_second"]:.2f}/sec. Execution p95 was {latency["p95"]:.2f} ms, while p95 end-to-end was {e2e["p95"]:.2f} ms because the burst queued and contended during admission. Failover was one {failover["recovery_ms"]:.2f} ms sample, including request pickup, lease expiry, backoff and observation. Redis ran under QEMU, so these numbers should not be generalized to native Linux or production hardware.

**10. What would you change before deploying this for a company?**

Define the workload and SLO, profile admission/SQL contention, and capacity-test native Linux with persistence enabled. Add business-specific provider adapters, tenant isolation and authorization, quotas, database HA and backups, retention/partitioning, secret rotation and alerting. Disable public chaos access and terminate TLS. Run the provided Compose build/smoke workflow on the target host. The Docker stack passed a live dashboard/DAG check; the full test suite and benchmark evidence were collected in the documented native environment.

## Measured evidence for interviews

{table}

Source: [benchmarks/results.json](benchmarks/results.json), [JUnit results](evidence/test-results.xml), and [verification notes](evidence/VERIFICATION.md). The Docker stack was started by the user and verified through its live dashboard; the full suite and benchmark remain native-run evidence. The [hosted CI run](https://github.com/Mukesh-edits/ChronosFlow/actions/runs/46581135759) passed the Python 3.12/3.13 test matrix and the Docker Compose smoke job.
"""
    (ROOT / "README.md").write_text(readme, encoding="utf-8")
    (ROOT / "PORTFOLIO_KIT.md").write_text(portfolio, encoding="utf-8")
    print(
        f"Rendered README and portfolio from {summary['completed']} measured jobs and {tests} tests"
    )


if __name__ == "__main__":
    main()
