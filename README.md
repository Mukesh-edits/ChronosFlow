# ChronosFlow

**A distributed workflow engine that makes failure visible and recovery measurable.** ChronosFlow runs dependency-aware tasks across independent workers, survives hard process crashes through fenced leases, and exposes every recovery in a live control plane.

![Python](https://img.shields.io/badge/Python-3.12%2B-3776AB?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/API-FastAPI-009688?logo=fastapi&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/State-PostgreSQL-4169E1?logo=postgresql&logoColor=white)
![Redis](https://img.shields.io/badge/Dispatch-Redis-DC382D?logo=redis&logoColor=white)
![Tests](https://img.shields.io/badge/tests-57%20passed-2ea44f)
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

These are **one actual run**, not an estimate or a capacity guarantee. The committed [raw report](benchmarks/results.json) contains all 1,000 per-job measurements and the failover audit. Measured at `2026-11-30T18:59:21.386582+00:00`.

| Measured quantity | Result |
|---|---:|
| Submitted jobs / concurrent submissions | 1,000 / 1,000 |
| Successful jobs / errors | 1,000 / 0 |
| Completion throughput | **30.03 jobs/sec** |
| Total load interval | 33.297 sec |
| Execution latency p50 / p95 / p99 | **48.89 / 103.72 / 132.47 ms** |
| End-to-end latency p50 / p95 / p99 | 30832.35 / 32238.65 / 32573.54 ms |
| Worker failover recovery | **5519.47 ms** |
| Completion after crash request | 8046.06 ms |
| Duplicate / missing durable effects | **0 / 0** |
| Automated tests | **57 passed; 0 failures** |

**Environment:** Windows 11; PostgreSQL 17.11 native; Redis 8.0.4 on Alpine 3.22 in QEMU TCG, 2 vCPU/384 MiB; Python workers native; persistence disabled on test Redis; existing data retained. Python 3.13.5, 8 host logical CPUs, 3 worker processes, 12 total execution slots. Each job is one workflow with one 20 ms cooperative compute task and a real SQL ledger commit. Services were already running; there was no warm-up load.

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
# Windows PowerShell alternative: .venv\Scripts\Activate.ps1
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

The suite exercises concurrent duplicate submission, atomic claims, competing completions, fan-out/fan-in, stale fences, lease expiry, non-resurrection, multiple coordinators, exponential retry budgets, real broker authentication failure, Redis queue loss, DLQ replay, validation, HTTP auth and request limits. Chaos tests launch real subprocesses, kill a task-owning worker with both OS kill and the HTTP chaos control, and assert that a different process completes exactly one durable effect. The JUnit evidence contains **57 passing tests**.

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
