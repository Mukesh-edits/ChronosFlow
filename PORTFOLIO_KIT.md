# ChronosFlow portfolio kit

Use these statements for work you can explain and demonstrate. These numbers are from the committed [actual benchmark](benchmarks/results.json), using 3 workers and 12 execution slots on a local Windows host with PostgreSQL and a Linux Redis VM. They are not production traffic or customer impact.

## Three STAR resume bullets

- **Built** a distributed DAG engine to make task execution survive process failure; implemented PostgreSQL-backed state, Redis dispatch, a transactional outbox and async workers, completing **1,000 concurrently submitted jobs at 30.03 jobs/sec with zero errors** in a measured local burst test.
- **Prevented duplicate durable effects under retries and crashes** by combining canonical idempotency fingerprints, unique SQL constraints, fenced leases and atomic result/effect commits; validated **zero duplicate ledger effects across 1,000 jobs** and **57 passing unit, integration and chaos tests**.
- **Made worker failover observable and testable** with a live SSE dashboard, hard-crash control, exponential retries and DLQ replay; measured **5519.47 ms replacement-worker recovery** and **103.72 ms p95 / 132.47 ms p99 execution latency**, with the recovered task committed once.

Each bullet includes the situation/task, engineering action and measured result. Explain that execution latency excludes queueing; the burst's p95 end-to-end latency was **32238.65 ms**. Do not present a local benchmark as a production SLO or claim arbitrary external effects execute exactly once.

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
| 38–45 sec | Show the README benchmark table, including environment and both latency rows. | “I measured 1,000 jobs at 30.03 jobs per second and 5.52-second failover. The repository includes 57 passing tests and the raw measurements.” |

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

1,000 one-task workflows were submitted with concurrency 1,000; each handler had a 20 ms cooperative delay. Completion throughput was 30.03/sec. Execution p95 was 103.72 ms, while p95 end-to-end was 32238.65 ms because the burst queued and contended during admission. Failover was one 5519.47 ms sample, including request pickup, lease expiry, backoff and observation. Redis ran under QEMU, so these numbers should not be generalized to native Linux or production hardware.

**10. What would you change before deploying this for a company?**

Define the workload and SLO, profile admission/SQL contention, and capacity-test native Linux with persistence enabled. Add business-specific provider adapters, tenant isolation and authorization, quotas, database HA and backups, retention/partitioning, secret rotation and alerting. Disable public chaos access and terminate TLS. Run the provided Compose build/smoke workflow on the target host. The Docker stack passed a live dashboard/DAG check; the full test suite and benchmark evidence were collected in the documented native environment.

## Measured evidence for interviews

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

Source: [benchmarks/results.json](benchmarks/results.json), [JUnit results](evidence/test-results.xml), and [verification notes](evidence/VERIFICATION.md). The Docker stack was started by the user and verified through its live dashboard; the full suite and benchmark remain native-run evidence. The [hosted CI run](https://github.com/Mukesh-edits/ChronosFlow/actions/runs/46581135759) passed the Python 3.12/3.13 test matrix and the Docker Compose smoke job.
