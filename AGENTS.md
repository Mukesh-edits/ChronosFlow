# ChronosFlow engineering guide

## Architecture
- Python 3.12+ FastAPI API and independent asyncio workers; PostgreSQL is authoritative.
- Redis Sorted Sets dispatch due tasks. A transactional outbox and periodic reconciliation repair lost dispatches.
- Each task attempt has a monotonically increasing fence and a database-clock lease. Lock workflow rows before changing task state; serialize DAG joins on the workflow row.
- Computation is at least once. Task results and built-in ledger effects commit once in a single PostgreSQL transaction. External providers must accept the stable task ID as an idempotency key.
- Dashboard is buildless, same-origin HTML/CSS/JavaScript; telemetry is Server-Sent Events.

## Commands
- `docker compose up --build`: PostgreSQL, Redis, API, three workers and nginx dashboard.
- `python scripts/local.py`: native services must already be available; supervise API and three workers.
- `python scripts/windows_demo.py`: initialize isolated PostgreSQL and emulated Linux Redis, then supervise the API and three workers on Windows.
- `python -m pytest`: unit + real PostgreSQL/Redis integration + subprocess chaos tests. Set `CF_TEST_DATABASE_URL` to an isolated database and `CF_TEST_REDIS_URL` to an isolated Redis DB.
- `ruff check .` and `ruff format --check .`: lint and formatting.
- `python benchmarks/load_test.py --jobs 1000 --concurrency 1000`: real HTTP benchmark.

## Standards
- No fake backends, silent exception swallowing, hardcoded benchmark outcomes, or external side effects before a fenced commit.
- Use typed input schemas, bounded input sizes, UTC database time, structured logging and explicit timeouts.
- Write behavior-level tests for concurrency, failure and recovery. Never truncate or flush a user's database in tests.
- Keep dependency pins reproducible. Update README and portfolio metrics from the committed benchmark JSON only.
- Chaos is opt-in in the application; the local Compose demonstration explicitly enables it. No Docker socket is mounted.
- Run relevant tests after changes. Keep secrets, virtual environments and runtime databases out of Git.
