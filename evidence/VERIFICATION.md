# Verification record

Verification was performed on 1 December 2026 in Asia/Kolkata (30 November UTC), using the source delivered in this repository.

## Executed successfully

- **57 automated tests passed, zero failures/errors/skips**, in the final full run. The machine-readable result is [test-results.xml](test-results.xml).
- Unit checks cover DAG topology, request bounds, canonical fingerprints, jitter/backoff and safe configuration.
- Integration checks use **real PostgreSQL 17.11 and Redis 8.0.4**. Every test owns a separate PostgreSQL schema and Redis key prefix. No SQLite or fake Redis substitutes were used.
- Chaos tests launch real Python worker subprocesses and exercise both direct process kill and API-triggered `os._exit(137)`. They verify a different worker, a higher fence, one recovery, one success event and one committed effect.
- Additional regressions cover broker authentication failure and outbox rollback, a lost Redis queue, pop-before-claim loss, multiple coordinators, clock-domain translation and heartbeat behavior under a held task lock.
- The final 1,000-job / 1,000-concurrent-submission benchmark used three worker processes and twelve execution slots. All jobs completed with zero duplicate or missing effects; [results.json](../benchmarks/results.json) contains the final code's measurements, environment, definitions and every sample. README and portfolio tables are generated from this report.
- HTTP/SSE smoke verification is recorded separately in [http-smoke.json](http-smoke.json). It exercises a real TCP listener, DAG ordering, exhausted retries, DLQ replay and worker crash/reassignment through the API.
- The Windows fallback launcher started a fresh isolated PostgreSQL cluster, real Redis under QEMU, the API and three workers. Its separate [Windows launcher smoke result](windows-launcher-smoke.json) passed the same HTTP/SSE, DAG, DLQ and process-crash checks. Startup selected alternate database/broker ports when the initial test services occupied the preferred ports.
- The delivered Redis image builder was also run without a prebuilt image, using cached upstream packages. The resulting initramfs booted successfully and answered a real Redis PING; the server reported version 8.0.4.
- Browser verification exercised the real dashboard: Run demo workflow, Simulate Crash on a busy worker, failure demo and Retry from DLQ. Live telemetry updated correctly. The desktop layout and 390-pixel mobile viewport were inspected; the mobile document did not overflow its viewport. No browser console errors or warnings were observed during the checked session.
- `ruff check .`, `ruff format --check .`, `node --check dashboard/app.js` and `docker compose config --quiet` passed.
- Every pinned runtime dependency was successfully resolved and downloaded as a Linux x86-64 / CPython 3.13 wheel. Runtime dependencies also installed and ran on native CPython 3.13.5.

## Coverage interpretation

The final pytest run reported 82% aggregate backend statement coverage and 99% for the core engine. That report measures the pytest process; worker, handler and logging modules execute in separately launched subprocesses and are not instrumented by the parent coverage collector. Their zero parent-process coverage does not mean the subprocess chaos/retry tests were skipped. The JUnit assertions and HTTP smoke test are the evidence for their behavior.

## Runtime environment

- Windows 11 host, 8 logical CPUs, Python 3.13.5.
- PostgreSQL 17.11 native Windows process, isolated task-owned data directory, 100 maximum connections and 128 MiB shared buffers; normal PostgreSQL durability settings retained.
- Redis 8.0.4 from Alpine 3.22 packages, running under QEMU TCG with 2 virtual CPUs and 384 MiB RAM. The VM used an isolated in-memory filesystem and host-loopback port forwarding. Redis persistence was disabled for this test runtime; the shipped Compose configuration enables AOF.
- API and three independent worker processes ran natively. API and test data used different databases; test schemas were removed after each test.
- The final benchmark retained existing application data from prior verification. A live dashboard was connected. This is one local measurement, not a repeated statistical capacity study or a production SLO.

Native Windows Redis builds were incompatible with the sandbox's process restrictions. The Linux Redis VM provided an actual Redis service without changing the application to use a mock backend. The user subsequently updated and restarted Docker Desktop; Docker CLI 29.10.1 was detected, but access to both configured Engine named pipes was denied by the sandbox. The permission tool could not represent a named-pipe path, so no pipe-access grant was available.

## Docker and UI follow-up

The user subsequently ran `START_DOCKER.cmd` directly on the host. Port 8080 was occupied by Jenkins, so ChronosFlow's default dashboard port was moved to 8081. The API also mounts the dashboard source read-only, so subsequent UI edits appear without rebuilding the application image.

The user-started stack was verified through nginx at `http://127.0.0.1:8081/`: Tabler assets loaded, live SSE showed three online workers, and a browser-submitted e-commerce DAG completed all four tasks. Desktop layout, a 390-pixel viewport and the API access dialog were checked. The mobile document width was 375 pixels, with 16-pixel body text and no horizontal page overflow. No console errors or warnings were observed. Details are recorded in [ui-verification.json](ui-verification.json).

The agent's Docker CLI still receives named-pipe permission denied. The host-side build was initiated by the user; build logs were not collected. The complete 57-test suite, DLQ/chaos smoke tests and 1,000-job benchmark above were run in the native environment, not repeated in containers for this UI-only update. Only one normal demo workflow was submitted during this follow-up.

The provided GitHub Actions pipeline includes a Compose build/boot and HTTP/SSE/DLQ/chaos smoke job through nginx on port 8081. The [hosted run](https://github.com/Mukesh-edits/ChronosFlow/actions/runs/46581135759) passed on 1 December 2026 for commit `de5c2baffaf5be7757ba86caf5a386338ceb2d46`: both Python 3.12/3.13 verification jobs and the Docker Compose smoke job succeeded. Total duration was 1 minute 26 seconds. This adds Linux/container verification to the earlier native measurements; the 1,000-job benchmark was not repeated.

The public repository is [Mukesh-edits/ChronosFlow](https://github.com/Mukesh-edits/ChronosFlow). Publication progress is recorded in [release-audit.json](release-audit.json). No public application deployment was created. Database HA, provider-side payment idempotency and long-duration production reliability are outside the verified claims.

## Recheck commands

```sh
ruff check .
ruff format --check .
node --check dashboard/app.js
docker compose config --quiet
docker compose up --build --wait --wait-timeout 180
python scripts/smoke.py --url http://127.0.0.1:8081
docker compose start worker-1 worker-2 worker-3
docker compose --profile test run --build --rm tests
python benchmarks/load_test.py --jobs 1000 --concurrency 1000
```

Smoke and load commands intentionally kill a worker. Restore the fleet between runs. To regenerate documentation, first create a host-side JUnit report with the native `CF_TEST_DATABASE_URL` / `CF_TEST_REDIS_URL` settings, then run `python scripts/render_reports.py`. It refuses to publish success text when recorded tests or benchmark checks failed.

## Publication screenshot check

On 1 December 2026, the Docker dashboard on port 8081 showed three online workers and completed a fresh four-task workflow (`7af4e19c-882b`). Screenshots in `docs/screenshots/` show the real running application. No benchmark or full local test suite was repeated for this documentation update.

## Published portfolio

- [Repository](https://github.com/Mukesh-edits/ChronosFlow), public under Mukesh-edits and pinned on the GitHub profile.
- [LinkedIn announcement](https://www.linkedin.com/posts/mukesh-kumar-35b04b344_distributedsystems-python-backenddevelopment-share-7533501009877352448-xD4y/), published with the dashboard image and featured on the profile.
- Partner credit links to Monish-kumar-G-21. The collaborator invitation was sent and awaits acceptance.
