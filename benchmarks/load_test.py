"""Real HTTP load and worker-failover benchmark. Requires a running ChronosFlow cluster."""

import argparse
import asyncio
import json
import math
import os
import platform
import time
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

import httpx


def percentiles(values):
    ordered = sorted(values)
    if not ordered:
        return {"p50": None, "p95": None, "p99": None}
    return {
        f"p{p}": round(ordered[max(0, math.ceil(p / 100 * len(ordered)) - 1)], 2)
        for p in [50, 95, 99]
    }


async def request(client, method, path, **kwargs):
    response = await client.request(method, path, **kwargs)
    response.raise_for_status()
    return response.json()


async def measure_failover(client):
    spec = {
        "name": "Benchmark worker failover",
        "tasks": [
            {"name": "recover_me", "handler": "charge_card", "duration_ms": 2500, "max_attempts": 5}
        ],
    }
    run = await request(
        client,
        "POST",
        "/api/workflows",
        json=spec,
        headers={"Idempotency-Key": f"failover-{uuid4()}"},
    )
    workflow_id = run["id"]
    deadline = time.perf_counter() + 60
    while time.perf_counter() < deadline:
        task = (await request(client, "GET", f"/api/workflows/{workflow_id}"))["tasks"][0]
        if task["status"] == "running":
            break
        await asyncio.sleep(0.05)
    else:
        raise RuntimeError("failover task was not claimed")
    victim = task["worker_id"]
    requested_at = time.perf_counter()
    await request(client, "POST", f"/api/chaos/kill-worker/{victim}")
    reclaimed_at, replacement = None, None
    while time.perf_counter() < deadline:
        workflow = await request(client, "GET", f"/api/workflows/{workflow_id}")
        task = workflow["tasks"][0]
        if task["attempt"] >= 2 and task["worker_id"] != victim and reclaimed_at is None:
            reclaimed_at, replacement = time.perf_counter(), task["worker_id"]
        if workflow["status"] == "succeeded":
            break
        if workflow["status"] == "failed":
            raise RuntimeError("failover task exhausted its retry budget")
        await asyncio.sleep(0.05)
    else:
        raise RuntimeError("failover did not complete within 60 seconds")
    audit = (await request(client, "POST", "/api/workflow-status", json={"ids": [workflow_id]}))[0]
    if reclaimed_at is None or audit["committed_effects"] != 1:
        raise RuntimeError(
            "failover did not transfer ownership and commit exactly one ledger effect"
        )
    return {
        "recovery_ms": round((reclaimed_at - requested_at) * 1000, 2),
        "completion_after_kill_ms": round((time.perf_counter() - requested_at) * 1000, 2),
        "victim": victim,
        "replacement": replacement,
        "attempts": task["attempt"],
        "committed_effects": audit["committed_effects"],
        "workflow_id": workflow_id,
        "definition": "Chaos request start to first observed replacement claim; 50ms polling",
    }


async def benchmark(args):
    headers = {"Authorization": f"Bearer {args.token}"} if args.token else {}
    async with httpx.AsyncClient(
        base_url=args.url,
        headers=headers,
        timeout=httpx.Timeout(180, connect=30),
        limits=httpx.Limits(
            max_connections=args.concurrency + 10,
            max_keepalive_connections=min(100, args.concurrency),
        ),
    ) as client:
        await request(client, "GET", "/health/ready")
        initial = await request(client, "GET", "/api/snapshot")
        workers = [w for w in initial["workers"] if w["status"] == "online"]
        if len(workers) < 2:
            raise RuntimeError("At least two live workers are required for load and failover")
        if not initial["chaos_enabled"]:
            raise RuntimeError("Enable CF_ENABLE_CHAOS for the failover measurement")
        pending, results, errors = {}, [], []
        sem = asyncio.Semaphore(args.concurrency)
        submission_done = asyncio.Event()
        batch_id = str(uuid4())
        begin = time.perf_counter()

        async def submit(index):
            async with sem:
                started = time.perf_counter()
                try:
                    workflow = await request(
                        client,
                        "POST",
                        "/api/workflows",
                        json={
                            "name": f"Load {batch_id[:8]} / {index}",
                            "tasks": [
                                {
                                    "name": "compute",
                                    "duration_ms": args.duration_ms,
                                    "payload": {"index": index, "batch": batch_id},
                                }
                            ],
                        },
                        headers={"Idempotency-Key": f"{batch_id}-{index}"},
                    )
                    pending[workflow["id"]] = {
                        "id": workflow["id"],
                        "started": started,
                        "submit_ms": (time.perf_counter() - started) * 1000,
                    }
                except Exception as exc:
                    errors.append({"index": index, "error": str(exc)})

        async def submissions():
            try:
                await asyncio.gather(*(submit(i) for i in range(args.jobs)))
            finally:
                submission_done.set()

        async def collect():
            deadline = begin + args.timeout
            last_report = begin
            while not submission_done.is_set() or pending:
                if time.perf_counter() > deadline:
                    raise RuntimeError(
                        f"benchmark deadline exceeded with {len(pending)} unfinished"
                    )
                ids = list(pending)
                for start in range(0, len(ids), 1000):
                    rows = await request(
                        client,
                        "POST",
                        "/api/workflow-status",
                        json={"ids": ids[start : start + 1000]},
                    )
                    observed_at = time.perf_counter()
                    for row in rows:
                        if row["status"] in {"succeeded", "failed"}:
                            item = pending.pop(row["id"])
                            item["e2e_ms"] = (observed_at - item.pop("started")) * 1000
                            item.update(
                                status=row["status"],
                                execution_ms=row["sum_task_execution_ms"],
                                effects=row["committed_effects"],
                                attempt=row["max_attempt"],
                            )
                            results.append(item)
                if time.perf_counter() - last_report >= 5:
                    print(
                        f"Completed {len(results)}/{args.jobs}; pending {len(pending)}; "
                        f"submission errors {len(errors)}",
                        flush=True,
                    )
                    last_report = time.perf_counter()
                await asyncio.sleep(0.25)

        async with asyncio.TaskGroup() as group:
            group.create_task(submissions())
            group.create_task(collect())
        elapsed = time.perf_counter() - begin
        success = [r for r in results if r["status"] == "succeeded"]
        summary = {
            "jobs_requested": args.jobs,
            "concurrency": args.concurrency,
            "handler_duration_ms": args.duration_ms,
            "completed": len(success),
            "errors": len(errors) + len(results) - len(success),
            "elapsed_seconds": round(elapsed, 3),
            "throughput_jobs_per_second": round(len(success) / elapsed, 2),
            "execution_latency_ms": percentiles([r["execution_ms"] for r in success]),
            "end_to_end_latency_ms": percentiles([r["e2e_ms"] for r in success]),
            "submission_latency_ms": percentiles([r["submit_ms"] for r in success]),
            "duplicate_effects": sum(max(0, r["effects"] - 1) for r in results),
            "missing_effects": sum(r["effects"] != 1 for r in success),
            "retried_jobs": sum(r["attempt"] > 1 for r in results),
        }
        report = {
            "measured_at_utc": datetime.now(UTC).isoformat(),
            "batch_id": batch_id,
            "environment": {
                "label": args.environment_label,
                "os": platform.platform(),
                "python": platform.python_version(),
                "logical_cpus": os.cpu_count(),
                "workers": len(workers),
                "slots": sum(w["concurrency"] for w in workers),
            },
            "methodology": {
                "load": "One single-task workflow per job; concurrent HTTP submission burst",
                "execution": (
                    "PostgreSQL claim-to-result-transition timestamps; "
                    "excludes queue wait and final commit I/O"
                ),
                "end_to_end": "Client submission start to observed terminal state; 250ms polling",
                "percentiles": "Nearest rank",
                "warmup": "None; services already started",
            },
            "summary": summary,
            "samples": results,
            "submission_errors": errors,
        }
        if summary["errors"] or summary["missing_effects"] or summary["duplicate_effects"]:
            args.output.parent.mkdir(parents=True, exist_ok=True)
            args.output.write_text(json.dumps(report, indent=2), encoding="utf-8")
            raise RuntimeError("load failed; detailed measurements saved")
        print("Load complete. Measuring real worker crash recovery…", flush=True)
        report["failover"] = await measure_failover(client)
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(report, indent=2), encoding="utf-8")
        print(json.dumps({"summary": summary, "failover": report["failover"]}, indent=2))
        return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:8000")
    parser.add_argument("--jobs", type=int, default=1000)
    parser.add_argument("--concurrency", type=int, default=1000)
    parser.add_argument("--duration-ms", type=int, default=20)
    parser.add_argument("--timeout", type=float, default=300)
    parser.add_argument("--token", default=os.environ.get("CF_API_TOKEN", ""))
    parser.add_argument("--environment-label", default="User-supplied local cluster")
    parser.add_argument("--output", type=Path, default=Path("benchmarks/results.json"))
    args = parser.parse_args()
    if not 1 <= args.concurrency <= 5000 or args.jobs < 1 or not 0 <= args.duration_ms <= 60000:
        parser.error("jobs >= 1, concurrency 1..5000, and duration-ms 0..60000 are required")
    asyncio.run(benchmark(args))


if __name__ == "__main__":
    main()
