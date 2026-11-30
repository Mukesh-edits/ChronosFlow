"""Exercise the deployed HTTP/SSE API, including a real worker crash."""

import argparse
import asyncio
import json
import os
from uuid import uuid4

import httpx


async def main(url):
    token = os.environ.get("CF_API_TOKEN")
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    async with httpx.AsyncClient(base_url=url, headers=headers, timeout=30) as client:

        async def api(method, path, **kwargs):
            response = await client.request(method, path, **kwargs)
            response.raise_for_status()
            return response.json()

        async def wait_workflow(workflow_id, desired):
            async with asyncio.timeout(60):
                while True:
                    data = await api("GET", f"/api/workflows/{workflow_id}")
                    if data["status"] == desired:
                        return data
                    await asyncio.sleep(0.1)

        await api("GET", "/health/ready")
        async with client.stream("GET", "/api/events") as stream:
            stream.raise_for_status()
            assert stream.headers["content-type"].startswith("text/event-stream")
            async for line in stream.aiter_lines():
                if line.startswith("data: "):
                    frame = json.loads(line[6:])
                    assert len([w for w in frame["workers"] if w["status"] == "online"]) >= 2
                    break

        demo = await api("POST", "/api/demo")
        success = await wait_workflow(demo["id"], "succeeded")
        assert len(success["tasks"]) == 4
        by_name = {t["name"]: t for t in success["tasks"]}
        assert by_name["reserve_inventory"]["started_at"] >= by_name["charge_card"]["finished_at"]
        assert by_name["send_email"]["started_at"] >= max(
            by_name["reserve_inventory"]["finished_at"], by_name["generate_invoice"]["finished_at"]
        )

        failing = await api(
            "POST",
            "/api/workflows",
            headers={"Idempotency-Key": str(uuid4())},
            json={
                "name": "HTTP smoke DLQ",
                "tasks": [
                    {
                        "name": "fails_twice",
                        "duration_ms": 10,
                        "fail_until_attempt": 2,
                        "max_attempts": 2,
                    },
                    {"name": "dependent", "depends_on": ["fails_twice"], "duration_ms": 10},
                ],
            },
        )
        failure = await wait_workflow(failing["id"], "failed")
        dead = next(t for t in failure["tasks"] if t["status"] == "dead")
        assert dead["attempt"] == 2
        await api("POST", f"/api/dlq/{dead['id']}/retry")
        await wait_workflow(failing["id"], "succeeded")

        crash_run = await api(
            "POST",
            "/api/workflows",
            headers={"Idempotency-Key": str(uuid4())},
            json={
                "name": "HTTP smoke crash",
                "tasks": [{"name": "survive_crash", "duration_ms": 2500}],
            },
        )
        async with asyncio.timeout(20):
            while True:
                data = await api("GET", f"/api/workflows/{crash_run['id']}")
                owned = data["tasks"][0]
                if owned["status"] == "running":
                    break
                await asyncio.sleep(0.05)
        victim = owned["worker_id"]
        await api("POST", f"/api/chaos/kill-worker/{victim}")
        recovered = await wait_workflow(crash_run["id"], "succeeded")
        task = recovered["tasks"][0]
        assert task["attempt"] == 2 and task["worker_id"] != victim
        audit = await api("POST", "/api/workflow-status", json={"ids": [crash_run["id"]]})
        assert audit[0]["committed_effects"] == 1
        result = {
            "status": "passed",
            "sse": True,
            "dag": True,
            "dlq_replay": True,
            "chaos": True,
            "crashed_worker": victim,
            "recovery_worker": task["worker_id"],
            "effects": 1,
        }
        print(json.dumps(result, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:8000")
    args = parser.parse_args()
    asyncio.run(main(args.url))
