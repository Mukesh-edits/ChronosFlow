import asyncio
import hashlib
import json

from backend.engine import Claim


async def execute(claim: Claim) -> dict:
    """Compute a result; only Engine.finish may commit its durable business effect.

    Demo handlers record a payment, reservation, invoice or email in the SQL ledger.
    They do not contact a payment network or send external email.
    """
    await asyncio.sleep(claim.spec["duration_ms"] / 1000)
    if claim.attempt <= claim.spec["fail_until_attempt"]:
        raise RuntimeError(f"injected handler failure on attempt {claim.attempt}")
    payload = claim.spec["payload"]
    digest = hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()
    return {
        "idempotency_key": claim.task_id,
        "handler": claim.handler,
        "reference": f"{claim.handler}-{claim.task_id[:8]}",
        "payload_sha256": digest,
        "payload": payload,
    }
