import hashlib
import json
from collections import deque
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, model_validator

Handler = Literal["compute", "charge_card", "reserve_inventory", "generate_invoice", "send_email"]


class WorkflowBatch(BaseModel):
    ids: list[UUID] = Field(min_length=1, max_length=1000)


class TaskSpec(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: str = Field(min_length=1, max_length=80, pattern=r"^[a-zA-Z0-9_-]+$")
    handler: Handler = "compute"
    depends_on: list[str] = Field(default_factory=list, max_length=100)
    duration_ms: int = Field(default=100, ge=0, le=60000)
    fail_until_attempt: int = Field(default=0, ge=0, le=10)
    max_attempts: int = Field(default=3, ge=1, le=10)
    payload: dict = Field(default_factory=dict)

    @model_validator(mode="after")
    def bounded_payload(self):
        if len(json.dumps(self.payload, allow_nan=False).encode()) > 16384:
            raise ValueError("payload exceeds 16 KiB")
        if len(set(self.depends_on)) != len(self.depends_on):
            raise ValueError("duplicate dependencies")
        return self


class WorkflowSpec(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: str = Field(default="Workflow", min_length=1, max_length=120)
    tasks: list[TaskSpec] = Field(min_length=1, max_length=100)

    @model_validator(mode="after")
    def valid_dag(self):
        names = {t.name for t in self.tasks}
        if len(names) != len(self.tasks):
            raise ValueError("task names must be unique")
        degrees = {t.name: len(t.depends_on) for t in self.tasks}
        children: dict[str, list[str]] = {n: [] for n in names}
        for task in self.tasks:
            for parent in task.depends_on:
                if parent not in names:
                    raise ValueError(f"unknown dependency: {parent}")
                children[parent].append(task.name)
        ready = deque(n for n, degree in degrees.items() if not degree)
        visited = 0
        while ready:
            visited += 1
            for child in children[ready.popleft()]:
                degrees[child] -= 1
                if not degrees[child]:
                    ready.append(child)
        if visited != len(names):
            raise ValueError("workflow contains a dependency cycle")
        return self

    def fingerprint(self) -> str:
        canonical = self.model_dump()
        canonical["tasks"] = sorted(canonical["tasks"], key=lambda t: t["name"])
        for task in canonical["tasks"]:
            task["depends_on"].sort()
        return hashlib.sha256(
            json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()


def demo_workflow(failing: bool = False) -> WorkflowSpec:
    return WorkflowSpec(
        name="E-commerce order pipeline" if not failing else "Payment failure investigation",
        tasks=[
            TaskSpec(
                name="charge_card",
                handler="charge_card",
                duration_ms=3500,
                fail_until_attempt=3 if failing else 0,
                payload={"order_id": "DEMO-2026", "amount_cents": 12900, "currency": "INR"},
            ),
            TaskSpec(
                name="reserve_inventory",
                handler="reserve_inventory",
                depends_on=["charge_card"],
                duration_ms=4000,
                payload={"sku": "CF-HOODIE"},
            ),
            TaskSpec(
                name="generate_invoice",
                handler="generate_invoice",
                depends_on=["charge_card"],
                duration_ms=3000,
            ),
            TaskSpec(
                name="send_email",
                handler="send_email",
                depends_on=["reserve_inventory", "generate_invoice"],
                duration_ms=2000,
            ),
        ],
    )
