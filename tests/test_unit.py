import pytest
from pydantic import ValidationError

from backend.config import Settings
from backend.engine import retry_delay
from backend.schemas import TaskSpec, WorkflowSpec, demo_workflow


@pytest.mark.parametrize(
    "tasks",
    [
        [{"name": "a", "depends_on": ["a"]}],
        [{"name": "a", "depends_on": ["b"]}, {"name": "b", "depends_on": ["a"]}],
        [{"name": "a", "depends_on": ["missing"]}],
        [{"name": "a"}, {"name": "a"}],
        [{"name": "a"}, {"name": "b", "depends_on": ["a", "a"]}],
        [],
    ],
)
def test_invalid_dags(tasks):
    with pytest.raises(ValidationError):
        WorkflowSpec(tasks=tasks)


@pytest.mark.parametrize(
    "field,value",
    [
        ("duration_ms", -1),
        ("duration_ms", 60001),
        ("max_attempts", 0),
        ("max_attempts", 11),
        ("handler", "exec_shell"),
        ("name", "<script>"),
        ("payload", {"large": "x" * 16385}),
        ("depends_on", ["a"] * 101),
        ("fail_until_attempt", -1),
    ],
)
def test_bounded_input(field, value):
    with pytest.raises(ValidationError):
        TaskSpec(**{"name": "a", field: value})


def test_valid_fan_out_fan_in():
    workflow = demo_workflow()
    assert workflow.tasks[-1].depends_on == ["reserve_inventory", "generate_invoice"]


def test_fingerprint_is_canonical():
    a = demo_workflow()
    b = a.model_copy(deep=True)
    b.tasks.reverse()
    for task in b.tasks:
        task.depends_on.reverse()
    assert a.fingerprint() == b.fingerprint()
    b.tasks[0].duration_ms += 1
    assert a.fingerprint() != b.fingerprint()


@pytest.mark.parametrize("attempt", range(1, 8))
def test_exponential_backoff_bounds(attempt):
    delay = retry_delay(attempt, 0.5, 30, "task-a")
    ideal = 0.5 * 2 ** (attempt - 1)
    assert min(30, ideal * 0.8) <= delay <= min(30, ideal * 1.2)
    assert delay == retry_delay(attempt, 0.5, 30, "task-a")


def test_retry_jitter_spreads_tasks():
    assert len({retry_delay(2, 1, 30, str(i)) for i in range(20)}) == 20


@pytest.mark.parametrize(
    "values",
    [
        {"lease_seconds": 1, "heartbeat_seconds": 1},
        {"database_url": "sqlite:///test.db"},
        {"worker_concurrency": 0},
        {"database_schema": "public; DROP TABLE tasks"},
    ],
)
def test_unsafe_configuration(values):
    with pytest.raises(ValidationError):
        Settings(**values, _env_file=None)
