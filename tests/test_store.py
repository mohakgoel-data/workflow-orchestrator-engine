"""PostgreSQL integration and concurrency tests for orchestrator.store."""

from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from threading import Barrier

import pytest
from sqlalchemy import Engine, select, text, update
from sqlalchemy.orm import Session, sessionmaker

from orchestrator import Client, Workflow, step
from orchestrator.db import StepModel, WorkflowModel, create_session_factory, session_scope
from orchestrator.state_machine import StepStatus, WorkflowStatus
from orchestrator.store import claim_next_step, complete_step, fail_step

pytestmark = pytest.mark.usefixtures("isolated_registry")


@pytest.fixture
def sf(clean_db: Engine) -> sessionmaker[Session]:
    """Return a Session factory bound to the clean Postgres test database."""
    return create_session_factory(clean_db)


def test_claim_returns_none_when_nothing_is_ready(sf: sessionmaker[Session]) -> None:
    with session_scope(sf) as session:
        assert claim_next_step(session, "worker-1") is None


def test_claim_respects_dependencies(sf: sessionmaker[Session]) -> None:
    @step(name="a")
    def a(ctx):
        return {}

    @step(name="b")
    def b(ctx):
        return {}

    with Client(session_factory=sf) as c:
        c.submit(Workflow("linear").add("a").add("b", after=["a"]))

    with session_scope(sf) as session:
        first = claim_next_step(session, "worker-1")
        assert first is not None
        assert first.name == "a"
        assert first.claim_count == 1
        assert first.worker_id == "worker-1"

        # Step "b" cannot be claimed while "a" is still RUNNING.
        assert claim_next_step(session, "worker-2") is None

    with session_scope(sf) as session:
        assert complete_step(session, first.id, "worker-1", first.claim_count, {"ok": 1}) is True

    with session_scope(sf) as session:
        second = claim_next_step(session, "worker-2")
        assert second is not None
        assert second.name == "b"


def test_claim_skips_future_next_run_at(sf: sessionmaker[Session]) -> None:
    @step(name="delayed")
    def delayed(ctx):
        return {}

    with Client(session_factory=sf) as c:
        wf_id = c.submit(Workflow("backoff").add("delayed"))

    with session_scope(sf) as session:
        session.execute(
            update(StepModel)
            .where(StepModel.workflow_id == wf_id)
            .values(next_run_at=datetime.now(UTC) + timedelta(minutes=5))
        )

    with session_scope(sf) as session:
        assert claim_next_step(session, "worker-1") is None


@pytest.mark.parametrize(
    "wf_status",
    [WorkflowStatus.FAILED, WorkflowStatus.CANCELLED, WorkflowStatus.SUCCEEDED],
)
def test_claim_skips_non_running_workflows(
    sf: sessionmaker[Session], wf_status: WorkflowStatus
) -> None:
    @step(name="s")
    def s(ctx):
        return {}

    with Client(session_factory=sf) as c:
        wf_id = c.submit(Workflow("non_running").add("s"))

    with session_scope(sf) as session:
        session.execute(
            update(WorkflowModel)
            .where(WorkflowModel.id == wf_id)
            .values(status=wf_status.value)
        )

    with session_scope(sf) as session:
        assert claim_next_step(session, "worker-1") is None


def test_concurrent_workers_claim_distinct_steps(sf: sessionmaker[Session]) -> None:
    @step(name="work")
    def work(ctx):
        return {}

    n_steps = 8
    wf = Workflow("fanout")
    for i in range(n_steps):
        wf.add(f"step_{i}", step="work")

    with Client(session_factory=sf) as c:
        c.submit(wf)

    barrier = Barrier(n_steps)

    def claim_one(idx: int) -> int | None:
        barrier.wait()
        with session_scope(sf) as session:
            claimed = claim_next_step(session, f"worker-{idx}")
            return None if claimed is None else claimed.id

    with ThreadPoolExecutor(max_workers=n_steps) as pool:
        claimed_ids = list(pool.map(claim_one, range(n_steps)))

    assert None not in claimed_ids
    assert len(set(claimed_ids)) == n_steps


def test_stale_completion_is_fenced_and_preserves_reclaimed_output(
    sf: sessionmaker[Session],
) -> None:
    @step(name="job")
    def job(ctx):
        return {}

    with Client(session_factory=sf) as c:
        wf_id = c.submit(Workflow("stale").add("job"))

    # Worker 1 claims the step.
    with session_scope(sf) as session:
        claim_w1 = claim_next_step(session, "worker-1")
        assert claim_w1 is not None

    # Force-expire the lease; worker-1's completion must already be rejected by lease check.
    with session_scope(sf) as session:
        session.execute(
            text("UPDATE steps SET lease_expires_at = now() - interval '1 minute' WHERE id = :id"),
            {"id": claim_w1.id},
        )

    with session_scope(sf) as session:
        assert (
            complete_step(session, claim_w1.id, "worker-1", claim_w1.claim_count, {"w": 1})
            is False
        )

    # Simulate lease reaper returning the expired step to PENDING, then worker-2 reclaims.
    with session_scope(sf) as session:
        session.execute(
            update(StepModel)
            .where(StepModel.id == claim_w1.id)
            .values(status=StepStatus.PENDING.value, worker_id=None, lease_expires_at=None)
        )

    with session_scope(sf) as session:
        claim_w2 = claim_next_step(session, "worker-2")
        assert claim_w2 is not None
        assert claim_w2.claim_count == 2
        assert (
            complete_step(session, claim_w2.id, "worker-2", claim_w2.claim_count, {"w": 2})
            is True
        )

    # Worker 1 wakes up late and tries to complete again -> fenced out; output stays {"w": 2}.
    with session_scope(sf) as session:
        assert (
            complete_step(session, claim_w1.id, "worker-1", claim_w1.claim_count, {"w": 1})
            is False
        )

    with sf() as session:
        row = session.get(StepModel, claim_w1.id)
        wf_row = session.get(WorkflowModel, wf_id)
        assert row is not None and wf_row is not None
        assert row.status == StepStatus.SUCCEEDED.value
        assert row.output == {"w": 2}
        assert wf_row.status == WorkflowStatus.SUCCEEDED.value


def test_last_two_steps_race_finishes_workflow_succeeded(sf: sessionmaker[Session]) -> None:
    @step(name="leaf")
    def leaf(ctx):
        return {}

    wf = Workflow("race_two").add("left", step="leaf").add("right", step="leaf")

    with Client(session_factory=sf) as c:
        for iteration in range(25):
            wf_id = c.submit(wf)

            with session_scope(sf) as session:
                c1 = claim_next_step(session, "w1")
                c2 = claim_next_step(session, "w2")
                assert c1 is not None and c2 is not None

            barrier = Barrier(2)

            def finish(claimed, worker: str, idx: int, sync: Barrier = barrier) -> bool:
                sync.wait()
                with session_scope(sf) as s:
                    return complete_step(
                        s, claimed.id, worker, claimed.claim_count, {"done": idx}
                    )

            with ThreadPoolExecutor(max_workers=2) as pool:
                f1 = pool.submit(finish, c1, "w1", iteration)
                f2 = pool.submit(finish, c2, "w2", iteration)
                assert f1.result() is True
                assert f2.result() is True

            with sf() as session:
                wf_row = session.get(WorkflowModel, wf_id)
                assert wf_row is not None
                assert wf_row.status == WorkflowStatus.SUCCEEDED.value
                assert wf_row.finished_at is not None


def test_fail_step_fencing_and_non_serializable_output(sf: sessionmaker[Session]) -> None:
    @step(name="task")
    def task(ctx):
        return {}

    with Client(session_factory=sf) as c:
        wf_id = c.submit(Workflow("fail_fence").add("task"))

    with session_scope(sf) as session:
        claimed = claim_next_step(session, "worker-1")
        assert claimed is not None

    # Non-serializable output raises ValueError and leaves step RUNNING.
    with session_scope(sf) as session:
        with pytest.raises(ValueError, match="JSON"):
            complete_step(session, claimed.id, "worker-1", claimed.claim_count, {"bad": object()})

    with session_scope(sf) as session:
        with pytest.raises(ValueError, match="JSON"):
            complete_step(
                session, claimed.id, "worker-1", claimed.claim_count, {"nan": float("nan")}
            )

    # Wrong worker_id or wrong claim_count is rejected by fencing.
    with session_scope(sf) as session:
        assert fail_step(session, claimed.id, "wrong-worker", claimed.claim_count, "boom") is False
        assert fail_step(session, claimed.id, "worker-1", claimed.claim_count + 1, "boom") is False

    # Force-expire lease -> fail_step is also fenced out.
    with session_scope(sf) as session:
        session.execute(
            text("UPDATE steps SET lease_expires_at = now() - interval '1 minute' WHERE id = :id"),
            {"id": claimed.id},
        )
    with session_scope(sf) as session:
        assert fail_step(session, claimed.id, "worker-1", claimed.claim_count, "boom") is False

    # Extend lease back -> legitimate worker fails the step and workflow becomes FAILED.
    with session_scope(sf) as session:
        session.execute(
            text("UPDATE steps SET lease_expires_at = now() + interval '1 minute' WHERE id = :id"),
            {"id": claimed.id},
        )
    with session_scope(sf) as session:
        assert fail_step(session, claimed.id, "worker-1", claimed.claim_count, "boom") is True

    with sf() as session:
        step_row = session.get(StepModel, claimed.id)
        wf_row = session.get(WorkflowModel, wf_id)
        assert step_row is not None and wf_row is not None
        assert step_row.status == StepStatus.FAILED.value
        assert step_row.error == "boom"
        assert wf_row.status == WorkflowStatus.FAILED.value
        assert wf_row.finished_at is not None


def test_claim_filters_by_step_types(sf: sessionmaker[Session]) -> None:
    @step(name="known")
    def known(ctx):
        return {}

    @step(name="unregistered_for_worker")
    def unregistered_for_worker(ctx):
        return {}

    with Client(session_factory=sf) as c:
        wf_id = c.submit(
            Workflow("filtered")
            .add("n_unregistered", step="unregistered_for_worker")
            .add("n_known", step="known")
        )

    with session_scope(sf) as session:
        claimed = claim_next_step(session, "worker-1", step_types=["known"])
        assert claimed is not None
        assert claimed.name == "n_known"

        # Calling again with only "known" leaves "n_unregistered" untouched.
        assert claim_next_step(session, "worker-1", step_types=["known"]) is None
        assert claim_next_step(session, "worker-1", step_types=[]) is None

    with sf() as session:
        skipped = session.execute(
            select(StepModel).where(
                StepModel.workflow_id == wf_id,
                StepModel.name == "n_unregistered",
            )
        ).scalar_one()
        assert skipped.status == StepStatus.PENDING.value
        assert skipped.claim_count == 0
