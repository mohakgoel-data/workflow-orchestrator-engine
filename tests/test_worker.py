"""PostgreSQL integration tests for Context and Worker."""

import threading
import time
from collections import Counter

import pytest
from sqlalchemy import Engine, select, text, update
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session, sessionmaker

import orchestrator.worker as worker_module
from orchestrator import (
    Client,
    Context,
    UndeclaredDependencyResultError,
    Workflow,
    step,
)
from orchestrator.db import StepModel, WorkflowModel, create_session_factory, session_scope
from orchestrator.state_machine import StepStatus, WorkflowStatus
from orchestrator.store import claim_next_step
from orchestrator.worker import Worker

pytestmark = pytest.mark.usefixtures("isolated_registry")


@pytest.fixture
def sf(clean_db: Engine) -> sessionmaker[Session]:
    """Return a Session factory bound to the clean Postgres test database."""
    return create_session_factory(clean_db)


def test_run_once_returns_false_when_nothing_is_ready(sf: sessionmaker[Session]) -> None:
    with Worker(session_factory=sf, worker_id="w-idle") as worker:
        assert worker.run_once() is False


def test_chain_runs_in_dependency_order_and_saves_outputs(sf: sessionmaker[Session]) -> None:
    order: list[str] = []

    @step(name="step_one")
    def step_one(ctx: Context):
        order.append(ctx.step_name)
        return {"v": ctx.input["seed"] + 1}

    @step(name="step_two")
    def step_two(ctx: Context):
        order.append(ctx.step_name)
        return {"v": ctx.results["step_one"]["v"] * 10}

    @step(name="step_three")
    def step_three(ctx: Context):
        order.append(ctx.step_name)
        return {"final": ctx.results["step_two"]["v"] + 5}

    with Client(session_factory=sf) as c:
        wf_id = c.submit(
            Workflow("chain")
            .add("step_one")
            .add("step_two", after=["step_one"])
            .add("step_three", after=["step_two"]),
            input={"seed": 3},
        )

    with Worker(session_factory=sf, worker_id="w-chain", poll_interval_seconds=0.01) as worker:
        worker.run_forever(exit_when_idle=True)

    assert order == ["step_one", "step_two", "step_three"]

    with sf() as session:
        wf_row = session.get(WorkflowModel, wf_id)
        assert wf_row is not None and wf_row.status == WorkflowStatus.SUCCEEDED.value
        rows = {
            r.name: r.output
            for r in session.execute(
                select(StepModel).where(StepModel.workflow_id == wf_id)
            ).scalars()
        }
        assert rows == {
            "step_one": {"v": 4},
            "step_two": {"v": 40},
            "step_three": {"final": 45},
        }


def test_context_fields_and_undeclared_dependency_error(sf: sessionmaker[Session]) -> None:
    seen: dict[str, object] = {}

    @step(name="first")
    def first(ctx: Context):
        return {"path": "/tmp/video.mp4"}

    @step(name="independent")
    def independent(ctx: Context):
        return {"secret": 123}

    @step(name="second")
    def second(ctx: Context):
        seen["input"] = dict(ctx.input)
        seen["results"] = dict(ctx.results)
        seen["idempotency_key"] = ctx.idempotency_key
        seen["workflow_id"] = ctx.workflow_id
        seen["step_name"] = ctx.step_name
        seen["attempt"] = ctx.attempt

        with pytest.raises(TypeError):
            ctx.input["x"] = 1  # type: ignore[index]
        with pytest.raises(TypeError):
            ctx.results["first"] = {}  # type: ignore[index]

        with pytest.raises(UndeclaredDependencyResultError) as exc_info:
            _ = ctx.results["independent"]

        seen["undeclared_msg"] = str(exc_info.value)
        return {"used": ctx.results["first"]["path"]}

    with Client(session_factory=sf) as c:
        wf_id = c.submit(
            Workflow("ctx_check")
            .add("first")
            .add("independent")
            .add("second", after=["first"]),
            input={"video_id": 42},
        )

    with Worker(session_factory=sf, worker_id="w-ctx", poll_interval_seconds=0.01) as worker:
        worker.run_forever(exit_when_idle=True)

    assert seen["input"] == {"video_id": 42}
    assert seen["results"] == {"first": {"path": "/tmp/video.mp4"}}
    assert seen["idempotency_key"] == f"wf_{wf_id}:second"
    assert seen["workflow_id"] == wf_id
    assert seen["step_name"] == "second"
    assert seen["attempt"] == 1
    msg = str(seen["undeclared_msg"])
    assert "second" in msg
    assert "independent" in msg
    assert "after=" in msg


def test_raising_step_marks_step_and_workflow_failed_with_traceback(
    sf: sessionmaker[Session],
) -> None:
    @step(name="boom")
    def boom(ctx: Context):
        raise RuntimeError("transcode crashed")

    with Client(session_factory=sf) as c:
        wf_id = c.submit(Workflow("fail_wf").add("boom"))

    with Worker(session_factory=sf, worker_id="w-fail") as worker:
        assert worker.run_once() is True

    with sf() as session:
        wf_row = session.get(WorkflowModel, wf_id)
        step_row = session.execute(
            select(StepModel).where(StepModel.workflow_id == wf_id)
        ).scalar_one()
        assert wf_row is not None and wf_row.status == WorkflowStatus.FAILED.value
        assert step_row.status == StepStatus.FAILED.value
        assert step_row.error is not None
        assert "RuntimeError: transcode crashed" in step_row.error
        assert "Traceback" in step_row.error


def test_non_serializable_return_value_marks_step_failed(sf: sessionmaker[Session]) -> None:
    @step(name="bad_return")
    def bad_return(ctx: Context):
        return {"obj": object()}

    with Client(session_factory=sf) as c:
        wf_id = c.submit(Workflow("bad_json").add("bad_return"))

    with Worker(session_factory=sf, worker_id="w-bad-json") as worker:
        assert worker.run_once() is True

    with sf() as session:
        wf_row = session.get(WorkflowModel, wf_id)
        step_row = session.execute(
            select(StepModel).where(StepModel.workflow_id == wf_id)
        ).scalar_one()
        assert wf_row is not None and wf_row.status == WorkflowStatus.FAILED.value
        assert step_row.status == StepStatus.FAILED.value
        assert step_row.output is None
        assert step_row.error is not None
        assert "JSON" in step_row.error


def test_stale_result_is_discarded_when_reclaimed_mid_step(
    sf: sessionmaker[Session], caplog: pytest.LogCaptureFixture
) -> None:
    @step(name="slow")
    def slow(ctx: Context):
        if ctx.attempt == 1:
            # Force-expire worker-1's lease and simulate lease recovery + worker-2 reclaim.
            with session_scope(sf) as session:
                session.execute(
                    text(
                        "UPDATE steps SET lease_expires_at = now() - interval '1 minute' "
                        "WHERE workflow_id = :wf_id"
                    ),
                    {"wf_id": ctx.workflow_id},
                )
                session.execute(
                    update(StepModel)
                    .where(StepModel.workflow_id == ctx.workflow_id)
                    .values(
                        status=StepStatus.PENDING.value,
                        worker_id=None,
                        lease_expires_at=None,
                    )
                )
            with Worker(session_factory=sf, worker_id="worker-2") as w2:
                assert w2.run_once() is True
            return {"winner": "worker-1"}
        return {"winner": "worker-2"}

    with Client(session_factory=sf) as c:
        wf_id = c.submit(Workflow("stale_race").add("slow"))

    with caplog.at_level("WARNING"):
        with Worker(session_factory=sf, worker_id="worker-1") as w1:
            assert w1.run_once() is True

    with sf() as session:
        step_row = session.execute(
            select(StepModel).where(StepModel.workflow_id == wf_id)
        ).scalar_one()
        wf_row = session.get(WorkflowModel, wf_id)
        assert wf_row is not None and wf_row.status == WorkflowStatus.SUCCEEDED.value
        assert step_row.status == StepStatus.SUCCEEDED.value
        assert step_row.output == {"winner": "worker-2"}

    assert "Fencing rejected completion" in caplog.text


def test_database_error_in_claim_does_not_kill_run_forever(
    sf: sessionmaker[Session], monkeypatch: pytest.MonkeyPatch
) -> None:
    @step(name="resilient")
    def resilient(ctx: Context):
        return {"ok": True}

    with Client(session_factory=sf) as c:
        wf_id = c.submit(Workflow("db_blip").add("resilient"))

    attempts = {"count": 0}

    def flaky_claim(session, worker_id, step_types=None, *, lease_seconds=None):
        attempts["count"] += 1
        if attempts["count"] <= 2:
            raise OperationalError("SELECT 1", {}, Exception("transient connection drop"))
        return claim_next_step(
            session, worker_id, step_types=step_types, lease_seconds=lease_seconds
        )

    monkeypatch.setattr(worker_module, "claim_next_step", flaky_claim)

    with Worker(session_factory=sf, worker_id="w-resilient", poll_interval_seconds=0.01) as worker:
        worker.run_forever(exit_when_idle=True)

    assert attempts["count"] >= 3
    with Client(session_factory=sf) as c:
        info = c.status(wf_id)
        assert info.status == WorkflowStatus.SUCCEEDED
        assert info.steps == {"resilient": StepStatus.SUCCEEDED}


def _register_and_build_process_video(runs: Counter[str], lock: threading.Lock) -> Workflow:
    def record(name: str) -> None:
        with lock:
            runs[name] += 1

    @step(name="fetch_upload", retries=3)
    def fetch_upload(ctx: Context):
        record(ctx.step_name)
        return {"path": f"/tmp/uploads/{ctx.input['video_id']}.mp4"}

    @step(name="extract_metadata")
    def extract_metadata(ctx: Context):
        record(ctx.step_name)
        return {"duration_s": 212, "src": ctx.results["fetch_upload"]["path"]}

    @step(name="generate_thumbnails")
    def generate_thumbnails(ctx: Context):
        record(ctx.step_name)
        return {"thumbnails": ["t1.jpg", "t2.jpg"]}

    @step(name="transcode", retries=2, timeout=30)
    def transcode(ctx: Context):
        record(ctx.step_name)
        time.sleep(0.01)
        return {"file": f"out_{ctx.step_name}.mp4"}

    @step(name="build_manifest")
    def build_manifest(ctx: Context):
        record(ctx.step_name)
        files = [
            ctx.results[n]["file"]
            for n in ("transcode_480p", "transcode_720p", "transcode_1080p")
        ]
        return {"manifest": "playlist.m3u8", "files": files}

    @step(name="publish", retries=3)
    def publish(ctx: Context):
        record(ctx.step_name)
        return {"url": f"https://example.com/v/{ctx.input['video_id']}"}

    @step(name="notify_uploader")
    def notify_uploader(ctx: Context):
        record(ctx.step_name)
        return {"notified": ctx.results["publish"]["url"]}

    @step(name="update_search_index")
    def update_search_index(ctx: Context):
        record(ctx.step_name)
        return {"indexed": ctx.results["publish"]["url"]}

    return (
        Workflow("process_video")
        .add("fetch_upload")
        .add("extract_metadata", after=["fetch_upload"])
        .add("generate_thumbnails", after=["fetch_upload"])
        .add("transcode_480p", step="transcode", after=["fetch_upload"])
        .add("transcode_720p", step="transcode", after=["fetch_upload"])
        .add("transcode_1080p", step="transcode", after=["fetch_upload"])
        .add(
            "build_manifest",
            after=[
                "extract_metadata",
                "generate_thumbnails",
                "transcode_480p",
                "transcode_720p",
                "transcode_1080p",
            ],
        )
        .add("publish", after=["build_manifest"])
        .add("notify_uploader", after=["publish"])
        .add("update_search_index", after=["publish"])
    )


def test_process_video_runs_end_to_end_single_worker(sf: sessionmaker[Session]) -> None:
    runs: Counter[str] = Counter()
    wf = _register_and_build_process_video(runs, threading.Lock())

    with Client(session_factory=sf) as c:
        wf_id = c.submit(wf, input={"video_id": 42})

    with Worker(session_factory=sf, worker_id="w-solo", poll_interval_seconds=0.01) as worker:
        worker.run_forever(exit_when_idle=True)

    assert len(runs) == 10
    assert all(count == 1 for count in runs.values())

    with Client(session_factory=sf) as c:
        info = c.status(wf_id)
        assert info.status == WorkflowStatus.SUCCEEDED
        assert all(s == StepStatus.SUCCEEDED for s in info.steps.values())


def test_two_worker_threads_drain_process_video_with_each_step_run_once(
    sf: sessionmaker[Session],
) -> None:
    runs: Counter[str] = Counter()
    wf = _register_and_build_process_video(runs, threading.Lock())

    with Client(session_factory=sf) as c:
        wf_id = c.submit(wf, input={"video_id": 99})

    def run_worker(name: str) -> None:
        with Worker(session_factory=sf, worker_id=name, poll_interval_seconds=0.01) as w:
            w.run_forever(exit_when_idle=True)

    t1 = threading.Thread(target=run_worker, args=("worker-t1",))
    t2 = threading.Thread(target=run_worker, args=("worker-t2",))
    t1.start()
    t2.start()
    t1.join(timeout=15)
    t2.join(timeout=15)
    assert not t1.is_alive() and not t2.is_alive()

    assert len(runs) == 10
    assert all(count == 1 for count in runs.values())

    with Client(session_factory=sf) as c:
        info = c.status(wf_id)
        assert info.status == WorkflowStatus.SUCCEEDED
        assert all(s == StepStatus.SUCCEEDED for s in info.steps.values())
