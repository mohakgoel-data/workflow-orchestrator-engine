"""PostgreSQL integration tests for Client.submit and Client.status."""

from concurrent.futures import ThreadPoolExecutor

import pytest
from sqlalchemy import Engine, event, select
from sqlalchemy.orm import Session

from orchestrator import Client, IdempotencyConflictError, Workflow, WorkflowNotFoundError, step
from orchestrator.db import StepDependencyModel, StepModel, WorkflowModel, create_session_factory
from orchestrator.registry import clear_registry
from orchestrator.state_machine import StepStatus, WorkflowStatus

pytestmark = pytest.mark.usefixtures("isolated_registry")


def _register_video_steps() -> None:
    @step(name="fetch_upload", retries=3)
    def fetch_upload(ctx):
        return {}

    @step(name="extract_metadata")
    def extract_metadata(ctx):
        return {}

    @step(name="generate_thumbnails")
    def generate_thumbnails(ctx):
        return {}

    @step(name="transcode", retries=2, timeout=30, max_claims=5)
    def transcode(ctx):
        return {}

    @step(name="build_manifest")
    def build_manifest(ctx):
        return {}

    @step(name="publish", retries=3)
    def publish(ctx):
        return {}

    @step(name="notify_uploader")
    def notify_uploader(ctx):
        return {}

    @step(name="update_search_index")
    def update_search_index(ctx):
        return {}


def _build_process_video() -> Workflow:
    wf = Workflow("process_video")
    wf.add("fetch_upload")
    wf.add("extract_metadata", after=["fetch_upload"])
    wf.add("generate_thumbnails", after=["fetch_upload"])
    wf.add("transcode_480p", step="transcode", after=["fetch_upload"])
    wf.add("transcode_720p", step="transcode", after=["fetch_upload"])
    wf.add("transcode_1080p", step="transcode", after=["fetch_upload"])
    wf.add(
        "build_manifest",
        after=[
            "extract_metadata",
            "generate_thumbnails",
            "transcode_480p",
            "transcode_720p",
            "transcode_1080p",
        ],
    )
    wf.add("publish", after=["build_manifest"])
    wf.add("notify_uploader", after=["publish"])
    wf.add("update_search_index", after=["publish"])
    return wf


def test_submit_process_video_persists_expected_rows_and_dependencies(
    client: Client, clean_db: Engine
) -> None:
    _register_video_steps()
    wf = _build_process_video()

    wf_id = client.submit(wf, input={"video_id": 42})
    info = client.status(wf_id)

    assert info.id == wf_id
    assert info.name == "process_video"
    assert info.status == WorkflowStatus.RUNNING
    assert len(info.steps) == 10
    assert all(status == StepStatus.PENDING for status in info.steps.values())

    with Session(clean_db) as session:
        wf_row = session.get(WorkflowModel, wf_id)
        assert wf_row is not None
        assert wf_row.input == {"video_id": 42}

        step_rows = session.execute(
            select(StepModel).where(StepModel.workflow_id == wf_id).order_by(StepModel.id)
        ).scalars().all()
        assert len(step_rows) == 10

        by_name = {s.name: s for s in step_rows}
        by_id = {s.id: s.name for s in step_rows}
        assert by_name["transcode_480p"].step_type == "transcode"
        assert by_name["transcode_720p"].step_type == "transcode"
        assert by_name["transcode_1080p"].step_type == "transcode"
        assert by_name["fetch_upload"].step_type == "fetch_upload"

        dep_rows = session.execute(select(StepDependencyModel)).scalars().all()
        dep_pairs = {(by_id[d.step_id], by_id[d.depends_on_step_id]) for d in dep_rows}

    expected_pairs = {
        ("extract_metadata", "fetch_upload"),
        ("generate_thumbnails", "fetch_upload"),
        ("transcode_480p", "fetch_upload"),
        ("transcode_720p", "fetch_upload"),
        ("transcode_1080p", "fetch_upload"),
        ("build_manifest", "extract_metadata"),
        ("build_manifest", "generate_thumbnails"),
        ("build_manifest", "transcode_480p"),
        ("build_manifest", "transcode_720p"),
        ("build_manifest", "transcode_1080p"),
        ("publish", "build_manifest"),
        ("notify_uploader", "publish"),
        ("update_search_index", "publish"),
    }
    assert dep_pairs == expected_pairs


def test_submit_snapshots_step_config_and_ignores_later_decorator_edits(
    client: Client, clean_db: Engine
) -> None:
    @step(name="encode", retries=4, timeout=45, max_claims=7)
    def encode_v1(ctx):
        return {}

    wf = Workflow("snapshot_test").add("encode_step", step="encode")
    wf_id = client.submit(wf)

    # Simulate changing the decorator settings in a later code edit.
    clear_registry()

    @step(name="encode", retries=99, timeout=999, max_claims=99)
    def encode_v2(ctx):
        return {}

    with Session(clean_db) as session:
        row = session.execute(
            select(StepModel).where(StepModel.workflow_id == wf_id)
        ).scalar_one()
        assert row.max_retries == 4
        assert row.timeout_seconds == 45
        assert row.max_claims == 7


def test_submit_is_atomic_when_step_insert_fails(
    client: Client, clean_db: Engine, monkeypatch: pytest.MonkeyPatch
) -> None:
    _register_video_steps()
    wf = _build_process_video()

    def boom(*args, **kwargs):
        raise RuntimeError("simulated mid-submit DB failure")

    monkeypatch.setattr(client, "_insert_steps_and_dependencies", boom)

    with pytest.raises(RuntimeError, match="simulated mid-submit DB failure"):
        client.submit(wf, input={"video_id": 1}, idempotency_key="atomic-1")

    with Session(clean_db) as session:
        assert session.execute(select(WorkflowModel)).scalars().all() == []
        assert session.execute(select(StepModel)).scalars().all() == []
        assert session.execute(select(StepDependencyModel)).scalars().all() == []


def test_submit_validation_errors(client: Client) -> None:
    @step(name="ok")
    def ok(ctx):
        return {}

    empty_wf = Workflow("empty")
    with pytest.raises(ValueError, match="empty"):
        client.submit(empty_wf)

    wf = Workflow("valid").add("ok")

    with pytest.raises(ValueError, match="JSON"):
        client.submit(wf, input={"bad": object()})

    with pytest.raises(ValueError, match="JSON"):
        client.submit(wf, input={"nan": float("nan")})

    with pytest.raises(ValueError, match="dict"):
        client.submit(wf, input=["not", "a", "dict"])  # type: ignore[arg-type]

    for bad_key in ["", "   ", "k" * 256]:
        with pytest.raises(ValueError, match="idempotency_key"):
            client.submit(wf, idempotency_key=bad_key)


def test_same_idempotency_key_returns_same_id_and_writes_no_extra_rows(
    client: Client, clean_db: Engine
) -> None:
    _register_video_steps()
    wf = _build_process_video()

    first_id = client.submit(wf, input={"video_id": 42}, idempotency_key="upload-42")
    second_id = client.submit(wf, input={"video_id": 42}, idempotency_key="upload-42")

    assert second_id == first_id

    with Session(clean_db) as session:
        assert len(session.execute(select(WorkflowModel)).scalars().all()) == 1
        assert len(session.execute(select(StepModel)).scalars().all()) == 10


def test_same_idempotency_key_with_different_input_raises_conflict(client: Client) -> None:
    @step(name="s1")
    def s1(ctx):
        return {}

    wf = Workflow("ingest").add("s1")
    client.submit(wf, input={"video_id": 42}, idempotency_key="req-1")

    with pytest.raises(IdempotencyConflictError):
        client.submit(wf, input={"video_id": 99}, idempotency_key="req-1")


def test_same_idempotency_key_under_different_workflow_name_creates_new_workflow(
    client: Client, clean_db: Engine
) -> None:
    @step(name="s1")
    def s1(ctx):
        return {}

    wf_a = Workflow("pipeline_a").add("s1")
    wf_b = Workflow("pipeline_b").add("s1")

    id_a = client.submit(wf_a, input={"id": 1}, idempotency_key="shared-key")
    id_b = client.submit(wf_b, input={"id": 1}, idempotency_key="shared-key")

    assert id_a != id_b
    with Session(clean_db) as session:
        assert len(session.execute(select(WorkflowModel)).scalars().all()) == 2


def test_concurrent_submits_with_same_key_produce_single_workflow(
    client: Client, clean_db: Engine
) -> None:
    _register_video_steps()
    wf = _build_process_video()

    def do_submit(_: int) -> int:
        return client.submit(wf, input={"video_id": 77}, idempotency_key="race-77")

    with ThreadPoolExecutor(max_workers=8) as pool:
        ids = list(pool.map(do_submit, range(12)))

    assert len(set(ids)) == 1

    with Session(clean_db) as session:
        assert len(session.execute(select(WorkflowModel)).scalars().all()) == 1
        assert len(session.execute(select(StepModel)).scalars().all()) == 10


def test_status_unknown_workflow_raises(client: Client) -> None:
    with pytest.raises(WorkflowNotFoundError):
        client.status(999_999)


def test_same_idempotency_key_with_different_workflow_definition_raises_conflict(
    client: Client,
) -> None:
    @step(name="s1")
    def s1(ctx):
        return {}

    @step(name="s2")
    def s2(ctx):
        return {}

    wf_v1 = Workflow("ingest").add("s1")
    wf_v2 = Workflow("ingest").add("s1").add("s2", after=["s1"])

    client.submit(wf_v1, input={"video_id": 42}, idempotency_key="def-1")

    with pytest.raises(IdempotencyConflictError, match="different workflow definition"):
        client.submit(wf_v2, input={"video_id": 42}, idempotency_key="def-1")


def test_client_accepts_injected_session_factory_and_does_not_dispose_caller_engine(
    clean_db: Engine,
) -> None:
    @step(name="s1")
    def s1(ctx):
        return {}

    factory = create_session_factory(clean_db)
    with Client(session_factory=factory) as injected_client:
        wf_id = injected_client.submit(Workflow("injected").add("s1"))
        assert injected_client.status(wf_id).status == WorkflowStatus.RUNNING

    # Caller's engine must still be usable after injected_client.close().
    with factory() as session:
        assert session.get(WorkflowModel, wf_id) is not None

    with pytest.raises(ValueError, match="not both"):
        Client(database_url="postgresql+psycopg://localhost/db", session_factory=factory)


def test_status_reads_workflow_and_steps_in_one_query(clean_db: Engine) -> None:
    @step(name="a")
    def a(ctx):
        return {}

    @step(name="b")
    def b(ctx):
        return {}

    factory = create_session_factory(clean_db)
    with Client(session_factory=factory) as c:
        wf_id = c.submit(Workflow("single_query").add("a").add("b", after=["a"]))

        queries: list[str] = []

        def count_query(conn, cursor, statement, parameters, context, executemany):
            queries.append(statement)

        event.listen(clean_db, "before_cursor_execute", count_query)
        try:
            info = c.status(wf_id)
        finally:
            event.remove(clean_db, "before_cursor_execute", count_query)

    assert len(queries) == 1
    assert info.steps == {"a": StepStatus.PENDING, "b": StepStatus.PENDING}
