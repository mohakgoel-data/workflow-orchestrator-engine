"""End-to-end integration test for video_app with zero sleeps and idempotent external calls."""

import importlib
from pathlib import Path

import pytest
from sqlalchemy import Engine
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session, sessionmaker

import video_app.demo as video_demo
import video_app.steps as video_steps
from orchestrator import Client
from orchestrator.client import WorkflowStatusInfo
from orchestrator.db import create_session_factory
from orchestrator.state_machine import StepStatus, WorkflowStatus
from orchestrator.worker import Worker
from video_app.config import get_video_settings
from video_app.external_service import SimulatedExternalService
from video_app.workflow import build_process_video


@pytest.fixture
def sf(clean_db: Engine) -> sessionmaker[Session]:
    """Return a Session factory bound to the clean Postgres test database."""
    return create_session_factory(clean_db)


def test_process_video_end_to_end_zero_sleeps_and_idempotent_external_service(
    sf: sessionmaker[Session],
    isolated_registry: None,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    ext_db = tmp_path / "external_test.db"
    monkeypatch.setenv("VIDEO_APP_FETCH_SLEEP_MIN", "0")
    monkeypatch.setenv("VIDEO_APP_FETCH_SLEEP_MAX", "0")
    monkeypatch.setenv("VIDEO_APP_TRANSCODE_SLEEP_MIN", "0")
    monkeypatch.setenv("VIDEO_APP_TRANSCODE_SLEEP_MAX", "0")
    monkeypatch.setenv("VIDEO_APP_STEP_SLEEP_MIN", "0")
    monkeypatch.setenv("VIDEO_APP_STEP_SLEEP_MAX", "0")
    monkeypatch.setenv("VIDEO_APP_EXTERNAL_SERVICE_DB_PATH", str(ext_db))
    get_video_settings.cache_clear()

    try:
        # Reload video_app.steps so the isolated_registry has all 10 @step definitions.
        importlib.reload(video_steps)
        wf = build_process_video()

        with Client(session_factory=sf) as client:
            wf_id = client.submit(wf, input={"video_id": 42})

            with Worker(session_factory=sf, worker_id="video-test-worker") as worker:
                executed = 0
                while worker.run_once():
                    executed += 1

            assert executed == 10
            info = client.status(wf_id)
            assert info.status == WorkflowStatus.SUCCEEDED
            assert len(info.steps) == 10
            assert all(status == StepStatus.SUCCEEDED for status in info.steps.values())

        svc = SimulatedExternalService(ext_db)
        effects = svc.list_effects()
        assert [(e["service"], e["idempotency_key"], e["apply_count"]) for e in effects] == [
            ("notify_uploader", f"wf_{wf_id}:notify_uploader", 1),
            ("publish", f"wf_{wf_id}:publish", 1),
        ]

        # Replaying external calls with the same idempotency keys must be a harmless no-op.
        replay_pub = svc.publish_video(idempotency_key=f"wf_{wf_id}:publish", video_id=42)
        replay_email = svc.notify_uploader(
            idempotency_key=f"wf_{wf_id}:notify_uploader",
            video_id=42,
            url=replay_pub["url"],
        )
        assert replay_pub["already_existed"] is True
        assert replay_email["already_sent"] is True
        assert all(e["apply_count"] == 1 for e in svc.list_effects())
    finally:
        get_video_settings.cache_clear()


def test_demo_prints_reconnected_after_transient_db_outage(
    isolated_registry: None,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    importlib.reload(video_steps)

    class FakeClient:
        def __init__(self) -> None:
            self.calls = 0

        def __enter__(self) -> "FakeClient":
            return self

        def __exit__(self, *_: object) -> None:
            pass

        def submit(self, *args, **kwargs) -> int:
            return 7

        def status(self, wf_id: int) -> WorkflowStatusInfo:
            self.calls += 1
            if self.calls in (2, 3):
                raise OperationalError("SELECT 1", {}, Exception("restarting"))
            if self.calls == 1:
                return WorkflowStatusInfo(
                    id=wf_id,
                    name="process_video",
                    status=WorkflowStatus.RUNNING,
                    steps={"fetch_upload": StepStatus.RUNNING},
                )
            return WorkflowStatusInfo(
                id=wf_id,
                name="process_video",
                status=WorkflowStatus.SUCCEEDED,
                steps={"fetch_upload": StepStatus.SUCCEEDED},
            )

    monkeypatch.setattr(video_demo, "Client", FakeClient)
    exit_code = video_demo.main(["--poll-interval", "0", "--db-retry-timeout", "5"])

    assert exit_code == 0
    out = capsys.readouterr().out
    assert "Database unavailable (retrying poll...)" in out
    assert "Database reconnected" in out
    assert out.index("Database unavailable") < out.index("Database reconnected")
    assert "Finished workflow #7: SUCCEEDED" in out


def test_demo_exits_with_error_when_db_stays_down_past_timeout(
    isolated_registry: None,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    importlib.reload(video_steps)

    class AlwaysDownClient:
        def __enter__(self) -> "AlwaysDownClient":
            return self

        def __exit__(self, *_: object) -> None:
            pass

        def submit(self, *args, **kwargs) -> int:
            return 9

        def status(self, wf_id: int) -> WorkflowStatusInfo:
            raise OperationalError("SELECT 1", {}, Exception("db gone"))

    ticks = iter([0.0, 10.0, 61.0])
    monkeypatch.setattr(video_demo, "Client", AlwaysDownClient)
    monkeypatch.setattr(video_demo.time, "monotonic", lambda: next(ticks))

    exit_code = video_demo.main(["--poll-interval", "0", "--db-retry-timeout", "60"])

    assert exit_code == 1
    captured = capsys.readouterr()
    assert "Database unavailable (retrying poll...)" in captured.out
    assert "database remained unreachable for 60.0s" in captured.err
