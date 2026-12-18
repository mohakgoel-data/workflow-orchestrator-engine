"""End-to-end integration test for video_app with zero sleeps and idempotent external calls."""

import importlib
from pathlib import Path

import pytest
from sqlalchemy import Engine
from sqlalchemy.orm import Session, sessionmaker

import video_app.steps as video_steps
from orchestrator import Client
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
