"""Worker process loop, signal handling, and CLI entrypoint."""

import argparse
import importlib
import logging
import os
import secrets
import signal
import socket
import threading
import traceback
from collections.abc import Mapping, Sequence
from types import FrameType

import psycopg
from sqlalchemy import Engine
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session, sessionmaker

from orchestrator.config import get_settings
from orchestrator.db import create_db_engine, create_session_factory, session_scope
from orchestrator.registry import StepDefinition, registered_steps
from orchestrator.store import build_context, claim_next_step, complete_step, fail_step

logger = logging.getLogger(__name__)


def make_worker_id() -> str:
    """Return a unique worker identifier combining host, PID, and a random suffix."""
    hostname = socket.gethostname()
    pid = os.getpid()
    suffix = secrets.token_hex(4)
    return f"{hostname}-{pid}-{suffix}"


class Worker:
    """Claims ready steps from PostgreSQL and executes their registered functions."""

    def __init__(
        self,
        database_url: str | None = None,
        *,
        session_factory: sessionmaker[Session] | None = None,
        registry: Mapping[str, StepDefinition] | None = None,
        worker_id: str | None = None,
        poll_interval_seconds: float | None = None,
        lease_seconds: int | None = None,
    ) -> None:
        if database_url is not None and session_factory is not None:
            raise ValueError("Pass either database_url or session_factory, not both.")

        if session_factory is not None:
            self._engine: Engine | None = None
            self._session_factory = session_factory
        else:
            self._engine = create_db_engine(database_url)
            self._session_factory = create_session_factory(self._engine)

        settings = get_settings()
        self._registry = dict(registry) if registry is not None else None
        self.worker_id = worker_id or make_worker_id()
        self.poll_interval_seconds = (
            settings.poll_interval_seconds
            if poll_interval_seconds is None
            else poll_interval_seconds
        )
        self.lease_seconds = settings.lease_seconds if lease_seconds is None else lease_seconds
        self._stop_requested = threading.Event()

    def close(self) -> None:
        """Dispose the underlying engine if owned by this Worker."""
        if self._engine is not None:
            self._engine.dispose()

    def __enter__(self) -> "Worker":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def request_stop(self) -> None:
        """Signal run_forever() to stop after the current step finishes."""
        self._stop_requested.set()

    def _active_registry(self) -> Mapping[str, StepDefinition]:
        return self._registry if self._registry is not None else registered_steps()

    def _record_failure(
        self,
        *,
        step_id: int,
        workflow_id: int,
        step_name: str,
        claim_count: int,
        error_text: str,
    ) -> None:
        with session_scope(self._session_factory) as session:
            accepted = fail_step(session, step_id, self.worker_id, claim_count, error_text)
        if not accepted:
            logger.warning(
                "Fencing rejected failure for worker_id=%s workflow_id=%s step=%s; "
                "discarding outcome",
                self.worker_id,
                workflow_id,
                step_name,
            )

    def run_once(self) -> bool:
        """Claim and execute at most one ready step. Returns True if a step was claimed."""
        registry = self._active_registry()
        step_types = list(registry.keys())

        with session_scope(self._session_factory) as session:
            claimed = claim_next_step(
                session,
                self.worker_id,
                step_types=step_types,
                lease_seconds=self.lease_seconds,
            )
            if claimed is None:
                return False
            ctx = build_context(session, claimed)

        step_def = registry[claimed.step_type]
        logger.info(
            "Starting step worker_id=%s workflow_id=%s step=%s attempt=%s",
            self.worker_id,
            claimed.workflow_id,
            claimed.name,
            claimed.claim_count,
        )

        try:
            output = step_def.func(ctx)
        except Exception:
            error_text = traceback.format_exc()
            logger.warning(
                "Step raised an exception worker_id=%s workflow_id=%s step=%s",
                self.worker_id,
                claimed.workflow_id,
                claimed.name,
            )
            self._record_failure(
                step_id=claimed.id,
                workflow_id=claimed.workflow_id,
                step_name=claimed.name,
                claim_count=claimed.claim_count,
                error_text=error_text,
            )
            return True

        try:
            with session_scope(self._session_factory) as session:
                accepted = complete_step(
                    session,
                    claimed.id,
                    self.worker_id,
                    claimed.claim_count,
                    output,
                )
        except ValueError:
            error_text = traceback.format_exc()
            logger.warning(
                "Step returned non-serializable output worker_id=%s workflow_id=%s step=%s",
                self.worker_id,
                claimed.workflow_id,
                claimed.name,
            )
            self._record_failure(
                step_id=claimed.id,
                workflow_id=claimed.workflow_id,
                step_name=claimed.name,
                claim_count=claimed.claim_count,
                error_text=error_text,
            )
            return True

        if not accepted:
            logger.warning(
                "Fencing rejected completion for worker_id=%s workflow_id=%s step=%s; "
                "discarding result",
                self.worker_id,
                claimed.workflow_id,
                claimed.name,
            )
        else:
            logger.info(
                "Completed step worker_id=%s workflow_id=%s step=%s",
                self.worker_id,
                claimed.workflow_id,
                claimed.name,
            )

        return True

    def run_forever(self, *, exit_when_idle: bool = False) -> None:
        """Poll for ready steps until stopped or (when exit_when_idle) nothing is ready."""
        previous_handlers: dict[int, object] = {}
        is_main_thread = threading.current_thread() is threading.main_thread()

        if is_main_thread:
            def _handle_stop(signum: int, _frame: FrameType | None) -> None:
                logger.info(
                    "Stop signal received (%s) worker_id=%s; finishing current step",
                    signum,
                    self.worker_id,
                )
                self.request_stop()

            for sig in (signal.SIGINT, getattr(signal, "SIGTERM", None)):
                if sig is not None:
                    previous_handlers[sig] = signal.getsignal(sig)
                    signal.signal(sig, _handle_stop)

        try:
            while not self._stop_requested.is_set():
                try:
                    did_work = self.run_once()
                except (SQLAlchemyError, psycopg.Error):
                    logger.exception(
                        "Database error in worker loop worker_id=%s; retrying after %.2fs",
                        self.worker_id,
                        self.poll_interval_seconds,
                    )
                    self._stop_requested.wait(self.poll_interval_seconds)
                    continue

                if not did_work:
                    if exit_when_idle:
                        break
                    self._stop_requested.wait(self.poll_interval_seconds)
        finally:
            for sig, handler in previous_handlers.items():
                signal.signal(sig, handler)  # type: ignore[arg-type]


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for `python -m orchestrator.worker`."""
    parser = argparse.ArgumentParser(description="Run a durable workflow worker.")
    parser.add_argument(
        "--steps",
        required=True,
        help="Dotted Python module path that registers @step functions (e.g. video_app.steps).",
    )
    parser.add_argument(
        "--exit-when-idle",
        action="store_true",
        help="Exit as soon as no ready steps remain.",
    )
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )

    importlib.import_module(args.steps)
    with Worker() as worker:
        logger.info("Worker started worker_id=%s steps_module=%s", worker.worker_id, args.steps)
        worker.run_forever(exit_when_idle=args.exit_when_idle)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
