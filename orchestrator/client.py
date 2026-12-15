"""Client API for submitting workflows and inspecting their status."""

import json
from dataclasses import dataclass
from typing import Any

from sqlalchemy import Engine, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session, sessionmaker

from orchestrator.db import (
    StepDependencyModel,
    StepModel,
    WorkflowModel,
    create_db_engine,
    create_session_factory,
    session_scope,
)
from orchestrator.registry import StepDefinition, get_step
from orchestrator.state_machine import StepStatus, WorkflowStatus
from orchestrator.workflow import StepSpec, Workflow


class IdempotencyConflictError(Exception):
    """Raised when an idempotency_key is reused with different input or workflow definition."""


class WorkflowNotFoundError(LookupError):
    """Raised when querying a workflow ID that does not exist."""


@dataclass(frozen=True, slots=True)
class WorkflowStatusInfo:
    """Snapshot of a workflow's status and each step's status."""

    id: int
    name: str
    status: WorkflowStatus
    steps: dict[str, StepStatus]


def _normalize_input(raw_input: dict[str, Any] | None) -> dict[str, Any]:
    payload = {} if raw_input is None else raw_input
    if not isinstance(payload, dict):
        raise ValueError("Workflow input must be a dict (JSON object) or None.")
    try:
        serialized = json.dumps(payload, allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"Workflow input is not JSON-serializable: {exc}") from exc
    return json.loads(serialized)


def _validate_idempotency_key(key: str | None) -> None:
    if key is None:
        return
    if not isinstance(key, str) or not key.strip():
        raise ValueError("idempotency_key must be a non-empty string when provided.")
    if len(key) > 255:
        raise ValueError(f"idempotency_key must be at most 255 characters, got {len(key)}.")


class Client:
    """Entry point for application code to submit and inspect workflows."""

    def __init__(
        self,
        database_url: str | None = None,
        session_factory: sessionmaker[Session] | None = None,
    ) -> None:
        if database_url is not None and session_factory is not None:
            raise ValueError("Pass either database_url or session_factory, not both.")

        if session_factory is not None:
            self._engine: Engine | None = None
            self._session_factory = session_factory
        else:
            self._engine = create_db_engine(database_url)
            self._session_factory = create_session_factory(self._engine)

    def close(self) -> None:
        """Dispose the underlying SQLAlchemy connection pool if owned by this Client."""
        if self._engine is not None:
            self._engine.dispose()

    def __enter__(self) -> "Client":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def submit(
        self,
        workflow: Workflow,
        input: dict[str, Any] | None = None,
        idempotency_key: str | None = None,
    ) -> int:
        """Persist a workflow, its step snapshots, and its dependency edges atomically."""
        if len(workflow) == 0:
            raise ValueError(f"Cannot submit empty workflow {workflow.name!r}.")

        normalized_input = _normalize_input(input)
        _validate_idempotency_key(idempotency_key)

        snapshots: list[tuple[StepSpec, StepDefinition]] = [
            (spec, get_step(spec.step_type)) for spec in workflow.steps
        ]

        with session_scope(self._session_factory) as session:
            base_insert = pg_insert(WorkflowModel).values(
                name=workflow.name,
                idempotency_key=idempotency_key,
                input=normalized_input,
                status=WorkflowStatus.RUNNING.value,
            )

            if idempotency_key is None:
                workflow_id = session.execute(base_insert.returning(WorkflowModel.id)).scalar_one()
            else:
                stmt = base_insert.on_conflict_do_nothing(
                    constraint="uq_workflows_name_idempotency_key"
                ).returning(WorkflowModel.id)
                workflow_id = session.execute(stmt).scalar_one_or_none()
                if workflow_id is None:
                    return self._verify_existing_submission(
                        session, workflow, idempotency_key, normalized_input
                    )

            self._insert_steps_and_dependencies(session, int(workflow_id), snapshots)
            return int(workflow_id)

    def _verify_existing_submission(
        self,
        session: Session,
        workflow: Workflow,
        idempotency_key: str,
        normalized_input: dict[str, Any],
    ) -> int:
        existing = session.execute(
            select(WorkflowModel.id, WorkflowModel.input).where(
                WorkflowModel.name == workflow.name,
                WorkflowModel.idempotency_key == idempotency_key,
            )
        ).one()

        if existing.input != normalized_input:
            raise IdempotencyConflictError(
                f"Idempotency key {idempotency_key!r} for workflow {workflow.name!r} "
                "was already submitted with different input."
            )

        existing_steps = session.execute(
            select(StepModel.id, StepModel.name, StepModel.step_type)
            .where(StepModel.workflow_id == existing.id)
            .order_by(StepModel.id)
        ).all()
        name_by_id = {row.id: row.name for row in existing_steps}

        dep_rows = session.execute(
            select(StepDependencyModel.step_id, StepDependencyModel.depends_on_step_id).where(
                StepDependencyModel.step_id.in_(name_by_id.keys())
            )
        ).all()
        deps_by_step_id: dict[int, set[str]] = {step_id: set() for step_id in name_by_id}
        for row in dep_rows:
            deps_by_step_id[row.step_id].add(name_by_id[row.depends_on_step_id])

        existing_sig = [
            (row.name, row.step_type, frozenset(deps_by_step_id[row.id]))
            for row in existing_steps
        ]
        submitted_sig = [
            (spec.name, spec.step_type, frozenset(spec.after)) for spec in workflow.steps
        ]
        if existing_sig != submitted_sig:
            raise IdempotencyConflictError(
                f"Idempotency key {idempotency_key!r} for workflow {workflow.name!r} "
                "was already submitted with a different workflow definition."
            )

        return int(existing.id)

    def _insert_steps_and_dependencies(
        self,
        session: Session,
        workflow_id: int,
        snapshots: list[tuple[StepSpec, StepDefinition]],
    ) -> None:
        step_models = [
            StepModel(
                workflow_id=workflow_id,
                name=spec.name,
                step_type=spec.step_type,
                status=StepStatus.PENDING.value,
                max_retries=step_def.retries,
                timeout_seconds=step_def.timeout,
                max_claims=step_def.max_claims,
            )
            for spec, step_def in snapshots
        ]
        session.add_all(step_models)
        session.flush()

        id_by_name = {model.name: model.id for model in step_models}
        dep_models = [
            StepDependencyModel(
                step_id=id_by_name[spec.name],
                depends_on_step_id=id_by_name[dep_name],
            )
            for spec, _ in snapshots
            for dep_name in spec.after
        ]
        if dep_models:
            session.add_all(dep_models)

    def status(self, workflow_id: int) -> WorkflowStatusInfo:
        """Return a snapshot-consistent view of a workflow and all its step statuses."""
        with self._session_factory() as session:
            # Single LEFT OUTER JOIN reads workflows and steps from one MVCC snapshot
            # so status() cannot observe a torn state under READ COMMITTED isolation.
            rows = session.execute(
                select(
                    WorkflowModel.id,
                    WorkflowModel.name,
                    WorkflowModel.status,
                    StepModel.name.label("step_name"),
                    StepModel.status.label("step_status"),
                )
                .outerjoin(StepModel, StepModel.workflow_id == WorkflowModel.id)
                .where(WorkflowModel.id == workflow_id)
                .order_by(StepModel.id)
            ).all()

            if not rows:
                raise WorkflowNotFoundError(f"Workflow {workflow_id} not found.")

            first = rows[0]
            return WorkflowStatusInfo(
                id=int(first.id),
                name=first.name,
                status=WorkflowStatus(first.status),
                steps={
                    row.step_name: StepStatus(row.step_status)
                    for row in rows
                    if row.step_name is not None
                },
            )
