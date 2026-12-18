"""PostgreSQL persistence operations for claiming, completing, and failing steps."""

import json
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from sqlalchemy import bindparam, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Session

from orchestrator.config import get_settings
from orchestrator.context import Context
from orchestrator.state_machine import StepStatus, WorkflowStatus


def _build_claim_sql(filter_by_types: bool) -> Any:
    type_clause = "AND s.step_type = ANY(:types)" if filter_by_types else ""
    return text(f"""
        UPDATE steps
        SET
            status = :running_status,
            worker_id = :worker_id,
            lease_expires_at = now() + make_interval(secs => :lease_seconds),
            claim_count = claim_count + 1,
            started_at = COALESCE(started_at, now())
        WHERE id = (
            SELECT s.id
            FROM steps s
            WHERE s.status = :pending_status
              AND s.next_run_at <= now()
              {type_clause}
              AND EXISTS (
                  SELECT 1
                  FROM workflows w
                  WHERE w.id = s.workflow_id
                    AND w.status = :workflow_running_status
              )
              AND NOT EXISTS (
                  SELECT 1
                  FROM step_dependencies d
                  JOIN steps up ON up.id = d.depends_on_step_id
                  WHERE d.step_id = s.id
                    AND up.status <> :succeeded_status
              )
            ORDER BY s.next_run_at, s.id
            FOR UPDATE OF s SKIP LOCKED
            LIMIT 1
        )
        RETURNING
            id,
            workflow_id,
            name,
            step_type,
            claim_count,
            retries_used,
            max_retries,
            max_claims,
            timeout_seconds,
            worker_id,
            lease_expires_at;
    """)


_CLAIM_NEXT_STEP_SQL = _build_claim_sql(filter_by_types=False)
_CLAIM_NEXT_STEP_FILTERED_SQL = _build_claim_sql(filter_by_types=True)

_GET_WORKFLOW_INPUT_SQL = text("""
    SELECT input
    FROM workflows
    WHERE id = :workflow_id;
""")

_GET_DEPENDENCY_RESULTS_SQL = text("""
    SELECT up.name, up.output
    FROM step_dependencies d
    JOIN steps up ON up.id = d.depends_on_step_id
    WHERE d.step_id = :step_id
    ORDER BY up.id;
""")

_LOCK_WORKFLOW_FOR_STEP_SQL = text("""
    SELECT w.id, w.status
    FROM workflows w
    JOIN steps s ON s.workflow_id = w.id
    WHERE s.id = :step_id
    FOR UPDATE OF w;
""")

_COMPLETE_STEP_SQL = text("""
    UPDATE steps
    SET
        status = :succeeded_status,
        output = :output,
        error = NULL,
        worker_id = NULL,
        lease_expires_at = NULL,
        finished_at = now()
    WHERE id = :step_id
      AND status = :running_status
      AND worker_id = :worker_id
      AND claim_count = :claim_count
      AND lease_expires_at > now()
    RETURNING id;
""").bindparams(bindparam("output", type_=JSONB))

_COUNT_UNFINISHED_STEPS_SQL = text("""
    SELECT count(*)
    FROM steps
    WHERE workflow_id = :workflow_id
      AND status <> :succeeded_status;
""")

_MARK_WORKFLOW_FINISHED_SQL = text("""
    UPDATE workflows
    SET
        status = :target_status,
        finished_at = now()
    WHERE id = :workflow_id
      AND status = :running_status;
""")

_FAIL_STEP_SQL = text("""
    UPDATE steps
    SET
        status = :failed_status,
        error = :error,
        worker_id = NULL,
        lease_expires_at = NULL,
        finished_at = now()
    WHERE id = :step_id
      AND status = :running_status
      AND worker_id = :worker_id
      AND claim_count = :claim_count
      AND lease_expires_at > now()
    RETURNING id;
""")


@dataclass(frozen=True, slots=True)
class ClaimedStep:
    """Snapshot of a step claimed by a worker for execution."""

    id: int
    workflow_id: int
    name: str
    step_type: str
    claim_count: int
    retries_used: int
    max_retries: int
    max_claims: int
    timeout_seconds: int | None
    worker_id: str
    lease_expires_at: datetime


def _normalize_output(output: dict[str, Any] | None) -> dict[str, Any] | None:
    if output is None:
        return None
    if not isinstance(output, dict):
        raise ValueError("Step output must be a dict (JSON object) or None.")
    try:
        serialized = json.dumps(output, allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"Step output is not JSON-serializable: {exc}") from exc
    return json.loads(serialized)


def _lock_workflow_for_step(session: Session, step_id: int) -> tuple[int, str] | None:
    row = session.execute(_LOCK_WORKFLOW_FOR_STEP_SQL, {"step_id": step_id}).one_or_none()
    if row is None:
        return None
    return int(row.id), str(row.status)


def claim_next_step(
    session: Session,
    worker_id: str,
    step_types: Sequence[str] | None = None,
    *,
    lease_seconds: int | None = None,
) -> ClaimedStep | None:
    """Atomically claim the next ready PENDING step using FOR UPDATE OF s SKIP LOCKED."""
    if not isinstance(worker_id, str) or not worker_id.strip():
        raise ValueError("worker_id must be a non-empty string.")

    effective_lease = get_settings().lease_seconds if lease_seconds is None else lease_seconds
    if effective_lease <= 0:
        raise ValueError(f"lease_seconds must be > 0, got {effective_lease}.")

    params: dict[str, Any] = {
        "running_status": StepStatus.RUNNING.value,
        "pending_status": StepStatus.PENDING.value,
        "workflow_running_status": WorkflowStatus.RUNNING.value,
        "succeeded_status": StepStatus.SUCCEEDED.value,
        "worker_id": worker_id,
        "lease_seconds": effective_lease,
    }

    if step_types is not None:
        types_list = list(step_types)
        if not types_list:
            return None
        sql = _CLAIM_NEXT_STEP_FILTERED_SQL
        params["types"] = types_list
    else:
        sql = _CLAIM_NEXT_STEP_SQL

    row = session.execute(sql, params).one_or_none()

    if row is None:
        return None

    return ClaimedStep(
        id=int(row.id),
        workflow_id=int(row.workflow_id),
        name=row.name,
        step_type=row.step_type,
        claim_count=int(row.claim_count),
        retries_used=int(row.retries_used),
        max_retries=int(row.max_retries),
        max_claims=int(row.max_claims),
        timeout_seconds=row.timeout_seconds,
        worker_id=row.worker_id,
        lease_expires_at=row.lease_expires_at,
    )


def build_context(session: Session, step: ClaimedStep) -> Context:
    """Build an immutable Context from workflow input and declared dependency outputs."""
    workflow_input = session.execute(
        _GET_WORKFLOW_INPUT_SQL,
        {"workflow_id": step.workflow_id},
    ).scalar_one()

    dep_rows = session.execute(
        _GET_DEPENDENCY_RESULTS_SQL,
        {"step_id": step.id},
    ).all()

    return Context.create(
        workflow_id=step.workflow_id,
        step_name=step.name,
        attempt=step.claim_count,
        workflow_input=workflow_input,
        dependency_results={row.name: row.output for row in dep_rows},
    )


def complete_step(
    session: Session,
    step_id: int,
    worker_id: str,
    claim_count: int,
    output: dict[str, Any] | None = None,
) -> bool:
    """Mark a RUNNING step SUCCEEDED if fenced, and finish the workflow if all steps succeeded."""
    normalized_output = _normalize_output(output)

    # Lock the workflow row first so concurrent final-step completions serialize
    # cleanly and maintain a strict (workflows -> steps) lock order.
    locked = _lock_workflow_for_step(session, step_id)
    if locked is None:
        return False
    workflow_id, workflow_status = locked

    updated_id = session.execute(
        _COMPLETE_STEP_SQL,
        {
            "step_id": step_id,
            "succeeded_status": StepStatus.SUCCEEDED.value,
            "running_status": StepStatus.RUNNING.value,
            "worker_id": worker_id,
            "claim_count": claim_count,
            "output": normalized_output,
        },
    ).scalar_one_or_none()

    if updated_id is None:
        return False

    if workflow_status == WorkflowStatus.RUNNING.value:
        remaining = session.execute(
            _COUNT_UNFINISHED_STEPS_SQL,
            {
                "workflow_id": workflow_id,
                "succeeded_status": StepStatus.SUCCEEDED.value,
            },
        ).scalar_one()
        if remaining == 0:
            session.execute(
                _MARK_WORKFLOW_FINISHED_SQL,
                {
                    "workflow_id": workflow_id,
                    "target_status": WorkflowStatus.SUCCEEDED.value,
                    "running_status": WorkflowStatus.RUNNING.value,
                },
            )

    return True


def fail_step(
    session: Session,
    step_id: int,
    worker_id: str,
    claim_count: int,
    error: str,
) -> bool:
    """Mark a RUNNING step FAILED if fenced, and mark its RUNNING workflow FAILED."""
    locked = _lock_workflow_for_step(session, step_id)
    if locked is None:
        return False
    workflow_id, workflow_status = locked

    updated_id = session.execute(
        _FAIL_STEP_SQL,
        {
            "step_id": step_id,
            "failed_status": StepStatus.FAILED.value,
            "running_status": StepStatus.RUNNING.value,
            "worker_id": worker_id,
            "claim_count": claim_count,
            "error": error,
        },
    ).scalar_one_or_none()

    if updated_id is None:
        return False

    if workflow_status == WorkflowStatus.RUNNING.value:
        session.execute(
            _MARK_WORKFLOW_FINISHED_SQL,
            {
                "workflow_id": workflow_id,
                "target_status": WorkflowStatus.FAILED.value,
                "running_status": WorkflowStatus.RUNNING.value,
            },
        )

    return True
