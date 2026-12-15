"""SQLAlchemy 2.0 ORM models for workflows, steps, and step_dependencies."""

from datetime import datetime
from typing import Any

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column, relationship

from orchestrator.db.base import Base
from orchestrator.state_machine import StepStatus, WorkflowStatus

_WORKFLOW_STATUS_VALUES = ", ".join(f"'{s.value}'" for s in WorkflowStatus)
_STEP_STATUS_VALUES = ", ".join(f"'{s.value}'" for s in StepStatus)


class WorkflowModel(Base):
    """One row per submitted workflow instance (Design Doc Section 5.1)."""

    __tablename__ = "workflows"
    __table_args__ = (
        UniqueConstraint("name", "idempotency_key", name="uq_workflows_name_idempotency_key"),
        CheckConstraint(
            f"status IN ({_WORKFLOW_STATUS_VALUES})",
            name="valid_workflow_status",
        ),
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    idempotency_key: Mapped[str | None] = mapped_column(String(255), nullable=True)
    input: Mapped[dict[str, Any]] = mapped_column(
        JSONB,
        nullable=False,
        server_default=text("'{}'::jsonb"),
    )
    status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        server_default=text(f"'{WorkflowStatus.RUNNING.value}'"),
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    steps: Mapped[list["StepModel"]] = relationship(
        back_populates="workflow",
        cascade="all, delete-orphan",
    )


class StepModel(Base):
    """One row per step inside a workflow instance (Design Doc Section 5.2)."""

    __tablename__ = "steps"
    __table_args__ = (
        UniqueConstraint("workflow_id", "name", name="uq_steps_workflow_id_name"),
        CheckConstraint(
            f"status IN ({_STEP_STATUS_VALUES})",
            name="valid_step_status",
        ),
        CheckConstraint(
            "status <> 'RUNNING' OR (worker_id IS NOT NULL AND lease_expires_at IS NOT NULL)",
            name="running_requires_lease",
        ),
        CheckConstraint("retries_used >= 0", name="non_negative_retries_used"),
        CheckConstraint("max_retries >= 0", name="non_negative_max_retries"),
        CheckConstraint("claim_count >= 0", name="non_negative_claim_count"),
        CheckConstraint("max_claims >= 1", name="positive_max_claims"),
        Index(
            "ix_steps_ready",
            "next_run_at",
            "id",
            postgresql_where=text("status = 'PENDING'"),
        ),
        Index(
            "ix_steps_running_lease",
            "lease_expires_at",
            postgresql_where=text("status = 'RUNNING'"),
        ),
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    workflow_id: Mapped[int] = mapped_column(
        BigInteger,
        ForeignKey("workflows.id", ondelete="CASCADE"),
        nullable=False,
    )
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    step_type: Mapped[str] = mapped_column(String(255), nullable=False)
    status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        server_default=text(f"'{StepStatus.PENDING.value}'"),
    )
    retries_used: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("0"))
    max_retries: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("0"))
    claim_count: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("0"))
    max_claims: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("10"))
    timeout_seconds: Mapped[int | None] = mapped_column(Integer, nullable=True)
    next_run_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )
    worker_id: Mapped[str | None] = mapped_column(String(128), nullable=True)
    lease_expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )
    output: Mapped[dict[str, Any] | None] = mapped_column(JSONB, nullable=True)
    error: Mapped[str | None] = mapped_column(Text, nullable=True)
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    workflow: Mapped[WorkflowModel] = relationship(back_populates="steps")


class StepDependencyModel(Base):
    """Directed edge between steps: step_id waits for depends_on_step_id (Section 5.3)."""

    __tablename__ = "step_dependencies"
    __table_args__ = (
        CheckConstraint("step_id <> depends_on_step_id", name="no_self_dependency"),
        Index("ix_step_dependencies_depends_on_step_id", "depends_on_step_id"),
    )

    step_id: Mapped[int] = mapped_column(
        BigInteger,
        ForeignKey("steps.id", ondelete="CASCADE"),
        primary_key=True,
    )
    depends_on_step_id: Mapped[int] = mapped_column(
        BigInteger,
        ForeignKey("steps.id", ondelete="CASCADE"),
        primary_key=True,
    )
