"""Initial schema: workflows, steps, and step_dependencies.

Revision ID: 0001_initial_schema
Revises:
Create Date: 2026-12-13

"""

from collections.abc import Sequence

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision: str = "0001_initial_schema"
down_revision: str | Sequence[str] | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "workflows",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("name", sa.String(length=255), nullable=False),
        sa.Column("idempotency_key", sa.String(length=255), nullable=True),
        sa.Column(
            "input",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
        ),
        sa.Column(
            "status",
            sa.String(length=32),
            server_default=sa.text("'RUNNING'"),
            nullable=False,
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint(
            "status IN ('RUNNING', 'SUCCEEDED', 'FAILED', 'CANCELLED')",
            name=op.f("ck_workflows_valid_workflow_status"),
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_workflows")),
        sa.UniqueConstraint("name", "idempotency_key", name="uq_workflows_name_idempotency_key"),
    )

    op.create_table(
        "steps",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("workflow_id", sa.BigInteger(), nullable=False),
        sa.Column("name", sa.String(length=255), nullable=False),
        sa.Column("step_type", sa.String(length=255), nullable=False),
        sa.Column(
            "status",
            sa.String(length=32),
            server_default=sa.text("'PENDING'"),
            nullable=False,
        ),
        sa.Column("retries_used", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.Column("max_retries", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.Column("claim_count", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.Column("max_claims", sa.Integer(), server_default=sa.text("10"), nullable=False),
        sa.Column("timeout_seconds", sa.Integer(), nullable=True),
        sa.Column(
            "next_run_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("worker_id", sa.String(length=128), nullable=True),
        sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("output", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("error", sa.Text(), nullable=True),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint(
            "status IN ('PENDING', 'RUNNING', 'SUCCEEDED', 'FAILED', 'CANCELLED')",
            name=op.f("ck_steps_valid_step_status"),
        ),
        sa.CheckConstraint(
            "status <> 'RUNNING' OR (worker_id IS NOT NULL AND lease_expires_at IS NOT NULL)",
            name=op.f("ck_steps_running_requires_lease"),
        ),
        sa.CheckConstraint("retries_used >= 0", name=op.f("ck_steps_non_negative_retries_used")),
        sa.CheckConstraint("max_retries >= 0", name=op.f("ck_steps_non_negative_max_retries")),
        sa.CheckConstraint("claim_count >= 0", name=op.f("ck_steps_non_negative_claim_count")),
        sa.CheckConstraint("max_claims >= 1", name=op.f("ck_steps_positive_max_claims")),
        sa.ForeignKeyConstraint(
            ["workflow_id"],
            ["workflows.id"],
            name=op.f("fk_steps_workflow_id_workflows"),
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_steps")),
        sa.UniqueConstraint("workflow_id", "name", name="uq_steps_workflow_id_name"),
    )
    op.create_index(
        "ix_steps_ready",
        "steps",
        ["next_run_at", "id"],
        unique=False,
        postgresql_where=sa.text("status = 'PENDING'"),
    )
    op.create_index(
        "ix_steps_running_lease",
        "steps",
        ["lease_expires_at"],
        unique=False,
        postgresql_where=sa.text("status = 'RUNNING'"),
    )

    op.create_table(
        "step_dependencies",
        sa.Column("step_id", sa.BigInteger(), nullable=False),
        sa.Column("depends_on_step_id", sa.BigInteger(), nullable=False),
        sa.CheckConstraint(
            "step_id <> depends_on_step_id",
            name=op.f("ck_step_dependencies_no_self_dependency"),
        ),
        sa.ForeignKeyConstraint(
            ["depends_on_step_id"],
            ["steps.id"],
            name=op.f("fk_step_dependencies_depends_on_step_id_steps"),
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["step_id"],
            ["steps.id"],
            name=op.f("fk_step_dependencies_step_id_steps"),
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("step_id", "depends_on_step_id", name=op.f("pk_step_dependencies")),
    )
    op.create_index(
        "ix_step_dependencies_depends_on_step_id",
        "step_dependencies",
        ["depends_on_step_id"],
        unique=False,
    )


def downgrade() -> None:
    op.drop_index("ix_step_dependencies_depends_on_step_id", table_name="step_dependencies")
    op.drop_table("step_dependencies")
    op.drop_index(
        "ix_steps_running_lease",
        table_name="steps",
        postgresql_where=sa.text("status = 'RUNNING'"),
    )
    op.drop_index(
        "ix_steps_ready",
        table_name="steps",
        postgresql_where=sa.text("status = 'PENDING'"),
    )
    op.drop_table("steps")
    op.drop_table("workflows")
