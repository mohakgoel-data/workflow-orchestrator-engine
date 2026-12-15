"""Workflow and step state definitions plus strict transition validation."""

from enum import StrEnum


class WorkflowStatus(StrEnum):
    """Lifecycle states for a submitted workflow."""

    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"


class StepStatus(StrEnum):
    """Lifecycle states for an individual workflow step."""

    PENDING = "PENDING"
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"


class InvalidStateTransitionError(ValueError):
    """Raised when code attempts a workflow or step state transition forbidden by the spec."""


# Section 5.1 / resume behavior: every valid workflow (from_state -> allowed to_states).
ALLOWED_WORKFLOW_TRANSITIONS: dict[WorkflowStatus, frozenset[WorkflowStatus]] = {
    WorkflowStatus.RUNNING: frozenset(
        {WorkflowStatus.SUCCEEDED, WorkflowStatus.FAILED, WorkflowStatus.CANCELLED}
    ),
    WorkflowStatus.FAILED: frozenset({WorkflowStatus.RUNNING}),
    WorkflowStatus.SUCCEEDED: frozenset(),
    WorkflowStatus.CANCELLED: frozenset(),
}

# Section 5.5 of the Design Doc (+ CANCELLED -> PENDING on workflow resume).
ALLOWED_STEP_TRANSITIONS: dict[StepStatus, frozenset[StepStatus]] = {
    StepStatus.PENDING: frozenset({StepStatus.RUNNING, StepStatus.CANCELLED}),
    StepStatus.RUNNING: frozenset({StepStatus.SUCCEEDED, StepStatus.PENDING, StepStatus.FAILED}),
    StepStatus.FAILED: frozenset({StepStatus.PENDING}),
    StepStatus.CANCELLED: frozenset({StepStatus.PENDING}),
    StepStatus.SUCCEEDED: frozenset(),
}


def _assert_valid_transition(
    entity: str,
    current: StrEnum,
    target: StrEnum,
    transitions: dict,
) -> None:
    """Validate a state transition against a transition allow-list."""
    allowed = transitions.get(current, frozenset())
    if target not in allowed:
        raise InvalidStateTransitionError(
            f"Illegal {entity} state transition: {current.value} -> {target.value}"
        )


def assert_valid_workflow_transition(current: WorkflowStatus, target: WorkflowStatus) -> None:
    """Validate a workflow state transition against ALLOWED_WORKFLOW_TRANSITIONS."""
    _assert_valid_transition("workflow", current, target, ALLOWED_WORKFLOW_TRANSITIONS)


def assert_valid_step_transition(current: StepStatus, target: StepStatus) -> None:
    """Validate a step state transition against ALLOWED_STEP_TRANSITIONS."""
    _assert_valid_transition("step", current, target, ALLOWED_STEP_TRANSITIONS)
