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
    """Raised when code attempts a step state transition forbidden by the spec."""


# Section 5.5 of the Design Doc: every valid (from_state -> allowed to_states).
ALLOWED_STEP_TRANSITIONS: dict[StepStatus, frozenset[StepStatus]] = {
    StepStatus.PENDING: frozenset({StepStatus.RUNNING, StepStatus.CANCELLED}),
    StepStatus.RUNNING: frozenset({StepStatus.SUCCEEDED, StepStatus.PENDING, StepStatus.FAILED}),
    StepStatus.FAILED: frozenset({StepStatus.PENDING}),
    StepStatus.SUCCEEDED: frozenset(),
    StepStatus.CANCELLED: frozenset(),
}


def assert_valid_step_transition(current: StepStatus, target: StepStatus) -> None:
    """Validate a step state transition against ALLOWED_STEP_TRANSITIONS."""
    allowed = ALLOWED_STEP_TRANSITIONS.get(current, frozenset())
    if target not in allowed:
        raise InvalidStateTransitionError(
            f"Illegal step state transition: {current.value} -> {target.value}"
        )
