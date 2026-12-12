"""Unit tests for the step state machine transitions."""

import pytest

from orchestrator.state_machine import (
    InvalidStateTransitionError,
    StepStatus,
    assert_valid_step_transition,
)


@pytest.mark.parametrize(
    ("current", "target"),
    [
        (StepStatus.PENDING, StepStatus.RUNNING),
        (StepStatus.PENDING, StepStatus.CANCELLED),
        (StepStatus.RUNNING, StepStatus.SUCCEEDED),
        (StepStatus.RUNNING, StepStatus.PENDING),
        (StepStatus.RUNNING, StepStatus.FAILED),
        (StepStatus.FAILED, StepStatus.PENDING),
    ],
)
def test_allowed_transitions(current: StepStatus, target: StepStatus) -> None:
    assert_valid_step_transition(current, target)


@pytest.mark.parametrize(
    ("current", "target"),
    [
        (StepStatus.PENDING, StepStatus.SUCCEEDED),
        (StepStatus.PENDING, StepStatus.FAILED),
        (StepStatus.RUNNING, StepStatus.CANCELLED),
        (StepStatus.SUCCEEDED, StepStatus.PENDING),
        (StepStatus.SUCCEEDED, StepStatus.RUNNING),
        (StepStatus.CANCELLED, StepStatus.PENDING),
        (StepStatus.FAILED, StepStatus.RUNNING),
    ],
)
def test_disallowed_transitions_raise(current: StepStatus, target: StepStatus) -> None:
    with pytest.raises(InvalidStateTransitionError):
        assert_valid_step_transition(current, target)
