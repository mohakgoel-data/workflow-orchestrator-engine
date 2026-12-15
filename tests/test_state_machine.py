"""Unit tests for workflow and step state machine transitions."""

import pytest

from orchestrator.state_machine import (
    InvalidStateTransitionError,
    StepStatus,
    WorkflowStatus,
    assert_valid_step_transition,
    assert_valid_workflow_transition,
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
        (StepStatus.CANCELLED, StepStatus.PENDING),
    ],
)
def test_allowed_step_transitions(current: StepStatus, target: StepStatus) -> None:
    assert_valid_step_transition(current, target)


@pytest.mark.parametrize(
    ("current", "target"),
    [
        (StepStatus.PENDING, StepStatus.SUCCEEDED),
        (StepStatus.PENDING, StepStatus.FAILED),
        (StepStatus.RUNNING, StepStatus.CANCELLED),
        (StepStatus.SUCCEEDED, StepStatus.PENDING),
        (StepStatus.SUCCEEDED, StepStatus.RUNNING),
        (StepStatus.CANCELLED, StepStatus.RUNNING),
        (StepStatus.CANCELLED, StepStatus.SUCCEEDED),
        (StepStatus.FAILED, StepStatus.RUNNING),
    ],
)
def test_disallowed_step_transitions_raise(current: StepStatus, target: StepStatus) -> None:
    with pytest.raises(InvalidStateTransitionError):
        assert_valid_step_transition(current, target)


@pytest.mark.parametrize(
    ("current", "target"),
    [
        (WorkflowStatus.RUNNING, WorkflowStatus.SUCCEEDED),
        (WorkflowStatus.RUNNING, WorkflowStatus.FAILED),
        (WorkflowStatus.RUNNING, WorkflowStatus.CANCELLED),
        (WorkflowStatus.FAILED, WorkflowStatus.RUNNING),
    ],
)
def test_allowed_workflow_transitions(current: WorkflowStatus, target: WorkflowStatus) -> None:
    assert_valid_workflow_transition(current, target)


@pytest.mark.parametrize(
    ("current", "target"),
    [
        (WorkflowStatus.RUNNING, WorkflowStatus.RUNNING),
        (WorkflowStatus.FAILED, WorkflowStatus.SUCCEEDED),
        (WorkflowStatus.FAILED, WorkflowStatus.CANCELLED),
        (WorkflowStatus.SUCCEEDED, WorkflowStatus.RUNNING),
        (WorkflowStatus.SUCCEEDED, WorkflowStatus.FAILED),
        (WorkflowStatus.CANCELLED, WorkflowStatus.RUNNING),
        (WorkflowStatus.CANCELLED, WorkflowStatus.FAILED),
    ],
)
def test_disallowed_workflow_transitions_raise(
    current: WorkflowStatus, target: WorkflowStatus
) -> None:
    with pytest.raises(InvalidStateTransitionError):
        assert_valid_workflow_transition(current, target)
