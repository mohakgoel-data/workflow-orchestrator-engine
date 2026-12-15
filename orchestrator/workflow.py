"""Workflow DAG definition and validation."""

from collections.abc import Sequence
from dataclasses import dataclass

from orchestrator.registry import UnknownStepError, get_step


class WorkflowDefinitionError(ValueError):
    """Base error for invalid workflow definitions."""


class DuplicateWorkflowStepError(WorkflowDefinitionError):
    """Raised when adding two nodes with the same name to a workflow."""


class UnknownDependencyError(WorkflowDefinitionError):
    """Raised when `after` references a node that has not been added yet."""


class UnregisteredStepError(WorkflowDefinitionError):
    """Raised when a workflow node references an unregistered @step type."""


@dataclass(frozen=True, slots=True)
class StepSpec:
    """Immutable specification of a single node in a workflow DAG."""

    name: str
    step_type: str
    after: tuple[str, ...]


class Workflow:
    """A validated directed acyclic graph (DAG) of workflow steps."""

    def __init__(self, name: str) -> None:
        if not isinstance(name, str) or not name.strip():
            raise WorkflowDefinitionError("Workflow name must be a non-empty string.")
        self.name = name
        self._steps: dict[str, StepSpec] = {}

    def add(
        self,
        name: str,
        step: str | None = None,
        after: Sequence[str] | None = None,
    ) -> "Workflow":
        """Add a step node to the workflow DAG, validating dependencies in order."""
        step_type = name if step is None else step
        if not isinstance(step_type, str):
            raise WorkflowDefinitionError("step must be a string or None.")
        try:
            get_step(step_type)
        except UnknownStepError as exc:
            raise UnregisteredStepError(
                f"Step type {step_type!r} is not registered "
                "(did you import the module that defines it?)."
            ) from exc

        if not isinstance(name, str) or not name.strip():
            raise WorkflowDefinitionError("Step node name must be a non-empty string.")
        if name in self._steps:
            raise DuplicateWorkflowStepError(
                f"Step {name!r} is already defined in workflow {self.name!r}."
            )

        if after is None:
            deps: tuple[str, ...] = ()
        else:
            if not isinstance(after, (list, tuple)) or not all(
                isinstance(dep, str) for dep in after
            ):
                raise WorkflowDefinitionError(
                    "`after` must be a list or tuple of step name strings."
                )
            for dep in after:
                if dep not in self._steps:
                    raise UnknownDependencyError(
                        f"Step {name!r} depends on {dep!r}, which has not been added yet."
                    )
            if len(set(after)) != len(after):
                raise WorkflowDefinitionError(
                    f"Step {name!r} lists duplicate dependencies in `after`: {after!r}."
                )
            deps = tuple(after)

        self._steps[name] = StepSpec(name=name, step_type=step_type, after=deps)
        return self

    @property
    def steps(self) -> tuple[StepSpec, ...]:
        """Return an immutable snapshot of the workflow steps in topological order."""
        return tuple(self._steps.values())

    def __len__(self) -> int:
        return len(self._steps)
