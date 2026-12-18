"""Execution context passed to each workflow step function."""

from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any


class UndeclaredDependencyResultError(KeyError):
    """Raised when a step tries to read output of a step not listed in its after= list."""

    def __str__(self) -> str:
        # Keep the raw message readable instead of KeyError's repr-quoted string.
        return self.args[0] if self.args else ""


class StepResults(Mapping[str, Any]):
    """Read-only mapping of dependency outputs that explains undeclared lookups."""

    def __init__(self, step_name: str, results: Mapping[str, Any]) -> None:
        self._step_name = step_name
        self._data: dict[str, Any] = dict(results)

    def __getitem__(self, key: str) -> Any:
        if key not in self._data:
            raise UndeclaredDependencyResultError(
                f"Step {self._step_name!r} tried to access result for {key!r}, "
                f"which is not a declared dependency. Add {key!r} to after=[...] "
                "when adding this step to the Workflow."
            )
        return self._data[key]

    def __iter__(self) -> Iterator[str]:
        return iter(self._data)

    def __len__(self) -> int:
        return len(self._data)

    def __contains__(self, key: object) -> bool:
        return key in self._data

    def __repr__(self) -> str:
        return f"StepResults({self._data!r})"


@dataclass(frozen=True, slots=True)
class Context:
    """Immutable runtime context supplied to a step function."""

    input: Mapping[str, Any]
    results: Mapping[str, Any]
    idempotency_key: str
    workflow_id: int
    step_name: str
    attempt: int

    @classmethod
    def create(
        cls,
        *,
        workflow_id: int,
        step_name: str,
        attempt: int,
        workflow_input: Mapping[str, Any],
        dependency_results: Mapping[str, Any],
    ) -> "Context":
        """Build a read-only Context with the standard wf_{workflow_id}:{step_name} key."""
        return cls(
            input=MappingProxyType(dict(workflow_input)),
            results=StepResults(step_name=step_name, results=dependency_results),
            idempotency_key=f"wf_{workflow_id}:{step_name}",
            workflow_id=workflow_id,
            step_name=step_name,
            attempt=attempt,
        )
