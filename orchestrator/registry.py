"""Step decorator and global in-process step registry."""

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, overload


class DuplicateStepError(Exception):
    """Raised when registering a step whose name is already in the registry."""


class UnknownStepError(Exception):
    """Raised when looking up a step name that has not been registered."""


@dataclass(frozen=True, slots=True)
class StepDefinition:
    """Immutable metadata for a registered workflow step."""

    name: str
    func: Callable[..., Any]
    retries: int
    timeout: int | None
    max_claims: int


_REGISTRY: dict[str, StepDefinition] = {}


def _validate_step_args(
    name: str | None,
    retries: int,
    timeout: int | None,
    max_claims: int,
) -> None:
    if name is not None and (not isinstance(name, str) or not name.strip()):
        raise ValueError("Step name must be a non-empty string.")
    if retries < 0:
        raise ValueError(f"retries must be >= 0, got {retries}.")
    if max_claims < 1:
        raise ValueError(f"max_claims must be >= 1, got {max_claims}.")
    if timeout is not None and timeout <= 0:
        raise ValueError(f"timeout must be > 0 when set, got {timeout}.")


def _register_step(
    func: Callable[..., Any],
    name: str | None,
    retries: int,
    timeout: int | None,
    max_claims: int,
) -> Callable[..., Any]:
    step_name = func.__name__ if name is None else name
    if not step_name or not step_name.strip():
        raise ValueError("Step name must be a non-empty string.")
    if step_name in _REGISTRY:
        raise DuplicateStepError(f"Step {step_name!r} is already registered.")

    _REGISTRY[step_name] = StepDefinition(
        name=step_name,
        func=func,
        retries=retries,
        timeout=timeout,
        max_claims=max_claims,
    )
    return func


@overload
def step(func: Callable[..., Any], /) -> Callable[..., Any]: ...


@overload
def step(
    name: str | None = None,
    *,
    retries: int = 0,
    timeout: int | None = None,
    max_claims: int = 10,
) -> Callable[[Callable[..., Any]], Callable[..., Any]]: ...


def step(
    name: str | Callable[..., Any] | None = None,
    *,
    retries: int = 0,
    timeout: int | None = None,
    max_claims: int = 10,
) -> Callable[..., Any]:
    """Register a plain Python function as a durable workflow step.

    Supports both `@step(name="fetch", retries=3)` and bare `@step` / `@step()`.
    Returns the original function unchanged so it can still be called directly.
    """
    if callable(name):
        func = name
        _validate_step_args(None, retries, timeout, max_claims)
        return _register_step(func, None, retries, timeout, max_claims)

    _validate_step_args(name, retries, timeout, max_claims)

    def decorator(func: Callable[..., Any]) -> Callable[..., Any]:
        return _register_step(func, name, retries, timeout, max_claims)

    return decorator


def get_step(name: str) -> StepDefinition:
    """Return the StepDefinition for `name`, or raise UnknownStepError."""
    try:
        return _REGISTRY[name]
    except KeyError as exc:
        raise UnknownStepError(f"Step {name!r} is not registered.") from exc


def registered_steps() -> dict[str, StepDefinition]:
    """Return a shallow copy of all currently registered steps keyed by name."""
    return dict(_REGISTRY)


def clear_registry() -> None:
    """Remove all steps from the global registry (intended for test isolation)."""
    _REGISTRY.clear()
