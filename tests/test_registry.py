"""Unit tests for the @step decorator and global step registry."""

import pytest

from orchestrator.registry import (
    DuplicateStepError,
    StepDefinition,
    UnknownStepError,
    clear_registry,
    get_step,
    registered_steps,
    step,
)


@pytest.fixture(autouse=True)
def reset_registry():
    """Ensure every test starts and ends with an empty step registry."""
    clear_registry()
    yield
    clear_registry()


def test_decorator_returns_original_function_unchanged() -> None:
    def raw_fn(ctx):
        return {"ok": ctx["v"]}

    decorated = step(name="unchanged")(raw_fn)

    assert decorated is raw_fn
    assert decorated({"v": 42}) == {"ok": 42}


def test_default_name_comes_from_function() -> None:
    @step()
    def extract_metadata(ctx):
        return {}

    definition = get_step("extract_metadata")
    assert isinstance(definition, StepDefinition)
    assert definition.name == "extract_metadata"
    assert definition.func is extract_metadata
    assert definition.retries == 0
    assert definition.timeout is None
    assert definition.max_claims == 10


def test_bare_decorator_uses_function_name() -> None:
    @step
    def bare_step(ctx):
        return {}

    assert get_step("bare_step").func is bare_step


def test_custom_name_and_options_work() -> None:
    @step(name="transcode_480p", retries=2, timeout=30, max_claims=5)
    def transcode(ctx):
        return {}

    definition = get_step("transcode_480p")
    assert definition.name == "transcode_480p"
    assert definition.retries == 2
    assert definition.timeout == 30
    assert definition.max_claims == 5
    assert "transcode" not in registered_steps()


def test_duplicate_name_raises() -> None:
    @step(name="fetch_upload")
    def first(ctx):
        return {}

    with pytest.raises(DuplicateStepError):

        @step(name="fetch_upload")
        def second(ctx):
            return {}


def test_registry_is_cleared_between_tests() -> None:
    assert registered_steps() == {}

    @step(name="fetch_upload")
    def fresh(ctx):
        return {}

    assert "fetch_upload" in registered_steps()


def test_unknown_name_raises() -> None:
    with pytest.raises(UnknownStepError):
        get_step("does_not_exist")


@pytest.mark.parametrize(
    "kwargs",
    [
        {"name": ""},
        {"name": "   "},
        {"retries": -1},
        {"max_claims": 0},
        {"max_claims": -3},
        {"timeout": 0},
        {"timeout": -10},
    ],
)
def test_invalid_arguments_raise(kwargs: dict) -> None:
    with pytest.raises(ValueError):

        @step(**kwargs)
        def invalid(ctx):
            return {}


def test_registered_steps_returns_copy() -> None:
    @step(name="step_a")
    def step_a(ctx):
        return {}

    snapshot = registered_steps()
    snapshot.clear()
    assert "step_a" in registered_steps()
