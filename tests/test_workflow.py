"""Unit tests for the Workflow DAG builder and validation rules."""

from dataclasses import FrozenInstanceError

import pytest

from orchestrator.registry import clear_registry, step
from orchestrator.workflow import (
    DuplicateWorkflowStepError,
    StepSpec,
    UnknownDependencyError,
    UnregisteredStepError,
    Workflow,
    WorkflowDefinitionError,
)


@pytest.fixture(autouse=True)
def reset_registry():
    """Keep the global step registry isolated per test."""
    clear_registry()
    yield
    clear_registry()


def _register_dummy(*names: str) -> None:
    for step_name in names:

        @step(name=step_name)
        def _fn(ctx):
            return {}


def test_linear_workflow() -> None:
    _register_dummy("extract", "transform", "load")

    wf = Workflow("etl")
    wf.add("extract")
    wf.add("transform", after=["extract"])
    wf.add("load", after=["transform"])

    assert len(wf) == 3
    assert wf.steps == (
        StepSpec(name="extract", step_type="extract", after=()),
        StepSpec(name="transform", step_type="transform", after=("extract",)),
        StepSpec(name="load", step_type="load", after=("transform",)),
    )


def test_process_video_shape() -> None:
    _register_dummy(
        "fetch_upload",
        "extract_metadata",
        "generate_thumbnails",
        "transcode_480p",
        "transcode_720p",
        "transcode_1080p",
        "build_manifest",
        "publish",
        "notify_uploader",
        "update_search_index",
    )

    wf = Workflow("process_video")
    wf.add("fetch_upload")
    wf.add("extract_metadata", after=["fetch_upload"])
    wf.add("generate_thumbnails", after=["fetch_upload"])
    wf.add("transcode_480p", after=["fetch_upload"])
    wf.add("transcode_720p", after=["fetch_upload"])
    wf.add("transcode_1080p", after=["fetch_upload"])
    wf.add(
        "build_manifest",
        after=[
            "extract_metadata",
            "generate_thumbnails",
            "transcode_480p",
            "transcode_720p",
            "transcode_1080p",
        ],
    )
    wf.add("publish", after=["build_manifest"])
    wf.add("notify_uploader", after=["publish"])
    wf.add("update_search_index", after=["publish"])

    assert len(wf) == 10
    by_name = {s.name: s for s in wf.steps}
    assert by_name["build_manifest"].after == (
        "extract_metadata",
        "generate_thumbnails",
        "transcode_480p",
        "transcode_720p",
        "transcode_1080p",
    )
    assert by_name["notify_uploader"].after == ("publish",)
    assert by_name["update_search_index"].after == ("publish",)


def test_insertion_order_preserved() -> None:
    _register_dummy("a", "b", "c", "d")

    wf = Workflow("ordered")
    wf.add("a")
    wf.add("c", after=["a"])
    wf.add("b", after=["a"])
    wf.add("d", after=["b", "c"])

    assert [s.name for s in wf.steps] == ["a", "c", "b", "d"]


def test_same_step_function_reused_under_different_names() -> None:
    _register_dummy("transcode")

    wf = Workflow("multi_res")
    wf.add("transcode_480p", step="transcode")
    wf.add("transcode_720p", step="transcode")
    wf.add("transcode_1080p", step="transcode")

    assert len(wf) == 3
    assert [s.name for s in wf.steps] == ["transcode_480p", "transcode_720p", "transcode_1080p"]
    assert all(s.step_type == "transcode" for s in wf.steps)


def test_duplicate_node_name_raises() -> None:
    _register_dummy("step_a", "step_b")

    wf = Workflow("dup")
    wf.add("node1", step="step_a")

    with pytest.raises(DuplicateWorkflowStepError):
        wf.add("node1", step="step_b")


def test_unregistered_step_raises() -> None:
    wf = Workflow("missing_step")

    with pytest.raises(UnregisteredStepError, match="did you import"):
        wf.add("node1", step="not_registered")


def test_unknown_dependency_raises() -> None:
    _register_dummy("a", "b")

    wf = Workflow("bad_dep")
    wf.add("a")

    with pytest.raises(UnknownDependencyError):
        wf.add("b", after=["not_added_yet"])


def test_bare_string_after_raises() -> None:
    _register_dummy("a", "b")

    wf = Workflow("bare_after")
    wf.add("a")

    with pytest.raises(WorkflowDefinitionError):
        wf.add("b", after="a")  # type: ignore[arg-type]


def test_repeated_dependency_names_in_after_raise() -> None:
    _register_dummy("a", "b")

    wf = Workflow("repeat_dep")
    wf.add("a")

    with pytest.raises(WorkflowDefinitionError):
        wf.add("b", after=["a", "a"])


@pytest.mark.parametrize("bad_name", ["", "   "])
def test_empty_workflow_name_raises(bad_name: str) -> None:
    with pytest.raises(WorkflowDefinitionError):
        Workflow(bad_name)


def test_mutating_returned_steps_has_no_effect() -> None:
    _register_dummy("a")

    wf = Workflow("immutable")
    wf.add("a")
    snapshot = wf.steps

    assert isinstance(snapshot, tuple)
    with pytest.raises(TypeError):
        snapshot[0] = snapshot[0]  # type: ignore[index]
    with pytest.raises(FrozenInstanceError):
        snapshot[0].name = "hacked"  # type: ignore[misc]
    with pytest.raises(AttributeError):
        wf.steps = ()  # type: ignore[misc]

    assert len(wf) == 1
    assert wf.steps[0].name == "a"
