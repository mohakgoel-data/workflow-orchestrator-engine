"""Workflow DAG definition for the video processing pipeline."""

import video_app.steps  # noqa: F401  # ensure all @step functions are registered
from orchestrator import Workflow


def build_process_video() -> Workflow:
    """Build the 10-step process_video workflow DAG."""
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
    return wf
