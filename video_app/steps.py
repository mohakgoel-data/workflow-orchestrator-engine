"""Ten video-processing workflow steps demonstrating durable orchestration."""

import random
import time
from typing import Any

from orchestrator import Context, step
from video_app.config import get_video_settings
from video_app.external_service import SimulatedExternalService


def _sleep_range(min_s: float, max_s: float) -> None:
    if max_s <= 0 and min_s <= 0:
        return
    low, high = (min_s, max_s) if min_s <= max_s else (max_s, min_s)
    time.sleep(random.uniform(low, high))


def _transcode(ctx: Context, resolution: str) -> dict[str, Any]:
    cfg = get_video_settings()
    source_path = ctx.results["fetch_upload"]["path"]
    _sleep_range(cfg.transcode_sleep_min, cfg.transcode_sleep_max)
    video_id = ctx.input["video_id"]
    return {
        "file": f"/tmp/out/{video_id}_{resolution}.mp4",
        "resolution": resolution,
        "source": source_path,
    }


@step(name="fetch_upload", retries=3)
def fetch_upload(ctx: Context) -> dict[str, Any]:
    cfg = get_video_settings()
    _sleep_range(cfg.fetch_sleep_min, cfg.fetch_sleep_max)
    return {"path": f"/tmp/uploads/{ctx.input['video_id']}.mp4"}


@step(name="extract_metadata")
def extract_metadata(ctx: Context) -> dict[str, Any]:
    cfg = get_video_settings()
    source_path = ctx.results["fetch_upload"]["path"]
    _sleep_range(cfg.step_sleep_min, cfg.step_sleep_max)
    return {"duration_s": 212, "codec": "h264", "source": source_path}


@step(name="generate_thumbnails")
def generate_thumbnails(ctx: Context) -> dict[str, Any]:
    cfg = get_video_settings()
    source_path = ctx.results["fetch_upload"]["path"]
    _sleep_range(cfg.step_sleep_min, cfg.step_sleep_max)
    return {"thumbnails": ["t1.jpg", "t2.jpg", "t3.jpg"], "source": source_path}


@step(name="transcode_480p", retries=2, timeout=30)
def transcode_480p(ctx: Context) -> dict[str, Any]:
    return _transcode(ctx, "480p")


@step(name="transcode_720p", retries=2, timeout=30)
def transcode_720p(ctx: Context) -> dict[str, Any]:
    return _transcode(ctx, "720p")


@step(name="transcode_1080p", retries=2, timeout=30)
def transcode_1080p(ctx: Context) -> dict[str, Any]:
    return _transcode(ctx, "1080p")


@step(name="build_manifest")
def build_manifest(ctx: Context) -> dict[str, Any]:
    cfg = get_video_settings()
    _sleep_range(cfg.step_sleep_min, cfg.step_sleep_max)
    metadata = ctx.results["extract_metadata"]
    thumbs = ctx.results["generate_thumbnails"]["thumbnails"]
    renditions = [
        ctx.results["transcode_480p"]["file"],
        ctx.results["transcode_720p"]["file"],
        ctx.results["transcode_1080p"]["file"],
    ]
    return {
        "manifest": f"/tmp/out/{ctx.input['video_id']}/playlist.m3u8",
        "files": renditions,
        "thumbnails": thumbs,
        "duration_s": metadata["duration_s"],
    }


@step(name="publish", retries=3)
def publish(ctx: Context) -> dict[str, Any]:
    cfg = get_video_settings()
    _sleep_range(cfg.step_sleep_min, cfg.step_sleep_max)
    manifest = ctx.results["build_manifest"]["manifest"]
    result = SimulatedExternalService().publish_video(
        idempotency_key=ctx.idempotency_key,
        video_id=int(ctx.input["video_id"]),
    )
    return {**result, "manifest": manifest}


@step(name="notify_uploader")
def notify_uploader(ctx: Context) -> dict[str, Any]:
    cfg = get_video_settings()
    _sleep_range(cfg.step_sleep_min, cfg.step_sleep_max)
    url = ctx.results["publish"]["url"]
    return SimulatedExternalService().notify_uploader(
        idempotency_key=ctx.idempotency_key,
        video_id=int(ctx.input["video_id"]),
        url=url,
    )


@step(name="update_search_index")
def update_search_index(ctx: Context) -> dict[str, Any]:
    cfg = get_video_settings()
    _sleep_range(cfg.step_sleep_min, cfg.step_sleep_max)
    url = ctx.results["publish"]["url"]
    return {"indexed": True, "video_id": ctx.input["video_id"], "url": url}
