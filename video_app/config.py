"""Configuration for the video_app sample pipeline."""

from functools import lru_cache
from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class VideoAppSettings(BaseSettings):
    """Sleep ranges and external-service state path for video_app."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        env_prefix="VIDEO_APP_",
        extra="ignore",
    )

    fetch_sleep_min: float = Field(default=1.0, ge=0)
    fetch_sleep_max: float = Field(default=2.0, ge=0)
    transcode_sleep_min: float = Field(default=3.0, ge=0)
    transcode_sleep_max: float = Field(default=5.0, ge=0)
    step_sleep_min: float = Field(default=0.5, ge=0)
    step_sleep_max: float = Field(default=1.2, ge=0)
    external_service_db_path: Path = Field(default=Path(".video_app_state.db"))


@lru_cache(maxsize=1)
def get_video_settings() -> VideoAppSettings:
    """Return cached video_app settings."""
    return VideoAppSettings()
