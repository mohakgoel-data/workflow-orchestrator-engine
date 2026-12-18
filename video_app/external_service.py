"""Simulated idempotent external services (publishing & notifications)."""

import json
import sqlite3
from pathlib import Path
from typing import Any

from video_app.config import get_video_settings


class SimulatedExternalService:
    """SQLite-backed external SaaS simulator keyed by (service, idempotency_key).

    Using SQLite gives cross-process ACID deduplication when multiple worker
    processes run in separate terminals, without polluting the orchestrator DB.
    """

    def __init__(self, db_path: Path | None = None) -> None:
        self._db_path = db_path or get_video_settings().external_service_db_path
        self._ensure_schema()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self._db_path, timeout=10.0)
        conn.row_factory = sqlite3.Row
        return conn

    def _ensure_schema(self) -> None:
        with self._connect() as conn:
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS external_effects (
                    service TEXT NOT NULL,
                    idempotency_key TEXT NOT NULL,
                    response_json TEXT NOT NULL,
                    apply_count INTEGER NOT NULL DEFAULT 1,
                    PRIMARY KEY (service, idempotency_key)
                );
                """
            )

    def apply(
        self,
        service: str,
        idempotency_key: str,
        response: dict[str, Any],
    ) -> tuple[dict[str, Any], bool]:
        """Apply an idempotent side effect. Returns (stored_response, created_now)."""
        payload = json.dumps(response)
        with self._connect() as conn:
            cur = conn.execute(
                """
                INSERT OR IGNORE INTO external_effects (service, idempotency_key, response_json)
                VALUES (?, ?, ?);
                """,
                (service, idempotency_key, payload),
            )
            if cur.rowcount == 1:
                return response, True

            row = conn.execute(
                """
                SELECT response_json
                FROM external_effects
                WHERE service = ? AND idempotency_key = ?;
                """,
                (service, idempotency_key),
            ).fetchone()
            assert row is not None
            return json.loads(row["response_json"]), False

    def publish_video(self, *, idempotency_key: str, video_id: int) -> dict[str, Any]:
        """Idempotently publish a video and return its public URL."""
        url = f"https://example.com/v/{video_id}"
        stored, created = self.apply(
            "publish",
            idempotency_key,
            {"url": url, "video_id": video_id},
        )
        return {**stored, "already_existed": not created}

    def notify_uploader(
        self, *, idempotency_key: str, video_id: int, url: str
    ) -> dict[str, Any]:
        """Idempotently send a notification email to the uploader."""
        stored, created = self.apply(
            "notify_uploader",
            idempotency_key,
            {"notified": True, "video_id": video_id, "url": url},
        )
        return {**stored, "already_sent": not created}

    def list_effects(self) -> list[dict[str, Any]]:
        """Return all recorded external effects for tests and inspection."""
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT service, idempotency_key, response_json, apply_count
                FROM external_effects
                ORDER BY service, idempotency_key;
                """
            ).fetchall()
        return [
            {
                "service": row["service"],
                "idempotency_key": row["idempotency_key"],
                "response": json.loads(row["response_json"]),
                "apply_count": int(row["apply_count"]),
            }
            for row in rows
        ]
