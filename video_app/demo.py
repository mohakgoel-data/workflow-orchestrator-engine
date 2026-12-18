"""CLI demo that submits process_video and polls a live status table."""

import argparse
import sys
import time
from collections.abc import Sequence

import psycopg
from sqlalchemy.exc import SQLAlchemyError

from orchestrator import Client
from orchestrator.client import WorkflowStatusInfo
from orchestrator.state_machine import WorkflowStatus
from video_app.workflow import build_process_video


def _format_status_table(info: WorkflowStatusInfo) -> str:
    lines = [
        f"Workflow #{info.id} ({info.name}) — Status: {info.status.value}",
        "-" * 48,
        f"{'STEP':<24} {'STATUS':<12}",
        "-" * 48,
    ]
    for step_name, step_status in info.steps.items():
        lines.append(f"{step_name:<24} {step_status.value:<12}")
    lines.append("-" * 48)
    return "\n".join(lines)


def main(argv: Sequence[str] | None = None) -> int:
    """Submit a process_video workflow and poll until completion."""
    parser = argparse.ArgumentParser(description="Submit and watch a process_video workflow.")
    parser.add_argument("--video-id", type=int, default=42, help="Video ID to process.")
    parser.add_argument(
        "--idempotency-key",
        default=None,
        help="Optional idempotency key for safe double-submit protection.",
    )
    parser.add_argument(
        "--poll-interval",
        type=float,
        default=0.5,
        help="Seconds between status polls.",
    )
    parser.add_argument(
        "--db-retry-timeout",
        type=float,
        default=60.0,
        help="Seconds of continuous DB unavailability before exiting with an error.",
    )
    args = parser.parse_args(argv)

    with Client() as client:
        wf_id = client.submit(
            build_process_video(),
            input={"video_id": args.video_id},
            idempotency_key=args.idempotency_key,
        )
        print(f"Submitted workflow_id={wf_id} (video_id={args.video_id})\n", flush=True)

        last_snapshot: tuple[WorkflowStatus, tuple[tuple[str, str], ...]] | None = None
        db_down_since: float | None = None
        while True:
            try:
                info = client.status(wf_id)
            except (SQLAlchemyError, psycopg.Error) as exc:
                now = time.monotonic()
                if db_down_since is None:
                    db_down_since = now
                    print("Database unavailable (retrying poll...)", flush=True)
                elif now - db_down_since >= args.db_retry_timeout:
                    print(
                        f"Error: database remained unreachable for "
                        f"{args.db_retry_timeout:.1f}s ({exc}); exiting.",
                        file=sys.stderr,
                        flush=True,
                    )
                    return 1
                time.sleep(args.poll_interval)
                continue

            if db_down_since is not None:
                print("Database reconnected", flush=True)
                db_down_since = None
            snapshot = (
                info.status,
                tuple((name, status.value) for name, status in info.steps.items()),
            )
            if snapshot != last_snapshot:
                print(_format_status_table(info), flush=True)
                print(flush=True)
                last_snapshot = snapshot

            if info.status != WorkflowStatus.RUNNING:
                print(f"Finished workflow #{wf_id}: {info.status.value}", flush=True)
                return 0 if info.status == WorkflowStatus.SUCCEEDED else 1

            time.sleep(args.poll_interval)


if __name__ == "__main__":
    raise SystemExit(main())
