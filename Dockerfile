FROM python:3.13-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

# Create a non-root user (container security best practice).
RUN useradd --create-home --shell /bin/bash appuser

# Copy packaging metadata first so Docker caches dependency installation
# unless pyproject.toml actually changes.
COPY pyproject.toml README.md ./
COPY orchestrator ./orchestrator
COPY video_app ./video_app
COPY alembic.ini ./
COPY alembic ./alembic

RUN pip install --no-cache-dir . && chown -R appuser:appuser /app

USER appuser

CMD ["python", "-m", "orchestrator.worker", "--help"]
