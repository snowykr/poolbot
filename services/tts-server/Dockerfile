FROM python:3.10-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_NO_CACHE=1 \
    VIRTUAL_ENV=/app/.venv \
    PATH="/app/.venv/bin:$PATH" \
    TTS_SERVER_GTTS_TLD=co.kr \
    TTS_SERVER_GTTS_CONNECT_TIMEOUT=10 \
    TTS_SERVER_GTTS_READ_TIMEOUT=30 \
    TTS_SERVER_HOST=0.0.0.0 \
    TTS_SERVER_PORT=8080

WORKDIR /app

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        ca-certificates \
        ffmpeg && \
    rm -rf /var/lib/apt/lists/*
COPY --from=ghcr.io/astral-sh/uv:0.10.7 /uv /uvx /usr/local/bin/


COPY services/tts-server/pyproject.toml services/tts-server/uv.lock /app/

RUN uv sync --locked --no-dev --no-install-project

COPY services/tts-server/app.py /app/app.py
COPY services/tts-server/log_diagnostics.py /app/log_diagnostics.py
COPY services/tts-server/readiness.py /app/readiness.py
COPY services/tts-server/streaming.py /app/streaming.py
COPY services/tts-server/volume.py /app/volume.py
COPY services/tts-server/test_readyz_unit.py /app/test_readyz_unit.py
COPY services/tts-server/test_app.py /app/test_app.py
COPY services/tts-server/test_log_diagnostics.py /app/test_log_diagnostics.py
COPY services/tts-server/test_log_diagnostics_auth_redaction.py /app/test_log_diagnostics_auth_redaction.py
COPY services/tts-server/test_log_diagnostics_redaction.py /app/test_log_diagnostics_redaction.py
COPY services/tts-server/test_cartesia.py /app/test_cartesia.py
COPY services/tts-server/test_cartesia_log_diagnostics.py /app/test_cartesia_log_diagnostics.py
COPY services/tts-server/test_streaming_unit.py /app/test_streaming_unit.py
COPY services/tts-server/test_volume.py /app/test_volume.py

EXPOSE 8080

CMD ["python", "/app/app.py"]
