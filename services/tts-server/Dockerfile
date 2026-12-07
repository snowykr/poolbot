FROM python:3.10-slim@sha256:6ff506466f8b1e981719b468cc0023b8ef000b983cdec0eafe119d01f379e31d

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
    rm -rf /var/lib/apt/lists/* && \
    groupadd --gid 10001 tts && \
    useradd --uid 10001 --gid 10001 --create-home --shell /usr/sbin/nologin tts
COPY --from=ghcr.io/astral-sh/uv:0.13.13@sha256:b22461f453ec935bce4a4c3f81f6a0b108868936a28d19ba268187a561bb27af /uv /uvx /usr/local/bin/


COPY services/tts-server/pyproject.toml services/tts-server/uv.lock /app/

RUN uv sync --locked --no-dev --no-install-project

COPY services/tts-server/*.py /app/
RUN chmod 0644 /app/*.py

USER 10001:10001

EXPOSE 8080

CMD ["python", "/app/app.py"]
