FROM python:3.10-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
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

COPY services/tts-server/requirements.txt /tmp/requirements.txt

RUN pip install --upgrade pip && \
    pip install -r /tmp/requirements.txt

COPY services/tts-server/app.py /app/app.py
COPY services/tts-server/readiness.py /app/readiness.py
COPY services/tts-server/streaming.py /app/streaming.py
COPY services/tts-server/volume.py /app/volume.py
COPY services/tts-server/test_readyz_unit.py /app/test_readyz_unit.py
COPY services/tts-server/test_app.py /app/test_app.py
COPY services/tts-server/test_streaming_unit.py /app/test_streaming_unit.py
COPY services/tts-server/test_volume.py /app/test_volume.py

EXPOSE 8080

CMD ["python", "/app/app.py"]
