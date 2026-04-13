FROM python:3.10-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    NLTK_DATA=/usr/local/share/nltk_data \
    MELOTTS_ASSET_DIR=/opt/melotts-assets/kr \
    MELOTTS_PRELOAD_DELAY_MS=0 \
    MELOTTS_HOST=0.0.0.0 \
    MELOTTS_PORT=8080

WORKDIR /app

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        build-essential \
        ca-certificates \
        ffmpeg \
        git \
        libsndfile1 && \
    rm -rf /var/lib/apt/lists/*

COPY services/melotts/requirements.txt /tmp/requirements.txt

RUN pip install --upgrade pip && \
    pip install --index-url https://download.pytorch.org/whl/cpu torch==2.2.2+cpu torchaudio==2.2.2+cpu && \
    pip install -r /tmp/requirements.txt

RUN git clone https://github.com/myshell-ai/MeloTTS.git /tmp/MeloTTS && \
    git -C /tmp/MeloTTS checkout 209145371cff8fc3bd60d7be902ea69cbdb7965a && \
    pip install /tmp/MeloTTS && \
    python -m unidic download && \
    python - <<'PY'
import nltk

for resource in ('averaged_perceptron_tagger', 'cmudict'):
    nltk.download(resource, download_dir='/usr/local/share/nltk_data')
PY

COPY services/melotts/app.py /app/app.py
COPY services/melotts/readiness.py /app/readiness.py
COPY services/melotts/preload_assets.py /app/preload_assets.py
COPY services/melotts/test_readyz_unit.py /app/test_readyz_unit.py
COPY services/melotts/test_app.py /app/test_app.py

RUN python /app/preload_assets.py && \
    python - <<'PY'
import tempfile
from pathlib import Path

from melo.api import TTS

asset_dir = Path('/opt/melotts-assets/kr')
model = TTS(
    language='KR',
    device='cpu',
    use_hf=False,
    config_path=str(asset_dir / 'config.json'),
    ckpt_path=str(asset_dir / 'checkpoint.pth'),
)
speaker_id = int(model.hps.data.spk2id['KR'])
with tempfile.NamedTemporaryFile(suffix='.wav', delete=False) as handle:
    output_path = Path(handle.name)

try:
    model.tts_to_file('안녕하세요.', speaker_id, str(output_path), speed=1.0, quiet=True)
finally:
    output_path.unlink(missing_ok=True)
PY

EXPOSE 8080

CMD ["python", "/app/app.py"]
