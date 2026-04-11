from __future__ import annotations

import logging
import os
import tempfile
import threading
import time
from pathlib import Path
from typing import Any

import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response


VOICE_KEY = "kr-default"
LANGUAGE = "KR"
DEFAULT_ASSET_DIR = "/opt/melotts-assets/kr"
DEFAULT_HOST = "0.0.0.0"
DEFAULT_PORT = 8080
MIN_SPEED = 0.8
MAX_SPEED = 1.2

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
logger = logging.getLogger("melotts-sidecar")


class SynthesizerState:
    def __init__(self) -> None:
        self.asset_dir = Path(os.getenv("MELOTTS_ASSET_DIR", DEFAULT_ASSET_DIR))
        self.preload_delay_ms = int(os.getenv("MELOTTS_PRELOAD_DELAY_MS", "0"))
        self.ready = threading.Event()
        self._model_lock = threading.Lock()
        self._thread_started = False
        self.model: Any | None = None
        self.speaker_id: int | None = None

    def start_preload(self) -> None:
        if self._thread_started:
            return
        self._thread_started = True
        threading.Thread(
            target=self._preload, name="melotts-preload", daemon=True
        ).start()

    def _preload(self) -> None:
        try:
            config_path = self.asset_dir / "config.json"
            checkpoint_path = self.asset_dir / "checkpoint.pth"

            if not config_path.is_file() or not checkpoint_path.is_file():
                raise FileNotFoundError(
                    f"expected Korean assets in {self.asset_dir} (config.json and checkpoint.pth)"
                )

            from melo.api import TTS

            logger.info("loading MeloTTS Korean model from %s", self.asset_dir)
            model = TTS(
                language=LANGUAGE,
                device="cpu",
                use_hf=False,
                config_path=str(config_path),
                ckpt_path=str(checkpoint_path),
            )
            speaker_ids = model.hps.data.spk2id
            if LANGUAGE not in speaker_ids:
                raise RuntimeError(
                    f"expected speaker id for {LANGUAGE}, got {speaker_ids}"
                )

            self.model = model
            self.speaker_id = int(speaker_ids[LANGUAGE])

            if self.preload_delay_ms > 0:
                logger.info(
                    "delaying readiness publication by %dms", self.preload_delay_ms
                )
                time.sleep(self.preload_delay_ms / 1000)

            self.ready.set()
            logger.info("MeloTTS sidecar is ready")
        except Exception:
            logger.exception("fatal MeloTTS preload failure")
            os._exit(1)

    def synthesize(self, text: str, speed: float) -> bytes:
        if not self.ready.is_set() or self.model is None or self.speaker_id is None:
            raise RuntimeError("model not ready")

        with self._model_lock:
            with tempfile.NamedTemporaryFile(suffix=".wav", delete=False) as handle:
                wav_path = Path(handle.name)

            try:
                self.model.tts_to_file(
                    text, self.speaker_id, str(wav_path), speed=speed, quiet=True
                )
                return wav_path.read_bytes()
            finally:
                wav_path.unlink(missing_ok=True)


state = SynthesizerState()
app = FastAPI()


@app.on_event("startup")
async def startup_event() -> None:
    state.start_preload()


@app.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/readyz")
async def readyz() -> Response:
    if state.ready.is_set():
        return JSONResponse(status_code=200, content={"status": "ready"})
    return JSONResponse(status_code=503, content={"status": "loading"})


@app.post("/synthesize")
async def synthesize(request: Request) -> Response:
    if not state.ready.is_set():
        return JSONResponse(status_code=503, content={"error": "model not ready"})

    try:
        payload = await request.json()
    except Exception:
        return JSONResponse(
            status_code=400, content={"error": "request body must be valid JSON"}
        )

    if not isinstance(payload, dict):
        return JSONResponse(
            status_code=400, content={"error": "request body must be an object"}
        )

    text = payload.get("text")
    voice_key = payload.get("voice_key")
    speed = payload.get("speed", 1.0)

    if not isinstance(text, str) or text.strip() == "":
        return JSONResponse(
            status_code=400, content={"error": "text must be a non-empty string"}
        )
    if voice_key != VOICE_KEY:
        return JSONResponse(
            status_code=400, content={"error": f"voice_key must be {VOICE_KEY}"}
        )
    if not isinstance(speed, (int, float)):
        return JSONResponse(
            status_code=400, content={"error": "speed must be a number"}
        )

    speed_value = float(speed)
    if speed_value < MIN_SPEED or speed_value > MAX_SPEED:
        return JSONResponse(
            status_code=400,
            content={"error": f"speed must be between {MIN_SPEED} and {MAX_SPEED}"},
        )

    try:
        audio = state.synthesize(text=text.strip(), speed=speed_value)
    except Exception:
        logger.exception("failed to synthesize audio")
        return JSONResponse(
            status_code=500, content={"error": "failed to synthesize audio"}
        )

    return Response(content=audio, media_type="audio/wav")


if __name__ == "__main__":
    uvicorn.run(
        app,
        host=os.getenv("MELOTTS_HOST", DEFAULT_HOST),
        port=int(os.getenv("MELOTTS_PORT", DEFAULT_PORT)),
    )
