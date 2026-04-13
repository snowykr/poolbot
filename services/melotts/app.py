from __future__ import annotations

from importlib import import_module
import logging
import os
import shutil
import subprocess
import tempfile
import threading
import time
from pathlib import Path
from typing import Any

try:
    from services.melotts.readiness import (
        build_readiness_payload,
        readiness_status_code_for_voice,
    )
except ModuleNotFoundError:
    readiness_module = import_module("readiness")
    build_readiness_payload = readiness_module.build_readiness_payload
    readiness_status_code_for_voice = readiness_module.readiness_status_code_for_voice

uvicorn = import_module("uvicorn")
FastAPI = import_module("fastapi").FastAPI
JSONResponse = import_module("fastapi.responses").JSONResponse
Response = import_module("fastapi.responses").Response


class FastAPIRequest(import_module("fastapi").Request):
    pass


MELO_VOICE_KEY = "melo-female"
EDGE_VOICE_KEYS = {
    "edge-female": "ko-KR-SunHiNeural",
    "edge-male": "ko-KR-InJoonNeural",
}
SUPPORTED_VOICE_KEYS = tuple((*EDGE_VOICE_KEYS.keys(), MELO_VOICE_KEY))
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
        self.melo_ready = threading.Event()
        self._model_lock = threading.Lock()
        self._state_lock = threading.Lock()
        self._thread_started = False
        self.model: Any | None = None
        self.speaker_id: int | None = None
        self.melo_error: str | None = None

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

            TTS = import_module("melo.api").TTS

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

            with self._state_lock:
                self.model = model
                self.speaker_id = int(speaker_ids[LANGUAGE])
                self.melo_error = None

            if self.preload_delay_ms > 0:
                logger.info(
                    "delaying readiness publication by %dms", self.preload_delay_ms
                )
                time.sleep(self.preload_delay_ms / 1000)

            self.melo_ready.set()
            logger.info("MeloTTS sidecar is ready")
        except Exception as exc:
            with self._state_lock:
                self.model = None
                self.speaker_id = None
                self.melo_error = str(exc)
            logger.exception("MeloTTS preload failed; edge voices remain available")

    def melo_status(self) -> dict[str, str]:
        with self._state_lock:
            if (
                self.melo_ready.is_set()
                and self.model is not None
                and self.speaker_id is not None
            ):
                return {"status": "ready"}
            if self.melo_error is not None:
                return {"status": "error", "error": self.melo_error}
            return {"status": "loading"}

    def synthesize_melo(self, text: str, speed: float) -> bytes:
        if (
            not self.melo_ready.is_set()
            or self.model is None
            or self.speaker_id is None
        ):
            raise RuntimeError("melo model not ready")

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


def edge_rate_for_speed(speed: float) -> str:
    percent = round((speed - 1.0) * 100)
    if percent >= 0:
        return f"+{percent}%"
    return f"{percent}%"


def synthesize_edge(text: str, edge_voice: str, speed: float) -> bytes:
    ffmpeg_path = shutil.which("ffmpeg")
    if ffmpeg_path is None:
        raise RuntimeError("ffmpeg is required for Edge WAV transcoding")

    Communicate = import_module("edge_tts").Communicate

    with tempfile.NamedTemporaryFile(suffix=".mp3", delete=False) as mp3_handle:
        mp3_path = Path(mp3_handle.name)
    with tempfile.NamedTemporaryFile(suffix=".wav", delete=False) as wav_handle:
        wav_path = Path(wav_handle.name)

    try:
        Communicate(
            text=text,
            voice=edge_voice,
            rate=edge_rate_for_speed(speed),
        ).save_sync(str(mp3_path))

        subprocess.run(
            [
                ffmpeg_path,
                "-hide_banner",
                "-loglevel",
                "error",
                "-y",
                "-i",
                str(mp3_path),
                "-acodec",
                "pcm_s16le",
                "-ac",
                "1",
                "-ar",
                "24000",
                str(wav_path),
            ],
            check=True,
            capture_output=True,
        )

        audio = wav_path.read_bytes()
        if len(audio) == 0:
            raise RuntimeError("edge synthesis produced empty wav output")
        return audio
    except subprocess.CalledProcessError as exc:
        stderr = exc.stderr.decode("utf-8", errors="ignore").strip()
        raise RuntimeError(f"ffmpeg failed to transcode edge audio: {stderr}") from exc
    finally:
        mp3_path.unlink(missing_ok=True)
        wav_path.unlink(missing_ok=True)


def synthesize_audio(text: str, voice_key: str, speed: float) -> bytes:
    if voice_key == MELO_VOICE_KEY:
        return state.synthesize_melo(text=text, speed=speed)

    edge_voice = EDGE_VOICE_KEYS.get(voice_key)
    if edge_voice is None:
        raise ValueError(f"unsupported voice_key: {voice_key}")
    return synthesize_edge(text=text, edge_voice=edge_voice, speed=speed)


state = SynthesizerState()
app = FastAPI()


@app.on_event("startup")
async def startup_event() -> None:
    state.start_preload()


@app.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/readyz")
async def readyz(request: FastAPIRequest):
    voice_key_raw = request.query_params.get("voice_key", "")
    voice_key = voice_key_raw.strip()
    melo_status = state.melo_status()
    return JSONResponse(
        status_code=readiness_status_code_for_voice(
            voice_key, MELO_VOICE_KEY, melo_status
        ),
        content=build_readiness_payload(melo_status),
    )


@app.post("/synthesize")
async def synthesize(request: FastAPIRequest):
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
    if voice_key not in SUPPORTED_VOICE_KEYS:
        return JSONResponse(
            status_code=400,
            content={
                "error": ("voice_key must be one of " + ", ".join(SUPPORTED_VOICE_KEYS))
            },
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

    if voice_key == MELO_VOICE_KEY and not state.melo_ready.is_set():
        melo_status = state.melo_status()
        content: dict[str, object] = {
            "error": "melo model not ready",
            "melo": melo_status,
        }
        if melo_status.get("status") == "error":
            content["error"] = "melo model unavailable"
        return JSONResponse(status_code=503, content=content)

    try:
        audio = synthesize_audio(
            text=text.strip(), voice_key=voice_key, speed=speed_value
        )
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
