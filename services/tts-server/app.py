from __future__ import annotations

import logging
import asyncio
import io
from importlib import import_module
import math
import os
import shutil
import subprocess
import tempfile
from pathlib import Path
from typing import TYPE_CHECKING, Final

readiness_module = import_module("readiness")

build_readiness_payload = readiness_module.build_readiness_payload
readiness_status_code_for_voice = readiness_module.readiness_status_code_for_voice

uvicorn = import_module("uvicorn")
FastAPI = import_module("fastapi").FastAPI
JSONResponse = import_module("fastapi.responses").JSONResponse
Response = import_module("fastapi.responses").Response

if TYPE_CHECKING:
    from fastapi import Request as FastAPIRequest
else:
    FastAPIRequest = import_module("fastapi").Request


def resolve_log_level(raw_level: str | None) -> int:
    if raw_level is None:
        return logging.INFO

    level_text = raw_level.strip()
    if level_text == "":
        return logging.INFO
    if level_text.isdigit():
        return int(level_text)

    normalized_name = level_text.upper()
    level_value = getattr(logging, normalized_name, None)
    if isinstance(level_value, int):
        return level_value

    return logging.INFO


logging.basicConfig(level=resolve_log_level(os.getenv("LOG_LEVEL", "INFO")))
logger = logging.getLogger("tts-server")


def resolve_float_env(
    name: str, default: float, *, min_exclusive: float | None = None
) -> float:
    raw_value = os.getenv(name)
    if raw_value is None:
        return default

    value_text = raw_value.strip()
    if value_text == "":
        logger.warning("blank %s; using default %s", name, default)
        return default

    try:
        parsed = float(value_text)
    except ValueError:
        logger.warning("invalid %s=%r; using default %s", name, raw_value, default)
        return default

    if not math.isfinite(parsed):
        logger.warning("non-finite %s=%r; using default %s", name, raw_value, default)
        return default

    if min_exclusive is not None and parsed <= min_exclusive:
        logger.warning(
            "%s=%r must be greater than %s; using default %s",
            name,
            raw_value,
            min_exclusive,
            default,
        )
        return default

    return parsed


EDGE_VOICE_KEYS: Final[dict[str, str]] = {
    "edge-female": "ko-KR-SunHiNeural",
    "edge-male": "ko-KR-InJoonNeural",
}
GTTS_VOICE_KEY = "gtts-ko"
SUPPORTED_VOICE_KEYS = tuple((*EDGE_VOICE_KEYS.keys(), GTTS_VOICE_KEY))
GTTS_LANGUAGE = "ko"
GTTS_TLD = os.getenv("TTS_SERVER_GTTS_TLD", "co.kr")
GTTS_TIMEOUT = (
    resolve_float_env("TTS_SERVER_GTTS_CONNECT_TIMEOUT", 10.0, min_exclusive=0.0),
    resolve_float_env("TTS_SERVER_GTTS_READ_TIMEOUT", 30.0, min_exclusive=0.0),
)
FFMPEG_TIMEOUT_SECONDS = resolve_float_env(
    "TTS_SERVER_FFMPEG_TIMEOUT_SECONDS", 15.0, min_exclusive=0.0
)
DEFAULT_HOST = "0.0.0.0"
DEFAULT_PORT = 8080
MIN_SPEED = 0.8
MAX_SPEED = 1.2
MAX_TEXT_LENGTH = 166


class SynthesizerError(Exception):
    pass


class UnsupportedVoiceKeyError(SynthesizerError):
    pass


class LocalConfigurationError(SynthesizerError):
    pass


class ProviderFailureError(SynthesizerError):
    pass


def ffmpeg_path() -> str | None:
    return shutil.which("ffmpeg")


def edge_rate_for_speed(speed: float) -> str:
    percent = round((speed - 1.0) * 100)
    if percent >= 0:
        return f"+{percent}%"
    return f"{percent}%"


def transcode_mp3_bytes_to_wav(mp3_audio: bytes, provider_name: str) -> bytes:
    ffmpeg_binary = ffmpeg_path()
    if ffmpeg_binary is None:
        raise LocalConfigurationError("ffmpeg is required for WAV transcoding")
    if len(mp3_audio) == 0:
        raise ProviderFailureError(f"{provider_name} synthesis produced empty audio")

    with tempfile.NamedTemporaryFile(suffix=".mp3", delete=False) as mp3_handle:
        mp3_path = Path(mp3_handle.name)
        mp3_handle.write(mp3_audio)
        mp3_handle.flush()
    with tempfile.NamedTemporaryFile(suffix=".wav", delete=False) as wav_handle:
        wav_path = Path(wav_handle.name)

    try:
        subprocess.run(
            [
                ffmpeg_binary,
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
            timeout=FFMPEG_TIMEOUT_SECONDS,
        )
        wav_audio = wav_path.read_bytes()
        if (
            len(wav_audio) < 12
            or wav_audio[:4] != b"RIFF"
            or wav_audio[8:12] != b"WAVE"
        ):
            raise ProviderFailureError(
                f"{provider_name} synthesis produced corrupt wav output"
            )
        return wav_audio
    except subprocess.CalledProcessError as exc:
        stderr = exc.stderr.decode("utf-8", errors="ignore").strip()
        raise ProviderFailureError(
            f"ffmpeg failed to transcode {provider_name} audio: {stderr}"
        ) from exc
    except subprocess.TimeoutExpired as exc:
        raise ProviderFailureError(
            f"ffmpeg timed out transcoding {provider_name} audio"
        ) from exc
    finally:
        mp3_path.unlink(missing_ok=True)
        wav_path.unlink(missing_ok=True)


def synthesize_edge(text: str, edge_voice: str, speed: float) -> bytes:
    Communicate = import_module("edge_tts").Communicate

    with tempfile.NamedTemporaryFile(suffix=".mp3", delete=False) as handle:
        mp3_path = Path(handle.name)

    try:
        try:
            Communicate(
                text=text,
                voice=edge_voice,
                rate=edge_rate_for_speed(speed),
            ).save_sync(str(mp3_path))
        except Exception as exc:
            raise ProviderFailureError("edge provider request failed") from exc

        return transcode_mp3_bytes_to_wav(mp3_path.read_bytes(), provider_name="edge")
    finally:
        mp3_path.unlink(missing_ok=True)


def synthesize_gtts(text: str) -> bytes:
    gTTS = import_module("gtts").gTTS

    buffer = io.BytesIO()
    try:
        gTTS(
            text=text,
            lang=GTTS_LANGUAGE,
            tld=GTTS_TLD,
            timeout=GTTS_TIMEOUT,
            lang_check=False,
        ).write_to_fp(buffer)
    except Exception as exc:
        raise ProviderFailureError("gtts provider request failed") from exc

    return transcode_mp3_bytes_to_wav(buffer.getvalue(), provider_name="gtts")


def synthesize_audio(text: str, voice_key: str, speed: float) -> bytes:
    # The sidecar owns a single provider fallback: Edge may retry once with gTTS
    # on provider failure, but callers should not add another fallback layer.
    if voice_key == GTTS_VOICE_KEY:
        return synthesize_gtts(text=text)

    edge_voice = EDGE_VOICE_KEYS.get(voice_key)
    if edge_voice is None:
        raise UnsupportedVoiceKeyError(f"unsupported voice_key: {voice_key}")

    try:
        return synthesize_edge(text=text, edge_voice=edge_voice, speed=speed)
    except ProviderFailureError as exc:
        logger.warning(
            "edge synthesis failed for %s; falling back to %s: %s",
            voice_key,
            GTTS_VOICE_KEY,
            exc,
        )
        return synthesize_gtts(text=text)


app = FastAPI()


@app.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/readyz")
async def readyz(request: FastAPIRequest):
    voice_key_raw = request.query_params.get("voice_key", "")
    voice_key = voice_key_raw.strip()
    ffmpeg_available = ffmpeg_path() is not None
    return JSONResponse(
        status_code=readiness_status_code_for_voice(
            voice_key=voice_key,
            supported_voice_keys=SUPPORTED_VOICE_KEYS,
            ffmpeg_available=ffmpeg_available,
        ),
        content=build_readiness_payload(
            supported_voice_keys=SUPPORTED_VOICE_KEYS,
            ffmpeg_available=ffmpeg_available,
        ),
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

    if not isinstance(text, str):
        return JSONResponse(
            status_code=400, content={"error": "text must be a non-empty string"}
        )
    text_value = text.strip()
    if text_value == "":
        return JSONResponse(
            status_code=400, content={"error": "text must be a non-empty string"}
        )
    if len(text_value) > MAX_TEXT_LENGTH:
        return JSONResponse(
            status_code=400,
            content={"error": f"text must be at most {MAX_TEXT_LENGTH} characters"},
        )
    if voice_key not in SUPPORTED_VOICE_KEYS:
        return JSONResponse(
            status_code=400,
            content={
                "error": ("voice_key must be one of " + ", ".join(SUPPORTED_VOICE_KEYS))
            },
        )
    if isinstance(speed, bool) or not isinstance(speed, (int, float)):
        return JSONResponse(
            status_code=400, content={"error": "speed must be a number"}
        )

    speed_value = float(speed)
    if not math.isfinite(speed_value):
        return JSONResponse(
            status_code=400, content={"error": "speed must be a finite number"}
        )
    if speed_value < MIN_SPEED or speed_value > MAX_SPEED:
        return JSONResponse(
            status_code=400,
            content={"error": f"speed must be between {MIN_SPEED} and {MAX_SPEED}"},
        )

    try:
        audio = await asyncio.to_thread(
            synthesize_audio,
            text_value,
            voice_key,
            speed_value,
        )
    except UnsupportedVoiceKeyError:
        return JSONResponse(
            status_code=400,
            content={
                "error": ("voice_key must be one of " + ", ".join(SUPPORTED_VOICE_KEYS))
            },
        )
    except LocalConfigurationError as exc:
        logger.exception("local synth runtime misconfiguration")
        return JSONResponse(status_code=500, content={"error": str(exc)})
    except ProviderFailureError:
        logger.warning("speech provider temporarily unavailable", exc_info=True)
        return JSONResponse(
            status_code=503,
            content={"error": "speech provider temporarily unavailable"},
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
        host=os.getenv("TTS_SERVER_HOST", DEFAULT_HOST),
        port=int(os.getenv("TTS_SERVER_PORT", DEFAULT_PORT)),
    )
