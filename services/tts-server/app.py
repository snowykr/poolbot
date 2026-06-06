from __future__ import annotations

import json
import logging
import asyncio
import io
from importlib import import_module
import math
import os
import shutil
import subprocess
import sys
import tempfile
import time
import wave
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Final, Mapping

readiness_module = import_module("readiness")

build_readiness_payload = readiness_module.build_readiness_payload
readiness_status_code_for_voice = readiness_module.readiness_status_code_for_voice

uvicorn = import_module("uvicorn")
FastAPI = import_module("fastapi").FastAPI
JSONResponse = import_module("fastapi.responses").JSONResponse
Response = import_module("fastapi.responses").Response
StreamingResponse = import_module("fastapi.responses").StreamingResponse
streaming_module = import_module("streaming")
volume_module = import_module("volume")

if TYPE_CHECKING:
    from fastapi import Request as FastAPIRequest
    from fastapi.responses import JSONResponse as FastAPIJSONResponse
else:
    FastAPIRequest = import_module("fastapi").Request
    FastAPIJSONResponse = object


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


def resolve_bool_env(name: str, default: bool) -> bool:
    raw_value = os.getenv(name)
    if raw_value is None:
        return default

    normalized = raw_value.strip().lower()
    if normalized in {"1", "true", "yes", "on"}:
        return True
    if normalized in {"0", "false", "no", "off"}:
        return False

    logger.warning("invalid %s=%r; using default %s", name, raw_value, default)
    return default


logging.basicConfig(
    level=resolve_log_level(os.getenv("LOG_LEVEL", "INFO")), stream=sys.stdout
)
logger = logging.getLogger("tts-server")

FFMPEG_REQUIRED_ERROR = readiness_module.FFMPEG_REQUIRED_ERROR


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
STREAMING_VOICE_KEYS = (GTTS_VOICE_KEY,)
GTTS_LANGUAGE = "ko"
GTTS_TLD = os.getenv("TTS_SERVER_GTTS_TLD", "co.kr")
GTTS_TIMEOUT = (
    resolve_float_env("TTS_SERVER_GTTS_CONNECT_TIMEOUT", 10.0, min_exclusive=0.0),
    resolve_float_env("TTS_SERVER_GTTS_READ_TIMEOUT", 30.0, min_exclusive=0.0),
)
FFMPEG_TIMEOUT_SECONDS = resolve_float_env(
    "TTS_SERVER_FFMPEG_TIMEOUT_SECONDS", 15.0, min_exclusive=0.0
)
GTTS_VOLUME_GAIN = volume_module.resolve_gtts_volume_gain(
    os.getenv("TTS_SERVER_GTTS_VOLUME_GAIN")
)
DEFAULT_HOST = "0.0.0.0"
DEFAULT_PORT = 8080
MIN_SPEED = 0.8
MAX_SPEED = 1.2
MAX_TEXT_LENGTH = 166
SIDECAREVENT = "tts_playback"
ROUTINE_TTS_LOG_LEVEL = logging.DEBUG
TIMING_HEADER_SYNTH_MS = "X-PoolBot-Synth-Ms"
TIMING_HEADER_SIDECAR_TRANSCODE_MS = "X-PoolBot-Sidecar-Transcode-Ms"
TIMING_HEADER_FIRST_AUDIBLE_MS = "X-PoolBot-First-Audible-Ms"
TIMING_HEADER_INITIAL_LOW_ENERGY_FRAMES = "X-PoolBot-Initial-Low-Energy-Frames"
MEDIA_TYPE_WAV = "audio/wav"
MEDIA_TYPE_OGG = "audio/ogg"
stream_edge_ogg = streaming_module.stream_edge_ogg
PCM_ANALYSIS_FRAME_MS = 20
PCM_AUDIBLE_RMS_THRESHOLD = 256
PCM_SPEECH_RMS_THRESHOLD = 512
PCM_SPEECH_CONSECUTIVE_FRAMES = 2
PCM_SPEECH_PREROLL_FRAMES = 1
TRAILING_KEEP_PADDING_FRAMES = 6
TRAILING_MAX_TRIM_FRAMES = 75


class SynthesizerError(Exception):
    pass


class UnsupportedVoiceKeyError(SynthesizerError):
    pass


class LocalConfigurationError(SynthesizerError):
    pass


class ProviderFailureError(SynthesizerError):
    def __init__(self, message: str, *, transcode_ms: int = 0):
        super().__init__(message)
        self.transcode_ms = max(0, transcode_ms)


class TextModelRejectionError(SynthesizerError):
    code = ""
    default_message = "text/model rejected"

    def __init__(self, message: str = ""):
        super().__init__(message or self.default_message)


class TextRejectedError(TextModelRejectionError):
    code = "text_rejected"
    default_message = "text rejected"


class ModelRejectedError(TextModelRejectionError):
    code = "model_rejected"
    default_message = "model rejected"


PROVIDER_BAD_INPUT_STATUS_CODES: Final[frozenset[int]] = frozenset(
    {400, 413, 414, 422}
)
PROVIDER_MODEL_STATUS_CODES: Final[frozenset[int]] = frozenset({404})
PROVIDER_TEXT_REJECTION_PHRASES: Final[tuple[str, ...]] = (
    "bad request",
    "content rejected",
    "input rejected",
    "invalid input",
    "invalid text",
    "payload too large",
    "request too long",
    "text rejected",
    "text too long",
    "unsupported text",
)
PROVIDER_MODEL_REJECTION_PHRASES: Final[tuple[str, ...]] = (
    "language not supported",
    "model refused",
    "model rejected",
    "no audio stream in response",
    "unsupported language",
    "unsupported model",
    "unsupported voice",
    "unknown voice",
    "voice not found",
)


@dataclass(frozen=True)
class SynthesizeResult:
    audio: bytes
    provider_name: str
    sidecar_transcode_ms: int
    content_type: str
    first_audible_ms: int = 0
    initial_low_energy_frames: int = 0


@dataclass(frozen=True)
class AudioProbeMetrics:
    first_audible_ms: int = 0
    initial_low_energy_frames: int = 0


def pcm_rms(fragment: bytes, sample_width: int) -> int:
    if sample_width <= 0:
        raise ValueError("sample_width must be positive")

    sample_count = len(fragment) // sample_width
    if sample_count == 0:
        return 0

    usable_bytes = sample_count * sample_width
    square_sum = 0
    for offset in range(0, usable_bytes, sample_width):
        sample = int.from_bytes(
            fragment[offset : offset + sample_width],
            "little",
            signed=True,
        )
        square_sum += sample * sample

    return int(math.sqrt(square_sum / sample_count))


def format_tts_event(
    event: str,
    outcome: str,
    reason: str,
    fields: Mapping[str, object] | None = None,
) -> str:
    normalized: dict[str, str] = {
        "event": event.strip(),
        "outcome": outcome.strip(),
        "reason": reason.strip(),
    }
    for key, value in (fields or {}).items():
        key_text = str(key).strip()
        value_text = str(value).strip()
        if key_text == "" or value_text == "":
            continue
        normalized[key_text] = value_text

    parts = [
        f"{key}={json.dumps(normalized[key], ensure_ascii=False)}"
        for key in sorted(normalized)
        if normalized[key]
    ]
    return " ".join(parts)


def log_tts_event(
    level: int,
    event: str,
    outcome: str,
    reason: str,
    fields: Mapping[str, object] | None = None,
) -> None:
    logger.log(level, format_tts_event(event, outcome, reason, fields))


def exception_chain(exc: BaseException):
    seen: set[int] = set()
    current: BaseException | None = exc
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        yield current
        current = current.__cause__ or current.__context__


def provider_exception_status(exc: BaseException) -> int | None:
    for source in (exc, getattr(exc, "response", None), getattr(exc, "rsp", None)):
        status = getattr(source, "status", None)
        if status is None:
            status = getattr(source, "status_code", None)
        if isinstance(status, int):
            return status
    return None


def provider_exception_text(exc: BaseException) -> str:
    parts: list[str] = [str(exc)]
    for source in (getattr(exc, "response", None), getattr(exc, "rsp", None)):
        if source is None:
            continue
        for attribute in ("reason", "text", "message"):
            value = getattr(source, attribute, None)
            if isinstance(value, str) and value.strip():
                parts.append(value)
    return " ".join(parts)


def provider_rejection_message(
    provider_name: str, rejection: str, exc: BaseException
) -> str:
    detail = str(exc).strip()
    message = f"{provider_name} rejected {rejection}"
    if detail:
        message = f"{message}: {detail}"
    return message


def provider_rejection_error(
    provider_name: str, exc: BaseException
) -> TextModelRejectionError | None:
    for current in exception_chain(exc):
        if isinstance(current, TextModelRejectionError):
            return current

        status = provider_exception_status(current)
        text = provider_exception_text(current).lower()
        class_name = type(current).__name__

        if any(phrase in text for phrase in PROVIDER_MODEL_REJECTION_PHRASES):
            return ModelRejectedError(
                provider_rejection_message(provider_name, "model", current)
            )

        if any(phrase in text for phrase in PROVIDER_TEXT_REJECTION_PHRASES):
            return TextRejectedError(
                provider_rejection_message(provider_name, "text", current)
            )

        if status in PROVIDER_BAD_INPUT_STATUS_CODES:
            return TextRejectedError(
                provider_rejection_message(provider_name, "text", current)
            )

        if status in PROVIDER_MODEL_STATUS_CODES and any(
            phrase in text for phrase in ("language", "model", "voice")
        ):
            return ModelRejectedError(
                provider_rejection_message(provider_name, "model", current)
            )

        if (
            provider_name == "edge"
            and class_name == "NoAudioReceived"
            and "parameter" in text
        ):
            return ModelRejectedError(
                provider_rejection_message(provider_name, "model", current)
            )

    return None


def elapsed_ms(started_at: float) -> int:
    return max(0, int((time.perf_counter() - started_at) * 1000))


def build_tts_log_fields(
    *,
    voice_key: str,
    guild_id: str = "",
    message_id: str = "",
    job_id: str = "",
    synth_ms: int = 0,
    sidecar_transcode_ms: int = 0,
    provider_name: str = "",
    first_audible_ms: int = 0,
    initial_low_energy_frames: int = 0,
) -> dict[str, str]:
    return {
        "guild_id": guild_id.strip(),
        "job_id": job_id.strip(),
        "message_id": message_id.strip(),
        "first_audible_ms": str(max(0, first_audible_ms)),
        "initial_low_energy_frames": str(max(0, initial_low_energy_frames)),
        "sidecar_transcode_ms": str(max(0, sidecar_transcode_ms)),
        "synth_ms": str(max(0, synth_ms)),
        "voice_key": voice_key.strip(),
        "provider": provider_name.strip(),
    }


def text_model_rejection_response(
    exc: TextModelRejectionError,
    *,
    request_started_at: float,
    voice_key: str = "",
    guild_id: str = "",
    message_id: str = "",
    job_id: str = "",
) -> FastAPIJSONResponse:
    synth_ms = elapsed_ms(request_started_at)
    log_tts_event(
        logging.WARNING,
        SIDECAREVENT,
        "failure",
        "synth_rejected",
        {
            **build_tts_log_fields(
                voice_key=voice_key,
                guild_id=guild_id,
                message_id=message_id,
                job_id=job_id,
                synth_ms=synth_ms,
            ),
            "error_code": exc.code,
        },
    )
    return JSONResponse(
        status_code=400,
        content={"code": exc.code, "error": str(exc)},
        headers=timing_headers(synth_ms=synth_ms, sidecar_transcode_ms=0),
    )


def decode_audio_probe_wav(audio: bytes, content_type: str) -> bytes:
    if content_type == MEDIA_TYPE_WAV:
        return audio
    if content_type != MEDIA_TYPE_OGG:
        raise LocalConfigurationError(f"unsupported audio probe content type: {content_type}")
    ffmpeg_binary = ffmpeg_path()
    if ffmpeg_binary is None:
        raise LocalConfigurationError(FFMPEG_REQUIRED_ERROR)
    try:
        completed = subprocess.run(
            [
                ffmpeg_binary,
                "-hide_banner",
                "-loglevel",
                "error",
                "-y",
                "-i",
                "pipe:0",
                "-acodec",
                "pcm_s16le",
                "-ac",
                "1",
                "-ar",
                "24000",
                "-f",
                "wav",
                "pipe:1",
            ],
            check=True,
            input=audio,
            capture_output=True,
            timeout=FFMPEG_TIMEOUT_SECONDS,
        )
    except subprocess.CalledProcessError as exc:
        stderr = exc.stderr.decode("utf-8", errors="ignore").strip()
        raise ProviderFailureError(f"ffmpeg failed to decode audio probe wav: {stderr}") from exc
    except subprocess.TimeoutExpired as exc:
        raise ProviderFailureError("ffmpeg timed out decoding audio probe wav") from exc
    return completed.stdout


def measure_audio_probe_metrics(audio: bytes, content_type: str) -> AudioProbeMetrics:
    wav_audio = decode_audio_probe_wav(audio, content_type)
    with wave.open(io.BytesIO(wav_audio), "rb") as wav_file:
        frame_samples = max(1, int(wav_file.getframerate() * PCM_ANALYSIS_FRAME_MS / 1000))
        low_energy_frames = 0
        frame_index = 0
        while True:
            chunk = wav_file.readframes(frame_samples)
            if not chunk:
                return AudioProbeMetrics(first_audible_ms=0, initial_low_energy_frames=low_energy_frames)
            if pcm_rms(chunk, wav_file.getsampwidth()) >= PCM_AUDIBLE_RMS_THRESHOLD:
                return AudioProbeMetrics(first_audible_ms=frame_index * PCM_ANALYSIS_FRAME_MS, initial_low_energy_frames=low_energy_frames)
            low_energy_frames += 1
            frame_index += 1


def detect_speech_start_frame(wav_audio: bytes) -> int:
    with wave.open(io.BytesIO(wav_audio), "rb") as wav_file:
        frame_samples = max(1, int(wav_file.getframerate() * PCM_ANALYSIS_FRAME_MS / 1000))
        consecutive = 0
        frame_index = 0
        while True:
            chunk = wav_file.readframes(frame_samples)
            if not chunk:
                return 0
            if pcm_rms(chunk, wav_file.getsampwidth()) >= PCM_SPEECH_RMS_THRESHOLD:
                consecutive += 1
                if consecutive >= PCM_SPEECH_CONSECUTIVE_FRAMES:
                    speech_start = frame_index - consecutive + 1
                    return max(0, speech_start - PCM_SPEECH_PREROLL_FRAMES)
            else:
                consecutive = 0
            frame_index += 1


def trim_wav_audio_frames(wav_audio: bytes, trim_frames: int) -> bytes:
    if trim_frames <= 0:
        return wav_audio
    with wave.open(io.BytesIO(wav_audio), "rb") as wav_file:
        nchannels = wav_file.getnchannels()
        sampwidth = wav_file.getsampwidth()
        framerate = wav_file.getframerate()
        frame_samples = max(1, int(wav_file.getframerate() * PCM_ANALYSIS_FRAME_MS / 1000))
        bytes_per_frame = frame_samples * sampwidth * nchannels
        payload = wav_file.readframes(wav_file.getnframes())
    trim_bytes = min(len(payload), trim_frames * bytes_per_frame)
    trimmed_payload = payload[trim_bytes:]
    if not trimmed_payload:
        return wav_audio
    output = io.BytesIO()
    with wave.open(output, "wb") as trimmed_wav:
        trimmed_wav.setnchannels(nchannels)
        trimmed_wav.setsampwidth(sampwidth)
        trimmed_wav.setframerate(framerate)
        trimmed_wav.writeframes(trimmed_payload)
    return output.getvalue()


def trim_trailing_wav_audio_frames(wav_audio: bytes, trim_frames: int) -> bytes:
    if trim_frames <= 0:
        return wav_audio
    with wave.open(io.BytesIO(wav_audio), "rb") as wav_file:
        nchannels = wav_file.getnchannels()
        sampwidth = wav_file.getsampwidth()
        framerate = wav_file.getframerate()
        frame_samples = max(1, int(wav_file.getframerate() * PCM_ANALYSIS_FRAME_MS / 1000))
        bytes_per_frame = frame_samples * sampwidth * nchannels
        payload = wav_file.readframes(wav_file.getnframes())
    trim_bytes = min(len(payload), trim_frames * bytes_per_frame)
    trimmed_payload = payload[: len(payload) - trim_bytes]
    if not trimmed_payload:
        return wav_audio
    output = io.BytesIO()
    with wave.open(output, "wb") as trimmed_wav:
        trimmed_wav.setnchannels(nchannels)
        trimmed_wav.setsampwidth(sampwidth)
        trimmed_wav.setframerate(framerate)
        trimmed_wav.writeframes(trimmed_payload)
    return output.getvalue()


def detect_trailing_silence_trim_frames(wav_audio: bytes) -> int:
    with wave.open(io.BytesIO(wav_audio), "rb") as wav_file:
        frame_samples = max(1, int(wav_file.getframerate() * PCM_ANALYSIS_FRAME_MS / 1000))
        nchannels = wav_file.getnchannels()
        sampwidth = wav_file.getsampwidth()
        payload = wav_file.readframes(wav_file.getnframes())
        if not payload:
            return 0

        bytes_per_frame = frame_samples * sampwidth * nchannels
        total_frames = max(1, math.ceil(len(payload) / bytes_per_frame))
        trailing_low_energy_frames = 0

        for frame_index in range(total_frames - 1, -1, -1):
            start = frame_index * bytes_per_frame
            chunk = payload[start : start + bytes_per_frame]
            if pcm_rms(chunk, sampwidth) >= PCM_AUDIBLE_RMS_THRESHOLD:
                break
            trailing_low_energy_frames = min(
                trailing_low_energy_frames + 1,
                TRAILING_KEEP_PADDING_FRAMES + TRAILING_MAX_TRIM_FRAMES,
            )
        else:
            return 0

        return min(
            max(trailing_low_energy_frames - TRAILING_KEEP_PADDING_FRAMES, 0),
            TRAILING_MAX_TRIM_FRAMES,
        )


def transcode_wav_bytes(wav_audio: bytes, content_type: str) -> bytes:
    if content_type == MEDIA_TYPE_WAV:
        return wav_audio
    if content_type != MEDIA_TYPE_OGG:
        raise LocalConfigurationError(f"unsupported trim content type: {content_type}")
    ffmpeg_binary = ffmpeg_path()
    if ffmpeg_binary is None:
        raise LocalConfigurationError(FFMPEG_REQUIRED_ERROR)
    try:
        completed = subprocess.run(
            [
                ffmpeg_binary,
                "-hide_banner",
                "-loglevel",
                "error",
                "-y",
                "-i",
                "pipe:0",
                "-ac",
                "2",
                "-ar",
                "48000",
                "-c:a",
                "libopus",
                "-application",
                "voip",
                "-frame_duration",
                "20",
                "-f",
                "ogg",
                "pipe:1",
            ],
            check=True,
            input=wav_audio,
            capture_output=True,
            timeout=FFMPEG_TIMEOUT_SECONDS,
        )
    except subprocess.CalledProcessError as exc:
        stderr = exc.stderr.decode("utf-8", errors="ignore").strip()
        raise ProviderFailureError(f"ffmpeg failed to trim audio to {content_type}: {stderr}") from exc
    except subprocess.TimeoutExpired as exc:
        raise ProviderFailureError(f"ffmpeg timed out trimming audio to {content_type}") from exc
    return completed.stdout


def trim_leading_audio_safely(audio: bytes, content_type: str) -> tuple[bytes, AudioProbeMetrics]:
    try:
        wav_audio = decode_audio_probe_wav(audio, content_type)
        trim_frames = detect_speech_start_frame(wav_audio)
        if trim_frames <= 0:
            metrics = measure_audio_probe_metrics_safely(audio, content_type)
            return audio, metrics
        trimmed_wav = trim_wav_audio_frames(wav_audio, trim_frames)
        trimmed_audio = transcode_wav_bytes(trimmed_wav, content_type)
        metrics = measure_audio_probe_metrics_safely(trimmed_audio, content_type)
        return trimmed_audio, metrics
    except Exception:
        logger.warning("leading audio trim unavailable", exc_info=True)
        metrics = measure_audio_probe_metrics_safely(audio, content_type)
        return audio, metrics


def trim_trailing_audio_safely(audio: bytes, content_type: str) -> bytes:
    try:
        wav_audio = decode_audio_probe_wav(audio, content_type)
        trim_frames = detect_trailing_silence_trim_frames(wav_audio)
        if trim_frames <= 0:
            return audio
        trimmed_wav = trim_trailing_wav_audio_frames(wav_audio, trim_frames)
        if trimmed_wav == wav_audio:
            return audio
        return transcode_wav_bytes(trimmed_wav, content_type)
    except Exception:
        logger.warning("trailing audio trim unavailable", exc_info=True)
        return audio


def measure_audio_probe_metrics_safely(audio: bytes, content_type: str) -> AudioProbeMetrics:
    try:
        return measure_audio_probe_metrics(audio, content_type)
    except Exception:
        logger.warning("audio probe metrics unavailable", exc_info=True)
        return AudioProbeMetrics()


def apply_gtts_volume_gain_safely(audio: bytes, content_type: str) -> tuple[bytes, int]:
    if GTTS_VOLUME_GAIN == 1.0:
        return audio, 0
    started_at = time.perf_counter()
    try:
        wav_audio = decode_audio_probe_wav(audio, content_type)
        gained_wav = volume_module.apply_pcm_gain(wav_audio, GTTS_VOLUME_GAIN)
        return transcode_wav_bytes(gained_wav, content_type), elapsed_ms(started_at)
    except Exception:
        logger.warning("gtts volume gain unavailable", exc_info=True)
        return audio, 0


def log_audio_probe_metrics(
    *,
    voice_key: str,
    guild_id: str,
    message_id: str,
    job_id: str,
    synth_ms: int,
    sidecar_transcode_ms: int,
    provider_name: str,
    metrics: AudioProbeMetrics,
    content_type: str,
) -> None:
    log_tts_event(
        ROUTINE_TTS_LOG_LEVEL,
        SIDECAREVENT,
        "success",
        "audio_probe",
        {
            **build_tts_log_fields(
                voice_key=voice_key,
                guild_id=guild_id,
                message_id=message_id,
                job_id=job_id,
                synth_ms=synth_ms,
                sidecar_transcode_ms=sidecar_transcode_ms,
                provider_name=provider_name,
                first_audible_ms=metrics.first_audible_ms,
                initial_low_energy_frames=metrics.initial_low_energy_frames,
            ),
            "probe_boundary": "sidecar_pcm",
            "content_type": content_type,
        },
    )


def timing_headers(*, synth_ms: int, sidecar_transcode_ms: int) -> dict[str, str]:
    return timing_headers_with_audio_probe(
        synth_ms=synth_ms,
        sidecar_transcode_ms=sidecar_transcode_ms,
        first_audible_ms=0,
        initial_low_energy_frames=0,
    )


def timing_headers_with_audio_probe(
    *,
    synth_ms: int,
    sidecar_transcode_ms: int,
    first_audible_ms: int,
    initial_low_energy_frames: int,
) -> dict[str, str]:
    return {
        TIMING_HEADER_SYNTH_MS: str(max(0, synth_ms)),
        TIMING_HEADER_SIDECAR_TRANSCODE_MS: str(max(0, sidecar_transcode_ms)),
        TIMING_HEADER_FIRST_AUDIBLE_MS: str(max(0, first_audible_ms)),
        TIMING_HEADER_INITIAL_LOW_ENERGY_FRAMES: str(max(0, initial_low_energy_frames)),
    }


def ffmpeg_path() -> str | None:
    return shutil.which("ffmpeg")


def edge_rate_for_speed(speed: float) -> str:
    percent = round((speed - 1.0) * 100)
    if percent >= 0:
        return f"+{percent}%"
    return f"{percent}%"


def transcode_mp3_bytes(
    mp3_audio: bytes, provider_name: str, content_type: str
) -> tuple[bytes, int]:
    started_at = time.perf_counter()
    if content_type not in (MEDIA_TYPE_WAV, MEDIA_TYPE_OGG):
        raise LocalConfigurationError(f"unsupported synth content type: {content_type}")
    ffmpeg_binary = ffmpeg_path()
    if ffmpeg_binary is None:
        raise LocalConfigurationError(FFMPEG_REQUIRED_ERROR)
    if len(mp3_audio) == 0:
        raise ProviderFailureError(f"{provider_name} synthesis produced empty audio")

    if content_type == MEDIA_TYPE_WAV:
        command = [
            ffmpeg_binary,
            "-hide_banner",
            "-loglevel",
            "error",
            "-y",
            "-i",
            "pipe:0",
            "-acodec",
            "pcm_s16le",
            "-ac",
            "1",
            "-ar",
            "24000",
            "-f",
            "wav",
            "pipe:1",
        ]
    else:
        command = [
            ffmpeg_binary,
            "-hide_banner",
            "-loglevel",
            "error",
            "-y",
            "-i",
            "pipe:0",
            "-ac",
            "2",
            "-ar",
            "48000",
            "-c:a",
            "libopus",
            "-frame_duration",
            "20",
            "-f",
            "ogg",
            "pipe:1",
        ]

    try:
        completed = subprocess.run(
            command,
            check=True,
            input=mp3_audio,
            capture_output=True,
            timeout=FFMPEG_TIMEOUT_SECONDS,
        )
        audio = completed.stdout
        if content_type == MEDIA_TYPE_WAV:
            if len(audio) < 12 or audio[:4] != b"RIFF" or audio[8:12] != b"WAVE":
                raise ProviderFailureError(
                    f"{provider_name} synthesis produced corrupt wav output"
                )
        else:
            if len(audio) < 4 or audio[:4] != b"OggS":
                raise ProviderFailureError(
                    f"{provider_name} synthesis produced corrupt ogg output"
                )
        return audio, elapsed_ms(started_at)
    except subprocess.CalledProcessError as exc:
        stderr = exc.stderr.decode("utf-8", errors="ignore").strip()
        raise ProviderFailureError(
            f"ffmpeg failed to transcode {provider_name} audio to {content_type}: {stderr}",
            transcode_ms=elapsed_ms(started_at),
        ) from exc
    except subprocess.TimeoutExpired as exc:
        raise ProviderFailureError(
            f"ffmpeg timed out transcoding {provider_name} audio to {content_type}",
            transcode_ms=elapsed_ms(started_at),
        ) from exc


def synthesize_edge(
    text: str, edge_voice: str, speed: float, content_type: str
) -> SynthesizeResult:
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
            rejection = provider_rejection_error("edge", exc)
            if rejection is not None:
                raise rejection from exc
            raise ProviderFailureError("edge provider request failed") from exc

        audio, sidecar_transcode_ms = transcode_mp3_bytes(
            mp3_path.read_bytes(), provider_name="edge", content_type=content_type
        )
        audio, metrics = trim_leading_audio_safely(audio, content_type)
        audio = trim_trailing_audio_safely(audio, content_type)
        return SynthesizeResult(
            audio=audio,
            provider_name="edge",
            sidecar_transcode_ms=sidecar_transcode_ms,
            content_type=content_type,
            first_audible_ms=metrics.first_audible_ms,
            initial_low_energy_frames=metrics.initial_low_energy_frames,
        )
    finally:
        mp3_path.unlink(missing_ok=True)


def synthesize_gtts(text: str, content_type: str) -> SynthesizeResult:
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
        rejection = provider_rejection_error("gtts", exc)
        if rejection is not None:
            raise rejection from exc
        raise ProviderFailureError("gtts provider request failed") from exc

    audio, sidecar_transcode_ms = transcode_mp3_bytes(
        buffer.getvalue(), provider_name="gtts", content_type=content_type
    )
    audio, metrics = trim_leading_audio_safely(audio, content_type)
    audio = trim_trailing_audio_safely(audio, content_type)
    audio, volume_gain_ms = apply_gtts_volume_gain_safely(audio, content_type)
    return SynthesizeResult(
        audio=audio,
        provider_name="gtts",
        sidecar_transcode_ms=sidecar_transcode_ms + volume_gain_ms,
        content_type=content_type,
        first_audible_ms=metrics.first_audible_ms,
        initial_low_energy_frames=metrics.initial_low_energy_frames,
    )


def synthesize_audio(
    text: str, voice_key: str, speed: float, content_type: str = MEDIA_TYPE_WAV
) -> SynthesizeResult:
    # The sidecar owns a single provider fallback: Edge may retry once with gTTS
    # on provider failure, but callers should not add another fallback layer.
    if voice_key == GTTS_VOICE_KEY:
        return synthesize_gtts(text=text, content_type=content_type)

    edge_voice = EDGE_VOICE_KEYS.get(voice_key)
    if edge_voice is None:
        raise UnsupportedVoiceKeyError(f"unsupported voice_key: {voice_key}")

    try:
        return synthesize_edge(
            text=text, edge_voice=edge_voice, speed=speed, content_type=content_type
        )
    except ProviderFailureError as exc:
        logger.warning(
            "edge synthesis failed for %s; falling back to %s: %s",
            voice_key,
            GTTS_VOICE_KEY,
            exc,
        )
        return synthesize_gtts(text=text, content_type=content_type)


def requested_synth_content_type(request: FastAPIRequest) -> str:
    accept = request.headers.get("accept", "")
    if MEDIA_TYPE_OGG in accept.lower():
        return MEDIA_TYPE_OGG
    return MEDIA_TYPE_WAV


async def parse_synthesize_request(
    request: FastAPIRequest,
):
    try:
        payload = await request.json()
    except Exception:
        return {}, JSONResponse(
            status_code=400, content={"error": "request body must be valid JSON"}
        )

    if not isinstance(payload, dict):
        return {}, JSONResponse(
            status_code=400, content={"error": "request body must be an object"}
        )
    return payload, None


def validate_synthesize_fields(
    payload: dict[str, object],
) -> tuple[dict[str, str | float], object | None]:
    text = payload.get("text")
    voice_key = payload.get("voice_key")
    speed = payload.get("speed", 1.0)
    guild_id = str(payload.get("guild_id", "")).strip()
    message_id = str(payload.get("message_id", "")).strip()
    job_id = str(payload.get("job_id", "")).strip()

    if not isinstance(text, str):
        return {}, JSONResponse(
            status_code=400, content={"error": "text must be a non-empty string"}
        )
    text_value = text.strip()
    if text_value == "":
        return {}, JSONResponse(
            status_code=400, content={"error": "text must be a non-empty string"}
        )
    if len(text_value) > MAX_TEXT_LENGTH:
        return {}, JSONResponse(
            status_code=400,
            content={"error": f"text must be at most {MAX_TEXT_LENGTH} characters"},
        )
    if not isinstance(voice_key, str):
        return {}, JSONResponse(
            status_code=400,
            content={
                "error": ("voice_key must be one of " + ", ".join(SUPPORTED_VOICE_KEYS))
            },
        )
    if voice_key not in SUPPORTED_VOICE_KEYS:
        return {}, JSONResponse(
            status_code=400,
            content={
                "error": ("voice_key must be one of " + ", ".join(SUPPORTED_VOICE_KEYS))
            },
        )
    if isinstance(speed, bool) or not isinstance(speed, (int, float)):
        return {}, JSONResponse(
            status_code=400, content={"error": "speed must be a number"}
        )

    speed_value = float(speed)
    if not math.isfinite(speed_value):
        return {}, JSONResponse(
            status_code=400, content={"error": "speed must be a finite number"}
        )
    if speed_value < MIN_SPEED or speed_value > MAX_SPEED:
        return {}, JSONResponse(
            status_code=400,
            content={"error": f"speed must be between {MIN_SPEED} and {MAX_SPEED}"},
        )

    return {
        "text": text_value,
        "voice_key": voice_key,
        "speed": speed_value,
        "guild_id": guild_id,
        "message_id": message_id,
        "job_id": job_id,
    }, None


async def iter_streaming_audio(audio: bytes, chunk_size: int = 4096):
    for offset in range(0, len(audio), chunk_size):
        yield audio[offset : offset + chunk_size]
        await asyncio.sleep(0)


async def iter_prefetched_stream(first_chunk: bytes, remaining_chunks):
    try:
        yield first_chunk
        async for chunk in remaining_chunks:
            yield chunk
    finally:
        close_stream = getattr(remaining_chunks, "aclose", None)
        if close_stream is not None:
            await close_stream()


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
    request_started_at = time.perf_counter()
    response_content_type = requested_synth_content_type(request)
    payload, parse_error = await parse_synthesize_request(request)
    if parse_error is not None:
        return parse_error
    fields, validation_error = validate_synthesize_fields(payload)
    if validation_error is not None:
        return validation_error
    text_value = str(fields["text"])
    voice_key = str(fields["voice_key"])
    speed_value = float(fields["speed"])
    guild_id = str(fields["guild_id"])
    message_id = str(fields["message_id"])
    job_id = str(fields["job_id"])

    try:
        result = await asyncio.to_thread(
            synthesize_audio,
            text_value,
            voice_key,
            speed_value,
            response_content_type,
        )
    except TextModelRejectionError as exc:
        return text_model_rejection_response(
            exc,
            request_started_at=request_started_at,
            voice_key=voice_key,
            guild_id=guild_id,
            message_id=message_id,
            job_id=job_id,
        )
    except UnsupportedVoiceKeyError:
        return JSONResponse(
            status_code=400,
            content={
                "error": ("voice_key must be one of " + ", ".join(SUPPORTED_VOICE_KEYS))
            },
        )
    except LocalConfigurationError as exc:
        synth_ms = elapsed_ms(request_started_at)
        log_tts_event(
            logging.ERROR,
            SIDECAREVENT,
            "failure",
            "synth_failure",
            {
                **build_tts_log_fields(
                    voice_key=voice_key,
                    guild_id=guild_id,
                    message_id=message_id,
                    job_id=job_id,
                    synth_ms=synth_ms,
                ),
                "error": str(exc),
            },
        )
        logger.exception("local synth runtime misconfiguration")
        return JSONResponse(
            status_code=500,
            content={"error": str(exc)},
            headers=timing_headers(synth_ms=synth_ms, sidecar_transcode_ms=0),
        )
    except ProviderFailureError as exc:
        synth_ms = elapsed_ms(request_started_at)
        sidecar_transcode_ms = exc.transcode_ms
        log_tts_event(
            logging.WARNING,
            SIDECAREVENT,
            "failure",
            "synth_failure",
            {
                **build_tts_log_fields(
                    voice_key=voice_key,
                    guild_id=guild_id,
                    message_id=message_id,
                    job_id=job_id,
                    synth_ms=synth_ms,
                    sidecar_transcode_ms=sidecar_transcode_ms,
                ),
                "error": str(exc),
            },
        )
        logger.warning("speech provider temporarily unavailable", exc_info=True)
        return JSONResponse(
            status_code=503,
            content={"error": "speech provider temporarily unavailable"},
            headers=timing_headers(
                synth_ms=synth_ms,
                sidecar_transcode_ms=sidecar_transcode_ms,
            ),
        )
    except Exception as exc:
        synth_ms = elapsed_ms(request_started_at)
        log_tts_event(
            logging.ERROR,
            SIDECAREVENT,
            "failure",
            "synth_failure",
            {
                **build_tts_log_fields(
                    voice_key=voice_key,
                    guild_id=guild_id,
                    message_id=message_id,
                    job_id=job_id,
                    synth_ms=synth_ms,
                ),
                "error": str(exc),
            },
        )
        logger.exception("failed to synthesize audio")
        return JSONResponse(
            status_code=500,
            content={"error": "failed to synthesize audio"},
            headers=timing_headers(synth_ms=synth_ms, sidecar_transcode_ms=0),
        )

    synth_ms = elapsed_ms(request_started_at)
    log_tts_event(
        ROUTINE_TTS_LOG_LEVEL,
        SIDECAREVENT,
        "success",
        "synth_success",
        build_tts_log_fields(
            voice_key=voice_key,
            guild_id=guild_id,
            message_id=message_id,
            job_id=job_id,
            synth_ms=synth_ms,
            sidecar_transcode_ms=result.sidecar_transcode_ms,
            provider_name=result.provider_name,
            first_audible_ms=result.first_audible_ms,
            initial_low_energy_frames=result.initial_low_energy_frames,
        ),
    )
    log_audio_probe_metrics(
        voice_key=voice_key,
        guild_id=guild_id,
        message_id=message_id,
        job_id=job_id,
        synth_ms=synth_ms,
        sidecar_transcode_ms=result.sidecar_transcode_ms,
        provider_name=result.provider_name,
        metrics=AudioProbeMetrics(first_audible_ms=result.first_audible_ms, initial_low_energy_frames=result.initial_low_energy_frames),
        content_type=result.content_type,
    )
    return Response(
        content=result.audio,
        media_type=result.content_type,
        headers=timing_headers_with_audio_probe(
            synth_ms=synth_ms,
            sidecar_transcode_ms=result.sidecar_transcode_ms,
            first_audible_ms=result.first_audible_ms,
            initial_low_energy_frames=result.initial_low_energy_frames,
        ),
    )


@app.post("/synthesize-stream")
async def synthesize_stream(request: FastAPIRequest):
    request_started_at = time.perf_counter()
    payload, parse_error = await parse_synthesize_request(request)
    if parse_error is not None:
        return parse_error
    fields, validation_error = validate_synthesize_fields(payload)
    if validation_error is not None:
        return validation_error
    text_value = str(fields["text"])
    voice_key = str(fields["voice_key"])
    speed_value = float(fields["speed"])
    guild_id = str(fields["guild_id"])
    message_id = str(fields["message_id"])
    job_id = str(fields["job_id"])

    if voice_key not in STREAMING_VOICE_KEYS:
        synth_ms = elapsed_ms(request_started_at)
        return JSONResponse(
            status_code=409,
            content={"error": "streaming synthesis not supported for voice_key"},
            headers=timing_headers(synth_ms=synth_ms, sidecar_transcode_ms=0),
        )

    if voice_key == GTTS_VOICE_KEY:
        try:
            result = await asyncio.to_thread(
                synthesize_audio,
                text_value,
                voice_key,
                speed_value,
                MEDIA_TYPE_OGG,
            )
        except TextModelRejectionError as exc:
            return text_model_rejection_response(
                exc,
                request_started_at=request_started_at,
                voice_key=voice_key,
                guild_id=guild_id,
                message_id=message_id,
                job_id=job_id,
            )
        except UnsupportedVoiceKeyError:
            return JSONResponse(
                status_code=400,
                content={
                    "error": ("voice_key must be one of " + ", ".join(SUPPORTED_VOICE_KEYS))
                },
            )
        except LocalConfigurationError as exc:
            synth_ms = elapsed_ms(request_started_at)
            log_tts_event(
                logging.ERROR,
                SIDECAREVENT,
                "failure",
                "synth_failure",
                {
                    **build_tts_log_fields(
                        voice_key=voice_key,
                        guild_id=guild_id,
                        message_id=message_id,
                        job_id=job_id,
                        synth_ms=synth_ms,
                    ),
                    "error": str(exc),
                },
            )
            logger.exception("local synth runtime misconfiguration")
            return JSONResponse(
                status_code=500,
                content={"error": str(exc)},
                headers=timing_headers(synth_ms=synth_ms, sidecar_transcode_ms=0),
            )
        except ProviderFailureError as exc:
            synth_ms = elapsed_ms(request_started_at)
            sidecar_transcode_ms = exc.transcode_ms
            log_tts_event(
                logging.WARNING,
                SIDECAREVENT,
                "failure",
                "synth_failure",
                {
                    **build_tts_log_fields(
                        voice_key=voice_key,
                        guild_id=guild_id,
                        message_id=message_id,
                        job_id=job_id,
                        synth_ms=synth_ms,
                        sidecar_transcode_ms=sidecar_transcode_ms,
                    ),
                    "error": str(exc),
                },
            )
            logger.warning("speech provider temporarily unavailable", exc_info=True)
            return JSONResponse(
                status_code=503,
                content={"error": "speech provider temporarily unavailable"},
                headers=timing_headers(
                    synth_ms=synth_ms,
                    sidecar_transcode_ms=sidecar_transcode_ms,
                ),
            )
        except Exception as exc:
            synth_ms = elapsed_ms(request_started_at)
            log_tts_event(
                logging.ERROR,
                SIDECAREVENT,
                "failure",
                "synth_failure",
                {
                    **build_tts_log_fields(
                        voice_key=voice_key,
                        guild_id=guild_id,
                        message_id=message_id,
                        job_id=job_id,
                        synth_ms=synth_ms,
                    ),
                    "error": str(exc),
                },
            )
            logger.exception("failed to synthesize streaming audio")
            return JSONResponse(
                status_code=500,
                content={"error": "failed to synthesize audio"},
                headers=timing_headers(synth_ms=synth_ms, sidecar_transcode_ms=0),
            )

        synth_ms = elapsed_ms(request_started_at)
        log_tts_event(
            ROUTINE_TTS_LOG_LEVEL,
            SIDECAREVENT,
            "success",
            "synth_success",
            build_tts_log_fields(
                voice_key=voice_key,
                guild_id=guild_id,
                message_id=message_id,
                job_id=job_id,
                synth_ms=synth_ms,
                sidecar_transcode_ms=result.sidecar_transcode_ms,
                provider_name=result.provider_name,
                first_audible_ms=result.first_audible_ms,
                initial_low_energy_frames=result.initial_low_energy_frames,
            ),
        )
        log_audio_probe_metrics(
            voice_key=voice_key,
            guild_id=guild_id,
            message_id=message_id,
            job_id=job_id,
            synth_ms=synth_ms,
            sidecar_transcode_ms=result.sidecar_transcode_ms,
            provider_name=result.provider_name,
            metrics=AudioProbeMetrics(first_audible_ms=result.first_audible_ms, initial_low_energy_frames=result.initial_low_energy_frames),
            content_type=result.content_type,
        )
        return StreamingResponse(
            iter_streaming_audio(result.audio),
            media_type=result.content_type,
            headers={
                **timing_headers_with_audio_probe(
                    synth_ms=synth_ms,
                    sidecar_transcode_ms=result.sidecar_transcode_ms,
                    first_audible_ms=result.first_audible_ms,
                    initial_low_energy_frames=result.initial_low_energy_frames,
                ),
                "X-Accel-Buffering": "no",
            },
        )

    edge_voice = EDGE_VOICE_KEYS.get(voice_key)
    if edge_voice is None:
        return JSONResponse(
            status_code=400,
            content={
                "error": ("voice_key must be one of " + ", ".join(SUPPORTED_VOICE_KEYS))
            },
        )

    progressive_stream = stream_edge_ogg(
        text=text_value,
        edge_voice=edge_voice,
        speed=speed_value,
    )
    try:
        first_chunk = await anext(progressive_stream)
    except TextModelRejectionError as exc:
        return text_model_rejection_response(
            exc,
            request_started_at=request_started_at,
            voice_key=voice_key,
            guild_id=guild_id,
            message_id=message_id,
            job_id=job_id,
        )
    except UnsupportedVoiceKeyError:
        return JSONResponse(
            status_code=400,
            content={
                "error": ("voice_key must be one of " + ", ".join(SUPPORTED_VOICE_KEYS))
            },
        )
    except LocalConfigurationError as exc:
        synth_ms = elapsed_ms(request_started_at)
        log_tts_event(
            logging.ERROR,
            SIDECAREVENT,
            "failure",
            "synth_failure",
            {
                **build_tts_log_fields(
                    voice_key=voice_key,
                    guild_id=guild_id,
                    message_id=message_id,
                    job_id=job_id,
                    synth_ms=synth_ms,
                ),
                "error": str(exc),
            },
        )
        logger.exception("local synth runtime misconfiguration")
        return JSONResponse(
            status_code=500,
            content={"error": str(exc)},
            headers=timing_headers(synth_ms=synth_ms, sidecar_transcode_ms=0),
        )
    except ProviderFailureError as exc:
        synth_ms = elapsed_ms(request_started_at)
        sidecar_transcode_ms = exc.transcode_ms
        log_tts_event(
            logging.WARNING,
            SIDECAREVENT,
            "failure",
            "synth_failure",
            {
                **build_tts_log_fields(
                    voice_key=voice_key,
                    guild_id=guild_id,
                    message_id=message_id,
                    job_id=job_id,
                    synth_ms=synth_ms,
                    sidecar_transcode_ms=sidecar_transcode_ms,
                ),
                "error": str(exc),
            },
        )
        logger.warning("speech provider temporarily unavailable", exc_info=True)
        return JSONResponse(
            status_code=503,
            content={"error": "speech provider temporarily unavailable"},
            headers=timing_headers(
                synth_ms=synth_ms,
                sidecar_transcode_ms=sidecar_transcode_ms,
            ),
        )
    except StopAsyncIteration:
        synth_ms = elapsed_ms(request_started_at)
        exc = ProviderFailureError("edge synthesis produced empty audio")
        log_tts_event(
            logging.WARNING,
            SIDECAREVENT,
            "failure",
            "synth_failure",
            {
                **build_tts_log_fields(
                    voice_key=voice_key,
                    guild_id=guild_id,
                    message_id=message_id,
                    job_id=job_id,
                    synth_ms=synth_ms,
                    sidecar_transcode_ms=exc.transcode_ms,
                ),
                "error": str(exc),
            },
        )
        logger.warning("speech provider temporarily unavailable", exc_info=True)
        return JSONResponse(
            status_code=503,
            content={"error": "speech provider temporarily unavailable"},
            headers=timing_headers(
                synth_ms=synth_ms,
                sidecar_transcode_ms=exc.transcode_ms,
            ),
        )
    except Exception as exc:
        synth_ms = elapsed_ms(request_started_at)
        log_tts_event(
            logging.ERROR,
            SIDECAREVENT,
            "failure",
            "synth_failure",
            {
                **build_tts_log_fields(
                    voice_key=voice_key,
                    guild_id=guild_id,
                    message_id=message_id,
                    job_id=job_id,
                    synth_ms=synth_ms,
                ),
                "error": str(exc),
            },
        )
        logger.exception("failed to synthesize streaming audio")
        return JSONResponse(
            status_code=500,
            content={"error": "failed to synthesize audio"},
            headers=timing_headers(synth_ms=synth_ms, sidecar_transcode_ms=0),
        )

    synth_ms = elapsed_ms(request_started_at)
    log_tts_event(
        ROUTINE_TTS_LOG_LEVEL,
        SIDECAREVENT,
        "success",
        "synth_success",
        build_tts_log_fields(
            voice_key=voice_key,
            guild_id=guild_id,
            message_id=message_id,
            job_id=job_id,
            synth_ms=synth_ms,
            sidecar_transcode_ms=0,
            provider_name="edge",
        ),
    )
    return StreamingResponse(
        iter_prefetched_stream(first_chunk, progressive_stream),
        media_type=MEDIA_TYPE_OGG,
        headers={
            **timing_headers(synth_ms=synth_ms, sidecar_transcode_ms=0),
            "X-Accel-Buffering": "no",
        },
    )


if __name__ == "__main__":
    uvicorn.run(
        app,
        host=os.getenv("TTS_SERVER_HOST", DEFAULT_HOST),
        port=int(os.getenv("TTS_SERVER_PORT", DEFAULT_PORT)),
        access_log=resolve_bool_env("TTS_SERVER_ACCESS_LOG", False),
    )
