from __future__ import annotations

import json
import logging
import asyncio
import hashlib
import io
from importlib import import_module
import math
import os
import shutil
import socket
import subprocess
import struct
import sys
import tempfile
import threading
import time
import wave
from collections import deque
from collections.abc import Callable, Coroutine, Mapping
from concurrent.futures import Future, ThreadPoolExecutor
from concurrent.futures import TimeoutError as LookupTimeoutError
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, replace
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Final, TypeVar

from log_diagnostics import (
    error_class_for,
    operator_rejection_diagnostic,
    public_rejection_diagnostic,
    safe_error_diagnostic,
)

readiness_module = import_module("readiness")

build_readiness_payload = readiness_module.build_readiness_payload
readiness_status_code_for_voice = readiness_module.readiness_status_code_for_voice
cartesia_readiness_error_code_for_voice = readiness_module.cartesia_readiness_error_code_for_voice

uvicorn = import_module("uvicorn")
FastAPI = import_module("fastapi").FastAPI
JSONResponse = import_module("fastapi.responses").JSONResponse
Response = import_module("fastapi.responses").Response
StreamingResponse = import_module("fastapi.responses").StreamingResponse
volume_module = import_module("volume")
GttsRequestTimeout = import_module("urllib3").Timeout
urllib3_exceptions = import_module("urllib3.exceptions")
urllib3_sockets = import_module("urllib3.util.connection")
requests_module = import_module("requests")
gtts_transport = import_module("gtts.tts")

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


THIRD_PARTY_LOG_LEVEL = logging.WARNING

logging.basicConfig(stream=sys.stdout)
logging.getLogger().setLevel(THIRD_PARTY_LOG_LEVEL)
logger = logging.getLogger("tts-server")
logger.setLevel(resolve_log_level(os.getenv("LOG_LEVEL", "INFO")))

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
CARTESIA_VOICE_KEYS: Final[dict[str, str]] = {
    "cartesia-haeun": "4dd4630e-19e0-4243-bca0-676ff85119b7",
    "cartesia-minji": "7706804e-ea85-443a-968a-b9bf363bdde8",
    "cartesia-taehyun": "e1717dc3-b87b-4720-aa7f-b6db290e0609",
    "cartesia-jaewon": "89f4372f-1f73-4b85-8e1e-5d24ed8bc826",
}
CARTESIA_VOICE_VOLUMES: Final[dict[str, float]] = {
    "cartesia-haeun": 0.78,
    "cartesia-minji": 0.83,
    "cartesia-taehyun": 1.17,
    "cartesia-jaewon": 1.0,
}
SUPPORTED_VOICE_KEYS = tuple((*EDGE_VOICE_KEYS, GTTS_VOICE_KEY, *CARTESIA_VOICE_KEYS))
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
SYNTH_BUDGET_SECONDS = resolve_float_env(
    "TTS_SERVER_SYNTH_BUDGET_SECONDS", 20.0, min_exclusive=0.0
)
SPENT_BUDGET_REQUEST_TIMEOUT_SECONDS = 0.001
EDGE_PROVIDER_TIMEOUT_SECONDS = min(
    resolve_float_env(
        "TTS_SERVER_EDGE_PROVIDER_TIMEOUT_SECONDS", 10.0, min_exclusive=0.0
    ),
    SYNTH_BUDGET_SECONDS,
)
GTTS_VOLUME_GAIN = volume_module.resolve_gtts_volume_gain(
    os.getenv("TTS_SERVER_GTTS_VOLUME_GAIN")
)
STEREO_ROUND_TRIP_GAIN = math.sqrt(0.5)
GTTS_OGG_REPLACED_ROUND_TRIPS = 3
GTTS_OGG_LEVEL_CALIBRATION = STEREO_ROUND_TRIP_GAIN**GTTS_OGG_REPLACED_ROUND_TRIPS
EDGE_FAILURE_MEMORY_SECONDS = 60.0
SYNTH_MAX_CONCURRENCY = max(
    1,
    int(resolve_float_env("TTS_SERVER_SYNTH_MAX_CONCURRENCY", 8.0, min_exclusive=0.0)),
)
SYNTH_SLOT_WAIT_MAX_BUDGET_SHARE = 0.25
SYNTH_SLOT_WAIT_SECONDS = min(
    max(0.0, resolve_float_env("TTS_SERVER_SYNTH_SLOT_WAIT_SECONDS", 3.0)),
    SYNTH_BUDGET_SECONDS * SYNTH_SLOT_WAIT_MAX_BUDGET_SHARE,
)
SYNTH_CAPACITY_RETRY_AFTER_SECONDS = 1
CARTESIA_API_URL = "https://api.cartesia.ai/tts/bytes"
CARTESIA_API_VERSION = "2026-03-01"
CARTESIA_VOICES_API_URL = "https://api.cartesia.ai/voices"
CARTESIA_READINESS_CACHE_TTL_SECONDS = 60.0
CARTESIA_RETRYABLE_FAILURE_CACHE_TTL_SECONDS = 2.0
CARTESIA_RATE_LIMIT_BACKOFF_INITIAL_SECONDS = 4.0
CARTESIA_RATE_LIMIT_BACKOFF_MAX_SECONDS = 60.0
CARTESIA_RATE_LIMIT_BACKOFF_STREAK_AT_MAX = 1 + math.ceil(
    math.log2(
        CARTESIA_RATE_LIMIT_BACKOFF_MAX_SECONDS
        / CARTESIA_RATE_LIMIT_BACKOFF_INITIAL_SECONDS
    )
)
CARTESIA_TIMEOUT = (10.0, 30.0, 30.0, 5.0)
CARTESIA_CONNECTED_TRACE_EVENT: Final = "connection.connect_tcp.complete"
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
PROVIDER_HEADER = "X-PoolBot-Provider"
FALLBACK_FROM_HEADER = "X-PoolBot-Fallback-From"
EDGE_PROVIDER_NAME = "edge"
MEDIA_TYPE_WAV = "audio/wav"
MEDIA_TYPE_OGG = "audio/ogg"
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


class RequestValidationError(SynthesizerError):
    pass


class SynthCapacityError(SynthesizerError):
    pass


class ProviderFailureError(SynthesizerError):
    def __init__(self, message: str, *, transcode_ms: int = 0):
        super().__init__(message)
        self.transcode_ms = max(0, transcode_ms)


class AudioTranscodeError(ProviderFailureError):
    pass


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


class SynthBudget:
    def __init__(
        self, seconds: float, clock: Callable[[], float] = time.monotonic
    ) -> None:
        self._clock = clock
        self._deadline = clock() + seconds

    def remaining(self) -> float:
        return max(0.0, self._deadline - self._clock())


active_synth_budget: ContextVar[SynthBudget | None] = ContextVar(
    "active_synth_budget", default=None
)


@contextmanager
def synth_budget_scope(budget: SynthBudget | None):
    token = active_synth_budget.set(budget)
    try:
        yield
    finally:
        active_synth_budget.reset(token)


def remaining_budget_seconds() -> float:
    budget = active_synth_budget.get()
    return math.inf if budget is None else budget.remaining()


def ffmpeg_timeout_seconds() -> float:
    return min(FFMPEG_TIMEOUT_SECONDS, remaining_budget_seconds())


def gtts_request_timeout() -> object:
    remaining_seconds = remaining_budget_seconds()
    return GttsRequestTimeout(
        total=None
        if math.isinf(remaining_seconds)
        else max(remaining_seconds, SPENT_BUDGET_REQUEST_TIMEOUT_SECONDS),
        connect=GTTS_TIMEOUT[0],
        read=GTTS_TIMEOUT[1],
    )


class SeverableSockets:
    def __init__(self) -> None:
        self._guard = threading.Lock()
        self._handles: list[socket.socket] = []
        self.severed = False

    def adopt(self, connected: socket.socket) -> None:
        handle = connected.dup()
        with self._guard:
            self._handles.append(handle)
            if self.severed:
                self._shut_down(handle)

    def sever(self) -> None:
        with self._guard:
            self.severed = True
            for handle in self._handles:
                self._shut_down(handle)

    def close(self) -> None:
        with self._guard:
            for handle in self._handles:
                handle.close()
            self._handles.clear()

    @staticmethod
    def _shut_down(handle: socket.socket) -> None:
        try:
            handle.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass


def resolve_within_budget(
    host: str, port: int, budget: SynthBudget
) -> list[tuple[object, ...]]:
    lookup = gtts_resolver_executor.submit(
        socket.getaddrinfo,
        host.strip("[]") if host.startswith("[") else host,
        port,
        urllib3_sockets.allowed_gai_family(),
        socket.SOCK_STREAM,
    )
    try:
        return lookup.result(max(budget.remaining(), 0.0))
    except LookupTimeoutError:
        lookup.cancel()
        raise


def connect_within_budget(connection: object, budget: SynthBudget) -> socket.socket:
    failure = OSError("getaddrinfo returns an empty list")
    for *_, address in resolve_within_budget(
        connection._dns_host, connection.port, budget
    ):
        remaining_seconds = budget.remaining()
        if remaining_seconds <= 0.0:
            raise socket.timeout("synthesis budget is spent")
        connect_timeout = GttsRequestTimeout.resolve_default_timeout(connection.timeout)
        try:
            return urllib3_sockets.create_connection(
                address[:2],
                remaining_seconds
                if connect_timeout is None
                else min(connect_timeout, remaining_seconds),
                source_address=connection.source_address,
                socket_options=connection.socket_options,
            )
        except OSError as exc:
            failure = exc
    raise failure


def deadline_connection_class(
    connection_class: type, sockets: SeverableSockets, budget: SynthBudget
) -> type:
    class DeadlineConnection(connection_class):
        def _new_conn(self) -> socket.socket:
            try:
                connected = connect_within_budget(self, budget)
            except socket.gaierror as exc:
                raise urllib3_exceptions.NameResolutionError(
                    self.host, self, exc
                ) from exc
            except (socket.timeout, LookupTimeoutError, asyncio.TimeoutError) as exc:
                raise urllib3_exceptions.ConnectTimeoutError(
                    self, "gtts connection setup outlived the synthesis budget"
                ) from exc
            except OSError as exc:
                raise urllib3_exceptions.NewConnectionError(
                    self, f"Failed to establish a new connection: {exc}"
                ) from exc
            sys.audit("http.client.connect", self, self.host, self.port)
            sockets.adopt(connected)
            return connected

    return DeadlineConnection


class SeverableAdapter(requests_module.adapters.HTTPAdapter):
    def __init__(self, sockets: SeverableSockets, budget: SynthBudget) -> None:
        self._sockets = sockets
        self._budget = budget
        super().__init__()

    def get_connection_with_tls_context(
        self,
        request: object,
        verify: object,
        proxies: object = None,
        cert: object = None,
    ) -> object:
        pool = super().get_connection_with_tls_context(
            request, verify, proxies=proxies, cert=cert
        )
        if "ConnectionCls" not in vars(pool):
            pool.ConnectionCls = deadline_connection_class(
                pool.ConnectionCls, self._sockets, self._budget
            )
        return pool


class GttsDeadlineSession(requests_module.Session):
    def __init__(self, budget: SynthBudget) -> None:
        super().__init__()
        self._budget = budget
        self._sockets = SeverableSockets()
        adapter = SeverableAdapter(self._sockets, budget)
        self.mount("https://", adapter)
        self.mount("http://", adapter)

    def send(self, request: object, **kwargs: object) -> object:
        remaining_seconds = self._budget.remaining()
        if remaining_seconds <= 0.0:
            raise requests_module.exceptions.Timeout("synthesis budget is spent")
        deadline = threading.Timer(remaining_seconds, self._sockets.sever)
        deadline.daemon = True
        deadline.start()
        try:
            response = super().send(request, **kwargs)
        finally:
            deadline.cancel()
        if self._sockets.severed:
            raise requests_module.exceptions.Timeout(
                "gtts response outlived the synthesis budget"
            )
        return response

    def close(self) -> None:
        super().close()
        self._sockets.close()


class GttsRequests:
    def __getattr__(self, name: str) -> object:
        return getattr(requests_module, name)

    @staticmethod
    def Session() -> object:
        budget = active_synth_budget.get()
        if budget is None:
            return requests_module.Session()
        return GttsDeadlineSession(budget)


gtts_transport.requests = GttsRequests()


class RecentFailureMemory:
    def __init__(
        self, ttl_seconds: float, clock: Callable[[], float] = time.monotonic
    ) -> None:
        self._ttl_seconds = ttl_seconds
        self._clock = clock
        self._failed_at: float | None = None

    def record_failure(self) -> None:
        self._failed_at = self._clock()

    def record_success(self) -> None:
        self._failed_at = None

    def active(self) -> bool:
        failed_at = self._failed_at
        return failed_at is not None and self._clock() - failed_at < self._ttl_seconds


edge_recent_failure = RecentFailureMemory(EDGE_FAILURE_MEMORY_SECONDS)


@dataclass(frozen=True)
class SynthesizeResult:
    audio: bytes
    provider_name: str
    sidecar_transcode_ms: int
    content_type: str
    first_audible_ms: int = 0
    initial_low_energy_frames: int = 0
    fallback_from: str = ""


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


def local_configuration_response_error(exc: LocalConfigurationError) -> str:
    if str(exc).strip() == FFMPEG_REQUIRED_ERROR:
        return FFMPEG_REQUIRED_ERROR
    return "local synth runtime misconfiguration"


def log_sidecar_diagnostic(
    level: int,
    reason: str,
    exc: BaseException,
    *,
    operation: str,
    fallback: str,
    fields: Mapping[str, str] | None = None,
) -> None:
    log_tts_event(
        level,
        "tts_sidecar",
        "failure",
        reason,
        {
            **(fields or {}),
            **safe_error_diagnostic(exc, operation=operation, fallback=fallback),
        },
    )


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


def provider_failure_cause_fields(exc: BaseException) -> dict[str, str]:
    cause = exc.__cause__ or exc
    upstream_status = next(
        (
            str(status)
            for status in map(provider_exception_status, exception_chain(exc))
            if status is not None
        ),
        "",
    )
    return {"cause_class": type(cause).__name__, "upstream_status": upstream_status}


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
    diagnostic = public_rejection_diagnostic(exc)
    log_diagnostic = operator_rejection_diagnostic(exc)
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
            **log_diagnostic,
        },
    )
    return JSONResponse(
        status_code=400,
        content={
            "code": exc.code,
            "error": exc.default_message,
            "error_class": diagnostic["error_class"],
            "error_detail": diagnostic["error_detail"],
            "error_fingerprint": diagnostic["error_fingerprint"],
        },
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
            timeout=ffmpeg_timeout_seconds(),
        )
    except subprocess.CalledProcessError as exc:
        stderr = exc.stderr.decode("utf-8", errors="ignore").strip()
        raise AudioTranscodeError(f"ffmpeg failed to decode audio probe wav: {stderr}") from exc
    except subprocess.TimeoutExpired as exc:
        raise AudioTranscodeError("ffmpeg timed out decoding audio probe wav") from exc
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


def volume_filter_arguments(volume: float | None) -> list[str]:
    if volume is None:
        return []
    return ["-af", f"volume={volume!r},aformat=sample_fmts=s16"]


def transcode_wav_bytes(
    wav_audio: bytes, content_type: str, volume: float | None = None
) -> bytes:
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
                *volume_filter_arguments(volume),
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
            timeout=ffmpeg_timeout_seconds(),
        )
    except subprocess.CalledProcessError as exc:
        stderr = exc.stderr.decode("utf-8", errors="ignore").strip()
        raise AudioTranscodeError(f"ffmpeg failed to trim audio to {content_type}: {stderr}") from exc
    except subprocess.TimeoutExpired as exc:
        raise AudioTranscodeError(f"ffmpeg timed out trimming audio to {content_type}") from exc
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
    except Exception as exc:
        log_sidecar_diagnostic(
            logging.WARNING,
            "audio_cleanup_failure",
            exc,
            operation="trim_leading_audio",
            fallback="leading audio trim unavailable",
        )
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
    except Exception as exc:
        log_sidecar_diagnostic(
            logging.WARNING,
            "audio_cleanup_failure",
            exc,
            operation="trim_trailing_audio",
            fallback="trailing audio trim unavailable",
        )
        return audio


def measure_audio_probe_metrics_safely(audio: bytes, content_type: str) -> AudioProbeMetrics:
    try:
        return measure_audio_probe_metrics(audio, content_type)
    except Exception as exc:
        log_sidecar_diagnostic(
            logging.WARNING,
            "audio_cleanup_failure",
            exc,
            operation="measure_audio_probe",
            fallback="audio probe metrics unavailable",
        )
        return AudioProbeMetrics()


def apply_gtts_volume_gain_safely(audio: bytes, content_type: str) -> tuple[bytes, int]:
    if GTTS_VOLUME_GAIN == 1.0:
        return audio, 0
    started_at = time.perf_counter()
    try:
        wav_audio = decode_audio_probe_wav(audio, content_type)
        gained_wav = volume_module.apply_pcm_gain(wav_audio, GTTS_VOLUME_GAIN)
        return transcode_wav_bytes(gained_wav, content_type), elapsed_ms(started_at)
    except Exception as exc:
        log_sidecar_diagnostic(
            logging.WARNING,
            "audio_cleanup_failure",
            exc,
            operation="apply_gtts_volume_gain",
            fallback="gtts volume gain unavailable",
        )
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


def provider_headers(result: SynthesizeResult) -> dict[str, str]:
    headers = {PROVIDER_HEADER: result.provider_name}
    if result.fallback_from:
        headers[FALLBACK_FROM_HEADER] = result.fallback_from
    return headers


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
            timeout=ffmpeg_timeout_seconds(),
        )
        audio = completed.stdout
        if content_type == MEDIA_TYPE_WAV:
            if len(audio) < 12 or audio[:4] != b"RIFF" or audio[8:12] != b"WAVE":
                raise AudioTranscodeError(
                    f"{provider_name} synthesis produced corrupt wav output"
                )
        else:
            if len(audio) < 4 or audio[:4] != b"OggS":
                raise AudioTranscodeError(
                    f"{provider_name} synthesis produced corrupt ogg output"
                )
        return audio, elapsed_ms(started_at)
    except subprocess.CalledProcessError as exc:
        stderr = exc.stderr.decode("utf-8", errors="ignore").strip()
        raise AudioTranscodeError(
            f"ffmpeg failed to transcode {provider_name} audio to {content_type}: {stderr}",
            transcode_ms=elapsed_ms(started_at),
        ) from exc
    except subprocess.TimeoutExpired as exc:
        raise AudioTranscodeError(
            f"ffmpeg timed out transcoding {provider_name} audio to {content_type}",
            transcode_ms=elapsed_ms(started_at),
        ) from exc


ProviderAnswer = TypeVar("ProviderAnswer")


class ResolverSaturatedError(asyncio.TimeoutError):
    pass


class ResolverExecutor(ThreadPoolExecutor):
    def __init__(self, max_workers: int, queue_capacity: int) -> None:
        super().__init__(max_workers=max_workers)
        self._bound = max_workers
        self._queue_capacity = queue_capacity
        self._work = threading.Condition()
        self._started = 0
        self._busy = 0
        self._waiting: deque[tuple[Future[object], Callable[[], object]]] = deque()

    @property
    def queued(self) -> int:
        with self._work:
            return len(self._waiting)

    def submit(
        self, fn: Callable[..., object], /, *args: object, **kwargs: object
    ) -> Future[object]:
        lookup: Future[object] = Future()
        entry = (lookup, partial(fn, *args, **kwargs))
        with self._work:
            free_workers = self._bound - self._busy
            if len(self._waiting) >= free_workers + self._queue_capacity:
                raise ResolverSaturatedError("resolver queue is full")
            self._waiting.append(entry)
            if self._started < self._bound and self._started - self._busy < len(
                self._waiting
            ):
                self._started += 1
                threading.Thread(
                    target=self._run_lookups,
                    name=f"tts-resolver-{self._started}",
                    daemon=True,
                ).start()
            self._work.notify()
        lookup.add_done_callback(partial(self._forget_cancelled, entry))
        return lookup

    def shutdown(self, wait: bool = True, *, cancel_futures: bool = False) -> None:
        return None

    def _forget_cancelled(
        self,
        entry: tuple[Future[object], Callable[[], object]],
        lookup: Future[object],
    ) -> None:
        if not lookup.cancelled():
            return
        with self._work:
            try:
                self._waiting.remove(entry)
            except ValueError:
                pass

    def _run_lookups(self) -> None:
        while True:
            with self._work:
                while not self._waiting:
                    self._work.wait()
                lookup, resolve = self._waiting.popleft()
                self._busy += 1
            try:
                if lookup.set_running_or_notify_cancel():
                    try:
                        lookup.set_result(resolve())
                    except BaseException as exc:
                        lookup.set_exception(exc)
            finally:
                with self._work:
                    self._busy -= 1


RESOLVER_QUEUE_CAPACITY = max(1, SYNTH_MAX_CONCURRENCY // 4)
resolver_executor = ResolverExecutor(
    SYNTH_MAX_CONCURRENCY, RESOLVER_QUEUE_CAPACITY
)
gtts_resolver_executor = ResolverExecutor(
    SYNTH_MAX_CONCURRENCY, RESOLVER_QUEUE_CAPACITY
)


def run_without_joining_executor_threads(
    request: Coroutine[object, object, ProviderAnswer],
    timeout_seconds: float | None,
) -> ProviderAnswer:
    loop = asyncio.new_event_loop()
    loop.set_default_executor(resolver_executor)
    try:
        return loop.run_until_complete(asyncio.wait_for(request, timeout_seconds))
    finally:
        try:
            abandoned = asyncio.all_tasks(loop)
            for task in abandoned:
                task.cancel()
            if abandoned:
                loop.run_until_complete(
                    asyncio.gather(*abandoned, return_exceptions=True)
                )
            loop.run_until_complete(loop.shutdown_asyncgens())
        finally:
            loop.close()


def synthesize_edge(
    text: str, edge_voice: str, speed: float, content_type: str
) -> SynthesizeResult:
    from edge_tts.exceptions import (
        ConnectionClosedBeforeAudio,
        EdgeTTSException,
        NoAudioReceived,
    )

    Communicate = import_module("edge_tts").Communicate

    with tempfile.NamedTemporaryFile(suffix=".mp3", delete=False) as handle:
        mp3_path = Path(handle.name)

    try:
        try:
            communicate = Communicate(
                text=text,
                voice=edge_voice,
                rate=edge_rate_for_speed(speed),
                # Leave recovery from early closes to the app's gTTS fallback.
                max_retries=0,
            )
            # Bound the entire save, including the SDK's separate one-time 403 recovery.
            run_without_joining_executor_threads(
                communicate.save(str(mp3_path)),
                min(EDGE_PROVIDER_TIMEOUT_SECONDS, remaining_budget_seconds()),
            )
        except Exception as exc:
            # An early disconnect is transient, even though the SDK makes it a
            # subclass of the completed-but-empty turn error.
            if isinstance(exc, NoAudioReceived) and not isinstance(
                exc, ConnectionClosedBeforeAudio
            ):
                raise ModelRejectedError(
                    provider_rejection_message("edge", "model", exc)
                ) from exc
            if not isinstance(exc, EdgeTTSException):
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


def render_gtts_ogg(mp3_audio: bytes) -> SynthesizeResult:
    wav_audio, decode_ms = transcode_mp3_bytes(
        mp3_audio, provider_name="gtts", content_type=MEDIA_TYPE_WAV
    )
    wav_audio, metrics = trim_leading_audio_safely(wav_audio, MEDIA_TYPE_WAV)
    wav_audio = trim_trailing_audio_safely(wav_audio, MEDIA_TYPE_WAV)
    encode_started_at = time.perf_counter()
    audio = transcode_wav_bytes(
        wav_audio,
        MEDIA_TYPE_OGG,
        volume=GTTS_VOLUME_GAIN * GTTS_OGG_LEVEL_CALIBRATION,
    )
    if audio[:4] != b"OggS":
        raise AudioTranscodeError("gtts synthesis produced corrupt ogg output")
    return SynthesizeResult(
        audio=audio,
        provider_name="gtts",
        sidecar_transcode_ms=decode_ms + elapsed_ms(encode_started_at),
        content_type=MEDIA_TYPE_OGG,
        first_audible_ms=metrics.first_audible_ms,
        initial_low_energy_frames=metrics.initial_low_energy_frames,
    )


def synthesize_gtts(text: str, content_type: str) -> SynthesizeResult:
    gTTS = import_module("gtts").gTTS

    buffer = io.BytesIO()
    try:
        speech = gTTS(
            text=text,
            lang=GTTS_LANGUAGE,
            tld=GTTS_TLD,
            timeout=gtts_request_timeout(),
            lang_check=False,
        )
        for audio_part in speech.stream():
            buffer.write(audio_part)
            speech.timeout = gtts_request_timeout()
    except Exception as exc:
        rejection = provider_rejection_error("gtts", exc)
        if rejection is not None:
            raise rejection from exc
        raise ProviderFailureError("gtts provider request failed") from exc

    if content_type == MEDIA_TYPE_OGG:
        return render_gtts_ogg(buffer.getvalue())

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


class CartesiaProviderError(ProviderFailureError):
    def __init__(
        self,
        code: str,
        error: str,
        *,
        retryable: bool,
        upstream_status_class: str,
        error_class: str,
    ) -> None:
        super().__init__(error)
        self.code = code
        self.error = error
        self.retryable = retryable
        self.upstream_status_class = upstream_status_class
        self.error_class = error_class
CARTESIA_ERROR_CONTRACTS: Final[dict[str, tuple[int, str, str, bool, str, str]]] = {
    "unsupported_voice": (400, "unsupported voice", "sidecar", False, "none", "validation"),
    "streaming_not_supported": (400, "streaming is not supported for this voice", "sidecar", False, "none", "validation"),
    "ffmpeg_missing": (503, "ffmpeg is required for audio transcoding", "sidecar", False, "none", "local_configuration"),
    "not_configured": (503, "cartesia provider is not configured", "cartesia", False, "none", "local_configuration"),
    "provider_auth_failed": (503, "cartesia provider authentication failed", "cartesia", False, "http_401", "provider_authentication"),
    "voice_access_failed": (503, "cartesia voice is unavailable", "cartesia", False, "http_404", "provider_voice_access"),
    "rate_limited": (503, "cartesia provider is rate limited", "cartesia", True, "http_429", "provider_rate_limited"),
    "provider_unavailable": (503, "cartesia provider is unavailable", "cartesia", True, "http_5xx", "provider_unavailable"),
    "provider_invalid_response": (503, "cartesia provider returned invalid audio", "cartesia", False, "invalid_audio", "provider_invalid_response"),
    "provider_request_rejected": (503, "cartesia provider rejected the request", "cartesia", False, "", "provider_request_rejected"),
    "synth_capacity_exhausted": (503, "synthesis capacity exhausted", "cartesia", True, "none", "capacity_exhausted"),
}


def cartesia_error_response(
    exc: CartesiaProviderError | LocalConfigurationError,
    headers: Mapping[str, str] | None = None,
) -> FastAPIJSONResponse:
    if isinstance(exc, LocalConfigurationError):
        code = "not_configured"
        contract = CARTESIA_ERROR_CONTRACTS[code]
    else:
        code = exc.code
        contract = CARTESIA_ERROR_CONTRACTS[code]
        if code == "provider_request_rejected":
            contract = (*contract[:4], exc.upstream_status_class, contract[5])
        elif code == "provider_auth_failed" and exc.upstream_status_class == "http_403":
            contract = (*contract[:4], "http_403", contract[5])
        elif code == "provider_unavailable" and exc.upstream_status_class in {"transport", "timeout"}:
            contract = (*contract[:4], exc.upstream_status_class, contract[5])
    status_code, error, provider, retryable, upstream_status_class, error_class = contract
    return JSONResponse(
        status_code=status_code,
        content={
            "code": code,
            "error": error,
            "provider": provider,
            "retryable": retryable,
            "upstream_status_class": upstream_status_class,
            "error_class": error_class,
            "error_detail": error,
        },
        headers=headers,
    )
def cartesia_readiness_error_response(
    code: str,
    upstream_status_class_override: str | None = None,
) -> FastAPIJSONResponse:
    contract = CARTESIA_ERROR_CONTRACTS[code]
    if upstream_status_class_override is not None:
        contract = (*contract[:4], upstream_status_class_override, contract[5])
    status_code, error, provider, retryable, upstream_status_class, error_class = contract
    return JSONResponse(
        status_code=status_code,
        content={
            "code": code,
            "error": error,
            "provider": provider,
            "retryable": retryable,
            "upstream_status_class": upstream_status_class,
            "error_class": error_class,
            "error_detail": error,
        },
    )




def cartesia_api_key() -> str:
    return os.getenv("CARTESIA_API_KEY", "").strip()

CartesiaReadiness = tuple[bool, str | None, str | None]


def classify_cartesia_readiness(statuses: list[int]) -> CartesiaReadiness:
    if all(200 <= status < 300 for status in statuses):
        return True, None, None
    if any(status in {401, 403} for status in statuses):
        return (
            False,
            "provider_auth_failed",
            "http_403" if 403 in statuses else "http_401",
        )
    if any(status == 404 for status in statuses):
        return False, "voice_access_failed", "http_404"
    if any(status == 429 for status in statuses):
        return False, "rate_limited", "http_429"
    if any(400 <= status < 500 for status in statuses):
        rejected_status = next(status for status in statuses if 400 <= status < 500)
        return (
            False,
            "provider_request_rejected",
            {
                400: "http_400",
                413: "http_413",
                414: "http_414",
                422: "http_422",
            }.get(rejected_status, "http_4xx_other"),
        )
    return False, "provider_unavailable", "http_5xx"


@dataclass(frozen=True)
class CachedCartesiaReadiness:
    key_fingerprint: str
    expires_at: float
    readiness: CartesiaReadiness
    backing_off: bool


class CartesiaReadinessProbe:
    def __init__(
        self,
        *,
        clock: Callable[[], float] = time.monotonic,
        transport: object | None = None,
    ) -> None:
        self._clock = clock
        self._transport = transport
        self._single_flight = asyncio.Lock()
        self._cached: CachedCartesiaReadiness | None = None
        self._completed_probes = 0
        self._rate_limit_streak = 0

    async def check(
        self, api_key: str, *, force_refresh: bool = False
    ) -> CartesiaReadiness:
        key_fingerprint = hashlib.sha256(api_key.encode("utf-8")).hexdigest()
        cached = self._unexpired(key_fingerprint)
        if cached is not None and (cached.backing_off or not force_refresh):
            return cached.readiness

        probes_seen = self._completed_probes
        async with self._single_flight:
            cached = self._unexpired(key_fingerprint)
            if cached is not None and (
                cached.backing_off
                or not force_refresh
                or self._completed_probes != probes_seen
            ):
                return cached.readiness
            readiness = await self._probe(api_key)
            self._remember(key_fingerprint, readiness)
            return readiness

    def _unexpired(self, key_fingerprint: str) -> CachedCartesiaReadiness | None:
        cached = self._cached
        if (
            cached is None
            or cached.key_fingerprint != key_fingerprint
            or self._clock() >= cached.expires_at
        ):
            return None
        return cached

    async def _probe(self, api_key: str) -> CartesiaReadiness:
        httpx = import_module("httpx")
        headers = {
            "Authorization": f"Bearer {api_key}",
            "Cartesia-Version": CARTESIA_API_VERSION,
        }
        try:
            async with httpx.AsyncClient(
                timeout=httpx.Timeout(connect=0.5, read=1.0, write=1.0, pool=0.5),
                transport=self._transport,
            ) as client:
                responses = await asyncio.gather(
                    *(
                        client.get(
                            f"{CARTESIA_VOICES_API_URL}/{voice_id}", headers=headers
                        )
                        for voice_id in CARTESIA_VOICE_KEYS.values()
                    )
                )
        except Exception as exc:
            log_tts_event(
                logging.WARNING,
                "tts_sidecar",
                "failure",
                "cartesia_readiness_probe_failure",
                {
                    "error_class": error_class_for(exc),
                    "error_code": "provider_unavailable",
                    "error_operation": "cartesia_readiness_probe",
                    "upstream_status_class": "transport",
                },
            )
            return False, "provider_unavailable", "transport"
        return classify_cartesia_readiness(
            [response.status_code for response in responses]
        )

    def _remember(self, key_fingerprint: str, readiness: CartesiaReadiness) -> None:
        ready, error_code, upstream_status_class = readiness
        rate_limited = error_code == "rate_limited"
        self._rate_limit_streak = (
            min(self._rate_limit_streak + 1, CARTESIA_RATE_LIMIT_BACKOFF_STREAK_AT_MAX)
            if rate_limited
            else 0
        )
        if rate_limited:
            ttl_seconds = min(
                CARTESIA_RATE_LIMIT_BACKOFF_MAX_SECONDS,
                CARTESIA_RATE_LIMIT_BACKOFF_INITIAL_SECONDS
                * 2 ** (self._rate_limit_streak - 1),
            )
        elif error_code == "provider_unavailable":
            ttl_seconds = CARTESIA_RETRYABLE_FAILURE_CACHE_TTL_SECONDS
        else:
            ttl_seconds = CARTESIA_READINESS_CACHE_TTL_SECONDS
        if not ready and upstream_status_class != "transport":
            log_tts_event(
                logging.WARNING,
                "tts_sidecar",
                "failure",
                "cartesia_readiness_probe_failure",
                {
                    "error_code": error_code,
                    "error_operation": "cartesia_readiness_probe",
                    "upstream_status_class": upstream_status_class,
                    "retry_after_seconds": ttl_seconds,
                },
            )
        self._completed_probes += 1
        self._cached = CachedCartesiaReadiness(
            key_fingerprint=key_fingerprint,
            expires_at=self._clock() + ttl_seconds,
            readiness=readiness,
            backing_off=rate_limited,
        )


cartesia_readiness_probe = CartesiaReadinessProbe()


async def cartesia_voice_catalog_readiness(
    api_key: str,
    *,
    force_refresh: bool = False,
) -> CartesiaReadiness:
    return await cartesia_readiness_probe.check(api_key, force_refresh=force_refresh)


def cartesia_error_for_status(status_code: int) -> CartesiaProviderError:
    if status_code in {400, 413, 414, 422}:
        return CartesiaProviderError(
            "provider_request_rejected", "cartesia provider rejected the request",
            retryable=False, upstream_status_class=f"http_{status_code}",
            error_class="provider_request_rejected",
        )
    if status_code in {401, 403}:
        return CartesiaProviderError(
            "provider_auth_failed", "cartesia provider authentication failed",
            retryable=False, upstream_status_class=f"http_{status_code}",
            error_class="provider_authentication",
        )
    if status_code == 404:
        return CartesiaProviderError(
            "voice_access_failed", "cartesia voice is unavailable",
            retryable=False, upstream_status_class="http_404", error_class="provider_voice_access",
        )
    if status_code == 429:
        return CartesiaProviderError(
            "rate_limited", "cartesia provider is rate limited",
            retryable=True, upstream_status_class="http_429", error_class="provider_rate_limited",
        )
    if 400 <= status_code < 500:
        return CartesiaProviderError(
            "provider_request_rejected", "cartesia provider rejected the request",
            retryable=False, upstream_status_class="http_4xx_other",
            error_class="provider_request_rejected",
        )
    return CartesiaProviderError(
        "provider_unavailable", "cartesia provider is unavailable",
        retryable=True, upstream_status_class="http_5xx", error_class="provider_unavailable",
    )


def validate_cartesia_wav(audio: bytes) -> None:
    invalid = len(audio) < 12 or audio[:4] != b"RIFF" or audio[8:12] != b"WAVE"
    if not invalid:
        riff_size = struct.unpack_from("<I", audio, 4)[0]
        invalid = riff_size not in {len(audio) - 8, 0xFFFFFFFF}
    if not invalid:
        chunks: dict[bytes, bytes] = {}
        offset = 12
        while offset < len(audio):
            if len(audio) - offset < 8:
                invalid = True
                break
            chunk_id = audio[offset : offset + 4]
            chunk_size = struct.unpack_from("<I", audio, offset + 4)[0]
            data_start = offset + 8
            streaming_data_chunk = chunk_id == b"data" and chunk_size == 0xFFFFFFFF
            if streaming_data_chunk:
                data_end = len(audio)
                padded_end = len(audio)
            else:
                data_end = data_start + chunk_size
                padded_end = data_end + (chunk_size & 1)
            if data_end > len(audio) or padded_end > len(audio):
                invalid = True
                break
            if chunk_size == 0xFFFFFFFF and not streaming_data_chunk:
                invalid = True
                break
            if chunk_id in {b"fmt ", b"data"}:
                if chunk_id in chunks:
                    invalid = True
                    break
                chunks[chunk_id] = audio[data_start:data_end]
            offset = padded_end
        fmt = chunks.get(b"fmt ")
        frame_data = chunks.get(b"data")
        if offset != len(audio) or fmt is None or frame_data is None or len(fmt) < 16:
            invalid = True
        elif not invalid:
            audio_format, channels, sample_rate, byte_rate, block_align, bits_per_sample = (
                struct.unpack_from("<HHIIHH", fmt)
            )
            invalid = (
                audio_format != 1
                or channels != 1
                or sample_rate != 44100
                or byte_rate != 88200
                or block_align != 2
                or bits_per_sample != 16
                or not frame_data
                or len(frame_data) % block_align != 0
            )
    if invalid:
        raise CartesiaProviderError(
            "provider_invalid_response", "cartesia provider returned invalid audio",
            retryable=False, upstream_status_class="invalid_audio",
            error_class="provider_invalid_response",
        )


def synthesize_audio(
    text: str,
    voice_key: str,
    speed: float,
    content_type: str = MEDIA_TYPE_WAV,
) -> SynthesizeResult:
    if voice_key == GTTS_VOICE_KEY:
        return synthesize_gtts(text=text, content_type=content_type)

    edge_voice = EDGE_VOICE_KEYS.get(voice_key)
    if edge_voice is not None:
        try:
            result = synthesize_edge(
                text=text, edge_voice=edge_voice, speed=speed, content_type=content_type
            )
            edge_recent_failure.record_success()
            return result
        except AudioTranscodeError:
            raise
        except ProviderFailureError as exc:
            edge_recent_failure.record_failure()
            fallback_skipped = remaining_budget_seconds() <= 0.0
            log_sidecar_diagnostic(
                logging.WARNING,
                "edge_fallback_skipped" if fallback_skipped else "edge_fallback",
                exc,
                operation="edge_fallback",
                fallback="edge synthesis failed",
                fields={
                    "voice_key": voice_key,
                    "fallback_voice_key": GTTS_VOICE_KEY,
                    **provider_failure_cause_fields(exc),
                },
            )
            if fallback_skipped:
                raise
            return replace(
                synthesize_gtts(text=text, content_type=content_type),
                fallback_from=EDGE_PROVIDER_NAME,
            )

    voice_id = CARTESIA_VOICE_KEYS.get(voice_key)
    if voice_id is None:
        raise UnsupportedVoiceKeyError(f"unsupported voice_key: {voice_key}")
    api_key = cartesia_api_key()
    if not api_key:
        raise LocalConfigurationError("cartesia provider is not configured")

    httpx = import_module("httpx")
    timeout = httpx.Timeout(
        connect=CARTESIA_TIMEOUT[0], read=CARTESIA_TIMEOUT[1],
        write=CARTESIA_TIMEOUT[2], pool=CARTESIA_TIMEOUT[3],
    )
    payload = {
        "model_id": "sonic-3.5",
        "transcript": text,
        "language": "ko",
        "voice": {"mode": "id", "id": voice_id},
        "generation_config": {
            "speed": speed,
            "volume": CARTESIA_VOICE_VOLUMES[voice_key],
        },
        "output_format": {
            "container": "wav", "encoding": "pcm_s16le", "sample_rate": 44100,
        },
    }
    async def request_audio() -> object:
        connections: list[object] = []

        async def remember_connection(event: str, info: Mapping[str, object]) -> None:
            if event == CARTESIA_CONNECTED_TRACE_EVENT:
                connections.append(info["return_value"])

        try:
            async with httpx.AsyncClient(timeout=timeout) as client:
                return await client.post(
                    CARTESIA_API_URL,
                    headers={
                        "Authorization": f"Bearer {api_key}",
                        "Cartesia-Version": CARTESIA_API_VERSION,
                        "Accept": MEDIA_TYPE_WAV,
                    },
                    json=payload,
                    extensions={"trace": remember_connection},
                )
        finally:
            for connection in connections:
                await connection.aclose()

    remaining_seconds = remaining_budget_seconds()
    try:
        response = run_without_joining_executor_threads(
            request_audio(),
            None if math.isinf(remaining_seconds) else remaining_seconds,
        )
    except (asyncio.TimeoutError, httpx.TimeoutException) as exc:
        raise CartesiaProviderError(
            "provider_unavailable", "cartesia provider is unavailable",
            retryable=True, upstream_status_class="timeout", error_class="provider_unavailable",
        ) from exc
    except httpx.HTTPError as exc:
        raise CartesiaProviderError(
            "provider_unavailable", "cartesia provider is unavailable",
            retryable=True, upstream_status_class="transport", error_class="provider_unavailable",
        ) from exc
    if response.status_code < 200 or response.status_code >= 300:
        raise cartesia_error_for_status(response.status_code)
    if response.headers.get("content-type", "").split(";", 1)[0].strip().lower() != MEDIA_TYPE_WAV:
        raise CartesiaProviderError(
            "provider_invalid_response", "cartesia provider returned invalid audio",
            retryable=False, upstream_status_class="invalid_audio",
            error_class="provider_invalid_response",
        )
    audio = response.content
    validate_cartesia_wav(audio)
    metrics = measure_audio_probe_metrics_safely(audio, MEDIA_TYPE_WAV)
    return SynthesizeResult(
        audio,
        "cartesia",
        0,
        MEDIA_TYPE_WAV,
        first_audible_ms=metrics.first_audible_ms,
        initial_low_energy_frames=metrics.initial_low_energy_frames,
    )


class SynthSlots:
    def __init__(self, capacity: int) -> None:
        self._guard = threading.Lock()
        self._free = capacity
        self._waiters: deque[
            tuple[asyncio.AbstractEventLoop, asyncio.Future[None]]
        ] = deque()

    @property
    def waiting(self) -> int:
        with self._guard:
            return len(self._waiters)

    async def acquire(self, wait_seconds: float) -> bool:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + wait_seconds
        while True:
            remaining_seconds = deadline - loop.time()
            waiter = (loop, loop.create_future())
            with self._guard:
                if self._free > 0:
                    self._free -= 1
                    return True
                if remaining_seconds <= 0.0:
                    return False
                self._waiters.append(waiter)
            try:
                await asyncio.wait_for(waiter[1], remaining_seconds)
            except asyncio.TimeoutError:
                continue
            finally:
                with self._guard:
                    self._waiters.remove(waiter)

    def release(self) -> None:
        with self._guard:
            self._free += 1
            waiters = tuple(self._waiters)
        for loop, freed in waiters:
            loop.call_soon_threadsafe(self._wake, freed)

    @staticmethod
    def _wake(freed: asyncio.Future[None]) -> None:
        if not freed.done():
            freed.set_result(None)


synth_slots = SynthSlots(SYNTH_MAX_CONCURRENCY)
synth_executor = ThreadPoolExecutor(
    max_workers=SYNTH_MAX_CONCURRENCY, thread_name_prefix="tts-synth"
)


async def run_synthesis(
    text: str,
    voice_key: str,
    speed: float,
    content_type: str,
    budget: SynthBudget | None = None,
) -> SynthesizeResult:
    request_budget = (
        budget if budget is not None else SynthBudget(SYNTH_BUDGET_SECONDS)
    )
    slots = synth_slots
    if not await slots.acquire(
        min(SYNTH_SLOT_WAIT_SECONDS, request_budget.remaining())
    ):
        raise SynthCapacityError("synthesis capacity exhausted")

    def synthesize_within_budget() -> SynthesizeResult:
        with synth_budget_scope(request_budget):
            return synthesize_audio(text, voice_key, speed, content_type)

    try:
        admitted = synth_executor.submit(synthesize_within_budget)
    except BaseException:
        slots.release()
        raise
    admitted.add_done_callback(lambda _finished: slots.release())
    return await asyncio.wrap_future(admitted)


def synth_capacity_response(
    *,
    request_started_at: float,
    voice_key: str,
    guild_id: str,
    message_id: str,
    job_id: str,
) -> FastAPIJSONResponse:
    synth_ms = elapsed_ms(request_started_at)
    log_tts_event(
        logging.WARNING,
        SIDECAREVENT,
        "failure",
        "synth_capacity_exhausted",
        build_tts_log_fields(
            voice_key=voice_key,
            guild_id=guild_id,
            message_id=message_id,
            job_id=job_id,
            synth_ms=synth_ms,
        ),
    )
    headers = {
        **timing_headers(synth_ms=synth_ms, sidecar_transcode_ms=0),
        "Retry-After": str(SYNTH_CAPACITY_RETRY_AFTER_SECONDS),
    }
    if voice_key in CARTESIA_VOICE_KEYS:
        return cartesia_error_response(
            CartesiaProviderError(
                "synth_capacity_exhausted",
                "synthesis capacity exhausted",
                retryable=True,
                upstream_status_class="none",
                error_class="capacity_exhausted",
            ),
            headers,
        )
    return JSONResponse(
        status_code=503,
        content={
            "code": "synth_capacity_exhausted",
            "error": "synthesis capacity exhausted",
        },
        headers=headers,
    )


def requested_synth_content_type(request: FastAPIRequest) -> str:
    accept = request.headers.get("accept", "")
    if MEDIA_TYPE_OGG in accept.lower():
        return MEDIA_TYPE_OGG
    return MEDIA_TYPE_WAV


def synth_content_type_for_voice(request: FastAPIRequest, voice_key: str) -> str:
    if voice_key in CARTESIA_VOICE_KEYS:
        return MEDIA_TYPE_WAV
    return requested_synth_content_type(request)


async def parse_synthesize_request(
    request: FastAPIRequest,
):
    try:
        payload = await request.json()
    except Exception as exc:
        log_sidecar_diagnostic(
            logging.WARNING,
            "request_failure",
            exc,
            operation="parse_synthesize_request",
            fallback="request body must be valid JSON",
        )
        return {}, JSONResponse(
            status_code=400, content={"error": "request body must be valid JSON"}
        )

    if not isinstance(payload, dict):
        log_sidecar_diagnostic(
            logging.WARNING,
            "request_failure",
            RequestValidationError("request body must be an object"),
            operation="parse_synthesize_request",
            fallback="request body must be an object",
        )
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




app = FastAPI()


@app.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/readyz")
async def readyz(request: FastAPIRequest):
    voice_key = request.query_params.get("voice_key", "").strip()
    try:
        ffmpeg_available = ffmpeg_path() is not None
    except Exception as exc:
        log_sidecar_diagnostic(
            logging.ERROR,
            "readiness_failure",
            exc,
            operation="readyz_ffmpeg_check",
            fallback="ffmpeg availability check failed",
        )
        ffmpeg_available = False
    api_key = cartesia_api_key()
    cartesia_configured = bool(api_key)
    force_cartesia_refresh = (
        request.query_params.get("refresh", "").strip().lower() in {"1", "true"}
    )
    should_probe_cartesia = voice_key == "" or voice_key in CARTESIA_VOICE_KEYS
    cartesia_ready, cartesia_readiness_error_code, cartesia_upstream_status_class = (
        await cartesia_voice_catalog_readiness(
            api_key,
            force_refresh=force_cartesia_refresh,
        )
        if cartesia_configured and ffmpeg_available and should_probe_cartesia
        else (None, None, None)
    )
    status_code = readiness_status_code_for_voice(
        voice_key,
        SUPPORTED_VOICE_KEYS,
        ffmpeg_available,
        tuple(CARTESIA_VOICE_KEYS),
        cartesia_configured,
        cartesia_ready,
    )
    cartesia_error_code = cartesia_readiness_error_code_for_voice(
        voice_key,
        SUPPORTED_VOICE_KEYS,
        ffmpeg_available,
        tuple(CARTESIA_VOICE_KEYS),
        cartesia_configured,
        cartesia_ready,
        cartesia_readiness_error_code,
    )
    if cartesia_error_code is not None:
        return cartesia_readiness_error_response(
            cartesia_error_code,
            cartesia_upstream_status_class,
        )
    return JSONResponse(
        status_code=status_code,
        content=build_readiness_payload(
            SUPPORTED_VOICE_KEYS,
            ffmpeg_available,
            tuple(CARTESIA_VOICE_KEYS),
            cartesia_configured,
            cartesia_ready,
            edge_recently_failed=edge_recent_failure.active(),
        ),
    )


@app.post("/synthesize")
async def synthesize(request: FastAPIRequest):
    request_started_at = time.perf_counter()
    payload, parse_error = await parse_synthesize_request(request)
    if parse_error is not None:
        return parse_error
    fields, validation_error = validate_synthesize_fields(payload)
    if validation_error is not None:
        log_sidecar_diagnostic(
            logging.WARNING,
            "request_failure",
            RequestValidationError("request validation failed"),
            operation="validate_synthesize_request",
            fallback="request validation failed",
        )
        return validation_error
    text_value = str(fields["text"])
    voice_key = str(fields["voice_key"])
    speed_value = float(fields["speed"])
    guild_id = str(fields["guild_id"])
    message_id = str(fields["message_id"])
    job_id = str(fields["job_id"])
    response_content_type = synth_content_type_for_voice(request, voice_key)
    try:
        result = await run_synthesis(
            text_value,
            voice_key,
            speed_value,
            response_content_type,
        )
    except SynthCapacityError:
        return synth_capacity_response(
            request_started_at=request_started_at,
            voice_key=voice_key,
            guild_id=guild_id,
            message_id=message_id,
            job_id=job_id,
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
                **safe_error_diagnostic(
                    exc,
                    operation="synthesize",
                    fallback="local synth runtime misconfiguration",
                ),
            },
        )
        if voice_key in CARTESIA_VOICE_KEYS:
            return cartesia_error_response(exc)
        return JSONResponse(
            status_code=500,
            content={"error": local_configuration_response_error(exc)},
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
                **safe_error_diagnostic(
                    exc,
                    operation="synthesize",
                    fallback="speech provider temporarily unavailable",
                ),
            },
        )
        if isinstance(exc, CartesiaProviderError):
            return cartesia_error_response(exc)
        return JSONResponse(
            status_code=503,
            content={
                "code": "synth_provider_unavailable",
                "error": "speech provider temporarily unavailable",
            },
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
                **safe_error_diagnostic(
                    exc,
                    operation="synthesize",
                    fallback="failed to synthesize audio",
                ),
            },
        )
        return JSONResponse(
            status_code=500,
            content={
                "code": "synth_failed",
                "error": "failed to synthesize audio",
            },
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
        headers={
            **timing_headers_with_audio_probe(
                synth_ms=synth_ms,
                sidecar_transcode_ms=result.sidecar_transcode_ms,
                first_audible_ms=result.first_audible_ms,
                initial_low_energy_frames=result.initial_low_energy_frames,
            ),
            **provider_headers(result),
        },
    )


@app.post("/synthesize-stream")
async def synthesize_stream(request: FastAPIRequest):
    request_started_at = time.perf_counter()
    payload, parse_error = await parse_synthesize_request(request)
    if parse_error is not None:
        return parse_error
    fields, validation_error = validate_synthesize_fields(payload)
    if validation_error is not None:
        log_sidecar_diagnostic(
            logging.WARNING,
            "request_failure",
            RequestValidationError("request validation failed"),
            operation="validate_synthesize_stream_request",
            fallback="request validation failed",
        )
        return validation_error
    text_value = str(fields["text"])
    voice_key = str(fields["voice_key"])
    speed_value = float(fields["speed"])
    guild_id = str(fields["guild_id"])
    message_id = str(fields["message_id"])
    job_id = str(fields["job_id"])

    if voice_key not in STREAMING_VOICE_KEYS:
        synth_ms = elapsed_ms(request_started_at)
        if voice_key in CARTESIA_VOICE_KEYS:
            return cartesia_error_response(
                CartesiaProviderError(
                    "streaming_not_supported",
                    "streaming is not supported for this voice",
                    retryable=False,
                    upstream_status_class="none",
                    error_class="validation",
                )
            )
        return JSONResponse(
            status_code=409,
            content={"error": "streaming synthesis not supported for voice_key"},
            headers=timing_headers(synth_ms=synth_ms, sidecar_transcode_ms=0),
        )

    if voice_key == GTTS_VOICE_KEY:
        try:
            result = await run_synthesis(
                text_value,
                voice_key,
                speed_value,
                MEDIA_TYPE_OGG,
            )
        except SynthCapacityError:
            return synth_capacity_response(
                request_started_at=request_started_at,
                voice_key=voice_key,
                guild_id=guild_id,
                message_id=message_id,
                job_id=job_id,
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
                    **safe_error_diagnostic(
                        exc,
                        operation="synthesize-stream",
                        fallback="local synth runtime misconfiguration",
                    ),
                },
            )
            return JSONResponse(
                status_code=500,
                content={"error": local_configuration_response_error(exc)},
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
                    **safe_error_diagnostic(
                        exc,
                        operation="synthesize-stream",
                        fallback="speech provider temporarily unavailable",
                    ),
                },
            )
            return JSONResponse(
                status_code=503,
                content={
                    "code": "synth_provider_unavailable",
                    "error": "speech provider temporarily unavailable",
                },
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
                    **safe_error_diagnostic(
                        exc,
                        operation="synthesize-stream",
                        fallback="failed to synthesize audio",
                    ),
                },
            )
            return JSONResponse(
                status_code=500,
                content={
                    "code": "synth_failed",
                    "error": "failed to synthesize audio",
                },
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
                **provider_headers(result),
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
