from __future__ import annotations

import importlib
import json
import io
import os
import subprocess
import sys
import unittest
import urllib.error
import urllib.request
import wave
from contextlib import asynccontextmanager
from importlib import import_module
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

from aiohttp import ClientSession, WSMessage, WSMsgType
from edge_tts import Communicate
from edge_tts.exceptions import (
    ConnectionClosedBeforeAudio,
    IncompleteAudio,
    SkewAdjustmentError,
    UnexpectedResponse,
    UnknownResponse,
    WebSocketError,
)


app_module = import_module("app")
readiness_module = import_module("readiness")

TestClient = import_module("fastapi.testclient").TestClient

DEFAULT_BASE_URL = "http://127.0.0.1:8080"
SUPPORTED_VOICE_KEYS = ("edge-female", "edge-male", "gtts-ko")
UNSUPPORTED_VOICE_KEY = "bad-key"
EXPECTED_ERROR_SNIPPET = "voice_key must be one of"
TEST_TEXT = "안녕하세요. PoolBot synth contract check입니다."
MAX_SYNTH_TEXT_LENGTH = 166
PRIVATE_REJECTION_TEXT = "private user text"
PRIVATE_REJECTION_PATH = "/tmp/poolbot/model/private"
PRIVATE_REJECTION_URL = "https://example.test/synthesize?token=SECRET"
PRIVATE_REJECTION_AUTH = "Authorization: Bearer SECRET"


def private_rejection_message(prefix: str) -> str:
    return (
        f"{prefix}: {PRIVATE_REJECTION_TEXT}; path={PRIVATE_REJECTION_PATH}; "
        f"url={PRIVATE_REJECTION_URL}; {PRIVATE_REJECTION_AUTH}"
    )


def assert_safe_rejection_response(
    test_case: unittest.TestCase,
    payload: dict[str, object],
    *,
    code: str,
    error: str,
    forbidden_values: tuple[str, ...] = (),
) -> str:
    if payload.get("code") != code:
        raise AssertionError("unexpected rejection code")
    if payload.get("error") != error:
        raise AssertionError("unexpected sanitized rejection message")
    for key in ("error_class", "error_detail", "error_fingerprint"):
        if key not in payload:
            raise AssertionError(f"missing sanitized diagnostic field: {key}")
        if not isinstance(payload[key], str):
            raise AssertionError(f"sanitized diagnostic field must be text: {key}")
    detail = payload["error_detail"]
    fingerprint = payload["error_fingerprint"]
    if not isinstance(detail, str) or not isinstance(fingerprint, str):
        raise AssertionError("sanitized diagnostic fields must be strings")
    if detail != error:
        raise AssertionError("unexpected sanitized rejection detail")
    test_case.assertLessEqual(len(detail.encode("utf-8")), 240)
    test_case.assertNotIn("\n", detail)
    test_case.assertRegex(fingerprint, r"^sha256:[0-9a-f]{16}$")
    if PRIVATE_REJECTION_TEXT in json.dumps(payload, ensure_ascii=False):
        raise AssertionError("response leaked private text marker")
    for forbidden in (
        PRIVATE_REJECTION_PATH,
        "model/private",
        PRIVATE_REJECTION_URL,
        "SECRET",
        "Bearer",
        *forbidden_values,
    ):
        if forbidden in json.dumps(payload, ensure_ascii=False):
            raise AssertionError("response leaked forbidden diagnostic marker")
    return fingerprint


class FakeGTTSError(Exception):
    def __init__(self, *, tts: object, response: object) -> None:
        super().__init__(getattr(response, "reason", "gtts error"))
        self.tts = tts
        self.response = response


def build_gtts_error(
    *, status_code: int, reason: str, text: str
) -> FakeGTTSError:
    response = MagicMock()
    response.status_code = status_code
    response.reason = reason
    response.text = text

    tts = MagicMock()
    tts.tld = app_module.GTTS_TLD
    tts.lang = app_module.GTTS_LANGUAGE
    tts.lang_check = False

    return FakeGTTSError(tts=tts, response=response)


def http_request(
    method: str, path: str, payload: dict[str, object] | None = None
) -> tuple[int, dict[str, str], bytes]:
    base_url = os.getenv("TTS_SERVER_QA_BASE_URL", DEFAULT_BASE_URL).rstrip("/")
    data = None
    headers: dict[str, str] = {}
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"

    request = urllib.request.Request(
        base_url + path, data=data, headers=headers, method=method
    )
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            return response.status, dict(response.headers.items()), response.read()
    except urllib.error.HTTPError as exc:
        return exc.code, dict(exc.headers.items()), exc.read()


def header_value(headers: dict[str, str], name: str) -> str:
    needle = name.lower()
    for key, value in headers.items():
        if key.lower() == needle:
            return value
    return ""


class AppUnitTest(unittest.TestCase):
    client = TestClient(app_module.app)

    def build_test_wav(self, frame_amplitudes: list[int], *, sample_rate: int = 24000) -> bytes:
        buffer = io.BytesIO()
        with wave.open(buffer, "wb") as wav_file:
            wav_file.setnchannels(1)
            wav_file.setsampwidth(2)
            wav_file.setframerate(sample_rate)
            for amplitude in frame_amplitudes:
                frame = int(amplitude).to_bytes(2, "little", signed=True) * int(sample_rate * app_module.PCM_ANALYSIS_FRAME_MS / 1000)
                wav_file.writeframes(frame)
        return buffer.getvalue()

    def read_test_wav_frame_amplitudes(self, wav_audio: bytes) -> list[int]:
        amplitudes: list[int] = []
        with wave.open(io.BytesIO(wav_audio), "rb") as wav_file:
            frame_samples = max(
                1, int(wav_file.getframerate() * app_module.PCM_ANALYSIS_FRAME_MS / 1000)
            )
            while True:
                chunk = wav_file.readframes(frame_samples)
                if not chunk:
                    break
                amplitudes.append(int.from_bytes(chunk[:2], "little", signed=True))
        return amplitudes

    def test_format_tts_event_escapes_structured_values(self) -> None:
        formatted = app_module.format_tts_event(
            "tts_playback",
            "failure",
            "synth_failure",
            {
                "job_id": 'job-"42"',
                "error": "line1\nline2",
                "path": r"C:\tts\cache",
            },
        )

        self.assertIn('event="tts_playback"', formatted)
        self.assertIn('job_id="job-\\"42\\""', formatted)
        self.assertIn('error="line1\\nline2"', formatted)
        self.assertIn('path="C:\\\\tts\\\\cache"', formatted)

    def test_resolve_float_env_uses_default_for_invalid_values(self) -> None:
        with patch.dict(os.environ, {"TTS_SERVER_FFMPEG_TIMEOUT_SECONDS": "bad"}):
            with patch.object(app_module.logger, "warning") as warning_mock:
                value = app_module.resolve_float_env(
                    "TTS_SERVER_FFMPEG_TIMEOUT_SECONDS", 15.0
                )

        self.assertEqual(15.0, value)
        warning_mock.assert_called_once()

    def test_resolve_bool_env_parses_access_log_toggle(self) -> None:
        with patch.dict(os.environ, {"TTS_SERVER_ACCESS_LOG": "true"}):
            self.assertTrue(app_module.resolve_bool_env("TTS_SERVER_ACCESS_LOG", False))
        with patch.dict(os.environ, {"TTS_SERVER_ACCESS_LOG": "false"}):
            self.assertFalse(app_module.resolve_bool_env("TTS_SERVER_ACCESS_LOG", True))

    def test_resolve_bool_env_uses_default_for_invalid_values(self) -> None:
        with patch.dict(os.environ, {"TTS_SERVER_ACCESS_LOG": "maybe"}):
            with patch.object(app_module.logger, "warning") as warning_mock:
                value = app_module.resolve_bool_env("TTS_SERVER_ACCESS_LOG", False)

        self.assertFalse(value)
        warning_mock.assert_called_once()

    def test_resolve_float_env_uses_default_for_non_finite_values(self) -> None:
        with patch.dict(os.environ, {"TTS_SERVER_GTTS_CONNECT_TIMEOUT": "nan"}):
            with patch.object(app_module.logger, "warning") as warning_mock:
                value = app_module.resolve_float_env(
                    "TTS_SERVER_GTTS_CONNECT_TIMEOUT", 10.0
                )

        self.assertEqual(10.0, value)
        warning_mock.assert_called_once()

    def test_resolve_float_env_uses_default_for_non_positive_values(self) -> None:
        for bad_value in ("0", "0.0", "-5"):
            with self.subTest(bad_value=bad_value):
                with patch.dict(
                    os.environ, {"TTS_SERVER_FFMPEG_TIMEOUT_SECONDS": bad_value}
                ):
                    with patch.object(app_module.logger, "warning") as warning_mock:
                        value = app_module.resolve_float_env(
                            "TTS_SERVER_FFMPEG_TIMEOUT_SECONDS",
                            15.0,
                            min_exclusive=0.0,
                        )

                self.assertEqual(15.0, value)
                warning_mock.assert_called_once()

    def test_app_import_survives_invalid_timeout_env_values(self) -> None:
        sidecar_dir = str(Path(__file__).resolve().parent)
        env = os.environ.copy()
        env["PYTHONPATH"] = sidecar_dir
        env["TTS_SERVER_GTTS_CONNECT_TIMEOUT"] = "oops"
        env["TTS_SERVER_GTTS_READ_TIMEOUT"] = "nan"
        env["TTS_SERVER_FFMPEG_TIMEOUT_SECONDS"] = "bad"

        result = subprocess.run(
            [sys.executable, "-c", "import app; print('import ok')"],
            cwd=sidecar_dir,
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )

        self.assertEqual(
            0,
            result.returncode,
            msg=f"expected import to succeed, stderr={result.stderr!r}",
        )
        self.assertIn("import ok", result.stdout)

    def test_app_import_survives_non_positive_timeout_env_values(self) -> None:
        sidecar_dir = str(Path(__file__).resolve().parent)
        env = os.environ.copy()
        env["PYTHONPATH"] = sidecar_dir
        env["TTS_SERVER_GTTS_CONNECT_TIMEOUT"] = "0"
        env["TTS_SERVER_GTTS_READ_TIMEOUT"] = "-1"
        env["TTS_SERVER_FFMPEG_TIMEOUT_SECONDS"] = "0"

        result = subprocess.run(
            [sys.executable, "-c", "import app; print('import ok')"],
            cwd=sidecar_dir,
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )

        self.assertEqual(
            0,
            result.returncode,
            msg=f"expected import to succeed, stderr={result.stderr!r}",
        )
        self.assertIn("import ok", result.stdout)

    def test_resolve_log_level_normalizes_common_env_values(self) -> None:
        self.assertEqual(app_module.logging.INFO, app_module.resolve_log_level("info"))
        self.assertEqual(
            app_module.logging.DEBUG, app_module.resolve_log_level("DeBuG")
        )
        self.assertEqual(
            app_module.logging.WARNING, app_module.resolve_log_level("  warning  ")
        )

    def test_resolve_log_level_falls_back_to_info_for_blank_or_invalid(self) -> None:
        self.assertEqual(app_module.logging.INFO, app_module.resolve_log_level(""))
        self.assertEqual(
            app_module.logging.INFO, app_module.resolve_log_level("verbose")
        )

    def test_synthesize_audio_uses_gtts_only_for_direct_gtts_voice(self) -> None:
        with patch.object(
            app_module,
            "synthesize_gtts",
            return_value=app_module.SynthesizeResult(
                audio=b"wav",
                provider_name="gtts",
                sidecar_transcode_ms=12,
                content_type=app_module.MEDIA_TYPE_WAV,
            ),
        ) as gtts_mock:
            with patch.object(app_module, "synthesize_edge") as edge_mock:
                result = app_module.synthesize_audio(TEST_TEXT, "gtts-ko", 1.0)

        self.assertEqual(b"wav", result.audio)
        self.assertEqual(12, result.sidecar_transcode_ms)
        gtts_mock.assert_called_once_with(
            text=TEST_TEXT, content_type=app_module.MEDIA_TYPE_WAV
        )
        edge_mock.assert_not_called()

    def test_synthesize_audio_falls_back_once_from_edge_to_gtts_at_service_level(
        self,
    ) -> None:
        # Service-level contract: the sidecar may retry once from Edge to gTTS.
        with patch.object(
            app_module,
            "synthesize_edge",
            side_effect=app_module.ProviderFailureError("edge down"),
        ) as edge_mock:
            with patch.object(
                app_module,
                "synthesize_gtts",
                return_value=app_module.SynthesizeResult(
                    audio=b"wav",
                    provider_name="gtts",
                    sidecar_transcode_ms=21,
                    content_type=app_module.MEDIA_TYPE_WAV,
                ),
            ) as gtts_mock:
                result = app_module.synthesize_audio(TEST_TEXT, "edge-female", 1.0)

        self.assertEqual(b"wav", result.audio)
        self.assertEqual(21, result.sidecar_transcode_ms)
        edge_mock.assert_called_once_with(
            text=TEST_TEXT,
            edge_voice=app_module.EDGE_VOICE_KEYS["edge-female"],
            speed=1.0,
            content_type=app_module.MEDIA_TYPE_WAV,
        )
        gtts_mock.assert_called_once_with(
            text=TEST_TEXT, content_type=app_module.MEDIA_TYPE_WAV
        )

    def test_synthesize_audio_does_not_fallback_on_local_configuration_error(
        self,
    ) -> None:
        with patch.object(
            app_module,
            "synthesize_edge",
            side_effect=app_module.LocalConfigurationError("ffmpeg missing"),
        ):
            with patch.object(app_module, "synthesize_gtts") as gtts_mock:
                with self.assertRaises(app_module.LocalConfigurationError):
                    app_module.synthesize_audio(TEST_TEXT, "edge-male", 1.0)

        gtts_mock.assert_not_called()

    def test_synthesize_gtts_trims_leading_then_trailing_audio(self) -> None:
        calls: list[str] = []

        class FakeGtts:
            def __init__(self, **kwargs: object) -> None:
                self.kwargs = kwargs

            def stream(self):
                calls.append("stream")
                yield b"raw-mp3"

        def fake_import_module(name: str):
            self.assertEqual("gtts", name)
            return type("FakeGTTSModule", (), {"gTTS": FakeGtts})()

        def fake_transcode(audio: bytes, *, provider_name: str, content_type: str):
            calls.append("transcode")
            self.assertEqual(b"raw-mp3", audio)
            self.assertEqual("gtts", provider_name)
            self.assertEqual(app_module.MEDIA_TYPE_WAV, content_type)
            return b"transcoded", 13

        def fake_trim_leading(audio: bytes, content_type: str):
            calls.append("leading")
            self.assertEqual(b"transcoded", audio)
            self.assertEqual(app_module.MEDIA_TYPE_WAV, content_type)
            return (
                b"leading-trimmed",
                app_module.AudioProbeMetrics(first_audible_ms=24, initial_low_energy_frames=2),
            )

        def fake_trim_trailing(audio: bytes, content_type: str):
            calls.append("trailing")
            self.assertEqual(b"leading-trimmed", audio)
            self.assertEqual(app_module.MEDIA_TYPE_WAV, content_type)
            return b"final-audio"

        with patch.object(app_module, "import_module", side_effect=fake_import_module):
            with patch.object(app_module, "transcode_mp3_bytes", side_effect=fake_transcode):
                with patch.object(
                    app_module, "trim_leading_audio_safely", side_effect=fake_trim_leading
                ):
                    with patch.object(
                        app_module, "trim_trailing_audio_safely", side_effect=fake_trim_trailing
                    ):
                        result = app_module.synthesize_gtts(
                            TEST_TEXT, app_module.MEDIA_TYPE_WAV
                        )

        self.assertEqual(b"final-audio", result.audio)
        self.assertEqual("gtts", result.provider_name)
        self.assertEqual(13, result.sidecar_transcode_ms)
        self.assertEqual(24, result.first_audible_ms)
        self.assertEqual(2, result.initial_low_energy_frames)
        self.assertEqual(["stream", "transcode", "leading", "trailing"], calls)

    def test_synthesize_edge_trims_leading_then_trailing_audio(self) -> None:
        calls: list[str] = []

        class FakeCommunicate:
            def __init__(self, **kwargs: object) -> None:
                self.kwargs = kwargs

            async def save(self, path: str) -> None:
                calls.append("save")
                Path(path).write_bytes(b"raw-edge-mp3")

        def fake_import_module(name: str):
            self.assertEqual("edge_tts", name)
            return type("FakeEdgeModule", (), {"Communicate": FakeCommunicate})()

        def fake_transcode(audio: bytes, *, provider_name: str, content_type: str):
            calls.append("transcode")
            self.assertEqual(b"raw-edge-mp3", audio)
            self.assertEqual("edge", provider_name)
            self.assertEqual(app_module.MEDIA_TYPE_WAV, content_type)
            return b"transcoded-edge", 19

        def fake_trim_leading(audio: bytes, content_type: str):
            calls.append("leading")
            self.assertEqual(b"transcoded-edge", audio)
            self.assertEqual(app_module.MEDIA_TYPE_WAV, content_type)
            return (
                b"leading-trimmed-edge",
                app_module.AudioProbeMetrics(first_audible_ms=30, initial_low_energy_frames=3),
            )

        def fake_trim_trailing(audio: bytes, content_type: str):
            calls.append("trailing")
            self.assertEqual(b"leading-trimmed-edge", audio)
            self.assertEqual(app_module.MEDIA_TYPE_WAV, content_type)
            return b"final-edge-audio"

        with patch.object(app_module, "import_module", side_effect=fake_import_module):
            with patch.object(app_module, "transcode_mp3_bytes", side_effect=fake_transcode):
                with patch.object(
                    app_module, "trim_leading_audio_safely", side_effect=fake_trim_leading
                ):
                    with patch.object(
                        app_module, "trim_trailing_audio_safely", side_effect=fake_trim_trailing
                    ):
                        result = app_module.synthesize_edge(
                            TEST_TEXT,
                            app_module.EDGE_VOICE_KEYS["edge-female"],
                            1.0,
                            app_module.MEDIA_TYPE_WAV,
                        )

        self.assertEqual(b"final-edge-audio", result.audio)
        self.assertEqual("edge", result.provider_name)
        self.assertEqual(19, result.sidecar_transcode_ms)
        self.assertEqual(30, result.first_audible_ms)
        self.assertEqual(3, result.initial_low_energy_frames)
        self.assertEqual(["save", "transcode", "leading", "trailing"], calls)

    def test_synthesize_gtts_maps_http_400_gtts_error_to_text_rejection(
        self,
    ) -> None:
        class FakeGtts:
            def __init__(self, **_kwargs: object) -> None:
                pass

            def stream(self):
                raise build_gtts_error(
                    status_code=400,
                    reason="Bad Request",
                    text="input text rejected",
                )

        def fake_import_module(name: str):
            self.assertEqual("gtts", name)
            return type("FakeGTTSModule", (), {"gTTS": FakeGtts})()

        with patch.object(app_module, "import_module", side_effect=fake_import_module):
            with self.assertRaises(app_module.TextRejectedError) as exc_info:
                app_module.synthesize_gtts(TEST_TEXT, app_module.MEDIA_TYPE_WAV)

        self.assertIn("gtts rejected text", str(exc_info.exception))

    def test_synthesize_gtts_preserves_auth_failures_as_provider_failures(
        self,
    ) -> None:
        class FakeGtts:
            def __init__(self, **_kwargs: object) -> None:
                pass

            def stream(self):
                raise build_gtts_error(
                    status_code=403,
                    reason="Forbidden",
                    text="bad token",
                )

        def fake_import_module(name: str):
            self.assertEqual("gtts", name)
            return type("FakeGTTSModule", (), {"gTTS": FakeGtts})()

        with patch.object(app_module, "import_module", side_effect=fake_import_module):
            with self.assertRaises(app_module.ProviderFailureError):
                app_module.synthesize_gtts(TEST_TEXT, app_module.MEDIA_TYPE_WAV)

    def test_synthesize_edge_maps_completed_no_audio_to_model_rejection(self) -> None:
        @asynccontextmanager
        async def complete_without_audio(*_args, **_kwargs):
            # Let the pinned SDK produce NoAudioReceived with its current wording.
            websocket = MagicMock(send_str=AsyncMock(), close_code=1000)
            websocket.__aiter__.return_value = [
                WSMessage(WSMsgType.TEXT, "Path:turn.end\r\n\r\n", "")
            ]
            yield websocket

        with (
            patch.object(
                ClientSession, "ws_connect", side_effect=complete_without_audio
            ),
            patch.object(app_module, "synthesize_gtts") as gtts,
        ):
            response = self.client.post(
                "/synthesize",
                json={"text": TEST_TEXT, "voice_key": "edge-female", "speed": 1.0},
            )

        self.assertEqual(400, response.status_code)
        assert_safe_rejection_response(
            self, response.json(), code="model_rejected", error="model rejected"
        )
        gtts.assert_not_called()

    def test_synthesize_edge_sdk_failures_use_gtts_then_503_if_gtts_fails(self) -> None:
        for failure_type in (
            ConnectionClosedBeforeAudio,
            IncompleteAudio,
            UnknownResponse,
            UnexpectedResponse,
            WebSocketError,
            SkewAdjustmentError,
        ):
            with self.subTest(failure_type=failure_type.__name__):
                # SDK transport/protocol errors can quote arbitrary upstream text.
                failure = failure_type("unsupported voice or invalid text")
                with (
                    patch.object(Communicate, "save", side_effect=failure),
                    patch.object(
                        app_module,
                        "edge_recent_failure",
                        app_module.RecentFailureMemory(60.0),
                    ),
                    patch.object(
                        app_module,
                        "synthesize_gtts",
                        side_effect=app_module.ProviderFailureError(
                            "gtts provider request failed"
                        ),
                    ) as gtts,
                ):
                    response = self.client.post(
                        "/synthesize",
                        json={
                            "text": TEST_TEXT,
                            "voice_key": "edge-female",
                            "speed": 1.0,
                        },
                    )

                self.assertEqual(503, response.status_code)
                self.assertEqual(
                    {
                        "code": "synth_provider_unavailable",
                        "error": "speech provider temporarily unavailable",
                    },
                    response.json(),
                )
                gtts.assert_called_once_with(
                    text=TEST_TEXT, content_type=app_module.MEDIA_TYPE_WAV
                )

    def test_synthesize_endpoint_maps_provider_style_rejection_to_400(
        self,
    ) -> None:
        class FakeGtts:
            def __init__(self, **_kwargs: object) -> None:
                pass

            def stream(self):
                raise build_gtts_error(
                    status_code=400,
                    reason="Bad Request",
                    text="text rejected by provider",
                )

        def fake_import_module(name: str):
            self.assertEqual("gtts", name)
            return type("FakeGTTSModule", (), {"gTTS": FakeGtts})()

        with patch.object(app_module, "import_module", side_effect=fake_import_module):
            response = self.client.post(
                "/synthesize",
                json={"text": TEST_TEXT, "voice_key": "gtts-ko", "speed": 1.0},
            )

        self.assertEqual(400, response.status_code)
        assert_safe_rejection_response(
            self,
            response.json(),
            code="text_rejected",
            error="text rejected",
        )

    def test_transcode_mp3_bytes_to_wav_binds_ffmpeg_timeout(self) -> None:
        with patch.object(app_module, "ffmpeg_path", return_value="ffmpeg"):
            with patch.object(
                app_module.subprocess,
                "run",
            ) as run_mock:
                run_mock.side_effect = app_module.subprocess.TimeoutExpired(
                    cmd=["ffmpeg"], timeout=1.25
                )
                with self.assertRaises(app_module.ProviderFailureError) as exc_info:
                    app_module.transcode_mp3_bytes(
                        b"fake-mp3-bytes",
                        provider_name="edge",
                        content_type=app_module.MEDIA_TYPE_WAV,
                    )

        run_mock.assert_called_once()
        self.assertEqual(
            app_module.FFMPEG_TIMEOUT_SECONDS,
            run_mock.call_args.kwargs.get("timeout"),
        )
        self.assertTrue(run_mock.call_args.kwargs.get("check"))
        self.assertTrue(run_mock.call_args.kwargs.get("capture_output"))
        self.assertEqual(b"fake-mp3-bytes", run_mock.call_args.kwargs.get("input"))
        self.assertEqual(
            "ffmpeg",
            run_mock.call_args.args[0][0],
        )
        self.assertEqual("pipe:0", run_mock.call_args.args[0][6])
        self.assertEqual("pipe:1", run_mock.call_args.args[0][-1])
        self.assertEqual(
            f"ffmpeg timed out transcoding edge audio to {app_module.MEDIA_TYPE_WAV}",
            str(exc_info.exception),
        )

    def test_measure_audio_probe_metrics_detects_initial_low_energy_frames(self) -> None:
        wav_audio = self.build_test_wav([0, 0, 600])
        metrics = app_module.measure_audio_probe_metrics(wav_audio, app_module.MEDIA_TYPE_WAV)
        self.assertEqual(40, metrics.first_audible_ms)
        self.assertEqual(2, metrics.initial_low_energy_frames)

    def test_measure_audio_probe_metrics_detects_immediate_audio(self) -> None:
        wav_audio = self.build_test_wav([700, 700])
        metrics = app_module.measure_audio_probe_metrics(wav_audio, app_module.MEDIA_TYPE_WAV)
        self.assertEqual(0, metrics.first_audible_ms)
        self.assertEqual(0, metrics.initial_low_energy_frames)

    def test_audio_probe_does_not_depend_on_removed_audioop_module(self) -> None:
        app_file = app_module.__file__
        if app_file is None:
            raise AssertionError("app module must have a source file")
        app_source = Path(app_file).read_text(encoding="utf-8")
        self.assertNotIn("import audioop", app_source)

    def test_pcm_rms_measures_signed_16_bit_samples_without_audioop(self) -> None:
        chunk = (
            (600).to_bytes(2, "little", signed=True) * 8
            + (-600).to_bytes(2, "little", signed=True) * 8
        )

        self.assertEqual(600, app_module.pcm_rms(chunk, 2))

    def test_detect_speech_start_frame_requires_consecutive_speech_frames(self) -> None:
        wav_audio = self.build_test_wav([0, 0, 700, 700])

        trim_frames = app_module.detect_speech_start_frame(wav_audio)

        self.assertEqual(1, trim_frames)

    def test_trim_leading_audio_safely_trims_wav_before_speech(self) -> None:
        wav_audio = self.build_test_wav([0, 0, 0, 700, 700])

        trimmed_audio, metrics = app_module.trim_leading_audio_safely(
            wav_audio, app_module.MEDIA_TYPE_WAV
        )

        self.assertLess(len(trimmed_audio), len(wav_audio))
        self.assertLessEqual(metrics.first_audible_ms, 20)
        self.assertLessEqual(metrics.initial_low_energy_frames, 1)

    def test_detect_trailing_silence_trim_frames_preserves_keep_padding(self) -> None:
        wav_audio = self.build_test_wav([700, 700, 0, 0, 0, 0, 0, 0, 0, 0])

        trim_frames = app_module.detect_trailing_silence_trim_frames(wav_audio)

        self.assertEqual(2, trim_frames)

    def test_trim_trailing_audio_safely_trims_wav_after_speech(self) -> None:
        wav_audio = self.build_test_wav([700, 700, 0, 0, 0, 0, 0, 0, 0, 0])

        trimmed_audio = app_module.trim_trailing_audio_safely(
            wav_audio, app_module.MEDIA_TYPE_WAV
        )

        self.assertLess(len(trimmed_audio), len(wav_audio))
        self.assertEqual([700, 700, 0, 0, 0, 0, 0, 0], self.read_test_wav_frame_amplitudes(trimmed_audio))

    def test_trim_trailing_audio_safely_leaves_short_tail_unchanged(self) -> None:
        for frame_amplitudes in ([700, 700], [700, 700, 0]):
            with self.subTest(frame_amplitudes=frame_amplitudes):
                wav_audio = self.build_test_wav(frame_amplitudes)

                trimmed_audio = app_module.trim_trailing_audio_safely(
                    wav_audio, app_module.MEDIA_TYPE_WAV
                )

                self.assertEqual(wav_audio, trimmed_audio)

    def test_trim_trailing_audio_safely_leaves_low_energy_and_too_short_audio_unchanged(
        self,
    ) -> None:
        for frame_amplitudes in ([0, 0, 0, 0, 0], [700, 0, 0, 0, 0, 0]):
            with self.subTest(frame_amplitudes=frame_amplitudes):
                wav_audio = self.build_test_wav(frame_amplitudes)

                trimmed_audio = app_module.trim_trailing_audio_safely(
                    wav_audio, app_module.MEDIA_TYPE_WAV
                )

                self.assertEqual(wav_audio, trimmed_audio)

    def test_trim_trailing_audio_safely_returns_original_on_decode_failure(self) -> None:
        audio = b"not-a-wav"

        with patch.object(
            app_module, "decode_audio_probe_wav", side_effect=app_module.ProviderFailureError("bad decode")
        ):
            trimmed_audio = app_module.trim_trailing_audio_safely(
                audio, app_module.MEDIA_TYPE_WAV
            )

        self.assertEqual(audio, trimmed_audio)

    def test_trim_trailing_audio_safely_returns_original_when_trim_is_empty(self) -> None:
        wav_audio = self.build_test_wav([700, 700, 0, 0, 0, 0, 0, 0, 0, 0])

        with patch.object(
            app_module, "trim_trailing_wav_audio_frames", return_value=wav_audio
        ):
            trimmed_audio = app_module.trim_trailing_audio_safely(
                wav_audio, app_module.MEDIA_TYPE_WAV
            )

        self.assertEqual(wav_audio, trimmed_audio)

    def test_log_audio_probe_metrics_emits_structured_probe_fields(self) -> None:
        with patch.object(app_module, "log_tts_event") as log_mock:
            app_module.log_audio_probe_metrics(
                voice_key="gtts-ko",
                guild_id="guild-1",
                message_id="message-1",
                job_id="job-1",
                synth_ms=200,
                sidecar_transcode_ms=91,
                provider_name="gtts",
                metrics=app_module.AudioProbeMetrics(first_audible_ms=40, initial_low_energy_frames=2),
                content_type=app_module.MEDIA_TYPE_WAV,
            )

        log_mock.assert_called_once()
        call = log_mock.call_args
        self.assertEqual(app_module.logging.DEBUG, call.args[0])
        self.assertEqual("audio_probe", call.args[3])
        self.assertEqual("40", call.args[4]["first_audible_ms"])
        self.assertEqual("2", call.args[4]["initial_low_energy_frames"])
        self.assertEqual("sidecar_pcm", call.args[4]["probe_boundary"])

    def test_transcode_mp3_bytes_to_wav_uses_in_memory_pipes(self) -> None:
        def fake_run(command: list[str], *args: object, **kwargs: object) -> object:
            self.assertEqual(b"fake-mp3-bytes", kwargs.get("input"))
            self.assertIn("pipe:0", command)
            self.assertEqual("pipe:1", command[-1])
            return app_module.subprocess.CompletedProcess(
                command, 0, stdout=b"RIFF1234WAVE"
            )

        with patch.object(app_module, "ffmpeg_path", return_value="ffmpeg"):
            with patch.object(app_module.subprocess, "run", side_effect=fake_run):
                wav_audio, transcode_ms = app_module.transcode_mp3_bytes(
                    b"fake-mp3-bytes",
                    provider_name="edge",
                    content_type=app_module.MEDIA_TYPE_WAV,
                )

        self.assertEqual(b"RIFF1234WAVE", wav_audio)
        self.assertGreaterEqual(transcode_ms, 0)

    def test_transcode_mp3_bytes_to_ogg_opus_uses_ogg_output(self) -> None:
        def fake_run(command: list[str], *args: object, **kwargs: object) -> object:
            self.assertEqual(b"fake-mp3-bytes", kwargs.get("input"))
            self.assertIn("libopus", command)
            self.assertEqual("ogg", command[-2])
            self.assertEqual("pipe:1", command[-1])
            return app_module.subprocess.CompletedProcess(
                command, 0, stdout=b"OggSdata"
            )

        with patch.object(app_module, "ffmpeg_path", return_value="ffmpeg"):
            with patch.object(app_module.subprocess, "run", side_effect=fake_run):
                ogg_audio, transcode_ms = app_module.transcode_mp3_bytes(
                    b"fake-mp3-bytes",
                    provider_name="edge",
                    content_type=app_module.MEDIA_TYPE_OGG,
                )

        self.assertEqual(b"OggSdata", ogg_audio)
        self.assertGreaterEqual(transcode_ms, 0)

    def test_transcode_mp3_bytes_requires_ffmpeg_for_ogg_transcoding(self) -> None:
        with patch.object(app_module, "ffmpeg_path", return_value=None):
            with self.assertRaises(app_module.LocalConfigurationError) as exc_info:
                app_module.transcode_mp3_bytes(
                    b"fake-mp3-bytes",
                    provider_name="edge",
                    content_type=app_module.MEDIA_TYPE_OGG,
                )

        self.assertEqual(
            app_module.FFMPEG_REQUIRED_ERROR,
            str(exc_info.exception),
        )

    def test_readyz_rejects_unsupported_voice_key(self) -> None:
        response = self.client.get("/readyz", params={"voice_key": "invalid-voice"})

        self.assertEqual(400, response.status_code)

    def test_synthesize_returns_503_on_provider_failure(self) -> None:
        with patch.object(
            app_module,
            "synthesize_audio",
            side_effect=app_module.ProviderFailureError(
                "provider down", transcode_ms=9
            ),
        ):
            response = self.client.post(
                "/synthesize",
                json={"text": TEST_TEXT, "voice_key": "gtts-ko", "speed": 1.0},
            )

        self.assertEqual(503, response.status_code)
        self.assertEqual(
            {
                "code": "synth_provider_unavailable",
                "error": "speech provider temporarily unavailable",
            },
            response.json(),
        )
        self.assertIn("x-poolbot-synth-ms", response.headers)
        self.assertEqual("9", response.headers["x-poolbot-sidecar-transcode-ms"])

    def test_synthesize_returns_stable_text_rejection_code(self) -> None:
        with patch.object(
            app_module,
            "synthesize_audio",
            side_effect=app_module.TextRejectedError(
                private_rejection_message("input rejected status 400")
            ),
        ):
            response = self.client.post(
                "/synthesize",
                json={"text": TEST_TEXT, "voice_key": "gtts-ko", "speed": 1.0},
            )

        self.assertEqual(400, response.status_code)
        assert_safe_rejection_response(
            self,
            response.json(),
            code="text_rejected",
            error="text rejected",
        )
        self.assertIn("x-poolbot-synth-ms", response.headers)
        self.assertEqual("0", response.headers["x-poolbot-sidecar-transcode-ms"])

    def test_synthesize_text_rejection_response_omits_arbitrary_request_text(
        self,
    ) -> None:
        submitted_text = "customer phrase Alice 555-1212 after school"
        provider_note = "orchard midnight provider echo"
        response_fingerprints: list[str] = []
        log_fingerprints: list[str] = []

        for index, raw_suffix in enumerate((submitted_text, provider_note)):
            with self.subTest(case=index):
                with patch.object(
                    app_module,
                    "synthesize_audio",
                    side_effect=app_module.TextRejectedError(
                        f"input rejected status 400 {raw_suffix}"
                    ),
                ):
                    with patch.object(app_module, "log_tts_event") as log_mock:
                        response = self.client.post(
                            "/synthesize",
                            json={
                                "text": submitted_text,
                                "voice_key": "gtts-ko",
                                "speed": 1.0,
                            },
                        )

                self.assertEqual(400, response.status_code)
                response_fingerprints.append(
                    assert_safe_rejection_response(
                        self,
                        response.json(),
                        code="text_rejected",
                        error="text rejected",
                        forbidden_values=(submitted_text, provider_note),
                    )
                )
                logged_fields = log_mock.call_args.args[4]
                self.assertIsInstance(logged_fields, dict)
                log_fingerprints.append(str(logged_fields["error_fingerprint"]))

        if len(response_fingerprints) == 2 and len(log_fingerprints) == 2:
            self.assertEqual(response_fingerprints[0], response_fingerprints[1])
            self.assertNotEqual(log_fingerprints[0], log_fingerprints[1])

    def test_synthesize_returns_500_on_local_misconfiguration(self) -> None:
        with patch.object(
                app_module,
                "synthesize_audio",
                side_effect=app_module.LocalConfigurationError(
                    app_module.FFMPEG_REQUIRED_ERROR
                ),
            ):
            response = self.client.post(
                "/synthesize",
                json={"text": TEST_TEXT, "voice_key": "edge-female", "speed": 1.0},
            )

        self.assertEqual(500, response.status_code)
        self.assertEqual(
            {"error": app_module.FFMPEG_REQUIRED_ERROR}, response.json()
        )
        self.assertIn("x-poolbot-synth-ms", response.headers)
        self.assertEqual("0", response.headers["x-poolbot-sidecar-transcode-ms"])

    def test_synthesize_accepts_text_at_post_truncation_limit(self) -> None:
        with patch.object(
            app_module,
            "synthesize_audio",
            return_value=app_module.SynthesizeResult(
                audio=b"RIFF....WAVE",
                provider_name="gtts",
                sidecar_transcode_ms=14,
                content_type=app_module.MEDIA_TYPE_WAV,
            ),
        ):
            response = self.client.post(
                "/synthesize",
                json={
                    "text": "가" * MAX_SYNTH_TEXT_LENGTH,
                    "voice_key": "gtts-ko",
                    "speed": 1.0,
                },
            )

        self.assertEqual(200, response.status_code)
        self.assertIn("x-poolbot-synth-ms", response.headers)
        self.assertEqual("14", response.headers["x-poolbot-sidecar-transcode-ms"])

    def test_synthesize_defaults_to_wav_when_ogg_not_requested(self) -> None:
        with patch.object(
            app_module,
            "synthesize_audio",
            return_value=app_module.SynthesizeResult(
                audio=b"RIFF....WAVE",
                provider_name="gtts",
                sidecar_transcode_ms=14,
                content_type=app_module.MEDIA_TYPE_WAV,
            ),
        ) as synthesize_mock:
            response = self.client.post(
                "/synthesize",
                json={"text": TEST_TEXT, "voice_key": "gtts-ko", "speed": 1.0},
            )

        self.assertEqual(200, response.status_code)
        self.assertIn("audio/wav", response.headers["content-type"])
        synthesize_mock.assert_called_once_with(
            TEST_TEXT, "gtts-ko", 1.0, app_module.MEDIA_TYPE_WAV
        )

    def test_synthesize_returns_ogg_when_requested_via_accept_header(self) -> None:
        with patch.object(
            app_module,
            "synthesize_audio",
            return_value=app_module.SynthesizeResult(
                audio=b"OggS....",
                provider_name="gtts",
                sidecar_transcode_ms=14,
                content_type=app_module.MEDIA_TYPE_OGG,
                first_audible_ms=80,
                initial_low_energy_frames=4,
            ),
        ) as synthesize_mock:
            response = self.client.post(
                "/synthesize",
                json={"text": TEST_TEXT, "voice_key": "gtts-ko", "speed": 1.0},
                headers={"Accept": "audio/ogg"},
            )

        self.assertEqual(200, response.status_code)
        self.assertIn("audio/ogg", response.headers["content-type"])
        self.assertEqual("80", response.headers["x-poolbot-first-audible-ms"])
        self.assertEqual("4", response.headers["x-poolbot-initial-low-energy-frames"])
        synthesize_mock.assert_called_once_with(
            TEST_TEXT, "gtts-ko", 1.0, app_module.MEDIA_TYPE_OGG
        )

    def test_synthesize_stream_returns_chunked_ogg_for_gtts_voice(self) -> None:
        with patch.object(
            app_module,
            "synthesize_audio",
            return_value=app_module.SynthesizeResult(
                audio=b"OggS" + (b"a" * 9000),
                provider_name="gtts",
                sidecar_transcode_ms=11,
                content_type=app_module.MEDIA_TYPE_OGG,
                first_audible_ms=80,
                initial_low_energy_frames=4,
            ),
        ) as synthesize_mock:
            with patch.object(app_module, "log_audio_probe_metrics") as probe_mock:
                with self.client.stream(
                    "POST",
                    "/synthesize-stream",
                    json={"text": TEST_TEXT, "voice_key": "gtts-ko", "speed": 1.0},
                ) as response:
                    body = b"".join(response.iter_bytes())

        self.assertEqual(200, response.status_code)
        self.assertIn("audio/ogg", response.headers["content-type"])
        self.assertEqual("no", response.headers["x-accel-buffering"])
        self.assertEqual("11", response.headers["x-poolbot-sidecar-transcode-ms"])
        self.assertEqual("80", response.headers["x-poolbot-first-audible-ms"])
        self.assertEqual("4", response.headers["x-poolbot-initial-low-energy-frames"])
        self.assertTrue(body.startswith(b"OggS"))
        synthesize_mock.assert_called_once_with(
            TEST_TEXT, "gtts-ko", 1.0, app_module.MEDIA_TYPE_OGG
        )
        probe_mock.assert_called_once()

    def test_synthesize_stream_returns_stable_model_rejection_code(self) -> None:
        with patch.object(
            app_module,
            "synthesize_audio",
            side_effect=app_module.ModelRejectedError(
                private_rejection_message("model refused input status 404")
            ),
        ):
            response = self.client.post(
                "/synthesize-stream",
                json={"text": TEST_TEXT, "voice_key": "gtts-ko", "speed": 1.0},
            )

        self.assertEqual(400, response.status_code)
        assert_safe_rejection_response(
            self,
            response.json(),
            code="model_rejected",
            error="model rejected",
        )
        self.assertIn("x-poolbot-synth-ms", response.headers)
        self.assertEqual("0", response.headers["x-poolbot-sidecar-transcode-ms"])

    def test_synthesize_stream_model_rejection_response_omits_arbitrary_request_text(
        self,
    ) -> None:
        submitted_text = "customer phrase Alice 555-1212 after school"
        provider_note = "orchard midnight provider echo"
        response_fingerprints: list[str] = []
        log_fingerprints: list[str] = []

        for index, raw_suffix in enumerate((submitted_text, provider_note)):
            with self.subTest(case=index):
                with patch.object(
                    app_module,
                    "synthesize_audio",
                    side_effect=app_module.ModelRejectedError(
                        f"model refused input status 404 {raw_suffix}"
                    ),
                ):
                    with patch.object(app_module, "log_tts_event") as log_mock:
                        response = self.client.post(
                            "/synthesize-stream",
                            json={
                                "text": submitted_text,
                                "voice_key": "gtts-ko",
                                "speed": 1.0,
                            },
                        )

                self.assertEqual(400, response.status_code)
                response_fingerprints.append(
                    assert_safe_rejection_response(
                        self,
                        response.json(),
                        code="model_rejected",
                        error="model rejected",
                        forbidden_values=(submitted_text, provider_note),
                    )
                )
                logged_fields = log_mock.call_args.args[4]
                self.assertIsInstance(logged_fields, dict)
                log_fingerprints.append(str(logged_fields["error_fingerprint"]))

        if len(response_fingerprints) == 2 and len(log_fingerprints) == 2:
            self.assertEqual(response_fingerprints[0], response_fingerprints[1])
            self.assertNotEqual(log_fingerprints[0], log_fingerprints[1])

    def test_synthesize_stream_rejects_edge_voices_when_edge_is_buffered_first(self) -> None:
        with patch.object(app_module, "synthesize_audio") as synthesize_mock:
            for voice_key in ("edge-female", "edge-male"):
                with self.subTest(voice_key=voice_key):
                    response = self.client.post(
                        "/synthesize-stream",
                        json={
                            "text": TEST_TEXT,
                            "voice_key": voice_key,
                            "speed": 1.0,
                        },
                    )

                    self.assertEqual(409, response.status_code)
                    self.assertEqual(
                        {"error": "streaming synthesis not supported for voice_key"},
                        response.json(),
                    )

        synthesize_mock.assert_not_called()

    def test_synthesize_stream_rejects_non_streamable_voice(self) -> None:
        with patch.object(app_module, "synthesize_audio") as synthesize_mock:
            response = self.client.post(
                "/synthesize-stream",
                json={
                    "text": TEST_TEXT,
                    "voice_key": "edge-female",
                    "speed": 1.0,
                },
            )

        self.assertEqual(409, response.status_code)
        self.assertEqual(
            {"error": "streaming synthesis not supported for voice_key"},
            response.json(),
        )
        synthesize_mock.assert_not_called()

    def test_synthesize_rejects_text_over_post_truncation_limit(self) -> None:
        with patch.object(app_module, "synthesize_audio") as synthesize_mock:
            response = self.client.post(
                "/synthesize",
                json={
                    "text": "가" * (MAX_SYNTH_TEXT_LENGTH + 1),
                    "voice_key": "gtts-ko",
                    "speed": 1.0,
                },
            )

        self.assertEqual(400, response.status_code)
        self.assertIn("at most", response.json()["error"])
        synthesize_mock.assert_not_called()

    def test_synthesize_rejects_non_finite_speed_values(self) -> None:
        response = self.client.post(
            "/synthesize",
            content='{"text":"안녕하세요","voice_key":"gtts-ko","speed":NaN}',
            headers={"Content-Type": "application/json"},
        )

        self.assertEqual(400, response.status_code)
        self.assertIn("finite", response.json()["error"])

    def test_synthesize_rejects_boolean_speed_values(self) -> None:
        response = self.client.post(
            "/synthesize",
            json={"text": TEST_TEXT, "voice_key": "gtts-ko", "speed": True},
        )

        self.assertEqual(400, response.status_code)
        self.assertEqual({"error": "speed must be a number"}, response.json())

    def test_zz_app_ffmpeg_required_error_tracks_readiness_constant(self) -> None:
        original = readiness_module.FFMPEG_REQUIRED_ERROR
        sentinel = "sentinel ffmpeg error"

        try:
            setattr(readiness_module, "FFMPEG_REQUIRED_ERROR", sentinel)
            reloaded_app_module = importlib.reload(app_module)
            self.assertEqual(sentinel, reloaded_app_module.FFMPEG_REQUIRED_ERROR)
        finally:
            setattr(readiness_module, "FFMPEG_REQUIRED_ERROR", original)
            importlib.reload(app_module)


def assert_wav_contract(voice_key: str) -> None:
    status, headers, body = http_request(
        "POST",
        "/synthesize",
        {"text": TEST_TEXT, "voice_key": voice_key, "speed": 1.0},
    )
    if status != 200:
        raise AssertionError(
            f"{voice_key}: expected 200, got {status} with body {body!r}"
        )
    content_type = header_value(headers, "Content-Type")
    if "audio/wav" not in content_type:
        raise AssertionError(
            f"{voice_key}: expected audio/wav content-type, got {content_type!r}"
        )
    if len(body) < 12 or body[:4] != b"RIFF" or body[8:12] != b"WAVE":
        raise AssertionError(
            f"{voice_key}: expected RIFF....WAVE header, got {body[:12]!r}"
        )
    print(f"[PASS] {voice_key}: 200 audio/wav with RIFF....WAVE header")


def assert_ready(voice_key: str) -> None:
    status, _, body = http_request("GET", f"/readyz?voice_key={voice_key}")
    if status != 200:
        raise AssertionError(
            f"{voice_key}: expected 200 readiness, got {status} with body {body!r}"
        )


def assert_bounded_unsupported_voice_error() -> None:
    status, headers, body = http_request(
        "POST",
        "/synthesize",
        {"text": TEST_TEXT, "voice_key": UNSUPPORTED_VOICE_KEY, "speed": 1.0},
    )
    if status != 400:
        raise AssertionError(
            f"{UNSUPPORTED_VOICE_KEY}: expected 400, got {status} with body {body!r}"
        )
    content_type = header_value(headers, "Content-Type")
    if "application/json" not in content_type:
        raise AssertionError(
            f"{UNSUPPORTED_VOICE_KEY}: expected application/json content-type, got {content_type!r}"
        )
    if len(body) > 512:
        raise AssertionError(
            f"{UNSUPPORTED_VOICE_KEY}: expected bounded error body, got {len(body)} bytes"
        )
    decoded_body = body.decode("utf-8", errors="replace")
    if EXPECTED_ERROR_SNIPPET not in decoded_body:
        raise AssertionError(
            f"{UNSUPPORTED_VOICE_KEY}: expected error body to contain {EXPECTED_ERROR_SNIPPET!r}, got {decoded_body!r}"
        )
    print(f"[PASS] {UNSUPPORTED_VOICE_KEY}: 400 bounded JSON error")


def assert_ready_after_error() -> None:
    status, _, body = http_request("GET", "/readyz")
    if status != 200:
        raise AssertionError(
            f"readyz: expected 200 after unsupported voice check, got {status} with body {body!r}"
        )
    payload = json.loads(body.decode("utf-8"))
    if payload.get("status") != "ready":
        raise AssertionError(f"readyz: expected ready status, got {payload!r}")
    edge = payload.get("edge")
    if not isinstance(edge, dict) or edge.get("status") != "ready":
        raise AssertionError(
            f"readyz: expected edge readiness details, got {payload!r}"
        )
    gtts = payload.get("gtts")
    if not isinstance(gtts, dict) or gtts.get("status") != "ready":
        raise AssertionError(
            f"readyz: expected gtts readiness details, got {payload!r}"
        )
    print("[PASS] readyz: sidecar stayed healthy after unsupported voice request")


def main() -> int:
    print(
        f"Running live synth-contract QA against {os.getenv('TTS_SERVER_QA_BASE_URL', DEFAULT_BASE_URL)}"
    )
    for voice_key in SUPPORTED_VOICE_KEYS:
        assert_ready(voice_key)
        assert_wav_contract(voice_key)
    assert_bounded_unsupported_voice_error()
    assert_ready_after_error()
    print("All live /synthesize contract checks passed.")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        print(f"[FAIL] {exc}", file=sys.stderr)
        raise
