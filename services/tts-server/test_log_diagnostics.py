from __future__ import annotations

import json
import re
import unittest
from importlib import import_module
from unittest.mock import patch

app_module = import_module("app")
TestClient = import_module("fastapi.testclient").TestClient


PRIVATE_TEXT = "private user text"
PRIVATE_PATH = "/tmp/poolbot/model/internal/path"
PRIVATE_URL = "https://example.test/synthesize?token=SECRET"
PRIVATE_AUTH = "Authorization: Bearer SECRET"
RAW_TRACEBACK = "traceback raw marker"


def diagnostic_value(logs: str, key: str) -> str:
    match = re.search(rf'{key}=("[^"]*(?:\\.[^"]*)*")', logs)
    if match is None:
        raise AssertionError(f"missing {key}")
    value = json.loads(match.group(1))
    if not isinstance(value, str):
        raise AssertionError(f"{key} must be text")
    return value


def assert_safe_diagnostic(test_case: unittest.TestCase, logs: str) -> None:
    test_case.assertRegex(logs, r'error_class="[a-z0-9_]+"')
    test_case.assertRegex(logs, r'error_fingerprint="sha256:[0-9a-f]{16}"')
    detail = diagnostic_value(logs, "error_detail")
    test_case.assertGreater(len(detail), 0)
    test_case.assertLessEqual(len(detail.encode("utf-8")), 240)
    test_case.assertNotIn("\n", detail)
    for forbidden in (
        PRIVATE_TEXT,
        PRIVATE_PATH,
        "model/internal/path",
        PRIVATE_URL,
        "SECRET",
        "Bearer",
        RAW_TRACEBACK,
        "Traceback (most recent call last)",
    ):
        test_case.assertNotIn(forbidden, logs)


def private_failure_message(prefix: str) -> str:
    return (
        f"{prefix}: {PRIVATE_TEXT}; path={PRIVATE_PATH}; url={PRIVATE_URL}; "
        f"{PRIVATE_AUTH}; {RAW_TRACEBACK}\nTraceback (most recent call last)"
    )


class LogDiagnosticsTest(unittest.TestCase):
    client = TestClient(app_module.app)
    no_raise_client = TestClient(app_module.app, raise_server_exceptions=False)

    def test_safe_error_diagnostic_redacts_private_fragments(self) -> None:
        exc = app_module.ProviderFailureError(
            private_failure_message("ffmpeg failed to encode opus status 503")
        )

        diagnostic = app_module.safe_error_diagnostic(
            exc,
            operation="synthesize",
            fallback="provider failure",
        )
        logs = app_module.format_tts_event(
            "tts_playback",
            "failure",
            "synth_failure",
            diagnostic,
        )

        assert_safe_diagnostic(self, logs)
        self.assertEqual("provider_failure_error", diagnostic["error_class"])
        self.assertIn("ffmpeg failed", diagnostic["error_detail"])
        self.assertIn("status 503", diagnostic["error_detail"])
        self.assertIn("<path>", diagnostic["error_detail"])
        self.assertIn("<redacted_url>", diagnostic["error_detail"])
        self.assertIn("<redacted>", diagnostic["error_detail"])

    def test_synthesize_provider_failure_logs_safe_diagnostic(self) -> None:
        with patch.object(
            app_module,
            "synthesize_audio",
            side_effect=app_module.ProviderFailureError(
                private_failure_message("provider request failed status 503"),
                transcode_ms=7,
            ),
        ):
            with self.assertLogs("tts-server", level="WARNING") as captured:
                response = self.client.post(
                    "/synthesize",
                    json={
                        "text": PRIVATE_TEXT,
                        "voice_key": "gtts-ko",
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
        logs = "\n".join(captured.output)
        assert_safe_diagnostic(self, logs)
        self.assertEqual("provider_failure_error", diagnostic_value(logs, "error_class"))
        self.assertIn("provider request failed", diagnostic_value(logs, "error_detail"))
        self.assertIn("sidecar_transcode_ms=\"7\"", logs)
        self.assertNotIn('error="', logs)

    def test_synthesize_local_configuration_logs_safe_diagnostic(self) -> None:
        with patch.object(
            app_module,
            "synthesize_audio",
            side_effect=app_module.LocalConfigurationError(
                private_failure_message("ffmpeg missing")
            ),
        ):
            with self.assertLogs("tts-server", level="ERROR") as captured:
                response = self.client.post(
                    "/synthesize",
                    json={
                        "text": PRIVATE_TEXT,
                        "voice_key": "edge-female",
                        "speed": 1.0,
                    },
                )

        self.assertEqual(500, response.status_code)
        self.assertEqual(
            {"error": "local synth runtime misconfiguration"},
            response.json(),
        )
        logs = "\n".join(captured.output)
        assert_safe_diagnostic(self, logs)
        self.assertEqual(
            "local_configuration_error",
            diagnostic_value(logs, "error_class"),
        )

    def test_streaming_gtts_failure_logs_safe_diagnostic(self) -> None:
        with patch.object(
            app_module,
            "synthesize_audio",
            side_effect=app_module.ProviderFailureError(
                private_failure_message("opus stream setup failed"),
                transcode_ms=11,
            ),
        ):
            with self.assertLogs("tts-server", level="WARNING") as captured:
                response = self.client.post(
                    "/synthesize-stream",
                    json={
                        "text": PRIVATE_TEXT,
                        "voice_key": "gtts-ko",
                        "speed": 1.0,
                    },
                )

        self.assertEqual(503, response.status_code)
        logs = "\n".join(captured.output)
        assert_safe_diagnostic(self, logs)
        self.assertIn("opus stream setup failed", diagnostic_value(logs, "error_detail"))
        self.assertIn("sidecar_transcode_ms=\"11\"", logs)

    def test_readyz_failure_logs_safe_diagnostic(self) -> None:
        with patch.object(
            app_module,
            "ffmpeg_path",
            side_effect=RuntimeError(private_failure_message("readyz model load failed")),
        ):
            with self.assertLogs("tts-server", level="ERROR") as captured:
                response = self.no_raise_client.get("/readyz")

        self.assertEqual(503, response.status_code)
        logs = "\n".join(captured.output)
        assert_safe_diagnostic(self, logs)
        self.assertEqual("runtime_error", diagnostic_value(logs, "error_class"))
        self.assertIn("readyz model load failed", diagnostic_value(logs, "error_detail"))

    def test_request_failure_logs_without_raw_body(self) -> None:
        with self.assertLogs("tts-server", level="WARNING") as captured:
            response = self.client.post(
                "/synthesize",
                json={
                    "text": PRIVATE_TEXT,
                    "voice_key": "gtts-ko",
                    "speed": True,
                },
            )

        self.assertEqual(400, response.status_code)
        logs = "\n".join(captured.output)
        assert_safe_diagnostic(self, logs)
        self.assertEqual("request_validation_error", diagnostic_value(logs, "error_class"))

    def test_cleanup_warning_logs_safe_diagnostic(self) -> None:
        with patch.object(
            app_module,
            "decode_audio_probe_wav",
            side_effect=app_module.ProviderFailureError(
                private_failure_message("cleanup ffmpeg opus failure")
            ),
        ):
            with self.assertLogs("tts-server", level="WARNING") as captured:
                audio, metrics = app_module.trim_leading_audio_safely(
                    b"not-audio",
                    app_module.MEDIA_TYPE_OGG,
                )
                trailing = app_module.trim_trailing_audio_safely(
                    b"not-audio",
                    app_module.MEDIA_TYPE_OGG,
                )
                measured = app_module.measure_audio_probe_metrics_safely(
                    b"not-audio",
                    app_module.MEDIA_TYPE_OGG,
                )
                with patch.object(app_module, "GTTS_VOLUME_GAIN", 1.5):
                    gained, transcode_ms = app_module.apply_gtts_volume_gain_safely(
                        b"not-audio",
                        app_module.MEDIA_TYPE_OGG,
                    )

        self.assertEqual(b"not-audio", audio)
        self.assertEqual(0, metrics.first_audible_ms)
        self.assertEqual(b"not-audio", trailing)
        self.assertEqual(0, measured.first_audible_ms)
        self.assertEqual(b"not-audio", gained)
        self.assertEqual(0, transcode_ms)
        logs = "\n".join(captured.output)
        self.assertGreaterEqual(logs.count("error_fingerprint="), 4)
        assert_safe_diagnostic(self, logs)
