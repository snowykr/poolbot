from __future__ import annotations

import sys
import unittest
from importlib import import_module
from pathlib import Path
from unittest.mock import patch

SIDECAR_DIR = Path(__file__).resolve().parent
if str(SIDECAR_DIR) not in sys.path:
    sys.path.insert(0, str(SIDECAR_DIR))
app = import_module("app")
TestClient = import_module("fastapi.testclient").TestClient

PRIVATE_MESSAGE_TEXT = "private user message"


class UpstreamHandshakeError(Exception):
    def __init__(self, status: int) -> None:
        super().__init__(f"handshake refused while sending {PRIVATE_MESSAGE_TEXT}")
        self.status = status


def result_from(provider_name: str) -> object:
    return app.SynthesizeResult(
        audio=b"RIFF0000WAVE",
        provider_name=provider_name,
        sidecar_transcode_ms=0,
        content_type=app.MEDIA_TYPE_WAV,
    )


def edge_failure_caused_by(cause: BaseException) -> Exception:
    failure = app.ProviderFailureError("edge provider request failed")
    failure.__cause__ = cause
    return failure


class SynthFallbackVisibilityTest(unittest.TestCase):
    client = TestClient(app.app)

    def synthesize(self, voice_key: str, path: str = "/synthesize"):
        return self.client.post(
            path, json={"text": "안녕하세요", "voice_key": voice_key, "speed": 1.0}
        )

    def test_response_headers_name_the_provider_and_the_fallback_source(self) -> None:
        cases = (
            ("edge-female", "/synthesize", None, "edge", None),
            ("gtts-ko", "/synthesize", None, "gtts", None),
            ("gtts-ko", "/synthesize-stream", None, "gtts", None),
            (
                "edge-male",
                "/synthesize",
                edge_failure_caused_by(UpstreamHandshakeError(403)),
                "gtts",
                "edge",
            ),
        )
        for voice_key, path, edge_error, provider, fallback_from in cases:
            with self.subTest(voice_key=voice_key, path=path, provider=provider):
                with patch.object(
                    app,
                    "synthesize_edge",
                    side_effect=edge_error,
                    return_value=result_from("edge"),
                ), patch.object(
                    app, "synthesize_gtts", return_value=result_from("gtts")
                ):
                    response = self.synthesize(voice_key, path)

                self.assertEqual(200, response.status_code)
                self.assertEqual(provider, response.headers.get("x-poolbot-provider"))
                self.assertEqual(
                    fallback_from, response.headers.get("x-poolbot-fallback-from")
                )

    def test_failed_synthesis_names_no_provider(self) -> None:
        with patch.object(
            app,
            "synthesize_edge",
            side_effect=edge_failure_caused_by(UpstreamHandshakeError(403)),
        ), patch.object(
            app,
            "synthesize_gtts",
            side_effect=app.ProviderFailureError("gtts provider request failed"),
        ):
            response = self.synthesize("edge-female")

        self.assertEqual(503, response.status_code)
        self.assertNotIn("x-poolbot-provider", response.headers)
        self.assertNotIn("x-poolbot-fallback-from", response.headers)

    def test_edge_fallback_log_names_cause_class_and_upstream_status(self) -> None:
        with patch.object(
            app,
            "synthesize_edge",
            side_effect=edge_failure_caused_by(UpstreamHandshakeError(403)),
        ), patch.object(
            app, "synthesize_gtts", return_value=result_from("gtts")
        ), self.assertLogs(app.logger, level="WARNING") as captured:
            app.synthesize_audio("안녕하세요", "edge-female", 1.0)

        fallback_lines = [line for line in captured.output if "edge_fallback" in line]
        self.assertEqual(1, len(fallback_lines))
        self.assertIn('cause_class="UpstreamHandshakeError"', fallback_lines[0])
        self.assertIn('upstream_status="403"', fallback_lines[0])
        self.assertNotIn(PRIVATE_MESSAGE_TEXT, "\n".join(captured.output))

    def test_edge_fallback_log_omits_upstream_status_when_cause_has_none(self) -> None:
        with patch.object(
            app,
            "synthesize_edge",
            side_effect=edge_failure_caused_by(TimeoutError()),
        ), patch.object(
            app, "synthesize_gtts", return_value=result_from("gtts")
        ), self.assertLogs(app.logger, level="WARNING") as captured:
            app.synthesize_audio("안녕하세요", "edge-female", 1.0)

        fallback_line = next(line for line in captured.output if "edge_fallback" in line)
        self.assertIn('cause_class="TimeoutError"', fallback_line)
        self.assertNotIn("upstream_status", fallback_line)


if __name__ == "__main__":
    unittest.main()
