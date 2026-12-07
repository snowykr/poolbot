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

ENDPOINTS = ("/synthesize", "/synthesize-stream")


class SynthFailureCodeTest(unittest.TestCase):
    def synthesize(self, endpoint: str, failure: Exception) -> object:
        with patch.object(app, "synthesize_audio", side_effect=failure):
            return TestClient(app.app).post(
                endpoint,
                json={"text": "안녕하세요", "voice_key": "gtts-ko", "speed": 1.0},
            )

    def test_provider_failure_is_answered_with_its_own_code(self) -> None:
        for endpoint in ENDPOINTS:
            with self.subTest(endpoint=endpoint):
                response = self.synthesize(
                    endpoint, app.ProviderFailureError("provider down")
                )

                self.assertEqual(503, response.status_code)
                self.assertEqual(
                    {
                        "code": "synth_provider_unavailable",
                        "error": "speech provider temporarily unavailable",
                    },
                    response.json(),
                )

    def test_unexpected_failure_is_answered_with_its_own_code(self) -> None:
        for endpoint in ENDPOINTS:
            with self.subTest(endpoint=endpoint):
                response = self.synthesize(endpoint, RuntimeError("unexpected"))

                self.assertEqual(500, response.status_code)
                self.assertEqual(
                    {"code": "synth_failed", "error": "failed to synthesize audio"},
                    response.json(),
                )

    def test_local_configuration_failure_keeps_its_codeless_body(self) -> None:
        for endpoint in ENDPOINTS:
            with self.subTest(endpoint=endpoint):
                response = self.synthesize(
                    endpoint, app.LocalConfigurationError("ffmpeg missing")
                )

                self.assertEqual(500, response.status_code)
                self.assertNotIn("code", response.json())


if __name__ == "__main__":
    unittest.main()
