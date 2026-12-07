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

FAILURE_MEMORY_SECONDS = 60.0


class ManualClock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


def result_from(provider_name: str) -> object:
    return app.SynthesizeResult(b"wav", provider_name, 0, app.MEDIA_TYPE_WAV)


class ReadyzEdgeDegradedTest(unittest.TestCase):
    client = TestClient(app.app)

    def setUp(self) -> None:
        self.clock = ManualClock()
        for patcher in (
            patch.object(
                app,
                "edge_recent_failure",
                app.RecentFailureMemory(FAILURE_MEMORY_SECONDS, clock=self.clock),
            ),
            patch.object(app, "ffmpeg_path", return_value="/usr/bin/ffmpeg"),
            patch.object(app, "cartesia_api_key", return_value=""),
            patch.object(app, "synthesize_gtts", return_value=result_from("gtts")),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)

    def synthesize_with_edge(self, *, failing: bool) -> None:
        with patch.object(
            app,
            "synthesize_edge",
            side_effect=(
                app.ProviderFailureError("edge provider request failed")
                if failing
                else None
            ),
            return_value=result_from("edge"),
        ):
            app.synthesize_audio("안녕하세요", "edge-female", 1.0)

    def edge_readiness(self) -> tuple[int, str]:
        response = self.client.get("/readyz", params={"voice_key": "edge-female"})
        return response.status_code, response.json()["edge"]["status"]

    def test_edge_is_ready_before_any_failure(self) -> None:
        self.assertEqual((200, "ready"), self.edge_readiness())

    def test_recent_edge_failure_is_reported_while_the_voice_stays_admitted(
        self,
    ) -> None:
        self.synthesize_with_edge(failing=True)

        self.clock.now += FAILURE_MEMORY_SECONDS - 1.0
        self.assertEqual((200, "degraded"), self.edge_readiness())

    def test_edge_failure_is_forgotten_after_the_memory_window(self) -> None:
        self.synthesize_with_edge(failing=True)

        self.clock.now += FAILURE_MEMORY_SECONDS
        self.assertEqual((200, "ready"), self.edge_readiness())

    def test_edge_success_clears_the_failure(self) -> None:
        self.synthesize_with_edge(failing=True)
        self.synthesize_with_edge(failing=False)

        self.assertEqual((200, "ready"), self.edge_readiness())

    def test_missing_ffmpeg_outranks_a_recent_edge_failure(self) -> None:
        self.synthesize_with_edge(failing=True)

        with patch.object(app, "ffmpeg_path", return_value=None):
            self.assertEqual((503, "error"), self.edge_readiness())


if __name__ == "__main__":
    unittest.main()
