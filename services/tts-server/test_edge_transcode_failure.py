from __future__ import annotations

import subprocess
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
FALLBACK_RESULT = app.SynthesizeResult(b"OggS", "gtts", 0, app.MEDIA_TYPE_OGG)


def edge_module_returning(mp3_audio: bytes) -> object:
    class FakeCommunicate:
        def __init__(self, **_kwargs: object) -> None:
            pass

        async def save(self, path: str) -> None:
            Path(path).write_bytes(mp3_audio)

    return type("FakeEdgeModule", (), {"Communicate": FakeCommunicate})()


def hung_ffmpeg(command: list[str], **kwargs: object) -> object:
    raise subprocess.TimeoutExpired(cmd=command, timeout=kwargs["timeout"])


def failed_ffmpeg(command: list[str], **_kwargs: object) -> object:
    raise subprocess.CalledProcessError(1, command, stderr=b"invalid data")


def garbled_ffmpeg(command: list[str], **_kwargs: object) -> object:
    return subprocess.CompletedProcess(command, 0, stdout=b"not-ogg", stderr=b"")


class EdgeTranscodeFailureTest(unittest.TestCase):
    def setUp(self) -> None:
        for patcher in (
            patch.object(app, "edge_recent_failure", app.RecentFailureMemory(60.0)),
            patch.object(app, "ffmpeg_path", return_value="ffmpeg"),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)

    def synthesize_edge_voice(self, mp3_audio: bytes, ffmpeg: object, gtts: object):
        with patch.object(
            app, "import_module", return_value=edge_module_returning(mp3_audio)
        ), patch.object(app.subprocess, "run", side_effect=ffmpeg), patch.object(
            app, "synthesize_gtts", gtts
        ):
            return app.synthesize_audio(
                "안녕하세요", "edge-female", 1.0, app.MEDIA_TYPE_OGG
            )

    def test_ffmpeg_failure_after_edge_succeeded_fails_without_fallback(self) -> None:
        for ffmpeg in (hung_ffmpeg, failed_ffmpeg, garbled_ffmpeg):
            with self.subTest(ffmpeg=ffmpeg.__name__):
                with patch.object(
                    app, "synthesize_gtts", return_value=FALLBACK_RESULT
                ) as gtts:
                    with self.assertRaises(app.ProviderFailureError):
                        self.synthesize_edge_voice(b"edge-mp3", ffmpeg, gtts)

                gtts.assert_not_called()
                self.assertFalse(app.edge_recent_failure.active())

    def test_endpoint_answers_an_edge_ffmpeg_failure_as_a_provider_failure(
        self,
    ) -> None:
        with patch.object(
            app, "import_module", return_value=edge_module_returning(b"edge-mp3")
        ), patch.object(app.subprocess, "run", side_effect=hung_ffmpeg), patch.object(
            app, "synthesize_gtts", return_value=FALLBACK_RESULT
        ) as gtts:
            response = TestClient(app.app).post(
                "/synthesize",
                json={"text": "안녕하세요", "voice_key": "edge-female", "speed": 1.0},
            )

        gtts.assert_not_called()
        self.assertEqual(503, response.status_code)
        self.assertEqual(
            {
                "code": "synth_provider_unavailable",
                "error": "speech provider temporarily unavailable",
            },
            response.json(),
        )
        self.assertIn("x-poolbot-sidecar-transcode-ms", response.headers)
        self.assertNotIn(app.FALLBACK_FROM_HEADER.lower(), response.headers)

    def test_empty_edge_audio_still_falls_back(self) -> None:
        with patch.object(
            app, "synthesize_gtts", return_value=FALLBACK_RESULT
        ) as gtts:
            result = self.synthesize_edge_voice(b"", hung_ffmpeg, gtts)

        self.assertEqual("edge", result.fallback_from)
        self.assertTrue(app.edge_recent_failure.active())


if __name__ == "__main__":
    unittest.main()
