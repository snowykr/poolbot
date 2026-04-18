from __future__ import annotations

import unittest
from importlib import import_module
from pathlib import Path
import sys

SIDECAR_DIR = Path(__file__).resolve().parent
if str(SIDECAR_DIR) not in sys.path:
    sys.path.insert(0, str(SIDECAR_DIR))

readiness_module = import_module("readiness")

SUPPORTED_VOICE_KEYS = ("edge-female", "edge-male", "gtts-ko")
build_readiness_payload = readiness_module.build_readiness_payload
readiness_status_code_for_voice = readiness_module.readiness_status_code_for_voice


class ReadyzSemanticsTest(unittest.TestCase):
    def test_build_readiness_payload_reports_ready_when_ffmpeg_is_available(
        self,
    ) -> None:
        payload = build_readiness_payload(SUPPORTED_VOICE_KEYS, ffmpeg_available=True)

        self.assertEqual("ready", payload["status"])
        self.assertEqual(list(SUPPORTED_VOICE_KEYS), payload["supported_voice_keys"])
        self.assertEqual(
            {
                "status": "ready",
                "requires_network": True,
                "voices": ["edge-female", "edge-male"],
            },
            payload["edge"],
        )
        self.assertEqual(
            {
                "status": "ready",
                "requires_network": True,
                "voices": ["gtts-ko"],
            },
            payload["gtts"],
        )
        self.assertEqual(
            {
                "status": "ready",
                "voice_modes": {
                    "edge-female": "progressive_ogg",
                    "edge-male": "progressive_ogg",
                    "gtts-ko": "chunked_complete_ogg",
                },
            },
            payload["streaming"],
        )
        self.assertEqual({"status": "ready"}, payload["ffmpeg"])

    def test_build_readiness_payload_reports_degraded_when_ffmpeg_is_missing(
        self,
    ) -> None:
        payload = build_readiness_payload(SUPPORTED_VOICE_KEYS, ffmpeg_available=False)

        self.assertEqual("degraded", payload["status"])
        self.assertEqual(
            {
                "status": "error",
                "requires_network": True,
                "voices": ["edge-female", "edge-male"],
            },
            payload["edge"],
        )
        self.assertEqual(
            {"status": "error", "requires_network": True, "voices": ["gtts-ko"]},
            payload["gtts"],
        )
        self.assertEqual(
            {
                "status": "error",
                "voice_modes": {
                    "edge-female": "progressive_ogg",
                    "edge-male": "progressive_ogg",
                    "gtts-ko": "chunked_complete_ogg",
                },
            },
            payload["streaming"],
        )
        self.assertEqual({"status": "missing"}, payload["ffmpeg"])
        self.assertEqual(readiness_module.FFMPEG_REQUIRED_ERROR, payload["error"])

    def test_readiness_status_rejects_unsupported_voice_key(self) -> None:
        self.assertEqual(
            400,
            readiness_status_code_for_voice(
                "invalid-voice", SUPPORTED_VOICE_KEYS, ffmpeg_available=True
            ),
        )

    def test_readiness_status_is_capability_based(self) -> None:
        self.assertEqual(
            200,
            readiness_status_code_for_voice(
                "", SUPPORTED_VOICE_KEYS, ffmpeg_available=True
            ),
        )
        self.assertEqual(
            200,
            readiness_status_code_for_voice(
                "edge-female", SUPPORTED_VOICE_KEYS, ffmpeg_available=True
            ),
        )
        self.assertEqual(
            200,
            readiness_status_code_for_voice(
                "edge-male", SUPPORTED_VOICE_KEYS, ffmpeg_available=True
            ),
        )
        self.assertEqual(
            200,
            readiness_status_code_for_voice(
                "gtts-ko", SUPPORTED_VOICE_KEYS, ffmpeg_available=True
            ),
        )
        self.assertEqual(
            503,
            readiness_status_code_for_voice(
                "gtts-ko", SUPPORTED_VOICE_KEYS, ffmpeg_available=False
            ),
        )


if __name__ == "__main__":
    unittest.main()
