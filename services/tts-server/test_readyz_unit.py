from __future__ import annotations

import sys
import unittest
from importlib import import_module
from pathlib import Path

SIDECAR_DIR = Path(__file__).resolve().parent
if str(SIDECAR_DIR) not in sys.path:
    sys.path.insert(0, str(SIDECAR_DIR))

readiness = import_module("readiness")
LEGACY_VOICE_KEYS = ("edge-female", "edge-male", "gtts-ko")
CARTESIA_VOICE_KEYS = (
    "cartesia-haeun", "cartesia-minji", "cartesia-taehyun", "cartesia-jaewon",
)
VOICE_KEYS = (*LEGACY_VOICE_KEYS, *CARTESIA_VOICE_KEYS)


class ReadyzSemanticsTest(unittest.TestCase):
    def test_provider_payload_distinguishes_unchecked_from_observed_results(self) -> None:
        for configured, ready, expected in (
            (False, None, "not_configured"),
            (True, None, "not_checked"),
            (True, False, "unavailable"),
            (True, True, "ready"),
        ):
            with self.subTest(configured=configured, ready=ready):
                payload = readiness.build_readiness_payload(VOICE_KEYS, True, CARTESIA_VOICE_KEYS, configured, ready)
                self.assertEqual(payload["cartesia"]["status"], expected)

    def test_unchecked_configured_provider_cannot_admit_cartesia_voice(self) -> None:
        self.assertEqual(
            readiness.readiness_status_code_for_voice("cartesia-haeun", VOICE_KEYS, True, CARTESIA_VOICE_KEYS, True, None),
            503,
        )
        self.assertEqual(
            readiness.cartesia_readiness_error_code_for_voice("cartesia-haeun", VOICE_KEYS, True, CARTESIA_VOICE_KEYS, True, None),
            "provider_unavailable",
        )

    def test_payload_extends_legacy_catalog_and_preserves_gtts_streaming(self) -> None:
        payload = readiness.build_readiness_payload(VOICE_KEYS, True, CARTESIA_VOICE_KEYS, False)
        self.assertEqual(payload["status"], "ready")
        self.assertEqual(payload["supported_voice_keys"], list(VOICE_KEYS))
        self.assertEqual(payload["edge"]["voices"], ["edge-female", "edge-male"])
        self.assertEqual(payload["gtts"]["voices"], ["gtts-ko"])
        self.assertEqual(payload["streaming"]["voice_modes"], {"gtts-ko": "chunked_complete_ogg"})
        self.assertEqual(payload["cartesia"]["status"], "not_configured")
        self.assertEqual(payload["cartesia"]["voices"], list(CARTESIA_VOICE_KEYS))

    def test_ffmpeg_missing_precedes_cartesia_configuration(self) -> None:
        payload = readiness.build_readiness_payload(VOICE_KEYS, False, CARTESIA_VOICE_KEYS, False)
        self.assertEqual(payload["status"], "degraded")
        self.assertEqual(payload["error"], readiness.FFMPEG_REQUIRED_ERROR)
        for voice in ("edge-female", "gtts-ko", "cartesia-haeun"):
            self.assertEqual(
                readiness.readiness_status_code_for_voice(
                    voice, VOICE_KEYS, False, CARTESIA_VOICE_KEYS, False
                ),
                503,
            )

    def test_per_key_status_preserves_legacy_readiness(self) -> None:
        for voice in LEGACY_VOICE_KEYS:
            self.assertEqual(
                readiness.readiness_status_code_for_voice(
                    voice, VOICE_KEYS, True, CARTESIA_VOICE_KEYS, False
                ),
                200,
            )
        self.assertEqual(
            readiness.readiness_status_code_for_voice(
                "cartesia-haeun", VOICE_KEYS, True, CARTESIA_VOICE_KEYS, False
            ),
            503,
        )
        self.assertEqual(
            readiness.readiness_status_code_for_voice(
                "unknown", VOICE_KEYS, False, CARTESIA_VOICE_KEYS, False
            ),
            400,
        )
        self.assertEqual(
            readiness.cartesia_readiness_error_code_for_voice(
                "cartesia-unknown", VOICE_KEYS, False, CARTESIA_VOICE_KEYS, False
            ),
            "unsupported_voice",
        )
        self.assertEqual(
            readiness.cartesia_readiness_error_code_for_voice(
                "cartesia-haeun", VOICE_KEYS, False, CARTESIA_VOICE_KEYS, False
            ),
            "ffmpeg_missing",
        )
        self.assertEqual(
            readiness.cartesia_readiness_error_code_for_voice(
                "cartesia-haeun", VOICE_KEYS, True, CARTESIA_VOICE_KEYS, False
            ),
            "not_configured",
        )
        self.assertIsNone(
            readiness.cartesia_readiness_error_code_for_voice(
                "edge-female", VOICE_KEYS, False, CARTESIA_VOICE_KEYS, False
            )
        )


if __name__ == "__main__":
    unittest.main()
