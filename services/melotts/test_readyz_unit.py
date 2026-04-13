from __future__ import annotations

import unittest
from importlib import import_module

try:
    readiness_module = import_module("services.melotts.readiness")
except ModuleNotFoundError:
    readiness_module = import_module("readiness")
MELO_VOICE_KEY = "melo-female"
build_readiness_payload = readiness_module.build_readiness_payload
readiness_status_code_for_voice = readiness_module.readiness_status_code_for_voice


class ReadyzSemanticsTest(unittest.TestCase):
    def test_build_readiness_payload_reports_ready_when_melo_ready(self) -> None:
        payload = build_readiness_payload({"status": "ready"})

        self.assertEqual("ready", payload["status"])
        self.assertEqual({"status": "ready", "requires_network": True}, payload["edge"])
        self.assertEqual({"status": "ready"}, payload["melo"])

    def test_build_readiness_payload_reports_degraded_when_melo_loading(self) -> None:
        payload = build_readiness_payload({"status": "loading"})

        self.assertEqual("degraded", payload["status"])
        self.assertEqual({"status": "loading"}, payload["melo"])

    def test_build_readiness_payload_reports_degraded_when_melo_failed(self) -> None:
        payload = build_readiness_payload({"status": "error", "error": "boom"})

        self.assertEqual("degraded", payload["status"])
        self.assertEqual({"status": "error", "error": "boom"}, payload["melo"])

    def test_readiness_status_is_voice_specific(self) -> None:
        loading = {"status": "loading"}

        self.assertEqual(
            200, readiness_status_code_for_voice("", MELO_VOICE_KEY, loading)
        )
        self.assertEqual(
            200, readiness_status_code_for_voice("edge-female", MELO_VOICE_KEY, loading)
        )
        self.assertEqual(
            200, readiness_status_code_for_voice("edge-male", MELO_VOICE_KEY, loading)
        )
        self.assertEqual(
            503,
            readiness_status_code_for_voice(MELO_VOICE_KEY, MELO_VOICE_KEY, loading),
        )

    def test_readiness_status_accepts_ready_melo(self) -> None:
        self.assertEqual(
            200,
            readiness_status_code_for_voice(
                MELO_VOICE_KEY, MELO_VOICE_KEY, {"status": "ready"}
            ),
        )


if __name__ == "__main__":
    unittest.main()
