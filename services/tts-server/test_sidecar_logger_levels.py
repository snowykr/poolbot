from __future__ import annotations

import json
import os
import subprocess
import sys
import unittest
from pathlib import Path

SIDECAR_DIR = str(Path(__file__).resolve().parent)

REPORT_LOGGER_LEVELS = """
import json
import logging

import app

print(json.dumps({
    "root": logging.getLogger().getEffectiveLevel(),
    "sidecar": app.logger.getEffectiveLevel(),
    "gtts": logging.getLogger("gtts.tts").getEffectiveLevel(),
    "httpx": logging.getLogger("httpx").getEffectiveLevel(),
    "edge_tts": logging.getLogger("edge_tts").getEffectiveLevel(),
}))
"""


def logger_levels_for(log_level: str) -> dict[str, int]:
    env = os.environ.copy()
    env["PYTHONPATH"] = SIDECAR_DIR
    env["LOG_LEVEL"] = log_level
    completed = subprocess.run(
        [sys.executable, "-c", REPORT_LOGGER_LEVELS],
        cwd=SIDECAR_DIR,
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    return json.loads(completed.stdout.strip().splitlines()[-1])


class SidecarLoggerLevelsTest(unittest.TestCase):
    def test_configured_level_applies_only_to_the_sidecar_logger(self) -> None:
        for log_level, sidecar_level in (("debug", 10), ("info", 20), ("error", 40)):
            with self.subTest(log_level=log_level):
                levels = logger_levels_for(log_level)

                self.assertEqual(sidecar_level, levels.pop("sidecar"))
                self.assertEqual(
                    {"root": 30, "gtts": 30, "httpx": 30, "edge_tts": 30}, levels
                )


if __name__ == "__main__":
    unittest.main()
