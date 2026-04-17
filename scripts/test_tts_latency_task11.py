from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from typing import cast
from unittest import mock

import scripts.tts_latency_task11 as task11


def write_json(path: Path, payload: dict[str, object]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    _ = path.write_text(json.dumps(payload) + "\n", encoding="utf-8")


class Task11LatencyVerificationTests(unittest.TestCase):
    def test_verify_gate_artifacts_accepts_expected_current_repo_outcomes(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            evidence = root / ".sisyphus" / "evidence"
            expectations = {
                7: ("task-7-join-gate.json", "skip", "join_materiality"),
                8: ("task-8-opus-gate.json", "implement", "latency_threshold"),
                9: ("task-9-stream-gate.json", "implement", "latency_threshold"),
                10: (
                    "task-10-prefetch-gate.json",
                    "skip",
                    "streaming_supersedes_prefetch",
                ),
            }
            patched_expectations = {}
            for task_number, (filename, decision, gate_mode) in expectations.items():
                path = evidence / filename
                write_json(
                    path, {"decision": decision, "gate_mode": gate_mode, "reason": "ok"}
                )
                patched_expectations[task_number] = {
                    "path": path,
                    "decision": decision,
                    "gate_mode": gate_mode,
                }

            with (
                mock.patch.object(task11, "REPO_ROOT", root),
                mock.patch.object(
                    task11,
                    "EXPECTED_GATE_OUTCOMES",
                    cast(dict[int, task11.GateExpectation], patched_expectations),
                ),
            ):
                verified = cast(
                    dict[str, dict[str, object]], task11.verify_gate_artifacts()
                )

            self.assertEqual(verified["task_7"]["decision"], "skip")
            self.assertEqual(verified["task_8"]["decision"], "implement")
            self.assertEqual(verified["task_9"]["decision"], "implement")
            self.assertEqual(
                verified["task_10"]["gate_mode"], "streaming_supersedes_prefetch"
            )

    def test_verify_track_alignment_requires_generated_artifacts_to_match_current_track(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            evidence = root / ".sisyphus" / "evidence"
            generated_outputs = {
                "warm": evidence / "task-11-warm.json",
                "cold": evidence / "task-11-cold.json",
                "backlog": evidence / "task-11-backlog.json",
            }
            expected_track = {
                "warm": evidence / "task-9-warm-candidate.json",
                "cold": evidence / "task-9-cold-candidate.json",
                "backlog": evidence / "task-10-backlog-candidate.json",
            }
            payloads: dict[str, task11.JSONDict] = {
                "warm": {"mode": "warm", "n": 30, "fifo_preserved": True},
                "cold": {"mode": "cold", "n": 30, "fifo_preserved": True},
                "backlog": {"mode": "backlog", "n": 30, "fifo_preserved": True},
            }
            for mode, payload in payloads.items():
                write_json(expected_track[mode], payload)

            with (
                mock.patch.object(task11, "REPO_ROOT", root),
                mock.patch.object(task11, "HARNESS_OUTPUTS", generated_outputs),
                mock.patch.object(task11, "EXPECTED_TRACK_ARTIFACTS", expected_track),
            ):
                alignment = cast(
                    dict[str, dict[str, object]],
                    task11.verify_track_alignment(payloads),
                )

            self.assertTrue(alignment["warm"]["matches_expected_track"])
            self.assertTrue(alignment["cold"]["matches_expected_track"])
            self.assertTrue(alignment["backlog"]["matches_expected_track"])


if __name__ == "__main__":
    _ = unittest.main()
