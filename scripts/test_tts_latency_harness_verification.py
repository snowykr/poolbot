from __future__ import annotations

import io
import json
from contextlib import redirect_stdout
import sys
import tempfile
import unittest
from pathlib import Path
from typing import cast
from unittest import mock

import scripts.tts_latency_harness_verification as harness_verification


def write_json(path: Path, payload: dict[str, object]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    _ = path.write_text(json.dumps(payload) + "\n", encoding="utf-8")


class TTSLatencyHarnessVerificationTests(unittest.TestCase):
    def test_generate_only_help_mentions_harness_artifacts(self) -> None:
        stdout = io.StringIO()

        with (
            mock.patch.object(sys, "argv", ["tts_latency_harness_verification.py", "--help"]),
            redirect_stdout(stdout),
        ):
            with self.assertRaises(SystemExit):
                _ = harness_verification.parse_args()

        help_output = " ".join(stdout.getvalue().split())
        self.assertIn("warm/cold/backlog harness", help_output)

    def test_configured_outputs_do_not_include_stale_task5_artifact(self) -> None:
        output_paths = [
            *harness_verification.HARNESS_OUTPUTS.values(),
            harness_verification.SUMMARY_PATH,
            *(expectation["path"] for expectation in harness_verification.EXPECTED_GATE_OUTCOMES.values()),
        ]

        self.assertNotIn(
            "task-5-edge-streaming.json",
            {path.name for path in output_paths},
        )

    def test_verify_generated_artifact_accepts_requested_non_default_sample_count(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            artifact = Path(tmpdir) / "tts-latency-harness-warm.json"
            write_json(
                artifact,
                {
                    "mode": "warm",
                    "n": 5,
                    "fifo_preserved": True,
                    "stages": {"time_to_first_send_ms": {"p50": 10, "p95": 20}},
                },
            )

            payload = harness_verification.verify_generated_artifact("warm", artifact, 5)

        self.assertEqual(5, payload["n"])

    def test_main_bootstraps_current_track_and_gate_artifacts_from_empty_evidence_directory(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            evidence = root / ".sisyphus" / "evidence"
            harness_outputs = {
                "warm": evidence / "tts-latency-harness-warm.json",
                "cold": evidence / "tts-latency-harness-cold.json",
                "backlog": evidence / "tts-latency-harness-backlog.json",
            }
            expected_track = {
                "warm": evidence / "task-9-warm-candidate.json",
                "cold": evidence / "task-9-cold-candidate.json",
                "backlog": evidence / "task-10-backlog-candidate.json",
            }
            expected_gate = {
                7: evidence / "task-7-join-gate.json",
                8: evidence / "task-8-opus-gate.json",
                9: evidence / "task-9-stream-gate.json",
                10: evidence / "task-10-prefetch-gate.json",
            }
            payloads: dict[str, harness_verification.JSONDict] = {
                "warm": {
                    "mode": "warm",
                    "n": 30,
                    "fifo_preserved": True,
                    "stages": {
                        "time_to_first_send_ms": {"p50": 10, "p95": 20},
                    },
                },
                "cold": {
                    "mode": "cold",
                    "n": 30,
                    "fifo_preserved": True,
                    "stages": {
                        "join_ms": {"p50": 80, "p95": 90},
                        "time_to_first_send_ms": {"p50": 100, "p95": 110},
                    },
                },
                "backlog": {
                    "mode": "backlog",
                    "n": 30,
                    "fifo_preserved": True,
                    "stages": {
                        "inter_job_gap_ms": {"p50": 40, "p95": 50},
                    },
                },
            }

            def fake_run_harness(mode: str, _samples: int, output_path: Path) -> None:
                write_json(output_path, payloads[mode])

            with (
                mock.patch.object(harness_verification, "REPO_ROOT", root),
                mock.patch.object(harness_verification, "HARNESS_OUTPUTS", harness_outputs),
                mock.patch.object(harness_verification, "EXPECTED_TRACK_ARTIFACTS", expected_track),
                mock.patch.object(
                    harness_verification,
                    "EXPECTED_GATE_OUTCOMES",
                    {
                        7: {
                            "path": expected_gate[7],
                            "decision": "skip",
                            "gate_mode": "join_materiality",
                        },
                        8: {
                            "path": expected_gate[8],
                            "decision": "implement",
                            "gate_mode": "latency_threshold",
                        },
                        9: {
                            "path": expected_gate[9],
                            "decision": "implement",
                            "gate_mode": "latency_threshold",
                        },
                        10: {
                            "path": expected_gate[10],
                            "decision": "skip",
                            "gate_mode": "streaming_supersedes_prefetch",
                        },
                    },
                ),
                mock.patch.object(harness_verification, "run_harness", side_effect=fake_run_harness),
                mock.patch.object(
                    harness_verification,
                    "parse_args",
                    return_value=mock.Mock(generate_only=False, samples=30),
                ),
            ):
                result = harness_verification.main()

            self.assertEqual(result, 0)
            summary = cast(
                dict[str, object],
                json.loads(
                    (evidence / "tts-latency-harness-verification.json").read_text(encoding="utf-8")
                ),
            )
            for path in expected_track.values():
                self.assertTrue(path.exists())
            for path in expected_gate.values():
                self.assertTrue(path.exists())

            track_alignment = cast(
                dict[str, dict[str, object]], summary["track_alignment"]
            )
            self.assertTrue(track_alignment["warm"]["bootstrapped_current_track"])
            self.assertFalse(track_alignment["warm"]["matches_existing_track"])
            task7_gate = cast(
                dict[str, object],
                json.loads(expected_gate[7].read_text(encoding="utf-8")),
            )
            self.assertEqual(task7_gate["decision"], "skip")
            thresholds = cast(dict[str, dict[str, object]], task7_gate["thresholds"])
            self.assertEqual(thresholds["cold"]["join_threshold_ms"], 250.0)
            self.assertEqual(thresholds["cold"]["join_share_threshold_pct"], 20.0)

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
                mock.patch.object(harness_verification, "REPO_ROOT", root),
                mock.patch.object(
                    harness_verification,
                    "EXPECTED_GATE_OUTCOMES",
                    cast(dict[int, harness_verification.GateExpectation], patched_expectations),
                ),
            ):
                verified = cast(
                    dict[str, dict[str, object]], harness_verification.verify_gate_artifacts()
                )

            self.assertEqual(verified["task_7"]["decision"], "skip")
            self.assertEqual(verified["task_8"]["decision"], "implement")
            self.assertEqual(verified["task_9"]["decision"], "implement")
            self.assertEqual(
                verified["task_10"]["gate_mode"], "streaming_supersedes_prefetch"
            )

    def test_ensure_gate_artifacts_overwrites_stale_existing_gate_payloads(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            evidence = root / ".sisyphus" / "evidence"
            expected_track = {
                "warm": evidence / "task-9-warm-candidate.json",
                "cold": evidence / "task-9-cold-candidate.json",
                "backlog": evidence / "task-10-backlog-candidate.json",
            }
            expected_gate = {
                7: evidence / "task-7-join-gate.json",
                8: evidence / "task-8-opus-gate.json",
                9: evidence / "task-9-stream-gate.json",
                10: evidence / "task-10-prefetch-gate.json",
            }

            write_json(
                expected_track["warm"],
                {
                    "mode": "warm",
                    "n": 30,
                    "queue_depth": 1,
                    "fifo_preserved": True,
                    "stages": {"time_to_first_send_ms": {"p50": 45, "p95": 48}},
                },
            )
            write_json(
                expected_track["cold"],
                {
                    "mode": "cold",
                    "n": 30,
                    "queue_depth": 1,
                    "fifo_preserved": True,
                    "stages": {
                        "join_ms": {"p50": 20, "p95": 23},
                        "time_to_first_send_ms": {"p50": 76, "p95": 79},
                    },
                },
            )
            write_json(
                expected_track["backlog"],
                {
                    "mode": "backlog",
                    "n": 30,
                    "queue_depth": 2,
                    "fifo_preserved": True,
                    "stages": {"inter_job_gap_ms": {"p50": 15, "p95": 18}},
                },
            )
            write_json(
                expected_gate[8],
                {
                    "decision": "implement",
                    "gate_mode": "latency_threshold",
                    "reason": "stale",
                    "thresholds": {
                        "warm": {"min_improvement_pct": 999.0},
                        "cold": {"min_improvement_pct": 999.0},
                    },
                },
            )

            with (
                mock.patch.object(harness_verification, "REPO_ROOT", root),
                mock.patch.object(harness_verification, "EXPECTED_TRACK_ARTIFACTS", expected_track),
                mock.patch.object(
                    harness_verification,
                    "EXPECTED_GATE_OUTCOMES",
                    {
                        7: {
                            "path": expected_gate[7],
                            "decision": "skip",
                            "gate_mode": "join_materiality",
                        },
                        8: {
                            "path": expected_gate[8],
                            "decision": "implement",
                            "gate_mode": "latency_threshold",
                        },
                        9: {
                            "path": expected_gate[9],
                            "decision": "implement",
                            "gate_mode": "latency_threshold",
                        },
                        10: {
                            "path": expected_gate[10],
                            "decision": "skip",
                            "gate_mode": "streaming_supersedes_prefetch",
                        },
                    },
                ),
            ):
                harness_verification.ensure_gate_artifacts()

            refreshed = cast(
                dict[str, object],
                json.loads(expected_gate[8].read_text(encoding="utf-8")),
            )
            self.assertEqual(refreshed["reason"], "thresholds_missed")
            thresholds = cast(dict[str, dict[str, object]], refreshed["thresholds"])
            self.assertEqual(thresholds["warm"]["min_improvement_pct"], 25.0)
            self.assertEqual(thresholds["cold"]["min_improvement_pct"], 15.0)

    def test_reconcile_current_track_artifacts_requires_generated_artifacts_to_match_existing_track(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            evidence = root / ".sisyphus" / "evidence"
            generated_outputs = {
                "warm": evidence / "tts-latency-harness-warm.json",
                "cold": evidence / "tts-latency-harness-cold.json",
                "backlog": evidence / "tts-latency-harness-backlog.json",
            }
            expected_track = {
                "warm": evidence / "task-9-warm-candidate.json",
                "cold": evidence / "task-9-cold-candidate.json",
                "backlog": evidence / "task-10-backlog-candidate.json",
            }
            payloads: dict[str, harness_verification.JSONDict] = {
                "warm": {"mode": "warm", "n": 30, "fifo_preserved": True},
                "cold": {"mode": "cold", "n": 30, "fifo_preserved": True},
                "backlog": {"mode": "backlog", "n": 30, "fifo_preserved": True},
            }
            for mode, payload in payloads.items():
                write_json(expected_track[mode], payload)

            with (
                mock.patch.object(harness_verification, "REPO_ROOT", root),
                mock.patch.object(harness_verification, "HARNESS_OUTPUTS", generated_outputs),
                mock.patch.object(harness_verification, "EXPECTED_TRACK_ARTIFACTS", expected_track),
            ):
                alignment = cast(
                    dict[str, dict[str, object]],
                    harness_verification.reconcile_current_track_artifacts(payloads),
                )

            self.assertTrue(alignment["warm"]["matches_existing_track"])
            self.assertFalse(alignment["warm"]["bootstrapped_current_track"])
            self.assertTrue(alignment["cold"]["matches_existing_track"])
            self.assertFalse(alignment["cold"]["bootstrapped_current_track"])
            self.assertTrue(alignment["backlog"]["matches_existing_track"])
            self.assertFalse(alignment["backlog"]["bootstrapped_current_track"])

if __name__ == "__main__":
	_ = unittest.main()
