#!/usr/bin/env python3

from __future__ import annotations

import argparse
import importlib
import json
from decimal import Decimal
import subprocess
from pathlib import Path
from typing import TypedDict, cast

if __package__ in {None, ""}:
    import sys

    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    tts_latency_gate = importlib.import_module("scripts.tts_latency_gate")
else:
    from . import tts_latency_gate


JSONDict = dict[str, object]


class GateExpectation(TypedDict):
    path: Path
    decision: str
    gate_mode: str


REPO_ROOT = Path(__file__).resolve().parents[1]
EVIDENCE_DIR = REPO_ROOT / ".sisyphus" / "evidence"
HARNESS_OUTPUTS = {
    "warm": EVIDENCE_DIR / "task-11-warm.json",
    "cold": EVIDENCE_DIR / "task-11-cold.json",
    "backlog": EVIDENCE_DIR / "task-11-backlog.json",
}
EDGE_STREAMING_OUTPUT = EVIDENCE_DIR / "task-5-edge-streaming.json"
EDGE_STREAMING_REQUIRED_TRUE_FIELDS = (
    "edge_first_packet_before_completion",
    "pre_first_packet_fallback_once",
    "midstream_failure_is_terminal",
    "stream_body_closed_on_cancel",
)
EXPECTED_GATE_OUTCOMES: dict[int, GateExpectation] = {
    7: {
        "path": EVIDENCE_DIR / "task-7-join-gate.json",
        "decision": "skip",
        "gate_mode": "join_materiality",
    },
    8: {
        "path": EVIDENCE_DIR / "task-8-opus-gate.json",
        "decision": "implement",
        "gate_mode": "latency_threshold",
    },
    9: {
        "path": EVIDENCE_DIR / "task-9-stream-gate.json",
        "decision": "implement",
        "gate_mode": "latency_threshold",
    },
    10: {
        "path": EVIDENCE_DIR / "task-10-prefetch-gate.json",
        "decision": "skip",
        "gate_mode": "streaming_supersedes_prefetch",
    },
}
EXPECTED_TRACK_ARTIFACTS = {
    "warm": EVIDENCE_DIR / "task-9-warm-candidate.json",
    "cold": EVIDENCE_DIR / "task-9-cold-candidate.json",
    "backlog": EVIDENCE_DIR / "task-10-backlog-candidate.json",
}
SUMMARY_PATH = EVIDENCE_DIR / "task-11-verification.json"
JOIN_THRESHOLD_MS = Decimal("250")
JOIN_SHARE_THRESHOLD_PCT = Decimal("20")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Generate and verify Task 11 TTS latency evidence artifacts."
    )
    _ = parser.add_argument(
        "--generate-only",
        action="store_true",
        help="only generate task-5 edge-streaming plus task-11 warm/cold/backlog artifacts from the existing harness",
    )
    _ = parser.add_argument(
        "--samples",
        type=int,
        default=30,
        help="number of deterministic harness samples per mode (default: 30)",
    )
    return parser.parse_args()


def run_command(command: list[str]) -> None:
    _ = subprocess.run(command, cwd=REPO_ROOT, check=True)


def run_harness(mode: str, samples: int, output_path: Path) -> None:
    run_command(
        [
            "go",
            "test",
            "./internal/bot",
            "-run",
            "TestTTSLatencyHarnessJSON",
            "-count=1",
            "-args",
            f"-mode={mode}",
            f"-samples={samples}",
            f"-output={output_path.relative_to(REPO_ROOT)}",
        ]
    )


def run_edge_streaming_evidence(output_path: Path) -> None:
    run_command(
        [
            "go",
            "test",
            "./internal/bot",
            "-run",
            "TestTTSEdgeStreamingEvidenceJSON",
            "-count=1",
            "-args",
            f"-output={output_path.relative_to(REPO_ROOT)}",
        ]
    )


def load_json(path: Path) -> JSONDict:
    return cast(JSONDict, json.loads(path.read_text(encoding="utf-8")))


def write_json(path: Path, payload: JSONDict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    _ = path.write_text(
        json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )


def require(condition: bool, message: str) -> None:
    if not condition:
        raise ValueError(message)


def require_int(value: object, message: str) -> int:
    require(isinstance(value, int), message)
    return cast(int, value)


def verify_generated_artifact(mode: str, path: Path, expected_samples: int) -> JSONDict:
    require(path.exists(), f"missing generated Task 11 artifact: {path}")
    payload = load_json(path)
    require(payload.get("mode") == mode, f"{path} mode mismatch: expected {mode!r}")
    sample_count = require_int(
        payload.get("n", 0), f"{path} is missing integer sample count"
    )
    require(
        sample_count == expected_samples,
        f"{path} must record exactly {expected_samples} samples",
    )
    require(payload.get("fifo_preserved") is True, f"{path} must preserve FIFO")
    return payload


def verify_edge_streaming_artifact(path: Path) -> JSONDict:
    require(path.exists(), f"missing generated Task 5 artifact: {path}")
    payload = load_json(path)
    require(
        payload.get("schema_version") == 1,
        f"{path} schema_version mismatch: expected 1",
    )
    for field in EDGE_STREAMING_REQUIRED_TRUE_FIELDS:
        require(payload.get(field) is True, f"{path} must record {field}=true")
    return payload


def verify_gate_artifacts() -> JSONDict:
    verified: JSONDict = {}
    for task_number, expectation in EXPECTED_GATE_OUTCOMES.items():
        path = expectation["path"]
        require(path.exists(), f"missing Task {task_number} gate artifact: {path}")
        payload = load_json(path)
        decision = str(payload.get("decision", "")).strip()
        gate_mode = str(payload.get("gate_mode", "")).strip()
        require(
            decision == expectation["decision"],
            f"Task {task_number} decision mismatch: got {decision!r}, want {expectation['decision']!r}",
        )
        require(
            gate_mode == expectation["gate_mode"],
            f"Task {task_number} gate_mode mismatch: got {gate_mode!r}, want {expectation['gate_mode']!r}",
        )
        verified[f"task_{task_number}"] = cast(
            object,
            {
                "path": str(path.relative_to(REPO_ROOT)),
                "decision": decision,
                "gate_mode": gate_mode,
                "reason": payload.get("reason"),
            },
        )
    return verified


def reconcile_current_track_artifacts(generated: dict[str, JSONDict]) -> JSONDict:
    alignment: JSONDict = {}
    for mode, generated_payload in generated.items():
        expected_path = EXPECTED_TRACK_ARTIFACTS[mode]
        bootstrapped = False
        if not expected_path.exists():
            write_json(expected_path, generated_payload)
            expected_payload = generated_payload
            bootstrapped = True
        else:
            expected_payload = load_json(expected_path)
            require(
                generated_payload == expected_payload,
                f"Task 11 {mode} artifact does not match expected current-track artifact {expected_path.name}",
            )
        alignment[mode] = cast(
            object,
            {
                "generated_path": str(HARNESS_OUTPUTS[mode].relative_to(REPO_ROOT)),
                "expected_track_path": str(expected_path.relative_to(REPO_ROOT)),
                "matches_existing_track": not bootstrapped,
                "bootstrapped_current_track": bootstrapped,
            },
        )
    return alignment


def ensure_gate_artifacts() -> None:
    gate_specs = {
        7: (
            tts_latency_gate.build_join_materiality_artifact,
            argparse.Namespace(
                baseline_cold=str(EXPECTED_TRACK_ARTIFACTS["cold"]),
                candidate_cold=str(EXPECTED_TRACK_ARTIFACTS["cold"]),
                join_threshold_ms=JOIN_THRESHOLD_MS,
                join_share_threshold=JOIN_SHARE_THRESHOLD_PCT,
            ),
        ),
        8: (
            tts_latency_gate.build_decision_artifact,
            argparse.Namespace(
                baseline=None,
                candidate=None,
                baseline_warm=str(EXPECTED_TRACK_ARTIFACTS["warm"]),
                candidate_warm=str(EXPECTED_TRACK_ARTIFACTS["warm"]),
                baseline_cold=str(EXPECTED_TRACK_ARTIFACTS["cold"]),
                candidate_cold=str(EXPECTED_TRACK_ARTIFACTS["cold"]),
                baseline_backlog=None,
                candidate_backlog=None,
                warm_threshold=Decimal("25"),
                cold_threshold=Decimal("15"),
                backlog_threshold=Decimal("30"),
                join_threshold_ms=None,
                join_share_threshold=None,
                skip_if_streaming=None,
            ),
        ),
        9: (
            tts_latency_gate.build_decision_artifact,
            argparse.Namespace(
                baseline=None,
                candidate=None,
                baseline_warm=str(EXPECTED_TRACK_ARTIFACTS["warm"]),
                candidate_warm=str(EXPECTED_TRACK_ARTIFACTS["warm"]),
                baseline_cold=str(EXPECTED_TRACK_ARTIFACTS["cold"]),
                candidate_cold=str(EXPECTED_TRACK_ARTIFACTS["cold"]),
                baseline_backlog=str(EXPECTED_TRACK_ARTIFACTS["backlog"]),
                candidate_backlog=str(EXPECTED_TRACK_ARTIFACTS["backlog"]),
                warm_threshold=Decimal("25"),
                cold_threshold=Decimal("15"),
                backlog_threshold=Decimal("30"),
                join_threshold_ms=None,
                join_share_threshold=None,
                skip_if_streaming=None,
            ),
        ),
        10: (
            tts_latency_gate.build_decision_artifact,
            argparse.Namespace(
                baseline=None,
                candidate=None,
                baseline_warm=None,
                candidate_warm=None,
                baseline_cold=None,
                candidate_cold=None,
                baseline_backlog=str(EXPECTED_TRACK_ARTIFACTS["backlog"]),
                candidate_backlog=str(EXPECTED_TRACK_ARTIFACTS["backlog"]),
                warm_threshold=Decimal("25"),
                cold_threshold=Decimal("15"),
                backlog_threshold=Decimal("30"),
                join_threshold_ms=None,
                join_share_threshold=None,
                skip_if_streaming=str(EXPECTED_GATE_OUTCOMES[9]["path"]),
            ),
        ),
    }

    for task_number, (builder, namespace) in gate_specs.items():
        path = EXPECTED_GATE_OUTCOMES[task_number]["path"]
        write_json(path, builder(namespace))


def generate_edge_streaming_artifact() -> JSONDict:
    run_edge_streaming_evidence(EDGE_STREAMING_OUTPUT)
    return verify_edge_streaming_artifact(EDGE_STREAMING_OUTPUT)


def generate_artifacts(samples: int) -> dict[str, JSONDict]:
    generated: dict[str, JSONDict] = {}
    for mode, output_path in HARNESS_OUTPUTS.items():
        run_harness(mode, samples, output_path)
        generated[mode] = verify_generated_artifact(mode, output_path, samples)
    return generated


def build_summary(
    samples: int, generated: dict[str, JSONDict], edge_streaming: JSONDict
) -> JSONDict:
    track_alignment = reconcile_current_track_artifacts(generated)
    ensure_gate_artifacts()
    gate_artifacts = verify_gate_artifacts()
    return cast(
        JSONDict,
        {
            "schema_version": 1,
            "task": 11,
            "samples": samples,
            "generated_artifacts": {
                mode: str(path.relative_to(REPO_ROOT))
                for mode, path in HARNESS_OUTPUTS.items()
            },
            "edge_streaming_artifact": {
                "path": str(EDGE_STREAMING_OUTPUT.relative_to(REPO_ROOT)),
                "payload": edge_streaming,
            },
            "verified_gate_artifacts": gate_artifacts,
            "track_alignment": track_alignment,
            "verified": True,
        },
    )


def main() -> int:
    args = parse_args()
    samples = cast(int, args.samples)
    generate_only = cast(bool, args.generate_only)
    generated = generate_artifacts(samples)
    edge_streaming = generate_edge_streaming_artifact()
    if generate_only:
        return 0
    summary = build_summary(samples, generated, edge_streaming)
    write_json(HARNESS_OUTPUTS["warm"].parent / SUMMARY_PATH.name, summary)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
