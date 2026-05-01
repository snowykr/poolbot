#!/usr/bin/env python3

from __future__ import annotations

import argparse
import json
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from typing import Any


DEFAULT_THRESHOLDS = {
    "warm": Decimal("25"),
    "cold": Decimal("15"),
    "backlog": Decimal("30"),
}

MODE_METRICS = {
    "warm": "time_to_first_send_ms",
    "cold": "time_to_first_send_ms",
    "backlog": "inter_job_gap_ms",
}

PERCENTILES = ("p50", "p95")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Compare TTS latency baseline/candidate JSON artifacts and emit a deterministic gate decision."
    )
    parser.add_argument("--baseline", help="baseline JSON artifact for a single mode")
    parser.add_argument("--candidate", help="candidate JSON artifact for a single mode")
    parser.add_argument("--baseline-warm", help="baseline JSON artifact for warm mode")
    parser.add_argument(
        "--candidate-warm", help="candidate JSON artifact for warm mode"
    )
    parser.add_argument("--baseline-cold", help="baseline JSON artifact for cold mode")
    parser.add_argument(
        "--candidate-cold", help="candidate JSON artifact for cold mode"
    )
    parser.add_argument(
        "--baseline-backlog", help="baseline JSON artifact for backlog mode"
    )
    parser.add_argument(
        "--candidate-backlog", help="candidate JSON artifact for backlog mode"
    )
    parser.add_argument(
        "--warm-threshold", type=Decimal, default=DEFAULT_THRESHOLDS["warm"]
    )
    parser.add_argument(
        "--cold-threshold", type=Decimal, default=DEFAULT_THRESHOLDS["cold"]
    )
    parser.add_argument(
        "--backlog-threshold", type=Decimal, default=DEFAULT_THRESHOLDS["backlog"]
    )
    parser.add_argument(
        "--join-threshold-ms",
        type=Decimal,
        help="join-materiality gate: minimum join_ms p95 to require implementation",
    )
    parser.add_argument(
        "--join-share-threshold",
        type=Decimal,
        help="join-materiality gate: minimum join share percentage to require implementation",
    )
    parser.add_argument(
        "--skip-if-streaming",
        help="prefetch gate short-circuit: skip if the referenced streaming gate artifact decided implement",
    )
    parser.add_argument("--output", required=True, help="path to write decision JSON")
    return parser.parse_args()


def load_json(path: str) -> dict[str, Any]:
    return json.loads(Path(path).read_text(encoding="utf-8"))


def quantize_decimal(value: Decimal) -> Decimal:
    return value.quantize(Decimal("0.001"), rounding=ROUND_HALF_UP)


def improvement_pct(baseline_value: Any, candidate_value: Any) -> Decimal:
    baseline_decimal = Decimal(str(baseline_value))
    candidate_decimal = Decimal(str(candidate_value))
    if baseline_decimal == 0:
        return Decimal("0") if candidate_decimal == 0 else Decimal("-100")
    return quantize_decimal(
        (baseline_decimal - candidate_decimal) / baseline_decimal * Decimal("100")
    )


def summarize_artifact(artifact: dict[str, Any], metric_name: str) -> dict[str, Any]:
    stages = artifact.get("stages", {})
    metric = stages.get(metric_name)
    if metric is None:
        raise ValueError(
            f"artifact for mode {artifact.get('mode')} is missing metric {metric_name}"
        )
    return {
        "mode": artifact.get("mode"),
        "n": artifact.get("n"),
        "queue_depth": artifact.get("queue_depth"),
        "fifo_preserved": artifact.get("fifo_preserved"),
        "metric": metric_name,
        "values": {key: metric[key] for key in PERCENTILES},
    }


def collect_mode_inputs(args: argparse.Namespace) -> dict[str, tuple[str, str]]:
    mode_inputs: dict[str, tuple[str, str]] = {}
    if args.baseline or args.candidate:
        if not args.baseline or not args.candidate:
            raise ValueError("--baseline and --candidate must be provided together")
        baseline_artifact = load_json(args.baseline)
        mode = str(baseline_artifact.get("mode", "")).strip()
        if mode not in MODE_METRICS:
            raise ValueError(
                f"single-artifact baseline mode must be one of {sorted(MODE_METRICS)}, got {mode!r}"
            )
        mode_inputs[mode] = (args.baseline, args.candidate)

    explicit_pairs = {
        "warm": (args.baseline_warm, args.candidate_warm),
        "cold": (args.baseline_cold, args.candidate_cold),
        "backlog": (args.baseline_backlog, args.candidate_backlog),
    }
    for mode, (baseline_path, candidate_path) in explicit_pairs.items():
        if baseline_path or candidate_path:
            if not baseline_path or not candidate_path:
                raise ValueError(
                    f"--baseline-{mode} and --candidate-{mode} must be provided together"
                )
            mode_inputs[mode] = (baseline_path, candidate_path)

    if not mode_inputs:
        raise ValueError(
            "provide either --baseline/--candidate or one or more explicit mode pairs"
        )
    return dict(sorted(mode_inputs.items()))


def validate_mode_artifact(mode: str, artifact: dict[str, Any]) -> None:
    artifact_mode = str(artifact.get("mode", "")).strip()
    if artifact_mode != mode:
        raise ValueError(
            f"artifact mode mismatch: expected {mode}, got {artifact_mode!r}"
        )


def build_decision_artifact(args: argparse.Namespace) -> dict[str, Any]:
    if args.join_threshold_ms is not None or args.join_share_threshold is not None:
        return build_join_materiality_artifact(args)

    thresholds = {
        "warm": args.warm_threshold,
        "cold": args.cold_threshold,
        "backlog": args.backlog_threshold,
    }
    mode_inputs = collect_mode_inputs(args)

    streaming_short_circuit = should_skip_prefetch_for_streaming(args.skip_if_streaming)

    baseline_summary: dict[str, Any] = {}
    candidate_summary: dict[str, Any] = {}
    delta_summary: dict[str, Any] = {}
    gate_results: dict[str, bool] = {}

    for mode, (baseline_path, candidate_path) in mode_inputs.items():
        metric_name = MODE_METRICS[mode]
        baseline_artifact = load_json(baseline_path)
        candidate_artifact = load_json(candidate_path)
        validate_mode_artifact(mode, baseline_artifact)
        validate_mode_artifact(mode, candidate_artifact)

        baseline_summary[mode] = summarize_artifact(baseline_artifact, metric_name)
        candidate_summary[mode] = summarize_artifact(candidate_artifact, metric_name)

        delta_summary[mode] = {
            metric_name: {
                percentile: float(
                    improvement_pct(
                        baseline_summary[mode]["values"][percentile],
                        candidate_summary[mode]["values"][percentile],
                    )
                )
                for percentile in PERCENTILES
            }
        }
        gate_results[mode] = all(
            Decimal(str(delta_summary[mode][metric_name][percentile]))
            >= thresholds[mode]
            for percentile in PERCENTILES
        )

    decision = "skip" if all(gate_results.values()) else "implement"
    gate_mode = "latency_threshold"
    reason = "thresholds_met" if decision == "skip" else "thresholds_missed"
    if streaming_short_circuit:
        decision = "skip"
        gate_mode = "streaming_supersedes_prefetch"
        reason = "streaming_gate_supersedes_prefetch"
    return {
        "decision": decision,
        "gate_mode": gate_mode,
        "reason": reason,
        "thresholds": {
            mode: {
                "metric": MODE_METRICS[mode],
                "min_improvement_pct": float(thresholds[mode]),
                "required_percentiles": list(PERCENTILES),
            }
            for mode in sorted(mode_inputs)
        },
        "baseline": baseline_summary,
        "candidate": candidate_summary,
        "delta_pct": delta_summary,
    }


def should_skip_prefetch_for_streaming(streaming_gate_path: str | None) -> bool:
    if not streaming_gate_path:
        return False
    artifact = load_json(streaming_gate_path)
    return str(artifact.get("decision", "")).strip() == "implement"


def summarize_metric(artifact: dict[str, Any], metric_name: str) -> dict[str, Any]:
    stages = artifact.get("stages", {})
    metric = stages.get(metric_name)
    if metric is None:
        raise ValueError(
            f"artifact for mode {artifact.get('mode')} is missing metric {metric_name}"
        )
    return {key: metric[key] for key in PERCENTILES}


def build_join_materiality_artifact(args: argparse.Namespace) -> dict[str, Any]:
    if args.join_threshold_ms is None or args.join_share_threshold is None:
        raise ValueError(
            "--join-threshold-ms and --join-share-threshold must be provided together"
        )
    if not args.baseline_cold or not args.candidate_cold:
        raise ValueError(
            "join-materiality gate requires --baseline-cold and --candidate-cold"
        )

    baseline_artifact = load_json(args.baseline_cold)
    candidate_artifact = load_json(args.candidate_cold)
    validate_mode_artifact("cold", baseline_artifact)
    validate_mode_artifact("cold", candidate_artifact)

    baseline_join_metric = summarize_metric(baseline_artifact, "join_ms")
    candidate_join_metric = summarize_metric(candidate_artifact, "join_ms")
    baseline_first_send_metric = summarize_metric(
        baseline_artifact, "time_to_first_send_ms"
    )
    candidate_first_send_metric = summarize_metric(
        candidate_artifact, "time_to_first_send_ms"
    )

    baseline_summary = {
        "cold": {
            "mode": "cold",
            "n": baseline_artifact.get("n"),
            "queue_depth": baseline_artifact.get("queue_depth"),
            "fifo_preserved": baseline_artifact.get("fifo_preserved"),
            "metrics": {
                "join_ms": baseline_join_metric,
                "time_to_first_send_ms": baseline_first_send_metric,
            },
        }
    }
    candidate_summary = {
        "cold": {
            "mode": "cold",
            "n": candidate_artifact.get("n"),
            "queue_depth": candidate_artifact.get("queue_depth"),
            "fifo_preserved": candidate_artifact.get("fifo_preserved"),
            "metrics": {
                "join_ms": candidate_join_metric,
                "time_to_first_send_ms": candidate_first_send_metric,
            },
        }
    }

    delta_summary = {
        "cold": {
            "join_ms": {
                percentile: float(
                    improvement_pct(
                        baseline_join_metric[percentile],
                        candidate_join_metric[percentile],
                    )
                )
                for percentile in PERCENTILES
            },
            "time_to_first_send_ms": {
                percentile: float(
                    improvement_pct(
                        baseline_first_send_metric[percentile],
                        candidate_first_send_metric[percentile],
                    )
                )
                for percentile in PERCENTILES
            },
        }
    }

    join_ms_p95 = Decimal(str(candidate_join_metric["p95"]))
    time_to_first_send_ms_p95 = Decimal(str(candidate_first_send_metric["p95"]))
    if time_to_first_send_ms_p95 == 0:
        join_share_pct = Decimal("0")
    else:
        join_share_pct = quantize_decimal(
            join_ms_p95 / time_to_first_send_ms_p95 * Decimal("100")
        )

    decision = (
        "skip"
        if join_ms_p95 < args.join_threshold_ms
        or join_share_pct < args.join_share_threshold
        else "implement"
    )
    return {
        "decision": decision,
        "gate_mode": "join_materiality",
        "reason": "join_not_material" if decision == "skip" else "join_material",
        "thresholds": {
            "cold": {
                "metric": "join_ms",
                "join_threshold_ms": float(args.join_threshold_ms),
                "join_share_threshold_pct": float(args.join_share_threshold),
                "required_percentiles": ["p95"],
            }
        },
        "baseline": baseline_summary,
        "candidate": candidate_summary,
        "delta_pct": delta_summary,
        "join_metrics": {
            "join_ms_p95": float(join_ms_p95),
            "time_to_first_send_ms_p95": float(time_to_first_send_ms_p95),
            "join_share_pct": float(join_share_pct),
        },
    }


def write_json(path: str, payload: dict[str, Any]) -> None:
    output_path = Path(path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(
        json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )


def main() -> int:
    args = parse_args()
    payload = build_decision_artifact(args)
    write_json(args.output, payload)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
