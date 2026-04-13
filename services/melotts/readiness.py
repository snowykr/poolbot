from __future__ import annotations


def build_readiness_payload(melo_status: dict[str, str]) -> dict[str, object]:
    status = "ready"
    if melo_status.get("status") != "ready":
        status = "degraded"

    return {
        "status": status,
        "edge": {"status": "ready", "requires_network": True},
        "melo": melo_status,
    }


def readiness_status_code_for_voice(
    voice_key: str, melo_voice_key: str, melo_status: dict[str, str]
) -> int:
    if voice_key == melo_voice_key and melo_status.get("status") != "ready":
        return 503
    return 200
