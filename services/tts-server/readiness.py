from __future__ import annotations


def build_readiness_payload(
    supported_voice_keys: tuple[str, ...], ffmpeg_available: bool
) -> dict[str, object]:
    local_status = "ready" if ffmpeg_available else "error"
    payload: dict[str, object] = {
        "status": "ready" if ffmpeg_available else "degraded",
        "supported_voice_keys": list(supported_voice_keys),
        "edge": {
            "status": local_status,
            "requires_network": True,
            "voices": [
                voice for voice in supported_voice_keys if voice.startswith("edge-")
            ],
        },
        "gtts": {
            "status": local_status,
            "requires_network": True,
            "voices": [
                voice for voice in supported_voice_keys if voice.startswith("gtts-")
            ],
        },
        "ffmpeg": {"status": "ready" if ffmpeg_available else "missing"},
    }
    if not ffmpeg_available:
        payload["error"] = "ffmpeg is required for WAV transcoding"
    return payload


def readiness_status_code_for_voice(
    voice_key: str, supported_voice_keys: tuple[str, ...], ffmpeg_available: bool
) -> int:
    if voice_key and voice_key not in supported_voice_keys:
        return 400
    if not ffmpeg_available:
        return 503
    return 200
