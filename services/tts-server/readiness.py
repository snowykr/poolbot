from __future__ import annotations

FFMPEG_REQUIRED_ERROR = "ffmpeg is required for audio transcoding"


def build_readiness_payload(
    supported_voice_keys: tuple[str, ...], ffmpeg_available: bool
) -> dict[str, object]:
    local_status = "ready" if ffmpeg_available else "error"
    streaming_voice_modes = {
        voice: (
            "chunked_complete_ogg" if voice == "gtts-ko" else "progressive_ogg"
        )
        for voice in supported_voice_keys
        if voice == "gtts-ko" or voice.startswith("edge-")
    }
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
        "streaming": {
            "status": local_status,
            "voice_modes": streaming_voice_modes,
        },
        "ffmpeg": {"status": "ready" if ffmpeg_available else "missing"},
    }
    if not ffmpeg_available:
        payload["error"] = FFMPEG_REQUIRED_ERROR
    return payload


def readiness_status_code_for_voice(
    voice_key: str, supported_voice_keys: tuple[str, ...], ffmpeg_available: bool
) -> int:
    if voice_key and voice_key not in supported_voice_keys:
        return 400
    if not ffmpeg_available:
        return 503
    return 200
