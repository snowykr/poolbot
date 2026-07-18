from __future__ import annotations

FFMPEG_REQUIRED_ERROR = "ffmpeg is required for audio transcoding"
CARTESIA_VOICE_KEY_PREFIX = "cartesia-"


STREAMING_VOICE_MODES = {
    "gtts-ko": "chunked_complete_ogg",
}


def build_readiness_payload(
    supported_voice_keys: tuple[str, ...],
    ffmpeg_available: bool,
    cartesia_voice_keys: tuple[str, ...],
    cartesia_configured: bool,
    cartesia_ready: bool | None = None,
) -> dict[str, object]:
    local_status = "ready" if ffmpeg_available else "error"
    if cartesia_ready is None:
        cartesia_ready = cartesia_configured
    streaming_voice_modes = {
        voice: STREAMING_VOICE_MODES[voice]
        for voice in supported_voice_keys
        if voice in STREAMING_VOICE_MODES
    }
    cartesia_status = (
        "ready" if cartesia_ready
        else "unavailable" if cartesia_configured
        else "not_configured"
    )
    payload: dict[str, object] = {
        "status": "ready" if ffmpeg_available else "degraded",
        "supported_voice_keys": list(supported_voice_keys),
        "edge": {
            "status": local_status,
            "requires_network": True,
            "voices": [voice for voice in supported_voice_keys if voice.startswith("edge-")],
        },
        "gtts": {
            "status": local_status,
            "requires_network": True,
            "voices": [voice for voice in supported_voice_keys if voice.startswith("gtts-")],
        },
        "cartesia": {
            "status": cartesia_status,
            "configured": cartesia_configured,
            "requires_network": True,
            "voices": list(cartesia_voice_keys),
        },
        "streaming": {"status": local_status, "voice_modes": streaming_voice_modes},
        "ffmpeg": {"status": "ready" if ffmpeg_available else "missing"},
    }
    if not ffmpeg_available:
        payload["error"] = FFMPEG_REQUIRED_ERROR
    return payload


def cartesia_readiness_error_code_for_voice(
    voice_key: str,
    supported_voice_keys: tuple[str, ...],
    ffmpeg_available: bool,
    cartesia_voice_keys: tuple[str, ...],
    cartesia_configured: bool,
    cartesia_ready: bool | None = None,
    cartesia_error_code: str | None = None,
) -> str | None:
    if cartesia_ready is None:
        cartesia_ready = cartesia_configured
    if not voice_key.startswith(CARTESIA_VOICE_KEY_PREFIX):
        return None
    if voice_key not in supported_voice_keys:
        return "unsupported_voice"
    if not ffmpeg_available:
        return "ffmpeg_missing"
    if voice_key in cartesia_voice_keys and not cartesia_configured:
        return "not_configured"
    if voice_key in cartesia_voice_keys and not cartesia_ready:
        return cartesia_error_code or "provider_unavailable"
    return None


def readiness_status_code_for_voice(
    voice_key: str,
    supported_voice_keys: tuple[str, ...],
    ffmpeg_available: bool,
    cartesia_voice_keys: tuple[str, ...],
    cartesia_configured: bool,
    cartesia_ready: bool | None = None,
) -> int:
    if cartesia_ready is None:
        cartesia_ready = cartesia_configured
    if voice_key and voice_key not in supported_voice_keys:
        return 400
    if not ffmpeg_available:
        return 503
    if voice_key in cartesia_voice_keys and not cartesia_configured:
        return 503
    if voice_key in cartesia_voice_keys and not cartesia_ready:
        return 503
    return 200
