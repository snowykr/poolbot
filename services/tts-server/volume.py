from __future__ import annotations

import io
import math
import wave
from typing import Final

DEFAULT_GTTS_VOLUME_GAIN: Final = 2.7
MIN_PCM16: Final = -32768
MAX_PCM16: Final = 32767


def resolve_gtts_volume_gain(raw_value: str | None) -> float:
    if raw_value is None:
        return DEFAULT_GTTS_VOLUME_GAIN

    value_text = raw_value.strip()
    if value_text == "":
        return DEFAULT_GTTS_VOLUME_GAIN

    try:
        parsed = float(value_text)
    except ValueError:
        return DEFAULT_GTTS_VOLUME_GAIN

    if not math.isfinite(parsed) or parsed <= 0:
        return DEFAULT_GTTS_VOLUME_GAIN
    return parsed


def clamp_pcm16(sample: int) -> int:
    return min(max(sample, MIN_PCM16), MAX_PCM16)


def apply_pcm_gain(wav_audio: bytes, gain: float) -> bytes:
    if gain == 1.0:
        return wav_audio
    if not math.isfinite(gain) or gain <= 0:
        raise ValueError("gain must be a positive finite number")

    with wave.open(io.BytesIO(wav_audio), "rb") as wav_file:
        nchannels = wav_file.getnchannels()
        sampwidth = wav_file.getsampwidth()
        framerate = wav_file.getframerate()
        nframes = wav_file.getnframes()
        payload = wav_file.readframes(nframes)

    if sampwidth != 2:
        raise ValueError("only 16-bit PCM WAV audio is supported")

    gained = bytearray()
    for offset in range(0, len(payload), sampwidth):
        sample = int.from_bytes(
            payload[offset : offset + sampwidth], "little", signed=True
        )
        gained_sample = clamp_pcm16(round(sample * gain))
        gained.extend(gained_sample.to_bytes(sampwidth, "little", signed=True))

    output = io.BytesIO()
    with wave.open(output, "wb") as wav_file:
        wav_file.setnchannels(nchannels)
        wav_file.setsampwidth(sampwidth)
        wav_file.setframerate(framerate)
        wav_file.writeframes(bytes(gained))
    return output.getvalue()
