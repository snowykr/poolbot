from __future__ import annotations

import io
import unittest
import wave
from collections.abc import Callable
from importlib import import_module
from typing import Final

volume_module = import_module("volume")
DEFAULT_GTTS_VOLUME_GAIN: Final[float] = volume_module.DEFAULT_GTTS_VOLUME_GAIN
resolve_gtts_volume_gain: Callable[[str | None], float] = (
    volume_module.resolve_gtts_volume_gain
)
apply_pcm_gain: Callable[[bytes, float], bytes] = volume_module.apply_pcm_gain


class AppVolumeTest(unittest.TestCase):
    def build_wav(self, samples: list[int]) -> bytes:
        buffer = io.BytesIO()
        with wave.open(buffer, "wb") as wav_file:
            wav_file.setnchannels(1)
            wav_file.setsampwidth(2)
            wav_file.setframerate(24000)
            wav_file.writeframes(
                b"".join(
                    sample.to_bytes(2, "little", signed=True) for sample in samples
                )
            )
        return buffer.getvalue()

    def read_wav_samples(self, wav_audio: bytes) -> list[int]:
        with wave.open(io.BytesIO(wav_audio), "rb") as wav_file:
            payload = wav_file.readframes(wav_file.getnframes())
        return [
            int.from_bytes(payload[offset : offset + 2], "little", signed=True)
            for offset in range(0, len(payload), 2)
        ]

    def test_apply_pcm_gain_raises_rms_without_clipping(self) -> None:
        wav_audio = self.build_wav([1000, -1000, 29000, -29000])

        gained = apply_pcm_gain(wav_audio, 1.15)

        self.assertEqual(
            [1150, -1150, 32767, -32768], self.read_wav_samples(gained)
        )

    def test_resolve_gtts_volume_gain_uses_default_for_invalid_values(self) -> None:
        self.assertEqual(2.7, DEFAULT_GTTS_VOLUME_GAIN)
        self.assertEqual(
            DEFAULT_GTTS_VOLUME_GAIN,
            resolve_gtts_volume_gain("not-a-number"),
        )
        self.assertEqual(
            DEFAULT_GTTS_VOLUME_GAIN,
            resolve_gtts_volume_gain("0"),
        )

    def test_apply_pcm_gain_preserves_wav_when_gain_is_one(self) -> None:
        wav_audio = self.build_wav([200, -200])

        self.assertEqual(wav_audio, apply_pcm_gain(wav_audio, 1.0))


if __name__ == "__main__":
    _ = unittest.main()
