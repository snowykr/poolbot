from __future__ import annotations

import math
import sys
import unittest
from importlib import import_module
from pathlib import Path

SIDECAR_DIR = Path(__file__).resolve().parent
if str(SIDECAR_DIR) not in sys.path:
    sys.path.insert(0, str(SIDECAR_DIR))
app = import_module("app")
fixtures = import_module("test_gtts_ogg_single_encode")

LEADING_SILENCE = fixtures.tone_frames(fixtures.LEADING_SILENCE_FRAMES, 0)
SPEECH = fixtures.tone_frames(fixtures.SPEECH_FRAMES, fixtures.SPEECH_AMPLITUDE)
TRAILING_SILENCE = fixtures.tone_frames(fixtures.TRAILING_SILENCE_FRAMES, 0)
LEADING_KEPT = app.PCM_SPEECH_PREROLL_FRAMES
TRAILING_KEPT = app.TRAILING_KEEP_PADDING_FRAMES
TRIM_CASES = (
    (
        "both trims",
        LEADING_SILENCE + SPEECH + TRAILING_SILENCE,
        LEADING_KEPT + TRAILING_KEPT,
    ),
    ("leading trim only", LEADING_SILENCE + SPEECH, LEADING_KEPT),
    ("trailing trim only", SPEECH + TRAILING_SILENCE, TRAILING_KEPT),
    ("no trim", SPEECH, 0),
)
EXPECTED_SPEECH_RMS = (
    fixtures.LEVEL_OF_THE_FOUR_ENCODE_PIPELINE
    * fixtures.SPEECH_AMPLITUDE
    / math.sqrt(2)
)


def speech_rms(decoded_wav: bytes) -> float:
    samples, sample_rate = fixtures.wav_samples(decoded_wav)
    speech_samples = fixtures.SPEECH_FRAMES * fixtures.FRAME_MS * sample_rate // 1000
    return math.sqrt(sum(sample * sample for sample in samples) / speech_samples)


@unittest.skipUnless(
    fixtures.ffmpeg_encodes_opus(), "ffmpeg with libopus is not installed"
)
class GttsOggLevelIgnoresTrimmingTest(unittest.TestCase):
    def test_speech_level_is_the_same_whichever_trims_fire(self) -> None:
        for name, provider_pcm, kept_silence_frames in TRIM_CASES:
            with self.subTest(name):
                result = fixtures.synthesize_gtts_ogg(fixtures.wav_from(provider_pcm))

                decoded = app.decode_audio_probe_wav(result.audio, app.MEDIA_TYPE_OGG)
                self.assertAlmostEqual(
                    (fixtures.SPEECH_FRAMES + kept_silence_frames) * fixtures.FRAME_MS,
                    fixtures.wav_duration_ms(decoded),
                    delta=2 * fixtures.FRAME_MS,
                )
                self.assertAlmostEqual(
                    EXPECTED_SPEECH_RMS,
                    speech_rms(decoded),
                    delta=EXPECTED_SPEECH_RMS * 0.05,
                )


if __name__ == "__main__":
    unittest.main()
