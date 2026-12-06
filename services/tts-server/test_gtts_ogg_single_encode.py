from __future__ import annotations

import io
import math
import shutil
import subprocess
import sys
import unittest
import wave
from importlib import import_module
from pathlib import Path
from unittest.mock import patch

SIDECAR_DIR = Path(__file__).resolve().parent
if str(SIDECAR_DIR) not in sys.path:
    sys.path.insert(0, str(SIDECAR_DIR))
app = import_module("app")

SAMPLE_RATE = 24000
FRAME_MS = app.PCM_ANALYSIS_FRAME_MS
LEADING_SILENCE_FRAMES = 10
SPEECH_FRAMES = 30
TRAILING_SILENCE_FRAMES = 60
SPEECH_AMPLITUDE = 4000
GAIN = 2.0
KEPT_FRAMES = (
    app.PCM_SPEECH_PREROLL_FRAMES + SPEECH_FRAMES + app.TRAILING_KEEP_PADDING_FRAMES
)
STEREO_UPMIX_GAIN = math.sqrt(0.5)
LEVEL_OF_THE_FOUR_ENCODE_PIPELINE = GAIN * STEREO_UPMIX_GAIN**4


def ffmpeg_encodes_opus() -> bool:
    ffmpeg_binary = shutil.which("ffmpeg")
    if ffmpeg_binary is None:
        return False
    encoders = subprocess.run(
        [ffmpeg_binary, "-hide_banner", "-encoders"],
        capture_output=True,
        text=True,
        check=False,
    ).stdout
    return "libopus" in encoders


def tone_frames(frame_count: int, amplitude: int) -> bytes:
    samples_per_frame = SAMPLE_RATE * FRAME_MS // 1000
    return b"".join(
        int(amplitude * math.sin(2 * math.pi * 300 * index / SAMPLE_RATE)).to_bytes(
            2, "little", signed=True
        )
        for index in range(frame_count * samples_per_frame)
    )


def wav_from(payload: bytes) -> bytes:
    output = io.BytesIO()
    with wave.open(output, "wb") as wav_file:
        wav_file.setnchannels(1)
        wav_file.setsampwidth(2)
        wav_file.setframerate(SAMPLE_RATE)
        wav_file.writeframes(payload)
    return output.getvalue()


def provider_audio() -> bytes:
    return wav_from(
        tone_frames(LEADING_SILENCE_FRAMES, 0)
        + tone_frames(SPEECH_FRAMES, SPEECH_AMPLITUDE)
        + tone_frames(TRAILING_SILENCE_FRAMES, 0)
    )


def wav_samples(wav_audio: bytes) -> tuple[list[int], int]:
    with wave.open(io.BytesIO(wav_audio), "rb") as wav_file:
        payload = wav_file.readframes(wav_file.getnframes())
        sample_rate = wav_file.getframerate()
    samples = [
        int.from_bytes(payload[offset : offset + 2], "little", signed=True)
        for offset in range(0, len(payload), 2)
    ]
    return samples, sample_rate


def wav_duration_ms(wav_audio: bytes) -> float:
    samples, sample_rate = wav_samples(wav_audio)
    return len(samples) * 1000 / sample_rate


def wav_rms(wav_audio: bytes) -> float:
    samples, _ = wav_samples(wav_audio)
    return math.sqrt(sum(sample * sample for sample in samples) / len(samples))


def synthesize_gtts_ogg(provider_bytes: bytes) -> object:
    class FakeGtts:
        def __init__(self, **_kwargs: object) -> None:
            pass

        def write_to_fp(self, buffer: io.BytesIO) -> None:
            buffer.write(provider_bytes)

    gtts_module = type("FakeGTTSModule", (), {"gTTS": FakeGtts})()
    with patch.object(app, "import_module", return_value=gtts_module), patch.object(
        app, "GTTS_VOLUME_GAIN", GAIN
    ):
        return app.synthesize_gtts("안녕하세요", app.MEDIA_TYPE_OGG)


class GttsOggSingleEncodeTest(unittest.TestCase):
    def test_ogg_path_decodes_once_and_encodes_once_with_the_gain_filter(self) -> None:
        commands: list[list[str]] = []
        encoder_inputs: list[bytes] = []

        def fake_ffmpeg(command: list[str], **kwargs: object):
            commands.append(command)
            if "libopus" in command:
                encoder_inputs.append(kwargs["input"])
                stdout = b"OggS-encoded"
            else:
                stdout = provider_audio()
            return subprocess.CompletedProcess(command, 0, stdout=stdout, stderr=b"")

        with patch.object(app, "ffmpeg_path", return_value="ffmpeg"), patch.object(
            app.subprocess, "run", side_effect=fake_ffmpeg
        ), patch.object(
            app.volume_module,
            "apply_pcm_gain",
            side_effect=AssertionError("gain must be applied by ffmpeg"),
        ):
            result = synthesize_gtts_ogg(b"provider-mp3")

        self.assertEqual(b"OggS-encoded", result.audio)
        self.assertEqual(app.MEDIA_TYPE_OGG, result.content_type)
        self.assertEqual("gtts", result.provider_name)
        self.assertEqual(2, len(commands))
        decode_command, encode_command = commands
        self.assertNotIn("libopus", decode_command)
        self.assertIn("pcm_s16le", decode_command)
        output_arguments = encode_command[encode_command.index("pipe:0") + 1 :]
        self.assertEqual("-af", output_arguments[0])
        volume_filter, clamp_filter = output_arguments[1].split(",")
        self.assertEqual("aformat=sample_fmts=s16", clamp_filter)
        self.assertAlmostEqual(
            LEVEL_OF_THE_FOUR_ENCODE_PIPELINE / STEREO_UPMIX_GAIN,
            float(volume_filter.removeprefix("volume=")),
        )
        self.assertEqual(
            [
                "-ac",
                "2",
                "-ar",
                "48000",
                "-c:a",
                "libopus",
                "-application",
                "voip",
                "-frame_duration",
                "20",
                "-f",
                "ogg",
                "pipe:1",
            ],
            output_arguments[2:],
        )
        self.assertEqual(KEPT_FRAMES * FRAME_MS, wav_duration_ms(encoder_inputs[0]))
        self.assertEqual(
            app.PCM_SPEECH_PREROLL_FRAMES, result.initial_low_energy_frames
        )
        self.assertEqual(
            app.PCM_SPEECH_PREROLL_FRAMES * FRAME_MS, result.first_audible_ms
        )

    @unittest.skipUnless(ffmpeg_encodes_opus(), "ffmpeg with libopus is not installed")
    def test_ogg_output_keeps_the_trim_and_level_of_the_four_encode_pipeline(
        self,
    ) -> None:
        result = synthesize_gtts_ogg(provider_audio())

        self.assertEqual(b"OggS", result.audio[:4])
        opus_head = result.audio.index(b"OpusHead")
        self.assertEqual(2, result.audio[opus_head + 9])
        self.assertEqual(
            48000, int.from_bytes(result.audio[opus_head + 12 : opus_head + 16], "little")
        )

        decoded = app.decode_audio_probe_wav(result.audio, app.MEDIA_TYPE_OGG)
        self.assertAlmostEqual(
            KEPT_FRAMES * FRAME_MS, wav_duration_ms(decoded), delta=2 * FRAME_MS
        )
        expected_rms = (
            LEVEL_OF_THE_FOUR_ENCODE_PIPELINE
            * SPEECH_AMPLITUDE
            / math.sqrt(2)
            * math.sqrt(SPEECH_FRAMES / KEPT_FRAMES)
        )
        self.assertAlmostEqual(expected_rms, wav_rms(decoded), delta=expected_rms * 0.05)


if __name__ == "__main__":
    unittest.main()
