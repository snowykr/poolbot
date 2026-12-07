from __future__ import annotations

import io
import asyncio
import json
import os
import struct
import sys
import unittest
import wave
from importlib import import_module
from pathlib import Path
from unittest.mock import ANY, AsyncMock, MagicMock, patch

SIDECAR_DIR = Path(__file__).resolve().parent
if str(SIDECAR_DIR) not in sys.path:
    sys.path.insert(0, str(SIDECAR_DIR))
app = import_module("app")

VOICE_IDS = {
    "cartesia-haeun": "4dd4630e-19e0-4243-bca0-676ff85119b7",
    "cartesia-minji": "7706804e-ea85-443a-968a-b9bf363bdde8",
    "cartesia-taehyun": "e1717dc3-b87b-4720-aa7f-b6db290e0609",
    "cartesia-jaewon": "89f4372f-1f73-4b85-8e1e-5d24ed8bc826",
}


def wav_bytes() -> bytes:
    output = io.BytesIO()
    with wave.open(output, "wb") as stream:
        stream.setnchannels(1)
        stream.setsampwidth(2)
        stream.setframerate(44100)
        stream.writeframes(b"\x00\x00" * 32)
    return output.getvalue()


class CartesiaSynthesisTest(unittest.TestCase):
    def test_catalog_extends_legacy_voice_keys(self) -> None:
        self.assertEqual(app.CARTESIA_VOICE_KEYS, VOICE_IDS)
        self.assertEqual(
            app.SUPPORTED_VOICE_KEYS,
            ("edge-female", "edge-male", "gtts-ko", *VOICE_IDS),
        )
        self.assertEqual(app.STREAMING_VOICE_KEYS, ("gtts-ko",))
        self.assertEqual(
            app.CARTESIA_VOICE_VOLUMES,
            {
                "cartesia-haeun": 0.78,
                "cartesia-minji": 0.83,
                "cartesia-taehyun": 1.17,
                "cartesia-jaewon": 1.0,
            },
        )

    def test_rejects_malformed_wav_payloads(self) -> None:
        valid = wav_bytes()
        app.validate_cartesia_wav(valid)
        streaming = bytearray(valid)
        streaming[4:8] = struct.pack("<I", 0xFFFFFFFF)
        streaming[40:44] = struct.pack("<I", 0xFFFFFFFF)
        app.validate_cartesia_wav(bytes(streaming))

        oversized_riff = bytearray(valid)
        oversized_riff[4:8] = struct.pack("<I", len(valid) - 7)
        undersized_riff = bytearray(valid)
        undersized_riff[4:8] = struct.pack("<I", len(valid) - 9)

        truncated_chunk_header = bytearray(valid)
        truncated_chunk_header.extend(b"bad")
        truncated_chunk_header[4:8] = struct.pack(
            "<I", len(truncated_chunk_header) - 8
        )

        truncated_chunk_data = bytearray(valid)
        truncated_chunk_data[40:44] = struct.pack("<I", 65)

        truncated_frame_payload = bytearray(valid)
        truncated_frame_payload[40:44] = struct.pack("<I", 63)
        truncated_frame_payload[-1:] = b"\x00"

        duplicate_data = bytearray(valid)
        duplicate_data.extend(b"data\x00\x00\x00\x00")
        duplicate_data[4:8] = struct.pack("<I", len(duplicate_data) - 8)
        invalid_streaming_chunk = bytearray(valid)
        invalid_streaming_chunk[16:20] = struct.pack("<I", 0xFFFFFFFF)

        for malformed in (
            b"",
            b"RIFFxxxxWAVE",
            b"not audio",
            valid[:-2],
            bytes(oversized_riff),
            bytes(undersized_riff),
            valid + b"appended",
            bytes(truncated_chunk_header),
            bytes(truncated_chunk_data),
            bytes(truncated_frame_payload),
            bytes(duplicate_data),
            bytes(invalid_streaming_chunk),
        ):
            with self.assertRaises(app.CartesiaProviderError) as raised:
                app.validate_cartesia_wav(malformed)
            self.assertEqual(raised.exception.code, "provider_invalid_response")

    def test_accepts_even_padded_non_audio_chunk(self) -> None:
        valid = wav_bytes()
        audio = b"RIFF\x00\x00\x00\x00WAVEJUNK\x01\x00\x00\x00x\x00" + valid[12:]
        audio = audio[:4] + struct.pack("<I", len(audio) - 8) + audio[8:]
        app.validate_cartesia_wav(audio)

    def test_status_classes_match_go_contract(self) -> None:
        expected = {
            400: ("provider_request_rejected", 503, "http_400", "provider_request_rejected"),
            401: ("provider_auth_failed", 503, "http_401", "provider_authentication"),
            403: ("provider_auth_failed", 503, "http_403", "provider_authentication"),
            404: ("voice_access_failed", 503, "http_404", "provider_voice_access"),
            413: ("provider_request_rejected", 503, "http_413", "provider_request_rejected"),
            414: ("provider_request_rejected", 503, "http_414", "provider_request_rejected"),
            422: ("provider_request_rejected", 503, "http_422", "provider_request_rejected"),
            429: ("rate_limited", 503, "http_429", "provider_rate_limited"),
            499: ("provider_request_rejected", 503, "http_4xx_other", "provider_request_rejected"),
            500: ("provider_unavailable", 503, "http_5xx", "provider_unavailable"),
        }
        for status, (code, response_status, upstream_class, error_class) in expected.items():
            response = app.cartesia_error_response(app.cartesia_error_for_status(status))
            body = json.loads(response.body)
            self.assertEqual(response.status_code, response_status)
            self.assertEqual(body["code"], code)
            self.assertEqual(body["upstream_status_class"], upstream_class)
            self.assertEqual(body["error_class"], error_class)
            self.assertEqual(body["error_detail"], body["error"])

    def test_readiness_rejection_preserves_upstream_status_class(self) -> None:
        response = app.cartesia_readiness_error_response(
            "provider_request_rejected", "http_413"
        )
        body = json.loads(response.body)
        self.assertEqual(response.status_code, 503)
        self.assertEqual(body["code"], "provider_request_rejected")
        self.assertEqual(body["upstream_status_class"], "http_413")

    def test_unconfigured_uses_contract_without_transcript(self) -> None:
        with patch.dict(os.environ, {"CARTESIA_API_KEY": "  "}, clear=False):
            with self.assertRaises(app.LocalConfigurationError) as raised:
                app.synthesize_audio("private transcript", "cartesia-haeun", 1.0)
        response = app.cartesia_error_response(raised.exception)
        body = json.loads(response.body)
        self.assertEqual(response.status_code, 503)
        self.assertEqual(body["error_class"], "local_configuration")
        self.assertNotIn(b"private transcript", response.body)

    def test_request_locks_timeouts_and_negotiates_wav(self) -> None:
        response = MagicMock(status_code=200, content=wav_bytes())
        response.headers = {"content-type": "audio/wav; charset=binary"}
        client = MagicMock()
        client.__aenter__.return_value = client
        client.post = AsyncMock(return_value=response)
        fake_httpx = MagicMock()
        fake_httpx.AsyncClient.return_value = client
        fake_httpx.Timeout.return_value = object()
        with patch.dict(os.environ, {"CARTESIA_API_KEY": " key "}, clear=False), patch.object(
            app, "import_module", return_value=fake_httpx
        ):
            result = app.synthesize_audio("private transcript", "cartesia-minji", 1.1)
        self.assertEqual(result.audio, response.content)
        self.assertEqual(result.sidecar_transcode_ms, 0)
        self.assertGreater(result.initial_low_energy_frames, 0)
        fake_httpx.Timeout.assert_called_once_with(connect=10.0, read=30.0, write=30.0, pool=5.0)
        client.post.assert_called_once_with(
            "https://api.cartesia.ai/tts/bytes",
            headers={
                "Authorization": "Bearer key",
                "Cartesia-Version": "2026-03-01",
                "Accept": "audio/wav",
            },
            json={
                "model_id": "sonic-3.5",
                "transcript": "private transcript",
                "language": "ko",
                "voice": {"mode": "id", "id": VOICE_IDS["cartesia-minji"]},
                "generation_config": {"speed": 1.1, "volume": 0.83},
                "output_format": {
                    "container": "wav",
                    "encoding": "pcm_s16le",
                    "sample_rate": 44100,
                },
            },
            extensions=ANY,
        )
        client.__aexit__.assert_called_once()

    def test_rejects_wrong_content_type_before_success(self) -> None:
        response = MagicMock(status_code=200, content=wav_bytes())
        response.headers = {"content-type": "audio/mpeg"}
        client = MagicMock()
        client.__aenter__.return_value = client
        client.post = AsyncMock(return_value=response)
        fake_httpx = MagicMock()
        fake_httpx.AsyncClient.return_value = client
        with patch.dict(os.environ, {"CARTESIA_API_KEY": "key"}, clear=False), patch.object(
            app, "import_module", return_value=fake_httpx
        ):
            with self.assertRaises(app.CartesiaProviderError) as raised:
                app.synthesize_audio("text", "cartesia-haeun", 1.0)
        self.assertEqual(raised.exception.code, "provider_invalid_response")
        self.assertEqual(raised.exception.upstream_status_class, "invalid_audio")

    def test_legacy_edge_failure_still_falls_back_to_gtts(self) -> None:
        expected = app.SynthesizeResult(b"ogg", "gtts", 0, app.MEDIA_TYPE_OGG)
        with patch.object(
            app, "synthesize_edge", side_effect=app.ProviderFailureError("edge failed")
        ), patch.object(app, "synthesize_gtts", return_value=expected) as gtts:
            self.assertEqual(
                app.synthesize_audio("text", "edge-female", 1.0, app.MEDIA_TYPE_OGG),
                app.SynthesizeResult(
                    b"ogg", "gtts", 0, app.MEDIA_TYPE_OGG, fallback_from="edge"
                ),
            )
        gtts.assert_called_once_with(text="text", content_type=app.MEDIA_TYPE_OGG)
    def test_legacy_accept_negotiates_buffered_ogg_for_edge_and_gtts(self) -> None:
        request = MagicMock(headers={"accept": "audio/ogg, audio/wav"})
        content_type = app.synth_content_type_for_voice(request, "edge-female")
        self.assertEqual(content_type, app.MEDIA_TYPE_OGG)

        expected = app.SynthesizeResult(b"ogg", "gtts", 0, app.MEDIA_TYPE_OGG)
        with patch.object(app, "synthesize_gtts", return_value=expected) as gtts:
            self.assertEqual(
                app.synthesize_audio("text", app.GTTS_VOICE_KEY, 1.0, content_type),
                expected,
            )
        gtts.assert_called_once_with(text="text", content_type=app.MEDIA_TYPE_OGG)

    def test_cartesia_forces_wav_despite_ogg_accept(self) -> None:
        request = MagicMock(headers={"accept": "audio/ogg, audio/wav"})
        self.assertEqual(
            app.synth_content_type_for_voice(request, "cartesia-haeun"),
            app.MEDIA_TYPE_WAV,
        )

class ReadyzRouteTest(unittest.TestCase):
    def readyz(self, voice_key: str) -> object:
        request = type("Request", (), {"query_params": {"voice_key": voice_key}})()
        return asyncio.run(app.readyz(request))

    def test_cartesia_non_200_readiness_uses_exact_safe_envelopes(self) -> None:
        cases = (
            (
                "cartesia-unknown",
                False,
                False,
                400,
                {
                    "code": "unsupported_voice",
                    "error": "unsupported voice",
                    "provider": "sidecar",
                    "retryable": False,
                    "upstream_status_class": "none",
                    "error_class": "validation",
                    "error_detail": "unsupported voice",
                },
            ),
            (
                "cartesia-haeun",
                False,
                False,
                503,
                {
                    "code": "ffmpeg_missing",
                    "error": "ffmpeg is required for audio transcoding",
                    "provider": "sidecar",
                    "retryable": False,
                    "upstream_status_class": "none",
                    "error_class": "local_configuration",
                    "error_detail": "ffmpeg is required for audio transcoding",
                },
            ),
            (
                "cartesia-haeun",
                True,
                False,
                503,
                {
                    "code": "not_configured",
                    "error": "cartesia provider is not configured",
                    "provider": "cartesia",
                    "retryable": False,
                    "upstream_status_class": "none",
                    "error_class": "local_configuration",
                    "error_detail": "cartesia provider is not configured",
                },
            ),
        )
        for voice_key, ffmpeg_available, configured, status_code, expected in cases:
            with self.subTest(voice_key=voice_key, ffmpeg_available=ffmpeg_available):
                with patch.object(
                    app, "ffmpeg_path", return_value="/usr/bin/ffmpeg" if ffmpeg_available else None
                ), patch.object(app, "cartesia_api_key", return_value="secret" if configured else ""):
                    response = self.readyz(voice_key)
                self.assertEqual(response.status_code, status_code)
                self.assertEqual(json.loads(response.body), expected)
                self.assertEqual(set(json.loads(response.body)), {
                    "code", "error", "provider", "retryable", "upstream_status_class",
                    "error_class", "error_detail",
                })
                self.assertNotIn(b"secret", response.body)

    def test_configured_but_inaccessible_catalog_is_not_advertised_ready(self) -> None:
        with patch.object(app, "ffmpeg_path", return_value="/usr/bin/ffmpeg"), patch.object(
            app, "cartesia_api_key", return_value="invalid-secret"
        ), patch.object(
            app, "cartesia_voice_catalog_readiness",
            new=AsyncMock(
                return_value=(False, "provider_auth_failed", "http_403")
            ),
        ):
            aggregate = self.readyz("")
            voice = self.readyz("cartesia-haeun")

        aggregate_body = json.loads(aggregate.body)
        self.assertEqual(aggregate.status_code, 200)
        self.assertTrue(aggregate_body["cartesia"]["configured"])
        self.assertEqual(aggregate_body["cartesia"]["status"], "unavailable")
        self.assertEqual(voice.status_code, 503)
        self.assertEqual(json.loads(voice.body)["code"], "provider_auth_failed")
        self.assertEqual(
            json.loads(voice.body)["upstream_status_class"], "http_403"
        )
        self.assertNotIn(b"invalid-secret", aggregate.body)
        self.assertNotIn(b"invalid-secret", voice.body)

    def test_legacy_voice_readiness_does_not_probe_cartesia(self) -> None:
        for voice_key in ("edge-female", "edge-male", "gtts-ko"):
            with self.subTest(voice_key=voice_key):
                probe = AsyncMock(return_value=(True, None, None))
                with patch.object(app, "ffmpeg_path", return_value="/usr/bin/ffmpeg"), patch.object(
                    app, "cartesia_api_key", return_value="configured-secret"
                ), patch.object(app, "cartesia_voice_catalog_readiness", new=probe):
                    response = self.readyz(voice_key)

                self.assertEqual(response.status_code, 200)
                body = json.loads(response.body)
                self.assertTrue(body["cartesia"]["configured"])
                self.assertEqual(body["cartesia"]["status"], "not_checked")
                self.assertNotIn(b"configured-secret", response.body)
                probe.assert_not_awaited()

    def test_legacy_voice_after_cartesia_probe_reports_not_checked(self) -> None:
        for ready, error_code, status_class in (
            (True, None, None),
            (False, "provider_auth_failed", "http_401"),
        ):
            with self.subTest(ready=ready):
                probe = AsyncMock(return_value=(ready, error_code, status_class))
                with patch.object(app, "ffmpeg_path", return_value="/usr/bin/ffmpeg"), patch.object(
                    app, "cartesia_api_key", return_value="configured-secret"
                ), patch.object(app, "cartesia_voice_catalog_readiness", new=probe):
                    aggregate = self.readyz("")
                    cartesia = self.readyz("cartesia-haeun")
                    for voice_key in ("edge-female", "edge-male", "gtts-ko"):
                        response = self.readyz(voice_key)
                        self.assertEqual(response.status_code, 200)
                        self.assertEqual(json.loads(response.body)["cartesia"]["status"], "not_checked")
                self.assertEqual(json.loads(aggregate.body)["cartesia"]["status"], "ready" if ready else "unavailable")
                self.assertEqual(cartesia.status_code, 200 if ready else 503)
                self.assertEqual(probe.await_count, 2)

    def test_refresh_query_forces_cartesia_catalog_probe(self) -> None:
        probe = AsyncMock(return_value=(True, None, None))
        request = type(
            "Request",
            (),
            {"query_params": {"voice_key": "", "refresh": "1"}},
        )()
        with patch.object(app, "ffmpeg_path", return_value="/usr/bin/ffmpeg"), patch.object(
            app, "cartesia_api_key", return_value="configured-secret"
        ), patch.object(app, "cartesia_voice_catalog_readiness", new=probe):
            response = asyncio.run(app.readyz(request))

        self.assertEqual(response.status_code, 200)
        probe.assert_awaited_once_with(
            "configured-secret",
            force_refresh=True,
        )

    def test_aggregate_and_legacy_readiness_payloads_are_unchanged(self) -> None:
        with patch.object(app, "ffmpeg_path", return_value="/usr/bin/ffmpeg"), patch.object(
            app, "cartesia_api_key", return_value=""
        ):
            aggregate = self.readyz("")
            legacy_edge = self.readyz("edge-female")
            legacy_gtts = self.readyz("gtts-ko")
        aggregate_body = json.loads(aggregate.body)
        self.assertEqual(aggregate.status_code, 200)
        self.assertEqual(aggregate_body["status"], "ready")
        self.assertFalse(aggregate_body["cartesia"]["configured"])
        self.assertEqual(legacy_edge.status_code, 200)
        self.assertEqual(json.loads(legacy_edge.body), aggregate_body)
        self.assertEqual(legacy_gtts.status_code, 200)
        self.assertEqual(json.loads(legacy_gtts.body), aggregate_body)


if __name__ == "__main__":
    unittest.main()
