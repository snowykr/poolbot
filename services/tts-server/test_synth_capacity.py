from __future__ import annotations

import asyncio
import sys
import threading
import unittest
from importlib import import_module
from pathlib import Path
from unittest.mock import patch

SIDECAR_DIR = Path(__file__).resolve().parent
if str(SIDECAR_DIR) not in sys.path:
    sys.path.insert(0, str(SIDECAR_DIR))
app = import_module("app")
TestClient = import_module("fastapi.testclient").TestClient

SYNTH_ARGS = ("안녕하세요", "gtts-ko", 1.0, app.MEDIA_TYPE_WAV)
BLOCKING_WAIT_SECONDS = 10.0


class ObservedSlots:
    def __init__(self, capacity: int) -> None:
        self._slots = threading.BoundedSemaphore(capacity)
        self.released = threading.Event()

    def acquire(self, blocking: bool = True) -> bool:
        return self._slots.acquire(blocking=blocking)

    def release(self) -> None:
        self._slots.release()
        self.released.set()


def full_slots() -> ObservedSlots:
    slots = ObservedSlots(1)
    slots.acquire()
    return slots


def gtts_result() -> object:
    return app.SynthesizeResult(b"RIFF0000WAVE", "gtts", 0, app.MEDIA_TYPE_WAV)


class SynthCapacityTest(unittest.IsolatedAsyncioTestCase):
    async def test_slot_is_held_until_the_worker_finishes_even_if_the_caller_leaves(
        self,
    ) -> None:
        slots = ObservedSlots(1)
        worker_started = threading.Event()
        worker_may_finish = threading.Event()
        self.addCleanup(worker_may_finish.set)

        def blocked_synthesis(*_args: object) -> object:
            worker_started.set()
            worker_may_finish.wait(BLOCKING_WAIT_SECONDS)
            return gtts_result()

        loop = asyncio.get_running_loop()
        with patch.object(app, "synth_slots", slots), patch.object(
            app, "synthesize_audio", side_effect=blocked_synthesis
        ):
            abandoned = asyncio.ensure_future(app.run_synthesis(*SYNTH_ARGS))
            self.assertTrue(
                await loop.run_in_executor(
                    None, worker_started.wait, BLOCKING_WAIT_SECONDS
                )
            )

            with self.assertRaises(app.SynthCapacityError):
                await app.run_synthesis(*SYNTH_ARGS)

            abandoned.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await abandoned
            with self.assertRaises(app.SynthCapacityError):
                await app.run_synthesis(*SYNTH_ARGS)

            worker_may_finish.set()
            self.assertTrue(
                await loop.run_in_executor(
                    None, slots.released.wait, BLOCKING_WAIT_SECONDS
                )
            )
            self.assertEqual(gtts_result(), await app.run_synthesis(*SYNTH_ARGS))

    async def test_slot_is_released_when_synthesis_fails(self) -> None:
        slots = ObservedSlots(1)
        with patch.object(app, "synth_slots", slots):
            with patch.object(
                app,
                "synthesize_audio",
                side_effect=app.ProviderFailureError("provider down"),
            ):
                with self.assertRaises(app.ProviderFailureError):
                    await app.run_synthesis(*SYNTH_ARGS)
            with patch.object(app, "synthesize_audio", return_value=gtts_result()):
                self.assertEqual(gtts_result(), await app.run_synthesis(*SYNTH_ARGS))


class SynthCapacityResponseTest(unittest.TestCase):
    client = TestClient(app.app)

    def synthesize(self, voice_key: str, path: str):
        with patch.object(app, "synth_slots", full_slots()), patch.object(
            app, "synthesize_audio"
        ) as synthesize_audio:
            response = self.client.post(
                path, json={"text": "안녕하세요", "voice_key": voice_key, "speed": 1.0}
            )
        synthesize_audio.assert_not_called()
        return response

    def test_full_sidecar_answers_503_with_a_stable_code(self) -> None:
        for voice_key, path in (
            ("edge-female", "/synthesize"),
            ("gtts-ko", "/synthesize"),
            ("gtts-ko", "/synthesize-stream"),
        ):
            with self.subTest(voice_key=voice_key, path=path):
                response = self.synthesize(voice_key, path)

                self.assertEqual(503, response.status_code)
                self.assertEqual(
                    {
                        "code": "synth_capacity_exhausted",
                        "error": "synthesis capacity exhausted",
                    },
                    response.json(),
                )
                self.assertEqual("1", response.headers["retry-after"])
                self.assertIn("x-poolbot-synth-ms", response.headers)

    def test_full_sidecar_answers_cartesia_voices_with_a_retryable_envelope(
        self,
    ) -> None:
        response = self.synthesize("cartesia-haeun", "/synthesize")

        self.assertEqual(503, response.status_code)
        self.assertEqual(
            {
                "code": "provider_unavailable",
                "error": "cartesia provider is unavailable",
                "provider": "cartesia",
                "retryable": True,
                "upstream_status_class": "transport",
                "error_class": "provider_unavailable",
                "error_detail": "cartesia provider is unavailable",
            },
            response.json(),
        )


if __name__ == "__main__":
    unittest.main()
