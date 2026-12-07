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

BLOCKING_WAIT_SECONDS = 10.0
GENEROUS_SLOT_WAIT_SECONDS = 30.0


def gtts_result() -> object:
    return app.SynthesizeResult(b"RIFF0000WAVE", "gtts", 0, app.MEDIA_TYPE_WAV)


def single_slot() -> object:
    return type(app.synth_slots)(1)


async def until_waiting_or_done(slots: object, request: asyncio.Future) -> None:
    while not request.done() and not getattr(slots, "waiting", 0):
        await asyncio.sleep(0)


class SynthSlotWaitTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.slots = single_slot()
        self.worker_started = threading.Event()
        self.worker_may_finish = threading.Event()
        self.addCleanup(self.worker_may_finish.set)
        patcher = patch.object(app, "synth_slots", self.slots)
        patcher.start()
        self.addCleanup(patcher.stop)

    def synthesize(self, text: str, *_args: object) -> object:
        if text == "blocked":
            self.worker_started.set()
            self.worker_may_finish.wait(BLOCKING_WAIT_SECONDS)
        return gtts_result()

    def start(self, text: str) -> asyncio.Future:
        return asyncio.ensure_future(
            app.run_synthesis(text, "gtts-ko", 1.0, app.MEDIA_TYPE_WAV)
        )

    async def occupy_the_only_slot(self) -> asyncio.Future:
        occupying = self.start("blocked")
        self.assertTrue(
            await asyncio.get_running_loop().run_in_executor(
                None, self.worker_started.wait, BLOCKING_WAIT_SECONDS
            )
        )
        return occupying

    async def test_request_waits_for_a_busy_slot_and_runs_once_it_frees(self) -> None:
        with patch.object(
            app, "SYNTH_SLOT_WAIT_SECONDS", GENEROUS_SLOT_WAIT_SECONDS
        ), patch.object(app, "synthesize_audio", side_effect=self.synthesize):
            occupying = await self.occupy_the_only_slot()
            waiting = self.start("waits for the slot")
            await until_waiting_or_done(self.slots, waiting)
            self.assertFalse(waiting.done())

            self.worker_may_finish.set()

            self.assertEqual([gtts_result()] * 2, await asyncio.gather(occupying, waiting))

    async def test_wait_is_bounded_and_then_reports_exhausted_capacity(self) -> None:
        for wait_seconds in (0.0, 0.001):
            with self.subTest(wait_seconds=wait_seconds):
                with patch.object(
                    app, "SYNTH_SLOT_WAIT_SECONDS", wait_seconds
                ), patch.object(app, "synthesize_audio", side_effect=self.synthesize):
                    self.worker_started.clear()
                    self.worker_may_finish.clear()
                    occupying = await self.occupy_the_only_slot()

                    with self.assertRaises(app.SynthCapacityError):
                        await self.start("no slot in time")

                    self.worker_may_finish.set()
                    await occupying

    async def test_abandoned_wait_does_not_strand_the_slot(self) -> None:
        with patch.object(
            app, "SYNTH_SLOT_WAIT_SECONDS", GENEROUS_SLOT_WAIT_SECONDS
        ), patch.object(app, "synthesize_audio", side_effect=self.synthesize):
            occupying = await self.occupy_the_only_slot()
            abandoned = self.start("caller leaves while waiting")
            await until_waiting_or_done(self.slots, abandoned)
            abandoned.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await abandoned

            self.worker_may_finish.set()
            await occupying

            self.assertEqual(gtts_result(), await self.start("slot is free again"))


if __name__ == "__main__":
    unittest.main()
