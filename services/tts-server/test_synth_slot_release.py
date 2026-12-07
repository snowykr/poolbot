from __future__ import annotations

import asyncio
import sys
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from importlib import import_module
from pathlib import Path
from unittest.mock import patch

SIDECAR_DIR = Path(__file__).resolve().parent
if str(SIDECAR_DIR) not in sys.path:
    sys.path.insert(0, str(SIDECAR_DIR))
app = import_module("app")

SLOT_COUNT = 2
BLOCKING_WAIT_SECONDS = 10.0


class RecordingExecutor(ThreadPoolExecutor):
    def __init__(self) -> None:
        super().__init__(max_workers=1)
        self.submissions = 0

    def submit(self, *args: object, **kwargs: object):
        self.submissions += 1
        return super().submit(*args, **kwargs)


def gtts_result() -> object:
    return app.SynthesizeResult(b"RIFF0000WAVE", "gtts", 0, app.MEDIA_TYPE_WAV)


class SynthSlotReleaseTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.executor = RecordingExecutor()
        self.addCleanup(self.executor.shutdown)
        self.blocked_work_started = threading.Event()
        self.blocked_work_may_finish = threading.Event()
        self.addCleanup(self.blocked_work_may_finish.set)
        for patcher in (
            patch.object(app, "synth_slots", app.SynthSlots(SLOT_COUNT)),
            patch.object(app, "SYNTH_SLOT_WAIT_SECONDS", 0.0),
            patch.object(app, "synth_executor", self.executor),
            patch.object(app, "synthesize_audio", side_effect=self.synthesize),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)

    def synthesize(self, text: str, *_args: object) -> object:
        if text == "blocked":
            self.blocked_work_started.set()
            self.blocked_work_may_finish.wait(BLOCKING_WAIT_SECONDS)
        return gtts_result()

    def start(self, text: str) -> asyncio.Future:
        return asyncio.ensure_future(
            app.run_synthesis(text, "gtts-ko", 1.0, app.MEDIA_TYPE_WAV)
        )

    async def until_submitted(self, submissions: int, *watched: asyncio.Future) -> None:
        while self.executor.submissions < submissions and not any(
            request.done() for request in watched
        ):
            await asyncio.sleep(0)

    async def test_slot_returns_when_admitted_work_is_cancelled_before_it_starts(
        self,
    ) -> None:
        loop = asyncio.get_running_loop()
        running = self.start("blocked")
        self.assertTrue(
            await loop.run_in_executor(
                None, self.blocked_work_started.wait, BLOCKING_WAIT_SECONDS
            )
        )
        queued = self.start("queued behind the only worker")
        await self.until_submitted(2, queued)

        queued.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await queued
        self.blocked_work_may_finish.set()
        self.assertEqual(gtts_result(), await running)

        self.blocked_work_started.clear()
        self.blocked_work_may_finish.clear()
        admitted = [self.start("blocked"), self.start("second slot")]
        await self.until_submitted(4, *admitted)
        self.blocked_work_may_finish.set()

        self.assertEqual([gtts_result()] * SLOT_COUNT, await asyncio.gather(*admitted))


if __name__ == "__main__":
    unittest.main()
