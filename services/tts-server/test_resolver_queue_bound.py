from __future__ import annotations

import asyncio
import sys
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from importlib import import_module
from pathlib import Path
from unittest.mock import patch

SIDECAR_DIR = Path(__file__).resolve().parent
if str(SIDECAR_DIR) not in sys.path:
    sys.path.insert(0, str(SIDECAR_DIR))
app = import_module("app")

RESOLVER_THREADS = 2
QUEUE_CAPACITY = 1
EXCESS_ATTEMPTS = 12
EDGE_TIMEOUT_SECONDS = 1.0
REJECTED_WITHIN_SECONDS = 0.4
STUCK_LOOKUP_SECONDS = 10.0


class ResolverQueueBoundTest(unittest.TestCase):
    def setUp(self) -> None:
        self.pool = app.ResolverExecutor(RESOLVER_THREADS, QUEUE_CAPACITY)
        self.lookups_may_return = threading.Event()
        self.addCleanup(self.lookups_may_return.set)
        self.lookups_entered = threading.Semaphore(0)
        test = self

        class ResolvingCommunicate:
            def __init__(self, **_kwargs: object) -> None:
                pass

            async def save(self, _path: str) -> None:
                await asyncio.get_running_loop().run_in_executor(
                    None, test.stuck_lookup
                )

        edge_module = type("FakeEdgeModule", (), {"Communicate": ResolvingCommunicate})()
        for patcher in (
            patch.object(app, "resolver_executor", self.pool),
            patch.object(app, "import_module", return_value=edge_module),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)

    def stuck_lookup(self) -> None:
        self.lookups_entered.release()
        self.lookups_may_return.wait(STUCK_LOOKUP_SECONDS)

    def edge_attempt(self, timeout_seconds: float) -> tuple[BaseException | None, float]:
        started_at = time.monotonic()
        try:
            with patch.object(app, "EDGE_PROVIDER_TIMEOUT_SECONDS", timeout_seconds):
                app.synthesize_edge(
                    "안녕하세요",
                    app.EDGE_VOICE_KEYS["edge-female"],
                    1.0,
                    app.MEDIA_TYPE_WAV,
                )
        except app.ProviderFailureError as exc:
            return exc.__cause__, time.monotonic() - started_at
        return None, time.monotonic() - started_at

    def block_every_resolver_thread(self) -> None:
        for _thread in range(RESOLVER_THREADS):
            lookup = self.pool.submit(self.stuck_lookup)
            self.addCleanup(lookup.result, timeout=STUCK_LOOKUP_SECONDS)
            self.addCleanup(self.lookups_may_return.set)
            self.assertTrue(self.lookups_entered.acquire(timeout=STUCK_LOOKUP_SECONDS))

    def test_attempts_beyond_the_queue_fail_at_once_as_edge_timeouts(self) -> None:
        self.block_every_resolver_thread()

        with patch.object(app, "EDGE_PROVIDER_TIMEOUT_SECONDS", EDGE_TIMEOUT_SECONDS):
            with ThreadPoolExecutor(max_workers=EXCESS_ATTEMPTS) as callers:
                outcomes = list(
                    callers.map(
                        lambda _index: self.edge_attempt(EDGE_TIMEOUT_SECONDS),
                        range(EXCESS_ATTEMPTS),
                    )
                )

        rejected_at_once = [
            cause for cause, seconds in outcomes if seconds < REJECTED_WITHIN_SECONDS
        ]
        self.assertGreaterEqual(len(rejected_at_once), EXCESS_ATTEMPTS - QUEUE_CAPACITY)
        for cause, _seconds in outcomes:
            self.assertIsInstance(cause, asyncio.TimeoutError)
        self.assertEqual(0, self.pool.queued)
        self.assertFalse(self.lookups_entered.acquire(blocking=False))

    def test_cancelled_lookups_leave_the_queue(self) -> None:
        self.block_every_resolver_thread()
        queued_after_each_attempt = []

        for _attempt in range(EXCESS_ATTEMPTS):
            cause, _seconds = self.edge_attempt(0.01)
            self.assertIsInstance(cause, asyncio.TimeoutError)
            queued_after_each_attempt.append(self.pool.queued)

        self.assertEqual([0] * EXCESS_ATTEMPTS, queued_after_each_attempt)

    def test_free_resolver_threads_take_a_burst_without_rejecting(self) -> None:
        self.lookups_may_return.set()

        lookups = [
            self.pool.submit(self.stuck_lookup) for _lookup in range(RESOLVER_THREADS)
        ]

        for lookup in lookups:
            self.assertIsNone(lookup.result(timeout=STUCK_LOOKUP_SECONDS))


if __name__ == "__main__":
    unittest.main()
