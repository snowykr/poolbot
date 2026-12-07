from __future__ import annotations

import asyncio
import subprocess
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

GO_CLIENT_DEFAULT_SYNTH_TIMEOUT_SECONDS = 30.0
BLOCKED_RESOLVER_SECONDS = 5.0
ATTEMPTS_BEYOND_THE_RESOLVER_BOUND = 3
STUCK_PROCESS_EXIT_SECONDS = 10.0
PROCESS_WITH_A_STUCK_RESOLVER = '''
import asyncio, sys, threading
sys.path.insert(0, sys.argv[1])
import app

async def resolve_forever():
    await asyncio.get_running_loop().run_in_executor(None, threading.Event().wait)

try:
    app.run_without_joining_executor_threads(resolve_forever(), 0.05)
except asyncio.TimeoutError:
    print("edge attempt timed out")
'''


class ManualClock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


class EdgeSynthBudgetTest(unittest.TestCase):
    def test_default_budget_leaves_margin_below_the_go_client_timeout(self) -> None:
        self.assertLess(
            app.EDGE_SYNTH_BUDGET_SECONDS, GO_CLIENT_DEFAULT_SYNTH_TIMEOUT_SECONDS
        )
        self.assertLess(
            app.EDGE_PROVIDER_TIMEOUT_SECONDS, app.EDGE_SYNTH_BUDGET_SECONDS
        )

    def test_stalled_edge_request_is_cancelled_at_the_provider_timeout(self) -> None:
        outcomes: list[str] = []

        class StalledCommunicate:
            def __init__(self, **_kwargs: object) -> None:
                pass

            async def save(self, _path: str) -> None:
                try:
                    await asyncio.Event().wait()
                except asyncio.CancelledError:
                    outcomes.append("cancelled")
                    raise

        edge_module = type("FakeEdgeModule", (), {"Communicate": StalledCommunicate})()
        with patch.object(app, "import_module", return_value=edge_module), patch.object(
            app, "EDGE_PROVIDER_TIMEOUT_SECONDS", 0.001
        ):
            with self.assertRaises(app.ProviderFailureError) as raised:
                app.synthesize_edge(
                    "안녕하세요",
                    app.EDGE_VOICE_KEYS["edge-female"],
                    1.0,
                    app.MEDIA_TYPE_WAV,
                )

        self.assertEqual(["cancelled"], outcomes)
        self.assertIsInstance(raised.exception.__cause__, asyncio.TimeoutError)

    def test_edge_timeout_does_not_wait_for_a_blocked_resolver_thread(self) -> None:
        resolver_may_return = threading.Event()
        resolver_returned = threading.Event()
        self.addCleanup(resolver_may_return.set)

        def blocked_resolver() -> None:
            resolver_may_return.wait(BLOCKED_RESOLVER_SECONDS)
            resolver_returned.set()

        class ResolvingCommunicate:
            def __init__(self, **_kwargs: object) -> None:
                pass

            async def save(self, _path: str) -> None:
                await asyncio.get_running_loop().run_in_executor(None, blocked_resolver)

        edge_module = type("FakeEdgeModule", (), {"Communicate": ResolvingCommunicate})()
        with patch.object(app, "import_module", return_value=edge_module), patch.object(
            app, "EDGE_PROVIDER_TIMEOUT_SECONDS", 0.001
        ):
            with self.assertRaises(app.ProviderFailureError):
                app.synthesize_edge(
                    "안녕하세요",
                    app.EDGE_VOICE_KEYS["edge-female"],
                    1.0,
                    app.MEDIA_TYPE_WAV,
                )

        self.assertFalse(resolver_returned.is_set())

    def test_blocked_resolvers_never_outnumber_the_synthesis_slots(self) -> None:
        resolver_bound = app.SYNTH_MAX_CONCURRENCY
        attempts = resolver_bound + ATTEMPTS_BEYOND_THE_RESOLVER_BOUND
        resolver_may_return = threading.Event()
        self.addCleanup(resolver_may_return.set)
        entered: list[threading.Thread] = []

        def blocked_resolver() -> None:
            entered.append(threading.current_thread())
            resolver_may_return.wait(BLOCKED_RESOLVER_SECONDS)

        class ResolvingCommunicate:
            def __init__(self, **_kwargs: object) -> None:
                pass

            async def save(self, _path: str) -> None:
                await asyncio.get_running_loop().run_in_executor(None, blocked_resolver)

        def attempt(_index: int) -> BaseException | None:
            try:
                app.synthesize_edge(
                    "안녕하세요",
                    app.EDGE_VOICE_KEYS["edge-female"],
                    1.0,
                    app.MEDIA_TYPE_WAV,
                )
            except app.ProviderFailureError as exc:
                return exc.__cause__
            return None

        edge_module = type("FakeEdgeModule", (), {"Communicate": ResolvingCommunicate})()
        with patch.object(app, "import_module", return_value=edge_module), patch.object(
            app, "EDGE_PROVIDER_TIMEOUT_SECONDS", 0.05
        ), ThreadPoolExecutor(max_workers=attempts) as callers:
            causes = list(callers.map(attempt, range(attempts)))

        self.assertEqual(attempts, len(causes))
        for cause in causes:
            self.assertIsInstance(cause, asyncio.TimeoutError)
        self.assertLessEqual(len(entered), resolver_bound)
        self.assertLessEqual(
            sum(thread.is_alive() for thread in entered), resolver_bound
        )

        resolver_may_return.set()
        resolved: list[str] = []

        async def resolve_after_the_outage() -> None:
            await asyncio.get_running_loop().run_in_executor(
                None, resolved.append, "resolved"
            )

        app.run_without_joining_executor_threads(
            resolve_after_the_outage(), BLOCKED_RESOLVER_SECONDS
        )

        self.assertEqual(["resolved"], resolved)
        self.assertLessEqual(len(entered), resolver_bound)

    def test_stuck_resolver_does_not_keep_the_process_alive(self) -> None:
        finished = subprocess.run(
            [sys.executable, "-c", PROCESS_WITH_A_STUCK_RESOLVER, str(SIDECAR_DIR)],
            capture_output=True,
            text=True,
            timeout=STUCK_PROCESS_EXIT_SECONDS,
            check=False,
        )

        self.assertEqual(0, finished.returncode, finished.stderr)
        self.assertIn("edge attempt timed out", finished.stdout)

    def test_fallback_is_skipped_once_the_budget_is_spent(self) -> None:
        clock = ManualClock()
        budget = app.SynthBudget(20.0, clock=clock)

        def edge_fails_after_the_budget(**_kwargs: object) -> object:
            clock.now += 20.0
            raise app.ProviderFailureError("edge provider request failed")

        with patch.object(
            app, "synthesize_edge", side_effect=edge_fails_after_the_budget
        ), patch.object(app, "synthesize_gtts") as gtts:
            with self.assertRaises(app.ProviderFailureError):
                with app.synth_budget_scope(budget):
                    app.synthesize_audio("안녕하세요", "edge-female", 1.0)

        gtts.assert_not_called()


if __name__ == "__main__":
    unittest.main()
