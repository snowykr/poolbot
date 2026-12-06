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

GO_CLIENT_DEFAULT_SYNTH_TIMEOUT_SECONDS = 30.0
BLOCKED_RESOLVER_SECONDS = 5.0


class ManualClock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


def gtts_result() -> object:
    return app.SynthesizeResult(b"wav", "gtts", 0, app.MEDIA_TYPE_WAV)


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
                app.synthesize_audio("안녕하세요", "edge-female", 1.0, edge_budget=budget)

        gtts.assert_not_called()

    def test_fallback_timeouts_are_capped_to_the_remaining_budget(self) -> None:
        clock = ManualClock()
        budget = app.SynthBudget(20.0, clock=clock)

        def edge_fails_with_budget_left(**_kwargs: object) -> object:
            clock.now += 16.0
            raise app.ProviderFailureError("edge provider request failed")

        with patch.object(
            app, "synthesize_edge", side_effect=edge_fails_with_budget_left
        ), patch.object(app, "GTTS_TIMEOUT", (10.0, 3.0)), patch.object(
            app, "synthesize_gtts", return_value=gtts_result()
        ) as gtts:
            result = app.synthesize_audio(
                "안녕하세요", "edge-female", 1.0, edge_budget=budget
            )

        self.assertEqual("edge", result.fallback_from)
        gtts.assert_called_once_with(
            text="안녕하세요", content_type=app.MEDIA_TYPE_WAV, timeout=(4.0, 3.0)
        )

    def test_gtts_request_uses_the_given_timeouts(self) -> None:
        seen: dict[str, object] = {}

        class RecordingGtts:
            def __init__(self, **kwargs: object) -> None:
                seen.update(kwargs)

            def write_to_fp(self, _buffer: object) -> None:
                raise ConnectionError("unreachable")

        gtts_module = type("FakeGTTSModule", (), {"gTTS": RecordingGtts})()
        with patch.object(app, "import_module", return_value=gtts_module):
            with self.assertRaises(app.ProviderFailureError):
                app.synthesize_gtts("안녕하세요", app.MEDIA_TYPE_WAV, timeout=(4.0, 3.0))

        self.assertEqual((4.0, 3.0), seen["timeout"])


if __name__ == "__main__":
    unittest.main()
