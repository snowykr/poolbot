from __future__ import annotations

import asyncio
import base64
import io
import math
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
requests = import_module("requests")

GO_CLIENT_DEFAULT_SYNTH_TIMEOUT_SECONDS = 30.0
REQUIRED_MARGIN_SECONDS = 5.0
SPENT_BUDGET_SLACK_SECONDS = 0.01
MULTI_REQUEST_TEXT = ("오늘은 날씨가 맑고 바람이 시원해서 산책하기 좋은 하루입니다. " * 10)[
    : app.MAX_TEXT_LENGTH
]
SAMPLE_RATE = 24000


class ManualClock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


def speech_wav() -> bytes:
    samples_per_frame = SAMPLE_RATE * app.PCM_ANALYSIS_FRAME_MS // 1000
    silence = (0).to_bytes(2, "little", signed=True) * samples_per_frame
    speech = (4000).to_bytes(2, "little", signed=True) * samples_per_frame
    output = io.BytesIO()
    with wave.open(output, "wb") as wav_file:
        wav_file.setnchannels(1)
        wav_file.setsampwidth(2)
        wav_file.setframerate(SAMPLE_RATE)
        wav_file.writeframes(silence * 10 + speech * 30 + silence * 60)
    return output.getvalue()


class TranslateResponse:
    status_code = 200

    def __init__(self, request: object) -> None:
        self.request = request

    def raise_for_status(self) -> None:
        pass

    def iter_lines(self, chunk_size: int = 0):
        audio = base64.b64encode(b"mp3-part").decode("ascii")
        yield ('jQ1olc","[\\"' + audio + '\\"]').encode("utf-8")


def slowest_allowed_request_seconds(timeout: object) -> float:
    connect_then_read_seconds = timeout.connect_timeout + timeout.read_timeout
    if timeout.total is None:
        return connect_then_read_seconds
    return min(timeout.total, connect_then_read_seconds)


class SlowestAllowedStages:
    def __init__(self, clock: ManualClock, *, edge_answers: bool, gtts_answers: bool) -> None:
        self.clock = clock
        self.edge_answers = edge_answers
        self.gtts_answers = gtts_answers
        self.edge_timeouts: list[float] = []
        self.gtts_timeouts: list[object] = []
        self.ffmpeg_timeouts: list[float] = []

    def run_edge_request(self, request, timeout_seconds: float) -> None:
        self.edge_timeouts.append(timeout_seconds)
        self.clock.now += timeout_seconds
        if not self.edge_answers:
            request.close()
            raise asyncio.TimeoutError
        asyncio.new_event_loop().run_until_complete(request)

    def send_gtts_request(self, request, **kwargs: object):
        timeout = kwargs["timeout"]
        self.gtts_timeouts.append(timeout)
        if not self.gtts_answers:
            self.clock.now += timeout.connect_timeout
            raise requests.exceptions.ConnectTimeout("stalled")
        self.clock.now += slowest_allowed_request_seconds(timeout)
        return TranslateResponse(request)

    def run_ffmpeg(self, command: list[str], **kwargs: object):
        self.ffmpeg_timeouts.append(kwargs["timeout"])
        self.clock.now += kwargs["timeout"]
        stdout = b"OggS-encoded" if "libopus" in command else speech_wav()
        return subprocess.CompletedProcess(command, 0, stdout=stdout, stderr=b"")

    def patched(self):
        class SlowEdge:
            def __init__(self, **_kwargs: object) -> None:
                pass

            async def save(self, path: str) -> None:
                Path(path).write_bytes(b"edge-mp3")

        real_import_module = app.import_module

        def import_with_slow_edge(name: str):
            if name == "edge_tts":
                return type("SlowEdgeModule", (), {"Communicate": SlowEdge})()
            return real_import_module(name)

        return (
            patch.object(app, "import_module", side_effect=import_with_slow_edge),
            patch.object(
                app, "run_without_joining_executor_threads", self.run_edge_request
            ),
            patch.object(requests.Session, "send", self.send_gtts_request),
            patch.object(app, "ffmpeg_path", return_value="ffmpeg"),
            patch.object(app.subprocess, "run", side_effect=self.run_ffmpeg),
            patch.object(app, "edge_recent_failure", app.RecentFailureMemory(60.0)),
        )


class SynthTotalBudgetTest(unittest.TestCase):
    def setUp(self) -> None:
        self.clock = ManualClock()

    def run_stages(self, stages: SlowestAllowedStages, voice_key: str, seconds: float):
        patchers = stages.patched()
        for patcher in patchers:
            patcher.start()
            self.addCleanup(patcher.stop)
        with app.synth_budget_scope(app.SynthBudget(seconds, clock=self.clock)):
            return app.synthesize_audio(
                MULTI_REQUEST_TEXT, voice_key, 1.0, app.MEDIA_TYPE_OGG
            )

    def test_every_gtts_request_shares_one_deadline(self) -> None:
        stages = SlowestAllowedStages(self.clock, edge_answers=True, gtts_answers=True)
        started_at = self.clock.now

        with patch.object(app, "GTTS_TIMEOUT", (1.0, 2.0)):
            result = self.run_stages(stages, "gtts-ko", 8.0)

        self.assertEqual("gtts", result.provider_name)
        self.assertGreater(len(stages.gtts_timeouts), 3)
        self.assertEqual(
            [8.0, 5.0, 2.0],
            [timeout.total for timeout in stages.gtts_timeouts[:3]],
        )
        for request_after_the_deadline in stages.gtts_timeouts[3:]:
            self.assertLessEqual(
                request_after_the_deadline.total, SPENT_BUDGET_SLACK_SECONDS
            )
        self.assertLessEqual(
            self.clock.now - started_at, 8.0 + SPENT_BUDGET_SLACK_SECONDS
        )

    def test_gtts_requests_without_a_budget_keep_their_configured_timeouts(
        self,
    ) -> None:
        stages = SlowestAllowedStages(self.clock, edge_answers=True, gtts_answers=True)
        for patcher in stages.patched():
            patcher.start()
            self.addCleanup(patcher.stop)

        with patch.object(app, "GTTS_TIMEOUT", (0.5, 1.5)):
            app.synthesize_audio(MULTI_REQUEST_TEXT, "gtts-ko", 1.0, app.MEDIA_TYPE_OGG)

        self.assertGreater(len(stages.gtts_timeouts), 2)
        self.assertEqual(
            {(None, 0.5, 1.5)},
            {
                (timeout.total, timeout.connect_timeout, timeout.read_timeout)
                for timeout in stages.gtts_timeouts
            },
        )
        self.assertEqual({app.FFMPEG_TIMEOUT_SECONDS}, set(stages.ffmpeg_timeouts))

    def test_ffmpeg_timeout_is_capped_by_the_remaining_budget(self) -> None:
        stages = SlowestAllowedStages(self.clock, edge_answers=True, gtts_answers=True)
        ffmpeg_cap = app.FFMPEG_TIMEOUT_SECONDS

        with patch.object(app, "EDGE_PROVIDER_TIMEOUT_SECONDS", 1.0):
            self.run_stages(stages, "edge-female", ffmpeg_cap + 5.0)

        self.assertEqual([ffmpeg_cap, 4.0], stages.ffmpeg_timeouts[:2])
        self.assertEqual({0.0}, set(stages.ffmpeg_timeouts[2:]))

    def test_slowest_request_at_defaults_ends_before_the_go_client_gives_up(
        self,
    ) -> None:
        scenarios = (
            ("edge stalls, fallback is slow, ffmpeg is slow", False, True),
            ("edge stalls, fallback stalls", False, False),
            ("edge is slow, ffmpeg is slow", True, True),
        )
        for name, edge_answers, gtts_answers in scenarios:
            with self.subTest(name):
                clock = self.clock = ManualClock()
                stages = SlowestAllowedStages(
                    clock, edge_answers=edge_answers, gtts_answers=gtts_answers
                )
                request_arrived_at = clock.now
                clock_budget = app.SynthBudget(app.EDGE_SYNTH_BUDGET_SECONDS, clock=clock)
                clock.now += app.SYNTH_SLOT_WAIT_SECONDS
                patchers = stages.patched()
                for patcher in patchers:
                    patcher.start()
                try:
                    with app.synth_budget_scope(clock_budget):
                        try:
                            app.synthesize_audio(
                                MULTI_REQUEST_TEXT, "edge-female", 1.0, app.MEDIA_TYPE_OGG
                            )
                        except app.ProviderFailureError:
                            pass
                finally:
                    for patcher in patchers:
                        patcher.stop()

                elapsed_seconds = clock.now - request_arrived_at
                self.assertEqual([app.EDGE_PROVIDER_TIMEOUT_SECONDS], stages.edge_timeouts)
                self.assertGreater(
                    elapsed_seconds,
                    app.SYNTH_SLOT_WAIT_SECONDS + app.EDGE_PROVIDER_TIMEOUT_SECONDS,
                )
                self.assertLessEqual(
                    elapsed_seconds,
                    app.EDGE_SYNTH_BUDGET_SECONDS + SPENT_BUDGET_SLACK_SECONDS,
                )
                self.assertLessEqual(
                    elapsed_seconds + REQUIRED_MARGIN_SECONDS,
                    GO_CLIENT_DEFAULT_SYNTH_TIMEOUT_SECONDS,
                )


class SlotWaitBudgetTest(unittest.IsolatedAsyncioTestCase):
    async def test_time_spent_waiting_for_a_slot_counts_against_the_budget(self) -> None:
        clock = ManualClock()
        granted_waits: list[float] = []
        remaining_in_worker: list[float] = []

        class SlowlyFreedSlots(app.SynthSlots):
            async def acquire(self, wait_seconds: float) -> bool:
                granted_waits.append(wait_seconds)
                clock.now += wait_seconds
                return await super().acquire(wait_seconds)

        def synthesize(*_args: object) -> object:
            remaining_in_worker.append(app.remaining_budget_seconds())
            return app.SynthesizeResult(b"wav", "gtts", 0, app.MEDIA_TYPE_WAV)

        with patch.object(app, "synth_slots", SlowlyFreedSlots(1)), patch.object(
            app, "SYNTH_SLOT_WAIT_SECONDS", 3.0
        ), patch.object(app, "synthesize_audio", side_effect=synthesize):
            await app.run_synthesis(
                "안녕하세요",
                "edge-female",
                1.0,
                app.MEDIA_TYPE_WAV,
                budget=app.SynthBudget(20.0, clock=clock),
            )
            await app.run_synthesis(
                "안녕하세요",
                "edge-female",
                1.0,
                app.MEDIA_TYPE_WAV,
                budget=app.SynthBudget(2.0, clock=clock),
            )

        self.assertEqual([3.0, 2.0], granted_waits)
        self.assertEqual([17.0, 0.0], remaining_in_worker)

    async def test_only_edge_voice_requests_run_under_the_budget(self) -> None:
        remaining_in_worker: list[float] = []

        def synthesize(*_args: object) -> object:
            remaining_in_worker.append(app.remaining_budget_seconds())
            return app.SynthesizeResult(b"wav", "gtts", 0, app.MEDIA_TYPE_WAV)

        with patch.object(app, "synth_slots", app.SynthSlots(1)), patch.object(
            app, "synthesize_audio", side_effect=synthesize
        ):
            for voice_key in ("edge-female", "gtts-ko", "cartesia-female"):
                await app.run_synthesis("안녕하세요", voice_key, 1.0, app.MEDIA_TYPE_WAV)

        edge_remaining, gtts_remaining, cartesia_remaining = remaining_in_worker
        self.assertLessEqual(edge_remaining, app.EDGE_SYNTH_BUDGET_SECONDS)
        self.assertEqual([math.inf, math.inf], [gtts_remaining, cartesia_remaining])

    def test_default_slot_wait_leaves_most_of_the_budget_for_synthesis(self) -> None:
        self.assertLessEqual(
            app.SYNTH_SLOT_WAIT_SECONDS, app.EDGE_SYNTH_BUDGET_SECONDS / 4
        )


if __name__ == "__main__":
    unittest.main()
