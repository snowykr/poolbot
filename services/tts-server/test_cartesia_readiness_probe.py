from __future__ import annotations

import asyncio
import sys
import unittest
from importlib import import_module
from pathlib import Path

SIDECAR_DIR = Path(__file__).resolve().parent
if str(SIDECAR_DIR) not in sys.path:
    sys.path.insert(0, str(SIDECAR_DIR))
app = import_module("app")
httpx = import_module("httpx")

API_KEY = "sk-cartesia-secret"
VOICE_COUNT = len(app.CARTESIA_VOICE_KEYS)
FIRST_VOICE_ID = next(iter(app.CARTESIA_VOICE_KEYS.values()))
LONG_OUTAGE_PROBES = 1100


class ManualClock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


class CartesiaVoicesApi:
    def __init__(self) -> None:
        self.requests: list[httpx.Request] = []
        self.status_code = 200
        self.first_voice_status_code: int | None = None
        self.error: Exception | None = None
        self.all_voices_requested = asyncio.Event()
        self.may_respond: asyncio.Event | None = None

    async def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if len(self.requests) % VOICE_COUNT == 0:
            self.all_voices_requested.set()
        if self.may_respond is not None:
            await self.may_respond.wait()
        if self.error is not None:
            raise self.error
        if (
            self.first_voice_status_code is not None
            and request.url.path.endswith(FIRST_VOICE_ID)
        ):
            return httpx.Response(self.first_voice_status_code)
        return httpx.Response(self.status_code)

    @property
    def probe_rounds(self) -> float:
        return len(self.requests) / VOICE_COUNT


class CartesiaReadinessProbeTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.clock = ManualClock()
        self.api = CartesiaVoicesApi()
        self.probe = app.CartesiaReadinessProbe(
            clock=self.clock, transport=httpx.MockTransport(self.api)
        )

    async def test_probe_requests_every_voice_with_the_api_key(self) -> None:
        self.assertEqual((True, None, None), await self.probe.check(API_KEY))

        self.assertEqual(
            sorted(
                f"{app.CARTESIA_VOICES_API_URL}/{voice_id}"
                for voice_id in app.CARTESIA_VOICE_KEYS.values()
            ),
            sorted(str(request.url) for request in self.api.requests),
        )
        for request in self.api.requests:
            self.assertEqual(f"Bearer {API_KEY}", request.headers["authorization"])
            self.assertEqual(
                app.CARTESIA_API_VERSION, request.headers["cartesia-version"]
            )

    async def test_probe_classifies_upstream_statuses(self) -> None:
        cases = (
            (200, None, (True, None, None)),
            (200, 401, (False, "provider_auth_failed", "http_401")),
            (200, 403, (False, "provider_auth_failed", "http_403")),
            (200, 404, (False, "voice_access_failed", "http_404")),
            (200, 429, (False, "rate_limited", "http_429")),
            (200, 422, (False, "provider_request_rejected", "http_422")),
            (200, 418, (False, "provider_request_rejected", "http_4xx_other")),
            (200, 502, (False, "provider_unavailable", "http_5xx")),
            (429, 401, (False, "provider_auth_failed", "http_401")),
            (500, 429, (False, "rate_limited", "http_429")),
        )
        for status_code, first_voice_status_code, expected in cases:
            with self.subTest(
                status_code=status_code, first_voice_status_code=first_voice_status_code
            ):
                self.api.status_code = status_code
                self.api.first_voice_status_code = first_voice_status_code

                self.assertEqual(
                    expected, await self.probe.check(API_KEY, force_refresh=True)
                )
                self.clock.now += app.CARTESIA_RATE_LIMIT_BACKOFF_MAX_SECONDS

    async def test_transport_failure_is_unavailable_and_logged_without_the_key(
        self,
    ) -> None:
        self.api.error = httpx.ConnectError(f"connect failed for key {API_KEY}")

        with self.assertLogs(app.logger, level="WARNING") as captured:
            result = await self.probe.check(API_KEY)

        self.assertEqual((False, "provider_unavailable", "transport"), result)
        logs = "\n".join(captured.output)
        self.assertIn('error_operation="cartesia_readiness_probe"', logs)
        self.assertIn('error_class="connect_error"', logs)
        self.assertNotIn(API_KEY, logs)

    async def test_upstream_rejection_is_logged_once_per_probe(self) -> None:
        self.api.status_code = 401

        with self.assertLogs(app.logger, level="WARNING") as captured:
            await self.probe.check(API_KEY)
            await self.probe.check(API_KEY)

        self.assertEqual(1, len(captured.output))
        self.assertIn('error_code="provider_auth_failed"', captured.output[0])
        self.assertIn('upstream_status_class="http_401"', captured.output[0])
        self.assertNotIn(API_KEY, captured.output[0])

    async def test_results_are_cached_until_their_ttl_expires(self) -> None:
        cases = (
            (200, app.CARTESIA_READINESS_CACHE_TTL_SECONDS),
            (401, app.CARTESIA_READINESS_CACHE_TTL_SECONDS),
            (503, app.CARTESIA_RETRYABLE_FAILURE_CACHE_TTL_SECONDS),
        )
        for status_code, ttl_seconds in cases:
            with self.subTest(status_code=status_code):
                api = CartesiaVoicesApi()
                api.status_code = status_code
                probe = app.CartesiaReadinessProbe(
                    clock=self.clock, transport=httpx.MockTransport(api)
                )

                await probe.check(API_KEY)
                self.clock.now += ttl_seconds - 0.5
                await probe.check(API_KEY)
                self.assertEqual(1, api.probe_rounds)

                self.clock.now += 0.5
                await probe.check(API_KEY)
                self.assertEqual(2, api.probe_rounds)

    async def test_cache_is_scoped_to_the_api_key(self) -> None:
        await self.probe.check(API_KEY)
        await self.probe.check("another-key")

        self.assertEqual(2, self.api.probe_rounds)

    async def test_forced_refresh_bypasses_the_cache(self) -> None:
        await self.probe.check(API_KEY)
        await self.probe.check(API_KEY, force_refresh=True)

        self.assertEqual(2, self.api.probe_rounds)

    async def test_rate_limit_backs_off_exponentially_up_to_the_cap(self) -> None:
        self.api.status_code = 429
        initial = app.CARTESIA_RATE_LIMIT_BACKOFF_INITIAL_SECONDS
        cap = app.CARTESIA_RATE_LIMIT_BACKOFF_MAX_SECONDS
        expected_waits = [min(cap, initial * 2**step) for step in range(8)]

        for probes_so_far, wait_seconds in enumerate(expected_waits):
            await self.probe.check(API_KEY)
            self.assertEqual(probes_so_far + 1, self.api.probe_rounds)

            self.clock.now += wait_seconds - 0.5
            await self.probe.check(API_KEY)
            self.assertEqual(probes_so_far + 1, self.api.probe_rounds)
            self.clock.now += 0.5

        self.assertEqual([cap, cap], expected_waits[-2:])

    async def test_rate_limit_backoff_stays_at_the_cap_through_a_long_outage(
        self,
    ) -> None:
        self.api.status_code = 429
        cap = app.CARTESIA_RATE_LIMIT_BACKOFF_MAX_SECONDS

        for _probe in range(LONG_OUTAGE_PROBES):
            self.assertEqual(
                (False, "rate_limited", "http_429"), await self.probe.check(API_KEY)
            )
            self.clock.now += cap

        self.assertEqual(LONG_OUTAGE_PROBES, self.api.probe_rounds)
        self.clock.now -= 0.5
        await self.probe.check(API_KEY)
        self.assertEqual(LONG_OUTAGE_PROBES, self.api.probe_rounds)

    async def test_forced_refresh_does_not_bypass_a_rate_limit_backoff(self) -> None:
        self.api.status_code = 429

        first = await self.probe.check(API_KEY)
        refreshed = await self.probe.check(API_KEY, force_refresh=True)

        self.assertEqual((False, "rate_limited", "http_429"), first)
        self.assertEqual(first, refreshed)
        self.assertEqual(1, self.api.probe_rounds)

    async def test_recovery_resets_the_rate_limit_backoff(self) -> None:
        initial = app.CARTESIA_RATE_LIMIT_BACKOFF_INITIAL_SECONDS
        self.api.status_code = 429
        await self.probe.check(API_KEY)
        self.clock.now += initial
        await self.probe.check(API_KEY)
        self.clock.now += initial * 2

        self.api.status_code = 200
        self.assertEqual((True, None, None), await self.probe.check(API_KEY))
        self.api.status_code = 429
        await self.probe.check(API_KEY, force_refresh=True)
        rounds_after_relapse = self.api.probe_rounds

        self.clock.now += initial
        await self.probe.check(API_KEY)
        self.assertEqual(rounds_after_relapse + 1, self.api.probe_rounds)

    async def test_concurrent_checks_share_one_probe(self) -> None:
        self.api.may_respond = asyncio.Event()

        checks = [
            asyncio.ensure_future(self.probe.check(API_KEY, force_refresh=forced))
            for forced in (False, False, True)
        ]
        await self.api.all_voices_requested.wait()
        self.api.may_respond.set()
        results = await asyncio.gather(*checks)

        self.assertEqual([(True, None, None)] * 3, results)
        self.assertEqual(1, self.api.probe_rounds)


if __name__ == "__main__":
    unittest.main()
