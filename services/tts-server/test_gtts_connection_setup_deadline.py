from __future__ import annotations

import socket
import sys
import threading
import time
import unittest
from importlib import import_module
from pathlib import Path
from unittest.mock import patch

SIDECAR_DIR = Path(__file__).resolve().parent
if str(SIDECAR_DIR) not in sys.path:
    sys.path.insert(0, str(SIDECAR_DIR))
app = import_module("app")
gtts_transport = import_module("gtts.tts")
peers = import_module("test_gtts_response_deadline")

BUDGET_SECONDS = peers.BUDGET_SECONDS
RETURN_MARGIN_SECONDS = peers.RETURN_MARGIN_SECONDS
TIMER_SLACK_SECONDS = 0.05
PROVIDER_HOST = "gtts.invalid"
PROVIDER_PORT = 80
BLACKHOLED_ADDRESSES = (("192.0.2.1", PROVIDER_PORT), ("192.0.2.2", PROVIDER_PORT))
VOICE_PATHS = ("gtts-ko", "edge-female")
real_getaddrinfo = socket.getaddrinfo
real_connect = socket.socket.connect


def resolved(addresses: tuple[tuple[str, int], ...]) -> list[tuple[object, ...]]:
    return [
        (socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", address)
        for address in addresses
    ]


class Blackhole:
    def __init__(self) -> None:
        self._guard = threading.Lock()
        self._released = threading.Event()
        self.granted_timeouts: list[float] = []
        self.connecting = 0

    def release(self) -> None:
        self._released.set()

    def swallow(self, connecting: socket.socket) -> None:
        timeout_seconds = connecting.gettimeout()
        with self._guard:
            self.granted_timeouts.append(timeout_seconds)
            self.connecting += 1
        try:
            self._released.wait(timeout_seconds)
        finally:
            with self._guard:
                self.connecting -= 1
        raise socket.timeout("timed out")


def connecting_through(blackhole: Blackhole):
    def connect(connecting: socket.socket, address: tuple[object, ...]) -> None:
        if address in BLACKHOLED_ADDRESSES:
            blackhole.swallow(connecting)
        return real_connect(connecting, address)

    return connect


def refusing_the_first_address(
    connecting: socket.socket, address: tuple[object, ...]
) -> None:
    if address == BLACKHOLED_ADDRESSES[0]:
        raise ConnectionRefusedError("refused")
    return real_connect(connecting, address)


class GttsConnectionSetupDeadlineTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.slots = app.SynthSlots(1)
        self.lookup_may_return = threading.Event()
        self.addCleanup(self.lookup_may_return.set)
        self.lookup_entered = threading.Event()
        self.provider_addresses: list[tuple[object, ...]] | None = None
        for patcher in (
            patch.object(app, "synth_slots", self.slots),
            patch.object(app, "SYNTH_SLOT_WAIT_SECONDS", 0.0),
            patch.object(app, "SYNTH_BUDGET_SECONDS", BUDGET_SECONDS),
            patch.object(app, "synthesize_edge", side_effect=peers.edge_is_down),
            patch.object(app, "edge_recent_failure", app.RecentFailureMemory(60.0)),
            patch.object(app, "gtts_resolver_executor", app.ResolverExecutor(2, 1)),
            patch.object(
                gtts_transport.urllib.request, "getproxies", return_value={}
            ),
            patch.object(
                gtts_transport,
                "_translate_url",
                return_value=f"http://{PROVIDER_HOST}:{PROVIDER_PORT}/",
            ),
            patch.object(socket, "getaddrinfo", side_effect=self.look_up),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)

    def look_up(self, host: object, *args: object, **kwargs: object) -> object:
        if host != PROVIDER_HOST:
            return real_getaddrinfo(host, *args, **kwargs)
        if self.provider_addresses is None:
            self.lookup_entered.set()
            self.lookup_may_return.wait(peers.TRICKLE_SECONDS)
            raise socket.gaierror(socket.EAI_NONAME, "lookup was released")
        return self.provider_addresses

    async def assert_fails_by_the_deadline_and_frees_the_slot(
        self, voice_key: str, deadline_seconds: float
    ) -> None:
        started_at = time.monotonic()

        with self.assertRaises(app.ProviderFailureError):
            await app.run_synthesis("안녕하세요", voice_key, 1.0, app.MEDIA_TYPE_OGG)

        self.assertLess(time.monotonic() - started_at, deadline_seconds)
        self.assertTrue(await self.slots.acquire(0.0))
        self.slots.release()

    async def test_lookup_that_never_returns_ends_at_the_deadline(self) -> None:
        for voice_key in VOICE_PATHS:
            with self.subTest(voice_key=voice_key):
                self.lookup_entered.clear()

                await self.assert_fails_by_the_deadline_and_frees_the_slot(
                    voice_key, BUDGET_SECONDS + RETURN_MARGIN_SECONDS
                )

                self.assertTrue(self.lookup_entered.is_set())

    async def test_saturated_resolver_pool_fails_the_request_at_once(self) -> None:
        pool = app.ResolverExecutor(1, 0)
        pool.submit(self.look_up, PROVIDER_HOST)
        self.assertTrue(self.lookup_entered.wait(peers.TRICKLE_SECONDS))

        with patch.object(app, "gtts_resolver_executor", pool), patch.object(
            app, "SYNTH_BUDGET_SECONDS", peers.TRICKLE_SECONDS
        ):
            for voice_key in VOICE_PATHS:
                with self.subTest(voice_key=voice_key):
                    await self.assert_fails_by_the_deadline_and_frees_the_slot(
                        voice_key, RETURN_MARGIN_SECONDS
                    )

    async def test_blackholed_addresses_share_one_deadline(self) -> None:
        self.provider_addresses = resolved(BLACKHOLED_ADDRESSES)
        for voice_key in VOICE_PATHS:
            with self.subTest(voice_key=voice_key):
                blackhole = Blackhole()
                self.addCleanup(blackhole.release)

                with patch.object(
                    socket.socket, "connect", connecting_through(blackhole)
                ):
                    await self.assert_fails_by_the_deadline_and_frees_the_slot(
                        voice_key, BUDGET_SECONDS + RETURN_MARGIN_SECONDS
                    )

                self.assertEqual(0, blackhole.connecting)
                self.assertTrue(blackhole.granted_timeouts)
                self.assertLessEqual(
                    sum(blackhole.granted_timeouts),
                    BUDGET_SECONDS + TIMER_SLACK_SECONDS,
                )

    async def test_resolved_provider_is_reached_with_urllib3_socket_options(
        self,
    ) -> None:
        peer = peers.TranslatePeer(peers.answer_at_once)
        self.addCleanup(peer.stop)
        peer_address = ("127.0.0.1", int(peer.url.rsplit(":", 1)[1].rstrip("/")))
        self.provider_addresses = resolved((BLACKHOLED_ADDRESSES[0], peer_address))
        nagle_disabled: list[int] = []
        adopt = app.SeverableSockets.adopt

        def adopt_observed(sockets: object, connected: socket.socket) -> None:
            nagle_disabled.append(
                connected.getsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY)
            )
            adopt(sockets, connected)

        fetched: list[bytes] = []

        def render(mp3_audio: bytes) -> object:
            fetched.append(mp3_audio)
            return app.SynthesizeResult(b"OggS", "gtts", 0, app.MEDIA_TYPE_OGG)

        with patch.object(
            socket.socket, "connect", refusing_the_first_address
        ), patch.object(
            app.SeverableSockets, "adopt", autospec=True, side_effect=adopt_observed
        ), patch.object(
            app, "render_gtts_ogg", side_effect=render
        ), patch.object(
            app, "SYNTH_BUDGET_SECONDS", peers.TRICKLE_SECONDS
        ):
            await app.run_synthesis("안녕하세요", "gtts-ko", 1.0, app.MEDIA_TYPE_OGG)

        self.assertEqual([peers.PROVIDER_AUDIO], fetched)
        self.assertEqual(1, len(nagle_disabled))
        self.assertNotEqual(0, nagle_disabled[0])


if __name__ == "__main__":
    unittest.main()
