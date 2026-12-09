from __future__ import annotations

import asyncio
import socket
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
gtts_transport = import_module("gtts.tts")
peers = import_module("test_gtts_response_deadline")

PROVIDER_HOST = "gtts.invalid"
real_getaddrinfo = socket.getaddrinfo


class GttsResolverPoolIsolationTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.peer = peers.TranslatePeer(peers.answer_at_once)
        self.addCleanup(self.peer.stop)
        self.peer_port = int(self.peer.url.rsplit(":", 1)[1].rstrip("/"))
        self.edge_lookups_may_return = threading.Event()
        self.addCleanup(self.edge_lookups_may_return.set)
        self.edge_lookup_entered = threading.Event()
        self.edge_pool = app.ResolverExecutor(1, 1)
        test = self

        class ResolvingCommunicate:
            def __init__(self, **_kwargs: object) -> None:
                pass

            async def save(self, _path: str) -> None:
                await asyncio.get_running_loop().run_in_executor(
                    None, test.stuck_edge_lookup
                )

        edge_module = type("FakeEdgeModule", (), {"Communicate": ResolvingCommunicate})()

        def load(name: str) -> object:
            return edge_module if name == "edge_tts" else import_module(name)

        for patcher in (
            patch.object(app, "synth_slots", app.SynthSlots(1)),
            patch.object(app, "edge_recent_failure", app.RecentFailureMemory(60.0)),
            patch.object(app, "resolver_executor", self.edge_pool),
            patch.object(app, "import_module", side_effect=load),
            patch.object(
                gtts_transport.urllib.request, "getproxies", return_value={}
            ),
            patch.object(
                gtts_transport,
                "_translate_url",
                return_value=f"http://{PROVIDER_HOST}:{self.peer_port}/",
            ),
            patch.object(socket, "getaddrinfo", side_effect=self.look_up),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)

    def stuck_edge_lookup(self) -> None:
        self.edge_lookup_entered.set()
        self.edge_lookups_may_return.wait(peers.TRICKLE_SECONDS)

    def look_up(self, host: object, *args: object, **kwargs: object) -> object:
        if host != PROVIDER_HOST:
            return real_getaddrinfo(host, *args, **kwargs)
        return [
            (
                socket.AF_INET,
                socket.SOCK_STREAM,
                socket.IPPROTO_TCP,
                "",
                ("127.0.0.1", self.peer_port),
            )
        ]

    def fill_the_edge_pool(self) -> None:
        self.edge_pool.submit(self.stuck_edge_lookup)
        self.assertTrue(self.edge_lookup_entered.wait(peers.TRICKLE_SECONDS))
        self.edge_pool.submit(self.stuck_edge_lookup)
        self.assertEqual(1, self.edge_pool.queued)
        with self.assertRaises(app.ResolverSaturatedError):
            self.edge_pool.submit(self.stuck_edge_lookup)

    async def test_gtts_fallback_resolves_while_the_edge_pool_is_full(self) -> None:
        self.fill_the_edge_pool()
        fetched: list[bytes] = []

        def render(mp3_audio: bytes) -> object:
            fetched.append(mp3_audio)
            return app.SynthesizeResult(b"OggS", "gtts", 0, app.MEDIA_TYPE_OGG)

        with patch.object(app, "render_gtts_ogg", side_effect=render):
            result = await app.run_synthesis(
                "안녕하세요", "edge-female", 1.0, app.MEDIA_TYPE_OGG
            )

        self.assertEqual([peers.PROVIDER_AUDIO], fetched)
        self.assertEqual("edge", result.fallback_from)
        self.assertEqual(1, self.edge_pool.queued)


if __name__ == "__main__":
    unittest.main()
