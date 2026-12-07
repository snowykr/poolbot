from __future__ import annotations

import asyncio
import json
import os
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
peers = import_module("test_gtts_response_deadline")
cartesia_fixtures = import_module("test_cartesia")

BUDGET_SECONDS = peers.BUDGET_SECONDS
RETURN_MARGIN_SECONDS = peers.RETURN_MARGIN_SECONDS
WAV_HEAD = b"HTTP/1.1 200 OK\r\nContent-Type: audio/wav\r\n"
UNFINISHED_TLS_RECORD_HEAD = b"\x16\x03\x03\x40\x00"


def answer_with_audio(_peer: object, connection: socket.socket) -> None:
    audio = cartesia_fixtures.wav_bytes()
    connection.sendall(WAV_HEAD + b"Content-Length: %d\r\n\r\n" % len(audio) + audio)


def trickle_the_audio(peer: object, connection: socket.socket) -> None:
    connection.sendall(WAV_HEAD + b"Content-Length: 1000000\r\n\r\n")
    peer.trickle(connection, b"x")


class StalledHandshakePeer:
    def __init__(self) -> None:
        self._listener = socket.create_server(("127.0.0.1", 0))
        self.url = f"https://127.0.0.1:{self._listener.getsockname()[1]}/tts/bytes"
        self.client_left = threading.Event()
        self._stopped = threading.Event()
        threading.Thread(target=self._serve, daemon=True).start()

    def stop(self) -> None:
        self._stopped.set()
        self._listener.close()

    def _serve(self) -> None:
        try:
            connection, _ = self._listener.accept()
        except OSError:
            return
        with connection:
            connection.recv(65536)
            try:
                connection.sendall(UNFINISHED_TLS_RECORD_HEAD)
                while not self._stopped.wait(peers.TRICKLE_INTERVAL_SECONDS):
                    connection.sendall(b"\x00")
            except OSError:
                self.client_left.set()


class CartesiaResponseDeadlineTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.slots = app.SynthSlots(1)
        for patcher in (
            patch.object(app, "synth_slots", self.slots),
            patch.object(app, "SYNTH_SLOT_WAIT_SECONDS", 0.0),
            patch.dict(
                os.environ,
                {"CARTESIA_API_KEY": "key", "NO_PROXY": "127.0.0.1"},
                clear=False,
            ),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)

    def peer(self, respond) -> object:
        peer = peers.TranslatePeer(respond)
        self.addCleanup(peer.stop)
        patcher = patch.object(app, "CARTESIA_API_URL", peer.url)
        patcher.start()
        self.addCleanup(patcher.stop)
        return peer

    async def synthesize(self, budget_seconds: float) -> object:
        with patch.object(app, "SYNTH_BUDGET_SECONDS", budget_seconds):
            return await app.run_synthesis(
                "안녕하세요", "cartesia-haeun", 1.0, app.MEDIA_TYPE_WAV
            )

    async def test_trickled_response_ends_at_the_deadline_and_frees_the_slot(
        self,
    ) -> None:
        for respond in (trickle_the_audio, peers.trickle_the_headers):
            with self.subTest(respond=respond.__name__):
                peer = self.peer(respond)
                started_at = time.monotonic()

                with self.assertRaises(app.CartesiaProviderError) as raised:
                    await self.synthesize(BUDGET_SECONDS)

                self.assertLess(
                    time.monotonic() - started_at,
                    BUDGET_SECONDS + RETURN_MARGIN_SECONDS,
                )
                envelope = json.loads(app.cartesia_error_response(raised.exception).body)
                self.assertEqual(
                    ("provider_unavailable", True, "timeout"),
                    (
                        envelope["code"],
                        envelope["retryable"],
                        envelope["upstream_status_class"],
                    ),
                )
                self.assertTrue(await self.slots.acquire(0.0))
                self.slots.release()
                self.assertTrue(
                    await asyncio.get_running_loop().run_in_executor(
                        None, peer.client_left.wait, RETURN_MARGIN_SECONDS
                    )
                )

    async def test_deadline_during_the_tls_handshake_closes_the_connection(
        self,
    ) -> None:
        peer = StalledHandshakePeer()
        self.addCleanup(peer.stop)

        with patch.object(app, "CARTESIA_API_URL", peer.url):
            with self.assertRaises(app.CartesiaProviderError) as raised:
                await self.synthesize(BUDGET_SECONDS)

        self.assertEqual("timeout", raised.exception.upstream_status_class)
        self.assertTrue(
            await asyncio.get_running_loop().run_in_executor(
                None, peer.client_left.wait, RETURN_MARGIN_SECONDS
            )
        )

    async def test_saturated_resolver_pool_is_answered_as_a_provider_timeout(
        self,
    ) -> None:
        resolver_may_return = threading.Event()
        self.addCleanup(resolver_may_return.set)
        resolver_entered = threading.Event()

        def stuck_lookup() -> None:
            resolver_entered.set()
            resolver_may_return.wait(peers.TRICKLE_SECONDS)

        pool = app.ResolverExecutor(1, 0)
        pool.submit(stuck_lookup)
        self.assertTrue(resolver_entered.wait(peers.TRICKLE_SECONDS))
        started_at = time.monotonic()

        with patch.object(app, "resolver_executor", pool), patch.object(
            app, "CARTESIA_API_URL", "http://cartesia.invalid/tts/bytes"
        ):
            with self.assertRaises(app.CartesiaProviderError) as raised:
                await self.synthesize(peers.TRICKLE_SECONDS)

        self.assertLess(time.monotonic() - started_at, RETURN_MARGIN_SECONDS)
        self.assertEqual(
            ("provider_unavailable", "timeout"),
            (raised.exception.code, raised.exception.upstream_status_class),
        )
        self.assertTrue(
            any(
                isinstance(cause, app.ResolverSaturatedError)
                for cause in app.exception_chain(raised.exception)
            )
        )

    async def test_prompt_response_is_returned_under_the_same_deadline(self) -> None:
        self.peer(answer_with_audio)

        result = await self.synthesize(BUDGET_SECONDS + peers.TRICKLE_SECONDS)

        self.assertEqual(cartesia_fixtures.wav_bytes(), result.audio)
        self.assertEqual("cartesia", result.provider_name)


if __name__ == "__main__":
    unittest.main()
