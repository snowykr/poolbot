from __future__ import annotations

import asyncio
import base64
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

BUDGET_SECONDS = 0.3
RETURN_MARGIN_SECONDS = 0.7
TRICKLE_INTERVAL_SECONDS = 0.01
TRICKLE_SECONDS = 3.0
PROVIDER_AUDIO = b"provider-mp3"
RESPONSE_HEAD = b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\n"
AUDIO_LINE = (
    b'jQ1olc","[\\"' + base64.b64encode(PROVIDER_AUDIO) + b'\\"]\n'
)


class TranslatePeer:
    def __init__(self, respond) -> None:
        self._respond = respond
        self._listener = socket.create_server(("127.0.0.1", 0))
        self.url = f"http://127.0.0.1:{self._listener.getsockname()[1]}/"
        self.client_left = threading.Event()
        self._stopped = threading.Event()
        threading.Thread(target=self._serve, daemon=True).start()

    def stop(self) -> None:
        self._stopped.set()
        self._listener.close()

    def _serve(self) -> None:
        while True:
            try:
                connection, _ = self._listener.accept()
            except OSError:
                return
            threading.Thread(
                target=self._answer, args=(connection,), daemon=True
            ).start()

    def _answer(self, connection: socket.socket) -> None:
        with connection:
            request = b""
            while b"\r\n\r\n" not in request:
                request += connection.recv(65536)
            try:
                self._respond(self, connection)
            except OSError:
                self.client_left.set()

    def trickle(self, connection: socket.socket, payload: bytes) -> None:
        give_up_at = time.monotonic() + TRICKLE_SECONDS
        while time.monotonic() < give_up_at and not self._stopped.is_set():
            for byte in payload:
                connection.sendall(bytes([byte]))
                if self._stopped.wait(TRICKLE_INTERVAL_SECONDS):
                    return
                if time.monotonic() >= give_up_at:
                    return


def answer_at_once(_peer: TranslatePeer, connection: socket.socket) -> None:
    connection.sendall(
        RESPONSE_HEAD
        + b"Content-Length: %d\r\n\r\n" % len(AUDIO_LINE)
        + AUDIO_LINE
    )


def trickle_the_body(peer: TranslatePeer, connection: socket.socket) -> None:
    connection.sendall(RESPONSE_HEAD + b"Content-Length: 1000000\r\n\r\n")
    peer.trickle(connection, b"x")


def trickle_the_headers(peer: TranslatePeer, connection: socket.socket) -> None:
    connection.sendall(b"HTTP/1.1 200 OK\r\n")
    peer.trickle(connection, b"X-Slow: 1\r\n")


def edge_is_down(**_kwargs: object) -> object:
    raise app.ProviderFailureError("edge provider request failed")


class GttsResponseDeadlineTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.slots = app.SynthSlots(1)
        for patcher in (
            patch.object(app, "synth_slots", self.slots),
            patch.object(app, "SYNTH_SLOT_WAIT_SECONDS", 0.0),
            patch.object(app, "synthesize_edge", side_effect=edge_is_down),
            patch.object(app, "edge_recent_failure", app.RecentFailureMemory(60.0)),
            patch.object(
                gtts_transport.urllib.request, "getproxies", return_value={}
            ),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)

    def peer(self, respond) -> TranslatePeer:
        peer = TranslatePeer(respond)
        self.addCleanup(peer.stop)
        patcher = patch.object(gtts_transport, "_translate_url", return_value=peer.url)
        patcher.start()
        self.addCleanup(patcher.stop)
        return peer

    async def fall_back_to_gtts(self, budget_seconds: float) -> object:
        return await app.run_synthesis(
            "안녕하세요",
            "edge-female",
            1.0,
            app.MEDIA_TYPE_OGG,
            budget=app.SynthBudget(budget_seconds),
        )

    async def test_trickled_response_ends_at_the_deadline_and_frees_the_slot(
        self,
    ) -> None:
        for respond in (trickle_the_body, trickle_the_headers):
            with self.subTest(respond=respond.__name__):
                peer = self.peer(respond)
                started_at = time.monotonic()

                with self.assertRaises(app.ProviderFailureError):
                    await self.fall_back_to_gtts(BUDGET_SECONDS)

                self.assertLess(
                    time.monotonic() - started_at,
                    BUDGET_SECONDS + RETURN_MARGIN_SECONDS,
                )
                self.assertTrue(await self.slots.acquire(0.0))
                self.slots.release()
                self.assertTrue(
                    await asyncio.get_running_loop().run_in_executor(
                        None, peer.client_left.wait, RETURN_MARGIN_SECONDS
                    )
                )

    async def test_direct_gtts_voice_ends_a_trickled_response_at_its_budget(
        self,
    ) -> None:
        peer = self.peer(trickle_the_body)
        started_at = time.monotonic()

        with patch.object(app, "SYNTH_BUDGET_SECONDS", BUDGET_SECONDS):
            with self.assertRaises(app.ProviderFailureError):
                await app.run_synthesis(
                    "안녕하세요", "gtts-ko", 1.0, app.MEDIA_TYPE_OGG
                )

        self.assertLess(
            time.monotonic() - started_at, BUDGET_SECONDS + RETURN_MARGIN_SECONDS
        )
        self.assertTrue(await self.slots.acquire(0.0))
        self.slots.release()
        self.assertTrue(
            await asyncio.get_running_loop().run_in_executor(
                None, peer.client_left.wait, RETURN_MARGIN_SECONDS
            )
        )

    async def test_prompt_response_is_returned_under_the_same_deadline(self) -> None:
        self.peer(answer_at_once)
        fetched: list[bytes] = []

        def render(mp3_audio: bytes) -> object:
            fetched.append(mp3_audio)
            return app.SynthesizeResult(b"OggS", "gtts", 0, app.MEDIA_TYPE_OGG)

        with patch.object(app, "render_gtts_ogg", side_effect=render):
            result = await self.fall_back_to_gtts(BUDGET_SECONDS + TRICKLE_SECONDS)

        self.assertEqual([PROVIDER_AUDIO], fetched)
        self.assertEqual("edge", result.fallback_from)


class SeveredBeforeConnectingTest(unittest.TestCase):
    def test_socket_connected_after_the_deadline_is_shut_down_on_adoption(
        self,
    ) -> None:
        connected, peer = socket.socketpair()
        self.addCleanup(connected.close)
        self.addCleanup(peer.close)
        peer.settimeout(RETURN_MARGIN_SECONDS)
        sockets = app.SeverableSockets()
        self.addCleanup(sockets.close)

        sockets.sever()
        sockets.adopt(connected)

        self.assertEqual(b"", peer.recv(1))


if __name__ == "__main__":
    unittest.main()
