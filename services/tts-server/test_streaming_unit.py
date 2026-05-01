from __future__ import annotations

import asyncio
import sys
import unittest
from dataclasses import dataclass
from importlib import import_module
from pathlib import Path


SIDECAR_DIR = Path(__file__).resolve().parent
if str(SIDECAR_DIR) not in sys.path:
    sys.path.insert(0, str(SIDECAR_DIR))


app_module = import_module("app")
streaming_module = import_module("streaming")


class FakeAsyncWriter:
    def __init__(self) -> None:
        self.writes: list[bytes] = []
        self.closed = False
        self.wait_closed_called = False

    def write(self, data: bytes) -> None:
        self.writes.append(bytes(data))

    async def drain(self) -> None:
        return None

    def close(self) -> None:
        self.closed = True

    async def wait_closed(self) -> None:
        self.wait_closed_called = True


class FakeAsyncReader:
    def __init__(self, chunks: list[object], *, block_when_empty: bool = False) -> None:
        self._chunks = list(chunks)
        self.block_when_empty = block_when_empty
        self.closed = False
        self.wait_closed_called = False

    async def read(self, _size: int = -1) -> bytes:
        if self._chunks:
            chunk = self._chunks.pop(0)
            if isinstance(chunk, Exception):
                raise chunk
            if not isinstance(chunk, (bytes, bytearray)):
                raise TypeError(f"unsupported fake chunk type: {type(chunk)!r}")
            return bytes(chunk)
        if self.block_when_empty:
            await asyncio.Future()
        return b""

    def close(self) -> None:
        self.closed = True

    async def wait_closed(self) -> None:
        self.wait_closed_called = True


class CancelledCloseAsyncWriter(FakeAsyncWriter):
    async def wait_closed(self) -> None:
        self.wait_closed_called = True
        raise asyncio.CancelledError


class AwaitableCancelledCloseAsyncWriter:
    def __init__(self) -> None:
        self.writes: list[bytes] = []
        self.closed = False
        self.wait_closed_called = False

    def close(self):
        self.closed = True

        async def _cancel() -> None:
            raise asyncio.CancelledError

        return _cancel()

    async def wait_closed(self) -> None:
        self.wait_closed_called = True


class FakeCommunicate:
    def __init__(self, events: list[object]) -> None:
        self._events = list(events)

    async def stream(self):
        for event in self._events:
            if isinstance(event, Exception):
                raise event
            yield event


class BlockingCommunicate:
    def __init__(self) -> None:
        self.cancelled = False

    async def stream(self):
        try:
            yield {"type": "audio", "data": b"provider-audio"}
            await asyncio.Future()
        except asyncio.CancelledError:
            self.cancelled = True
            raise


class CloseTrackingAsyncIterator:
    def __init__(self) -> None:
        self.closed = False

    def __aiter__(self) -> "CloseTrackingAsyncIterator":
        return self

    async def __anext__(self) -> bytes:
        await asyncio.Future()
        raise StopAsyncIteration

    async def aclose(self) -> None:
        self.closed = True


@dataclass
class FakeProcess:
    stdin: FakeAsyncWriter | AwaitableCancelledCloseAsyncWriter
    stdout: FakeAsyncReader
    stderr: FakeAsyncReader
    returncode: int | None = 0
    terminate_called: bool = False
    kill_called: bool = False

    async def wait(self) -> int:
        while self.returncode is None:
            await asyncio.sleep(0)
        return self.returncode

    def terminate(self) -> None:
        self.terminate_called = True
        if self.returncode is None:
            self.returncode = -15

    def kill(self) -> None:
        self.kill_called = True
        if self.returncode is None:
            self.returncode = -9


def build_contract(
    *,
    ffmpeg_binary: str | None = "ffmpeg",
    ffmpeg_timeout_seconds: float = 0.05,
):
    return streaming_module.AppContract(
        LocalConfigurationError=app_module.LocalConfigurationError,
        ProviderFailureError=app_module.ProviderFailureError,
        edge_rate_for_speed=lambda speed: app_module.edge_rate_for_speed(speed),
        elapsed_ms=lambda _started_at: 17,
        ffmpeg_path=lambda: ffmpeg_binary,
        ffmpeg_required_error=app_module.FFMPEG_REQUIRED_ERROR,
        ffmpeg_timeout_seconds=ffmpeg_timeout_seconds,
    )


class StreamingUnitTest(unittest.IsolatedAsyncioTestCase):
    async def test_cleanup_streaming_process_ignores_cancelled_error_from_async_close(
        self,
    ) -> None:
        stdin = AwaitableCancelledCloseAsyncWriter()
        stdout = FakeAsyncReader([b""], block_when_empty=True)
        stderr = FakeAsyncReader([b""], block_when_empty=True)
        process = FakeProcess(
            stdin=stdin,
            stdout=stdout,
            stderr=stderr,
            returncode=None,
        )

        await streaming_module.cleanup_streaming_process(
            process,
            provider_task=None,
            stderr_task=None,
            wait_timeout=0,
        )

        self.assertTrue(stdin.closed)
        self.assertTrue(stdin.wait_closed_called)
        self.assertTrue(stdout.closed)
        self.assertTrue(stdout.wait_closed_called)
        self.assertTrue(stderr.closed)
        self.assertTrue(stderr.wait_closed_called)
        self.assertTrue(process.terminate_called or process.kill_called)

    async def test_cleanup_streaming_process_ignores_cancelled_error_from_pipe_close(
        self,
    ) -> None:
        stdin = CancelledCloseAsyncWriter()
        stdout = FakeAsyncReader([b""], block_when_empty=True)
        stderr = FakeAsyncReader([b""], block_when_empty=True)
        process = FakeProcess(
            stdin=stdin,
            stdout=stdout,
            stderr=stderr,
            returncode=None,
        )

        await streaming_module.cleanup_streaming_process(
            process,
            provider_task=None,
            stderr_task=None,
            wait_timeout=0,
        )

        self.assertTrue(stdin.closed)
        self.assertTrue(stdin.wait_closed_called)
        self.assertTrue(stdout.closed)
        self.assertTrue(stdout.wait_closed_called)
        self.assertTrue(stderr.closed)
        self.assertTrue(stderr.wait_closed_called)
        self.assertTrue(process.terminate_called or process.kill_called)

    async def test_iter_prefetched_stream_closes_remaining_chunks_when_aborted(self) -> None:
        remaining_chunks = CloseTrackingAsyncIterator()
        stream = app_module.iter_prefetched_stream(b"OggS", remaining_chunks)

        first_chunk = await anext(stream)

        self.assertEqual(b"OggS", first_chunk)
        self.assertFalse(remaining_chunks.closed)

        await stream.aclose()

        self.assertTrue(remaining_chunks.closed)

    async def test_stream_edge_ogg_filters_metadata_and_yields_progressively(self) -> None:
        process = FakeProcess(
            stdin=FakeAsyncWriter(),
            stdout=FakeAsyncReader([b"OggS", b"more-ogg", b""]),
            stderr=FakeAsyncReader([b""]),
            returncode=0,
        )

        async def fake_subprocess_factory(*command: object, **kwargs: object) -> FakeProcess:
            self.assertEqual("ffmpeg", command[0])
            self.assertIn("libopus", command)
            self.assertEqual(asyncio.subprocess.PIPE, kwargs["stdin"])
            self.assertEqual(asyncio.subprocess.PIPE, kwargs["stdout"])
            self.assertEqual(asyncio.subprocess.PIPE, kwargs["stderr"])
            return process

        communicate = FakeCommunicate(
            [
                {"type": "WordBoundary", "offset": 1},
                {"type": "audio", "data": b"mp3-one"},
                {"type": "SentenceBoundary", "offset": 2},
                {"type": "audio", "data": b"mp3-two"},
            ]
        )

        chunks = [
            chunk
            async for chunk in streaming_module.stream_edge_ogg(
                text="안녕하세요",
                edge_voice="ko-KR-SunHiNeural",
                speed=1.0,
                communicate_factory=lambda **_kwargs: communicate,
                subprocess_factory=fake_subprocess_factory,
                app_contract=build_contract(),
                stdout_chunk_size=4,
            )
        ]

        self.assertEqual([b"OggS", b"more-ogg"], chunks)
        self.assertEqual([b"mp3-one", b"mp3-two"], process.stdin.writes)
        self.assertTrue(process.stdin.closed)
        self.assertTrue(process.stdin.wait_closed_called)
        self.assertTrue(process.stdout.closed)
        self.assertTrue(process.stderr.closed)

    async def test_stream_edge_ogg_raises_pre_output_provider_failure(self) -> None:
        process = FakeProcess(
            stdin=FakeAsyncWriter(),
            stdout=FakeAsyncReader([b""]),
            stderr=FakeAsyncReader([b""]),
            returncode=0,
        )

        async def fake_subprocess_factory(*_args: object, **_kwargs: object) -> FakeProcess:
            return process

        communicate = FakeCommunicate(
            [
                {"type": "WordBoundary", "offset": 1},
                RuntimeError("provider boot failed"),
            ]
        )

        with self.assertRaises(app_module.ProviderFailureError) as exc_info:
            async for _chunk in streaming_module.stream_edge_ogg(
                text="안녕하세요",
                edge_voice="ko-KR-SunHiNeural",
                speed=1.0,
                communicate_factory=lambda **_kwargs: communicate,
                subprocess_factory=fake_subprocess_factory,
                app_contract=build_contract(),
            ):
                self.fail("no bytes should be yielded before the provider failure")

        self.assertEqual("edge provider request failed", str(exc_info.exception))
        self.assertEqual(17, exc_info.exception.transcode_ms)
        self.assertEqual([], process.stdin.writes)

    async def test_stream_edge_ogg_raises_local_configuration_error_when_ffmpeg_missing(
        self,
    ) -> None:
        with self.assertRaises(app_module.LocalConfigurationError) as exc_info:
            async for _chunk in streaming_module.stream_edge_ogg(
                text="안녕하세요",
                edge_voice="ko-KR-SunHiNeural",
                speed=1.0,
                communicate_factory=lambda **_kwargs: FakeCommunicate([]),
                app_contract=build_contract(ffmpeg_binary=None),
            ):
                self.fail("ffmpeg-missing path should fail before yielding bytes")

        self.assertEqual(app_module.FFMPEG_REQUIRED_ERROR, str(exc_info.exception))

    async def test_stream_edge_ogg_cleans_up_on_cancellation(self) -> None:
        process = FakeProcess(
            stdin=FakeAsyncWriter(),
            stdout=FakeAsyncReader([b"OggS"], block_when_empty=True),
            stderr=FakeAsyncReader([b""]),
            returncode=None,
        )
        communicate = BlockingCommunicate()

        async def fake_subprocess_factory(*_args: object, **_kwargs: object) -> FakeProcess:
            return process

        stream = streaming_module.stream_edge_ogg(
            text="안녕하세요",
            edge_voice="ko-KR-SunHiNeural",
            speed=1.0,
            communicate_factory=lambda **_kwargs: communicate,
            subprocess_factory=fake_subprocess_factory,
            app_contract=build_contract(),
        )

        first_chunk = await anext(stream)
        self.assertEqual(b"OggS", first_chunk)

        next_chunk_task = asyncio.create_task(anext(stream))
        await asyncio.sleep(0)
        next_chunk_task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await next_chunk_task
        await asyncio.sleep(0.1)

        self.assertTrue(communicate.cancelled)
        self.assertTrue(process.stdin.closed)
        self.assertTrue(process.stdin.wait_closed_called)
        self.assertTrue(process.stdout.closed)
        self.assertTrue(process.stdout.wait_closed_called)
        self.assertTrue(process.stderr.closed)
        self.assertTrue(process.stderr.wait_closed_called)
        self.assertTrue(process.terminate_called or process.kill_called)

    async def test_stream_edge_ogg_returns_promptly_when_provider_task_stalls_after_stdout_eof(
        self,
    ) -> None:
        process = FakeProcess(
            stdin=FakeAsyncWriter(),
            stdout=FakeAsyncReader([b"OggS", b""]),
            stderr=FakeAsyncReader([b""]),
            returncode=0,
        )
        communicate = BlockingCommunicate()

        async def fake_subprocess_factory(*_args: object, **_kwargs: object) -> FakeProcess:
            return process

        async def collect_chunks() -> list[bytes]:
            return [
                chunk
                async for chunk in streaming_module.stream_edge_ogg(
                    text="안녕하세요",
                    edge_voice="ko-KR-SunHiNeural",
                    speed=1.0,
                    communicate_factory=lambda **_kwargs: communicate,
                    subprocess_factory=fake_subprocess_factory,
                    app_contract=build_contract(),
                )
            ]

        chunks = await asyncio.wait_for(collect_chunks(), timeout=0.2)

        self.assertEqual([b"OggS"], chunks)
        self.assertTrue(communicate.cancelled)
        self.assertTrue(process.stdin.closed)
        self.assertTrue(process.stdin.wait_closed_called)
        self.assertTrue(process.stdout.closed)
        self.assertTrue(process.stderr.closed)

    async def test_stream_edge_ogg_enforces_ffmpeg_timeout_when_stderr_task_stalls(
        self,
    ) -> None:
        process = FakeProcess(
            stdin=FakeAsyncWriter(),
            stdout=FakeAsyncReader([b"OggS", b""]),
            stderr=FakeAsyncReader([], block_when_empty=True),
            returncode=None,
        )
        communicate = FakeCommunicate([{"type": "audio", "data": b"mp3-one"}])

        async def fake_subprocess_factory(*_args: object, **_kwargs: object) -> FakeProcess:
            return process

        async def consume_stream() -> None:
            async for _chunk in streaming_module.stream_edge_ogg(
                text="안녕하세요",
                edge_voice="ko-KR-SunHiNeural",
                speed=1.0,
                communicate_factory=lambda **_kwargs: communicate,
                subprocess_factory=fake_subprocess_factory,
                app_contract=build_contract(ffmpeg_timeout_seconds=0.05),
            ):
                pass

        with self.assertRaises(app_module.ProviderFailureError) as exc_info:
            await asyncio.wait_for(consume_stream(), timeout=0.2)

        self.assertEqual(
            "ffmpeg timed out transcoding edge audio to audio/ogg",
            str(exc_info.exception),
        )
        self.assertEqual(17, exc_info.exception.transcode_ms)
        self.assertTrue(process.terminate_called or process.kill_called)


if __name__ == "__main__":
    unittest.main()
