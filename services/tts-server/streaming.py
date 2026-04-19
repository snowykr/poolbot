from __future__ import annotations

import asyncio
import contextlib
import inspect
import time
from dataclasses import dataclass
from importlib import import_module
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from typing import Any, Protocol, cast

MEDIA_TYPE_OGG = "audio/ogg"
DEFAULT_STDOUT_CHUNK_SIZE = 4096
DEFAULT_STDERR_LIMIT = 4096
TERMINATE_TIMEOUT_SECONDS = 1.0
KILL_TIMEOUT_SECONDS = 1.0

ProviderEvent = Mapping[str, object]


class AsyncReadable(Protocol):
    async def read(self, size: int = -1) -> bytes: ...

    def close(self) -> object: ...

    async def wait_closed(self) -> object: ...


class AsyncWritable(Protocol):
    def write(self, data: bytes) -> object: ...

    async def drain(self) -> object: ...

    def close(self) -> object: ...

    async def wait_closed(self) -> object: ...


class CommunicateProtocol(Protocol):
    def stream(self) -> AsyncIterator[ProviderEvent]: ...


class SubprocessProtocol(Protocol):
    stdin: AsyncWritable | None
    stdout: AsyncReadable | None
    stderr: AsyncReadable | None
    returncode: int | None

    async def wait(self) -> int: ...

    def terminate(self) -> object: ...

    def kill(self) -> object: ...


class ProviderFailureFactory(Protocol):
    def __call__(self, message: str, *, transcode_ms: int = 0) -> Exception: ...


CommunicateFactory = Callable[..., CommunicateProtocol]
SubprocessFactory = Callable[..., Awaitable[SubprocessProtocol]]


@dataclass(frozen=True)
class AppContract:
    LocalConfigurationError: Callable[[str], Exception]
    ProviderFailureError: ProviderFailureFactory
    edge_rate_for_speed: Callable[[float], str]
    elapsed_ms: Callable[[float], int]
    ffmpeg_path: Callable[[], str | None]
    ffmpeg_required_error: str
    ffmpeg_timeout_seconds: float


def resolve_app_contract() -> AppContract:
    app_module = import_module("app")
    return AppContract(
        LocalConfigurationError=app_module.LocalConfigurationError,
        ProviderFailureError=app_module.ProviderFailureError,
        edge_rate_for_speed=app_module.edge_rate_for_speed,
        elapsed_ms=app_module.elapsed_ms,
        ffmpeg_path=app_module.ffmpeg_path,
        ffmpeg_required_error=app_module.FFMPEG_REQUIRED_ERROR,
        ffmpeg_timeout_seconds=app_module.FFMPEG_TIMEOUT_SECONDS,
    )


def build_ffmpeg_ogg_command(ffmpeg_binary: str) -> list[str]:
    return [
        ffmpeg_binary,
        "-hide_banner",
        "-loglevel",
        "error",
        "-y",
        "-i",
        "pipe:0",
        "-ac",
        "2",
        "-ar",
        "48000",
        "-c:a",
        "libopus",
        "-frame_duration",
        "20",
        "-f",
        "ogg",
        "pipe:1",
    ]


def create_provider_failure(
    contract: AppContract, message: str, *, transcode_ms: int
) -> Exception:
    return contract.ProviderFailureError(message, transcode_ms=max(0, transcode_ms))


def resolve_communicate_factory() -> CommunicateFactory:
    return import_module("edge_tts").Communicate


async def close_pipe(stream: Any) -> None:
    if stream is None:
        return

    close = getattr(stream, "close", None)
    if callable(close):
        result = close()
        if inspect.isawaitable(result):
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await cast(Awaitable[object], result)

    wait_closed = getattr(stream, "wait_closed", None)
    if callable(wait_closed):
        wait_result = wait_closed()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await cast(Awaitable[object], wait_result)


async def read_stderr(stream: Any, *, limit: int) -> str:
    if stream is None:
        return ""

    captured: list[bytes] = []
    remaining = max(0, limit)
    while True:
        chunk = await stream.read(1024)
        if not chunk:
            break
        if remaining > 0:
            captured.append(bytes(chunk[:remaining]))
            remaining -= len(chunk[:remaining])
    return b"".join(captured).decode("utf-8", errors="ignore").strip()


async def cancel_task(task: asyncio.Task[Any] | None) -> None:
    if task is None or task.done():
        return
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError, Exception):
        await task


async def ensure_process_stopped(
    process: SubprocessProtocol | None, *, wait_timeout: float
) -> None:
    if process is None or getattr(process, "returncode", None) is not None:
        return

    try:
        await asyncio.wait_for(process.wait(), timeout=wait_timeout)
        return
    except asyncio.TimeoutError:
        pass

    with contextlib.suppress(ProcessLookupError, AttributeError):
        process.terminate()

    try:
        await asyncio.wait_for(process.wait(), timeout=TERMINATE_TIMEOUT_SECONDS)
        return
    except asyncio.TimeoutError:
        pass

    with contextlib.suppress(ProcessLookupError, AttributeError):
        process.kill()

    with contextlib.suppress(asyncio.TimeoutError, Exception):
        await asyncio.wait_for(process.wait(), timeout=KILL_TIMEOUT_SECONDS)


async def cleanup_streaming_process(
    process: SubprocessProtocol | None,
    *,
    provider_task: asyncio.Task[Any] | None,
    stderr_task: asyncio.Task[Any] | None,
    wait_timeout: float,
) -> None:
    await cancel_task(provider_task)
    await cancel_task(stderr_task)

    if process is None:
        return

    await close_pipe(getattr(process, "stdin", None))
    await close_pipe(getattr(process, "stdout", None))
    await close_pipe(getattr(process, "stderr", None))
    await ensure_process_stopped(process, wait_timeout=wait_timeout)


async def pump_provider_audio(
    communicate: CommunicateProtocol,
    stdin: AsyncWritable,
    *,
    contract: AppContract,
    started_at: float,
) -> None:
    try:
        async for event in communicate.stream():
            if event.get("type") != "audio":
                continue
            audio_chunk = event.get("data")
            if not isinstance(audio_chunk, (bytes, bytearray)) or len(audio_chunk) == 0:
                continue
            stdin.write(bytes(audio_chunk))
            await stdin.drain()
    except asyncio.CancelledError:
        raise
    except (BrokenPipeError, ConnectionResetError, OSError) as exc:
        detail = str(exc).strip() or "broken pipe"
        raise create_provider_failure(
            contract,
            f"ffmpeg failed to transcode edge audio to {MEDIA_TYPE_OGG}: {detail}",
            transcode_ms=contract.elapsed_ms(started_at),
        ) from exc
    except Exception as exc:
        raise create_provider_failure(
            contract,
            "edge provider request failed",
            transcode_ms=contract.elapsed_ms(started_at),
        ) from exc
    finally:
        await close_pipe(stdin)


async def wait_for_task_result(task: asyncio.Task[Any] | None) -> Any:
    if task is None:
        return None
    return await task


async def stream_edge_ogg(
    *,
    text: str,
    edge_voice: str,
    speed: float,
    communicate_factory: CommunicateFactory | None = None,
    subprocess_factory: SubprocessFactory = cast(
        SubprocessFactory, asyncio.create_subprocess_exec
    ),
    app_contract: AppContract | None = None,
    stdout_chunk_size: int = DEFAULT_STDOUT_CHUNK_SIZE,
    stderr_limit: int = DEFAULT_STDERR_LIMIT,
) -> AsyncIterator[bytes]:
    contract = app_contract or resolve_app_contract()
    ffmpeg_binary = contract.ffmpeg_path()
    if ffmpeg_binary is None:
        raise contract.LocalConfigurationError(contract.ffmpeg_required_error)

    communicate_factory = communicate_factory or resolve_communicate_factory()
    try:
        communicate = communicate_factory(
            text=text,
            voice=edge_voice,
            rate=contract.edge_rate_for_speed(speed),
        )
    except Exception as exc:
        raise create_provider_failure(
            contract,
            "edge provider request failed",
            transcode_ms=0,
        ) from exc

    command = build_ffmpeg_ogg_command(ffmpeg_binary)
    started_at = time.perf_counter()
    try:
        process = await subprocess_factory(
            *command,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
    except FileNotFoundError as exc:
        raise contract.LocalConfigurationError(contract.ffmpeg_required_error) from exc
    except Exception as exc:
        detail = str(exc).strip() or exc.__class__.__name__
        raise create_provider_failure(
            contract,
            f"ffmpeg failed to transcode edge audio to {MEDIA_TYPE_OGG}: {detail}",
            transcode_ms=contract.elapsed_ms(started_at),
        ) from exc

    provider_task: asyncio.Task[Any] | None = None
    stderr_task: asyncio.Task[Any] | None = None
    yielded_output = False
    try:
        if process.stdin is None or process.stdout is None or process.stderr is None:
            raise create_provider_failure(
                contract,
                f"ffmpeg failed to transcode edge audio to {MEDIA_TYPE_OGG}: missing stdio pipe",
                transcode_ms=contract.elapsed_ms(started_at),
            )

        provider_task = asyncio.create_task(
            pump_provider_audio(
                communicate,
                process.stdin,
                contract=contract,
                started_at=started_at,
            )
        )
        stderr_task = asyncio.create_task(
            read_stderr(process.stderr, limit=stderr_limit)
        )

        while True:
            try:
                chunk = await asyncio.wait_for(
                    process.stdout.read(stdout_chunk_size),
                    timeout=contract.ffmpeg_timeout_seconds,
                )
            except asyncio.TimeoutError as exc:
                raise create_provider_failure(
                    contract,
                    f"ffmpeg timed out transcoding edge audio to {MEDIA_TYPE_OGG}",
                    transcode_ms=contract.elapsed_ms(started_at),
                ) from exc
            if not chunk:
                break
            yielded_output = True
            yield bytes(chunk)

        provider_error: Exception | None = None
        try:
            await asyncio.wait_for(process.wait(), timeout=contract.ffmpeg_timeout_seconds)
        except asyncio.TimeoutError as exc:
            raise create_provider_failure(
                contract,
                f"ffmpeg timed out transcoding edge audio to {MEDIA_TYPE_OGG}",
                transcode_ms=contract.elapsed_ms(started_at),
            ) from exc

        if provider_task is not None and provider_task.done():
            try:
                await wait_for_task_result(provider_task)
            except Exception as exc:
                provider_error = exc

        stderr_text = ""
        if stderr_task is not None and stderr_task.done():
            try:
                stderr_text = await wait_for_task_result(stderr_task) or ""
            except Exception:
                stderr_text = ""

        if provider_error is not None:
            raise provider_error

        if process.returncode not in (0, None):
            detail = stderr_text or "ffmpeg exited unexpectedly"
            raise create_provider_failure(
                contract,
                f"ffmpeg failed to transcode edge audio to {MEDIA_TYPE_OGG}: {detail}",
                transcode_ms=contract.elapsed_ms(started_at),
            )

        if not yielded_output:
            raise create_provider_failure(
                contract,
                "edge synthesis produced empty audio",
                transcode_ms=contract.elapsed_ms(started_at),
            )
    finally:
        await cleanup_streaming_process(
            process,
            provider_task=provider_task,
            stderr_task=stderr_task,
            wait_timeout=contract.ffmpeg_timeout_seconds,
        )
