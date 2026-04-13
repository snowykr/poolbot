from __future__ import annotations

import json
import os
import sys
import time
import urllib.error
import urllib.request


DEFAULT_BASE_URL = "http://127.0.0.1:8080"
SUPPORTED_VOICE_KEYS = ("edge-female", "edge-male", "melo-female")
UNSUPPORTED_VOICE_KEY = "bad-key"
EXPECTED_ERROR_SNIPPET = "voice_key must be one of"
TEST_TEXT = "안녕하세요. PoolBot synth contract check입니다."


def http_request(
    method: str, path: str, payload: dict[str, object] | None = None
) -> tuple[int, dict[str, str], bytes]:
    base_url = os.getenv("MELOTTS_QA_BASE_URL", DEFAULT_BASE_URL).rstrip("/")
    data = None
    headers: dict[str, str] = {}
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"

    request = urllib.request.Request(
        base_url + path, data=data, headers=headers, method=method
    )
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            return response.status, dict(response.headers.items()), response.read()
    except urllib.error.HTTPError as exc:
        return exc.code, dict(exc.headers.items()), exc.read()


def header_value(headers: dict[str, str], name: str) -> str:
    needle = name.lower()
    for key, value in headers.items():
        if key.lower() == needle:
            return value
    return ""


def assert_wav_contract(voice_key: str) -> None:
    status, headers, body = http_request(
        "POST",
        "/synthesize",
        {"text": TEST_TEXT, "voice_key": voice_key, "speed": 1.0},
    )
    if status != 200:
        raise AssertionError(
            f"{voice_key}: expected 200, got {status} with body {body!r}"
        )
    content_type = header_value(headers, "Content-Type")
    if "audio/wav" not in content_type:
        raise AssertionError(
            f"{voice_key}: expected audio/wav content-type, got {content_type!r}"
        )
    if len(body) < 12 or body[:4] != b"RIFF" or body[8:12] != b"WAVE":
        raise AssertionError(
            f"{voice_key}: expected RIFF....WAVE header, got {body[:12]!r}"
        )
    print(f"[PASS] {voice_key}: 200 audio/wav with RIFF....WAVE header")


def wait_until_ready(voice_key: str) -> None:
    for _ in range(90):
        status, _, body = http_request("GET", f"/readyz?voice_key={voice_key}")
        if status == 200:
            return
        if voice_key != "melo-female":
            raise AssertionError(
                f"{voice_key}: expected immediate readiness, got {status} with body {body!r}"
            )
        time.sleep(2)
    raise AssertionError(f"{voice_key}: timed out waiting for voice-specific readiness")


def assert_bounded_unsupported_voice_error() -> None:
    status, headers, body = http_request(
        "POST",
        "/synthesize",
        {"text": TEST_TEXT, "voice_key": UNSUPPORTED_VOICE_KEY, "speed": 1.0},
    )
    if status != 400:
        raise AssertionError(
            f"{UNSUPPORTED_VOICE_KEY}: expected 400, got {status} with body {body!r}"
        )
    content_type = header_value(headers, "Content-Type")
    if "application/json" not in content_type:
        raise AssertionError(
            f"{UNSUPPORTED_VOICE_KEY}: expected application/json content-type, got {content_type!r}"
        )
    if len(body) > 512:
        raise AssertionError(
            f"{UNSUPPORTED_VOICE_KEY}: expected bounded error body, got {len(body)} bytes"
        )
    decoded_body = body.decode("utf-8", errors="replace")
    if EXPECTED_ERROR_SNIPPET not in decoded_body:
        raise AssertionError(
            f"{UNSUPPORTED_VOICE_KEY}: expected error body to contain {EXPECTED_ERROR_SNIPPET!r}, got {decoded_body!r}"
        )
    print(f"[PASS] {UNSUPPORTED_VOICE_KEY}: 400 bounded JSON error")


def assert_ready_after_error() -> None:
    status, _, body = http_request("GET", "/readyz")
    if status != 200:
        raise AssertionError(
            f"readyz: expected 200 after unsupported voice check, got {status} with body {body!r}"
        )
    payload = json.loads(body.decode("utf-8"))
    if payload.get("status") != "ready":
        raise AssertionError(f"readyz: expected ready status, got {payload!r}")
    edge = payload.get("edge")
    if not isinstance(edge, dict) or edge.get("status") != "ready":
        raise AssertionError(
            f"readyz: expected edge readiness details, got {payload!r}"
        )
    melo = payload.get("melo")
    if not isinstance(melo, dict) or melo.get("status") != "ready":
        raise AssertionError(
            f"readyz: expected melo readiness details, got {payload!r}"
        )
    print("[PASS] readyz: sidecar stayed healthy after unsupported voice request")


def main() -> int:
    print(
        f"Running live synth-contract QA against {os.getenv('MELOTTS_QA_BASE_URL', DEFAULT_BASE_URL)}"
    )
    for voice_key in SUPPORTED_VOICE_KEYS:
        wait_until_ready(voice_key)
        assert_wav_contract(voice_key)
    assert_bounded_unsupported_voice_error()
    assert_ready_after_error()
    print("All live /synthesize contract checks passed.")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        print(f"[FAIL] {exc}", file=sys.stderr)
        raise
