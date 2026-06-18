from __future__ import annotations

import hashlib
import re
from typing import Final


SENSITIVE_URL_RE: Final[re.Pattern[str]] = re.compile(
    r"https?://[^\s\"';]+", re.IGNORECASE
)
SENSITIVE_PATH_RE: Final[re.Pattern[str]] = re.compile(r"(?<!\w)/(?:[\w.-]+/)+[\w.-]+")
SENSITIVE_HEADER_RE: Final[re.Pattern[str]] = re.compile(
    r"(?i)\b(?:authorization|cookie)\s*:\s*(?:bearer\s+)?[^\s;]+"
)
SENSITIVE_COLON_SECRET_RE: Final[re.Pattern[str]] = re.compile(
    r"(?i)\b(?:access[_-]?token|api[_-]?key|auth(?:orization)?|cookie|"
    + r"password|proxy|refresh[_-]?token|secret|token)[\w.-]*\s*:\s*"
    + r"(?:bearer\s+)?[^\s;]+"
)
SENSITIVE_ASSIGNMENT_RE: Final[re.Pattern[str]] = re.compile(
    r"(?i)\b(?:access[_-]?token|api[_-]?key|auth(?:orization)?|cookie|"
    + r"password|proxy|refresh[_-]?token|secret|token)[\w.-]*\s*=\s*[^\s;]+"
)
SENSITIVE_SECRET_WORD_RE: Final[re.Pattern[str]] = re.compile(
    r"(?i)\b[\w.-]*(?:access[_-]?token|api[_-]?key|auth(?:orization)?|"
    + r"cookie|password|refresh[_-]?token|secret)[\w.-]*\b"
)
SENSITIVE_TEXT_RE: Final[re.Pattern[str]] = re.compile(
    r"(?i)((?:private\s+)?user\s+text|request body|raw body|traceback raw marker|"
    + r"traceback \(most recent call last\))"
)
DIAGNOSTIC_DETAIL_LIMIT_BYTES: Final = 240
DEFAULT_REJECTION_MESSAGE: Final = "text/model rejected"


def diagnostic_fingerprint(raw: str) -> str:
    digest = hashlib.sha256(raw.encode("utf-8", errors="replace")).hexdigest()
    return f"sha256:{digest[:16]}"


def truncate_detail(detail: str) -> str:
    encoded = detail.encode("utf-8")
    if len(encoded) <= DIAGNOSTIC_DETAIL_LIMIT_BYTES:
        return detail
    return (
        encoded[:DIAGNOSTIC_DETAIL_LIMIT_BYTES]
        .decode("utf-8", errors="ignore")
        .rstrip()
    )


def sanitize_error_detail(raw: str, *, fallback: str) -> str:
    detail = SENSITIVE_URL_RE.sub("http://<redacted_url>", raw)
    detail = SENSITIVE_HEADER_RE.sub("<redacted>", detail)
    detail = SENSITIVE_COLON_SECRET_RE.sub("<redacted>", detail)
    detail = SENSITIVE_ASSIGNMENT_RE.sub("<redacted>", detail)
    detail = SENSITIVE_PATH_RE.sub("<path>", detail)
    detail = SENSITIVE_SECRET_WORD_RE.sub("<redacted>", detail)
    detail = SENSITIVE_TEXT_RE.sub("<redacted>", detail)
    detail = re.sub(r"\s+", " ", detail).strip()
    if detail == "":
        detail = fallback
    return truncate_detail(detail)


def error_class_for(exc: BaseException) -> str:
    name = type(exc).__name__
    with_word_boundaries = re.sub(r"(.)([A-Z][a-z]+)", r"\1_\2", name)
    snake = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", with_word_boundaries).lower()
    return snake or "exception"


def safe_error_diagnostic(
    exc: BaseException,
    *,
    operation: str,
    fallback: str = "operation failed",
) -> dict[str, str]:
    raw = str(exc).strip() or type(exc).__name__
    return {
        "error_class": error_class_for(exc),
        "error_detail": sanitize_error_detail(raw, fallback=fallback),
        "error_fingerprint": diagnostic_fingerprint(raw),
        "error_operation": operation,
        "error_source": "tts_sidecar",
    }


def public_rejection_diagnostic(exc: BaseException) -> dict[str, str]:
    error_class = error_class_for(exc)
    code = str(getattr(exc, "code", "")).strip()
    default_message = str(
        getattr(exc, "default_message", DEFAULT_REJECTION_MESSAGE)
    ).strip()
    if default_message == "":
        default_message = DEFAULT_REJECTION_MESSAGE
    fingerprint_input = f"{error_class}:{code}:{default_message}"
    return {
        "error_class": error_class,
        "error_detail": default_message,
        "error_fingerprint": diagnostic_fingerprint(fingerprint_input),
        "error_operation": "synth_rejected",
        "error_source": "tts_sidecar",
    }


def operator_rejection_diagnostic(exc: BaseException) -> dict[str, str]:
    diagnostic = public_rejection_diagnostic(exc)
    raw = str(exc).strip()
    if raw == "":
        raw = type(exc).__name__
    diagnostic["error_fingerprint"] = diagnostic_fingerprint(
        sanitize_error_detail(raw, fallback=diagnostic["error_detail"])
    )
    return diagnostic
