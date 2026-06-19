from __future__ import annotations

import hashlib
import re
from typing import Final


SENSITIVE_URL_RE: Final[re.Pattern[str]] = re.compile(
    r"https?://[^\s\"';]+", re.IGNORECASE
)
SENSITIVE_URL_USERINFO_RE: Final[re.Pattern[str]] = re.compile(
    r"\b([a-z][a-z0-9+.-]*://)[^\s/@]+(?::[^\s/@]+)?@([^\s\"']+)",
    re.IGNORECASE,
)
SENSITIVE_PATH_RE: Final[re.Pattern[str]] = re.compile(r"(?<!\w)/(?:[\w.-]+/)+[\w.-]+")
SENSITIVE_AUTH_CHALLENGE_HEADER_RE: Final[re.Pattern[str]] = re.compile(
    r"(?i)\b(?:(?:proxy-)?(?:authorization|authenticate)|www-authenticate)\s*:\s*"
    + r"(?:aws4-hmac-sha256|digest|mac|negotiate|ntlm|oauth)\s+[^;]+;?"
)
SENSITIVE_AUTHENTICATE_TOKEN_HEADER_RE: Final[re.Pattern[str]] = re.compile(
    r"(?i)\b(?:(?:proxy-)?authenticate|www-authenticate)\s*:\s*"
    + r"(?:(?:bearer|basic)\s+)?[^\s;]+"
)
SENSITIVE_HEADER_RE: Final[re.Pattern[str]] = re.compile(
    r"(?i)\b(?:proxy-)?(?:auth|authorization)\s*:\s*"
    + r"(?:(?:bearer|basic)\s+)?[^\s;]+"
)
SENSITIVE_COOKIE_HEADER_RE: Final[re.Pattern[str]] = re.compile(
    r"(?i)\b(?:cookie)\s*:\s*[^;\s]+(?:\s*;\s*[^;\s]+)*"
)
SENSITIVE_COLON_SECRET_RE: Final[re.Pattern[str]] = re.compile(
    r"(?i)\b(?:access[_-]?token|api[_-]?key|auth|"
    + r"password|proxy|refresh[_-]?token|secret|token)[\w.-]*\s*:\s*"
    + r"(?:(?:bearer|basic)\s+)?[^\s;]+"
)
SENSITIVE_AUTH_CHALLENGE_ASSIGNMENT_RE: Final[re.Pattern[str]] = re.compile(
    r"(?i)\b(?:auth|(?:proxy-)?(?:authorization|authenticate)|www-authenticate)"
    + r"\s*=?\s*"
    + r"(?:aws4-hmac-sha256|digest|mac|negotiate|ntlm|oauth)\s+[^;]+;?"
)
SENSITIVE_ASSIGNMENT_RE: Final[re.Pattern[str]] = re.compile(
    r"(?i)\b(?:access[_-]?token|api[_-]?key|auth(?:orization)?|cookie|"
    + r"password|proxy|refresh[_-]?token|secret|token)[\w.-]*\s*=\s*"
    + r"(?:(?:bearer|basic)\s+)?[^\s;]+"
)
SENSITIVE_SECRET_WORD_RE: Final[re.Pattern[str]] = re.compile(
    r"(?i)(?<![-\w])(?:access[_-]?token|api[_-]?key|auth(?:orization)?|"
    + r"cookie|password|refresh[_-]?token|secret)\b"
    + r"(?!\s+(?:failed|expired|required)\b)"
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
    detail = SENSITIVE_URL_USERINFO_RE.sub(r"\1<redacted>@\2", detail)
    detail = SENSITIVE_AUTH_CHALLENGE_HEADER_RE.sub("<redacted>", detail)
    detail = SENSITIVE_AUTHENTICATE_TOKEN_HEADER_RE.sub("<redacted>", detail)
    detail = SENSITIVE_HEADER_RE.sub("<redacted>", detail)
    detail = SENSITIVE_COOKIE_HEADER_RE.sub("<redacted>", detail)
    detail = SENSITIVE_COLON_SECRET_RE.sub("<redacted>", detail)
    detail = SENSITIVE_AUTH_CHALLENGE_ASSIGNMENT_RE.sub("<redacted>", detail)
    detail = SENSITIVE_ASSIGNMENT_RE.sub("<redacted>", detail)
    detail = redact_credential_words(detail)
    detail = SENSITIVE_PATH_RE.sub("<path>", detail)
    detail = SENSITIVE_SECRET_WORD_RE.sub("<redacted>", detail)
    detail = SENSITIVE_TEXT_RE.sub("<redacted>", detail)
    detail = re.sub(r"\s+", " ", detail).strip()
    if detail == "":
        detail = fallback
    return truncate_detail(detail)


def redact_credential_words(detail: str) -> str:
    fields = detail.split()
    if not fields:
        return detail

    redacted: list[str] = []
    index = 0
    while index < len(fields):
        label_span = credential_label_span(fields, index)
        if label_span == 0 or index + label_span >= len(fields):
            redacted.append(fields[index])
            index += 1
            continue

        label_fields = fields[index : index + label_span]
        next_index = index + label_span
        next_field = fields[next_index]
        if is_auth_scheme(next_field) and index + 2 < len(fields):
            redacted.extend((*label_fields, next_field, "<redacted>"))
            index = next_index + 2
            continue

        if is_credential_connector(next_field) and next_index + 1 < len(fields):
            if (
                is_auth_scheme(fields[next_index + 1])
                and next_index + 2 < len(fields)
            ):
                redacted.extend(
                    (*label_fields, next_field, fields[next_index + 1], "<redacted>")
                )
                index = next_index + 3
                continue
            redacted.extend((*label_fields, next_field, "<redacted>"))
            index = next_index + 2
            continue

        if is_safe_credential_status(next_field) or credential_label_span(
            fields, next_index
        ):
            if (
                is_safe_credential_status(next_field)
                and next_index + 2 < len(fields)
                and is_auth_scheme(fields[next_index + 1])
            ):
                redacted.extend(
                    (*label_fields, next_field, fields[next_index + 1], "<redacted>")
                )
                index = next_index + 3
                continue
            redacted.extend(label_fields)
            index = next_index
            continue

        redacted.extend((*label_fields, "<redacted>"))
        index = next_index + 1

    return " ".join(redacted)


def credential_label_span(fields: list[str], index: int) -> int:
    if index >= len(fields):
        return 0
    if index + 1 < len(fields):
        first = clean_credential_word(fields[index])
        second = clean_credential_word(fields[index + 1])
        if (first, second) in {
            ("api", "key"),
            ("access", "token"),
            ("refresh", "token"),
        }:
            return 2
    if is_credential_label(fields[index]):
        return 1
    return 0


def is_auth_credential_label(field: str) -> bool:
    return clean_credential_word(field) in {
        "auth",
        "authorization",
        "proxy-auth",
        "proxy-authenticate",
        "proxy-authorization",
        "www-authenticate",
    }


def clean_credential_word(field: str) -> str:
    return field.strip(" \t\r\n.,;:()[]{}<>\"'").lower()


def is_credential_label(field: str) -> bool:
    return clean_credential_word(field) in {
        "access_token",
        "access-token",
        "api_key",
        "api-key",
        "auth",
        "authorization",
        "cookie",
        "password",
        "proxy-auth",
        "proxy-authenticate",
        "proxy-authorization",
        "refresh_token",
        "refresh-token",
        "secret",
        "token",
        "www-authenticate",
    }


def is_auth_scheme(field: str) -> bool:
    return clean_credential_word(field) in {"bearer", "basic"}


def is_credential_connector(field: str) -> bool:
    return clean_credential_word(field) in {"=", "is", "value", "was"}


def is_safe_credential_status(field: str) -> bool:
    return clean_credential_word(field) in {
        "challenge",
        "failed",
        "expired",
        "required",
    }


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
