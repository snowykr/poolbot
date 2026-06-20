from __future__ import annotations

import unittest
from importlib import import_module

import log_diagnostics as log_diagnostics_module


app_module = import_module("app")


class LogDiagnosticsRedactionTest(unittest.TestCase):
    def test_diagnostics_are_provided_by_importable_module(self) -> None:
        exc = app_module.ProviderFailureError("provider failed token=SECRET")

        diagnostic = log_diagnostics_module.safe_error_diagnostic(
            exc,
            operation="synthesize",
            fallback="provider failure",
        )

        self.assertIs(
            log_diagnostics_module.safe_error_diagnostic,
            app_module.safe_error_diagnostic,
        )
        self.assertIs(
            log_diagnostics_module.public_rejection_diagnostic,
            app_module.public_rejection_diagnostic,
        )
        self.assertEqual("provider_failure_error", diagnostic["error_class"])
        self.assertNotIn("SECRET", diagnostic["error_detail"])

    def test_safe_error_diagnostic_redacts_common_credential_assignments(self) -> None:
        raw = (
            "provider failed access_token=ACCESS refresh-token=REFRESH "
            "api_key=API api-key=API2 auth=AUTH authorization=AUTHZ "
            "cookie=COOKIE proxy=http://token@proxy.local:8080"
        )

        diagnostic = app_module.safe_error_diagnostic(
            app_module.ProviderFailureError(raw),
            operation="synthesize",
            fallback="provider failure",
        )
        detail = diagnostic["error_detail"]

        self.assertNotIn("ACCESS", detail)
        self.assertNotIn("REFRESH", detail)
        self.assertNotIn("API", detail)
        self.assertNotIn("AUTH", detail)
        self.assertNotIn("COOKIE", detail)
        self.assertNotIn("proxy.local", detail)
        self.assertIn("<redacted>", detail)

    def test_safe_error_diagnostic_redacts_multi_word_credential_labels(self) -> None:
        raw = (
            "provider failed api key sk-live-123 api key: colon-456 "
            "api key = equals-789 access token access-111 "
            "refresh token value refresh-222 safe cause preserved"
        )

        diagnostic = app_module.safe_error_diagnostic(
            app_module.ProviderFailureError(raw),
            operation="synthesize",
            fallback="provider failure",
        )
        detail = diagnostic["error_detail"]

        self.assertIn("provider failed", detail)
        self.assertIn("safe cause preserved", detail)
        self.assertIn("<redacted>", detail)
        for forbidden in (
            "sk-live-123",
            "colon-456",
            "equals-789",
            "access-111",
            "refresh-222",
        ):
            self.assertNotIn(forbidden, detail)

    def test_safe_error_diagnostic_redacts_non_http_proxy_userinfo(self) -> None:
        raw = (
            "provider failed socks5://user:PASSSECRET@corp-proxy.local:1080 "
            "safe cause preserved"
        )

        diagnostic = app_module.safe_error_diagnostic(
            app_module.ProviderFailureError(raw),
            operation="synthesize",
            fallback="provider failure",
        )
        detail = diagnostic["error_detail"]

        self.assertIn("provider failed", detail)
        self.assertIn("safe cause preserved", detail)
        self.assertIn("<redacted>", detail)
        self.assertNotIn("user:PASSSECRET", detail)
        self.assertNotIn("PASSSECRET", detail)

    def test_safe_error_diagnostic_redacts_common_colon_credentials(self) -> None:
        raw = (
            "provider failed status 503 token: TOKEN password: HUNTER2 "
            "api_key: APIKEY refresh-token: REFRESH proxy: http://token@proxy.local:8080 "
            "safe cause preserved"
        )

        diagnostic = app_module.safe_error_diagnostic(
            app_module.ProviderFailureError(raw),
            operation="synthesize",
            fallback="provider failure",
        )
        detail = diagnostic["error_detail"]

        self.assertIn("provider failed status 503", detail)
        self.assertIn("safe cause preserved", detail)
        self.assertIn("<redacted>", detail)
        for forbidden in (
            "TOKEN",
            "HUNTER2",
            "APIKEY",
            "REFRESH",
            "token@proxy.local",
            "proxy.local",
        ):
            self.assertNotIn(forbidden, detail)

    def test_safe_error_diagnostic_redacts_whitespace_separated_credentials(self) -> None:
        raw = (
            "provider failed status 503 password hunter-42 api-key api-789 "
            "token is tok-456 refresh-token value refresh-123 "
            "Authorization Bearer authz-789 cookie sid-456 safe cause preserved"
        )

        diagnostic = app_module.safe_error_diagnostic(
            app_module.ProviderFailureError(raw),
            operation="synthesize",
            fallback="provider failure",
        )
        detail = diagnostic["error_detail"]

        self.assertIn("provider failed status 503", detail)
        self.assertIn("safe cause preserved", detail)
        self.assertIn("<redacted>", detail)
        for forbidden in (
            "hunter-42",
            "api-789",
            "tok-456",
            "refresh-123",
            "authz-789",
            "sid-456",
            "Bearer authz-789",
        ):
            self.assertNotIn(forbidden, detail)

    def test_safe_error_diagnostic_redacts_all_alpha_whitespace_credentials(self) -> None:
        raw = (
            "provider failed status 503 password hunter token is ALPHAONLY "
            "refresh-token value REFRESHONLY authorization ALPHAAUTH cookie SIDONLY "
            "safe cause preserved"
        )

        diagnostic = app_module.safe_error_diagnostic(
            app_module.ProviderFailureError(raw),
            operation="synthesize",
            fallback="provider failure",
        )
        detail = diagnostic["error_detail"]

        self.assertIn("provider failed status 503", detail)
        self.assertIn("safe cause preserved", detail)
        for forbidden in (
            "hunter",
            "ALPHAONLY",
            "REFRESHONLY",
            "ALPHAAUTH",
            "SIDONLY",
        ):
            self.assertNotIn(forbidden, detail)

    def test_safe_error_diagnostic_redacts_adjacent_and_header_credentials(self) -> None:
        raw = (
            "provider failed status 503 token: tok-123 secret: marker-456 "
            "Authorization: Basic not-a-real-basic-token "
            "Cookie: sid=abc123; csrf=def456 authorization authz-789 "
            "token was next-987 password was pass-999 safe cause preserved"
        )

        diagnostic = app_module.safe_error_diagnostic(
            app_module.ProviderFailureError(raw),
            operation="synthesize",
            fallback="provider failure",
        )
        detail = diagnostic["error_detail"]

        self.assertIn("provider failed status 503", detail)
        self.assertIn("safe cause preserved", detail)
        for forbidden in (
            "tok-123",
            "marker-456",
            "not-a-real-basic-token",
            "abc123",
            "def456",
            "authz-789",
            "next-987",
            "pass-999",
        ):
            self.assertNotIn(forbidden, detail)

    def test_safe_error_diagnostic_preserves_safe_credential_context(self) -> None:
        raw = (
            "provider failed status 503 authentication failed authorization failed "
            "token expired password required authorization failed. token expired. "
            "password required. safe cause preserved"
        )

        diagnostic = app_module.safe_error_diagnostic(
            app_module.ProviderFailureError(raw),
            operation="synthesize",
            fallback="provider failure",
        )

        self.assertEqual(raw, diagnostic["error_detail"])
