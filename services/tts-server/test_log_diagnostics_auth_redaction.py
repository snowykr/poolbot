from __future__ import annotations

import unittest
from importlib import import_module


app_module = import_module("app")


class LogDiagnosticsAuthRedactionTest(unittest.TestCase):
    def test_safe_error_diagnostic_redacts_authorization_scheme_assignments(
        self,
    ) -> None:
        raw = (
            "provider failed status 503 authorization=Bearer AUTHZ "
            "authorization = Basic BASICZ authorization is Bearer ISA "
            "authorization value Basic VALUEB auth Bearer AUTHBEARER "
            "auth: Basic AUTHCOLON auth=Bearer AUTHEQUALS "
            "auth = Basic AUTHSPACED safe cause preserved"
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
            "AUTHZ",
            "BASICZ",
            "ISA",
            "VALUEB",
            "AUTHBEARER",
            "AUTHCOLON",
            "AUTHEQUALS",
            "AUTHSPACED",
            "Bearer AUTHZ",
            "Basic BASICZ",
            "Bearer ISA",
            "Basic VALUEB",
            "Bearer AUTHBEARER",
            "Basic AUTHCOLON",
            "Bearer AUTHEQUALS",
            "Basic AUTHSPACED",
        ):
            self.assertNotIn(forbidden, detail)

    def test_safe_error_diagnostic_redacts_credential_label_auth_schemes(
        self,
    ) -> None:
        raw = (
            "provider failed token is Bearer TOKENBEARER "
            "api key Basic APIKEYBASIC password Bearer PASSBEARER "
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
        for expected in (
            "token is Bearer <redacted>",
            "api key Basic <redacted>",
            "<redacted> Bearer <redacted>",
        ):
            self.assertIn(expected, detail)
        for forbidden in (
            "TOKENBEARER",
            "APIKEYBASIC",
            "PASSBEARER",
            "Bearer TOKENBEARER",
            "Basic APIKEYBASIC",
            "Bearer PASSBEARER",
        ):
            self.assertNotIn(forbidden, detail)

    def test_safe_error_diagnostic_redacts_proxy_authorization_whitespace_schemes(
        self,
    ) -> None:
        raw = (
            "provider failed Proxy-Authorization Bearer PROXYBEARER "
            "Proxy-Authenticate Basic PROXYBASIC "
            "WWW-Authenticate Bearer WWWBEARER safe cause preserved"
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
        for expected in (
            "Proxy-Authorization Bearer <redacted>",
            "Proxy-Authenticate Basic <redacted>",
            "WWW-Authenticate Bearer <redacted>",
        ):
            self.assertIn(expected, detail)
        for forbidden in (
            "PROXYBEARER",
            "PROXYBASIC",
            "WWWBEARER",
            "Bearer PROXYBEARER",
            "Basic PROXYBASIC",
            "Bearer WWWBEARER",
        ):
            self.assertNotIn(forbidden, detail)

    def test_safe_error_diagnostic_preserves_safe_authenticate_prose(self) -> None:
        raw = "provider failed unable to authenticate user safe cause preserved"

        diagnostic = app_module.safe_error_diagnostic(
            app_module.ProviderFailureError(raw),
            operation="synthesize",
            fallback="provider failure",
        )

        self.assertEqual(raw, diagnostic["error_detail"])

    def test_safe_error_diagnostic_redacts_auth_schemes_after_status_words(
        self,
    ) -> None:
        raw = (
            "provider failed authorization failed Bearer AUTHFAILED "
            "Proxy-Authenticate challenge Basic PROXYCHALLENGE "
            "WWW-Authenticate challenge Bearer WWWCHALLENGE "
            "safe cause preserved"
        )

        diagnostic = app_module.safe_error_diagnostic(
            app_module.ProviderFailureError(raw),
            operation="synthesize",
            fallback="provider failure",
        )
        detail = diagnostic["error_detail"]

        self.assertIn("provider failed", detail)
        self.assertIn("authorization failed Bearer <redacted>", detail)
        self.assertIn("Proxy-Authenticate challenge Basic <redacted>", detail)
        self.assertIn("WWW-Authenticate challenge Bearer <redacted>", detail)
        self.assertIn("safe cause preserved", detail)
        for forbidden in (
            "AUTHFAILED",
            "PROXYCHALLENGE",
            "WWWCHALLENGE",
            "Bearer AUTHFAILED",
            "Basic PROXYCHALLENGE",
            "Bearer WWWCHALLENGE",
        ):
            self.assertNotIn(forbidden, detail)

    def test_safe_error_diagnostic_redacts_digest_authorization_challenges(
        self,
    ) -> None:
        cases = (
            (
                'provider failed Authorization: Digest username="poolbot", '
                'nonce="NONCESECRET", response="RESPONSESECRET"; safe cause preserved',
                ('username="poolbot"', "NONCESECRET", "RESPONSESECRET"),
            ),
            (
                'provider failed Proxy-Authorization: Digest username="proxy", '
                'nonce="PROXYNONCE", response="PROXYRESPONSE"; safe cause preserved',
                ('username="proxy"', "PROXYNONCE", "PROXYRESPONSE"),
            ),
            (
                'provider failed authorization=Digest username="poolbot", '
                'nonce="KVNONCE", response="KVRESPONSE"; safe cause preserved',
                ('username="poolbot"', "KVNONCE", "KVRESPONSE"),
            ),
            (
                'provider failed authorization Digest username="poolbot", '
                'nonce="WSPNONCE", response="WSPRESPONSE"; safe cause preserved',
                ('username="poolbot"', "WSPNONCE", "WSPRESPONSE"),
            ),
            (
                'provider failed WWW-Authenticate: Digest realm="pool", '
                'nonce="WWWNONCE", response="WWWRESPONSE"; safe cause preserved',
                ('realm="pool"', "WWWNONCE", "WWWRESPONSE"),
            ),
            (
                'provider failed Proxy-Authenticate: Digest realm="proxy", '
                'nonce="PAUTHNONCE", response="PAUTHRESPONSE"; safe cause preserved',
                ('realm="proxy"', "PAUTHNONCE", "PAUTHRESPONSE"),
            ),
            (
                'provider failed WWW-Authenticate Digest realm="pool", '
                'nonce="WWWWSPNONCE", response="WWWWSPRESPONSE"; safe cause preserved',
                ('realm="pool"', "WWWWSPNONCE", "WWWWSPRESPONSE"),
            ),
            (
                'provider failed Proxy-Authenticate Digest realm="proxy", '
                'nonce="PAUTHWSPNONCE", response="PAUTHWSPRESPONSE"; safe cause preserved',
                ('realm="proxy"', "PAUTHWSPNONCE", "PAUTHWSPRESPONSE"),
            ),
            (
                "provider failed WWW-Authenticate: Basic BASICSECRET "
                "safe cause preserved",
                ("BASICSECRET", "Basic BASICSECRET"),
            ),
            (
                "provider failed Proxy-Authenticate: Bearer BEARERSECRET "
                "safe cause preserved",
                ("BEARERSECRET", "Bearer BEARERSECRET"),
            ),
        )

        for raw, forbidden_values in cases:
            with self.subTest(raw=raw):
                diagnostic = app_module.safe_error_diagnostic(
                    app_module.ProviderFailureError(raw),
                    operation="synthesize",
                    fallback="provider failure",
                )
                detail = diagnostic["error_detail"]

                self.assertIn("provider failed", detail)
                self.assertIn("safe cause preserved", detail)
                self.assertIn("<redacted>", detail)
                for forbidden in forbidden_values:
                    self.assertNotIn(forbidden, detail)
