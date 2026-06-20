from __future__ import annotations

import unittest

from log_diagnostics import safe_error_diagnostic


class LogDiagnosticColonAuthRedactionTests(unittest.TestCase):
    def test_redacts_colon_credential_auth_scheme_values(self) -> None:
        diagnostic = safe_error_diagnostic(
            RuntimeError(
                "provider failed token: Bearer COLONBEARER "
                "api-key: Basic COLONBASIC safe cause preserved"
            ),
            operation="synth",
        )

        detail = diagnostic["error_detail"]
        self.assertIn("provider failed", detail)
        self.assertIn("safe cause preserved", detail)
        for leaked in (
            "COLONBEARER",
            "COLONBASIC",
            "Bearer COLONBEARER",
            "Basic COLONBASIC",
        ):
            self.assertNotIn(leaked, detail)


if __name__ == "__main__":
    unittest.main()
