from __future__ import annotations

import logging
import sys
import unittest
from importlib import import_module
from pathlib import Path
from unittest.mock import patch

SIDECAR_DIR = Path(__file__).resolve().parent
if str(SIDECAR_DIR) not in sys.path:
    sys.path.insert(0, str(SIDECAR_DIR))
app = import_module("app")


class CartesiaLogDiagnosticsTest(unittest.TestCase):
    def test_provider_failure_log_is_sanitized(self) -> None:
        error = app.CartesiaProviderError(
            "unavailable", "cartesia provider is unavailable", retryable=True,
            upstream_status_class="transport", error_class="transport",
        )
        with patch.object(app.logger, "log") as log:
            app.log_sidecar_diagnostic(
                logging.WARNING, "synth_failure", error,
                operation="synthesize", fallback="cartesia provider is unavailable",
            )
        rendered = str(log.call_args)
        for forbidden in ("CARTESIA_API_KEY", "private transcript", "SECRET", "Bearer"):
            self.assertNotIn(forbidden, rendered)

    def test_safe_envelope_cannot_contain_upstream_body(self) -> None:
        response = app.cartesia_error_response(
            app.cartesia_error_for_status(500)
        )
        body = response.body.decode()
        self.assertEqual(set(__import__("json").loads(body)), {
            "code", "error", "provider", "retryable", "upstream_status_class",
            "error_class", "error_detail",
        })
        self.assertNotIn("SECRET", body)
        self.assertNotIn("transcript", body)


if __name__ == "__main__":
    unittest.main()
