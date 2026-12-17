"""The gate must distinguish executed coverage from an empty or skipped suite."""
import contextlib
import io
import os
import subprocess
import unittest
from unittest.mock import patch

import odbc_gate


class GateTests(unittest.TestCase):
    def check(self, passed=2, failed=0, ignored=0, filtered=0, text="", selected=(), live=True):
        summary = (f"test result: ok. {passed} passed; {failed} failed; {ignored} ignored; "
                   f"0 measured; {filtered} filtered out")
        result = subprocess.CompletedProcess([], 0, text + "\n" + summary)
        self.output = io.StringIO()
        with patch.dict(os.environ, {}, clear=True), patch.object(
            subprocess, "run", return_value=result
        ), contextlib.redirect_stdout(self.output):
            odbc_gate.run("test_odbc", "src_odbc", 2, live, selected)
        return self.output.getvalue()

    def test_requires_complete_requested_suite(self):
        for args in (dict(passed=0), dict(passed=1), dict(failed=1), dict(ignored=1),
                     dict(filtered=1), dict(text="CONNECTORX_SKIP: requested fixture")):
            with self.subTest(args=args), self.assertRaises(SystemExit):
                self.check(**args)
        self.assertIn("passed 2", self.check())

    def test_offline_skip_reported_separately(self):
        report = self.check(text="CONNECTORX_SKIP: offline", live=False)
        self.assertIn("passed 1", report)
        self.assertIn("skipped 1", report)

    def test_driver_diagnostic_is_private(self):
        with self.assertRaises(SystemExit):
            self.check(failed=1, text="    test_odbc_fixture\nErr(private fixture detail)")
        self.assertNotIn("private fixture detail", self.output.getvalue())
        self.assertIn("test_odbc_fixture", self.output.getvalue())

    def test_manual_smoke_reports_filters(self):
        self.assertIn("filtered 5", self.check(filtered=5, selected=("test_a", "test_b")))


if __name__ == "__main__":
    unittest.main()
