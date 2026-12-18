"""Regression checks for workspace and expiry boundaries on staging."""
import contextlib
import datetime
import io
import json
from pathlib import Path
import subprocess
import unittest
from unittest.mock import patch

import audit_locks


class AuditTests(unittest.TestCase):
    def evaluate(self, lock, name, version, number):
        issue = {"package": {"name": name, "version": version},
                 "advisory": {"id": "RUSTSEC-" + number}}
        result = {"lockfile": {"dependency-count": 1}, "vulnerabilities": {"list": [issue]},
                  "warnings": {}}
        with patch.object(subprocess, "run", return_value=subprocess.CompletedProcess(
                [], 1, json.dumps(result).encode())), contextlib.redirect_stdout(io.StringIO()):
            return audit_locks.check(Path(lock))

    def test_core_exception_does_not_follow_a_dependency_into_the_wheel(self):
        args = ("quick-xml", "0.26.0", "2026-0194")
        self.assertTrue(self.evaluate("Cargo.lock", *args))
        self.assertFalse(self.evaluate("connectorx-python/Cargo.lock", *args))

    def test_changed_version_or_advisory_is_blocked(self):
        self.assertFalse(self.evaluate("Cargo.lock", "rustls", "0.21.13", "2026-0346"))
        self.assertFalse(self.evaluate("Cargo.lock", "rustls", "0.21.12", "2099-0001"))

    def test_original_deadline(self):
        self.assertEqual(audit_locks.EXPIRY, datetime.date(2027, 1, 17))


if __name__ == "__main__":
    unittest.main()
