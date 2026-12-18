"""Check the child handoff without a database or network."""
import os
import time
import unittest
from unittest.mock import patch

import odbc_driver_comparison as comparison


def large(*args):
    args[-1].send({"ok": True, "summary": "x" * 200_000})


def crash(*args):
    os._exit(3)


def hang(*args):
    time.sleep(30)


class WorkerTests(unittest.TestCase):
    def invoke(self, worker, timeout=5):
        with patch.object(comparison, "run_worker", worker):
            return comparison.run_route_in_child(
                comparison.RouteSpec("postgres", "fixture", "test", ""),
                comparison.Case("fixture", ""), 1, 0, 1, timeout
            )

    def test_large_payload(self):
        result = self.invoke(large)
        self.assertTrue(result["ok"])
        self.assertEqual(result["summary"], "x" * 200_000)

    def test_worker_crash(self):
        result = self.invoke(crash, None)
        self.assertFalse(result["ok"])
        self.assertEqual(result["exit_code"], 3)

    def test_worker_timeout(self):
        result = self.invoke(hang, 1)
        self.assertFalse(result["ok"])
        self.assertIn("timed out", result["error"])


if __name__ == "__main__":
    unittest.main()
