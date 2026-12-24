"""The gate must distinguish executed coverage from an empty or skipped suite."""
import contextlib
from hashlib import sha256
import io
import os
from pathlib import Path
import subprocess
import unittest
from unittest.mock import patch

import odbc_gate


class GateTests(unittest.TestCase):
    def test_traces_are_limited_to_the_invalid_query(self):
        prepared = "ODBC metadata: prepared description"
        fallback = "ODBC metadata: execute fallback"
        def sample(route, event):
            return (f"\nM2_BAD_BEGIN {route}\n[debug] {event}\nprivate\n"
                    f"M2_BAD_END {route}\n{prepared}\n")

        pair = sample("dedicated", fallback) + sample("generic", prepared)
        self.assertEqual(odbc_gate.metadata_counts(pair + fallback, "sybase"), (1, 1, 2, 1))
        self.assertEqual(odbc_gate.metadata_counts(pair * 2, "db2"), (2, 2, 4, 0))
        for missing in ("", pair * 2, pair.replace("END", "BEGIN"),
                        pair.replace("END generic", "END dedicated"),
                        pair.replace(fallback, "no trace"),
                        pair.replace(fallback, fallback + "\n" + prepared)):
            with self.assertRaisesRegex(SystemExit, "Invalid metadata trace") as failure:
                odbc_gate.metadata_counts(missing, "sybase")
            self.assertNotIn("private", str(failure.exception))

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

    def test_vendor_metrics_require_one_complete_sanitized_result(self):
        valid = "CX_VENDOR db2 sessions=8 rss_kib=123 drop_ms=24 worker_ms=12 timeout_ms=1044"
        for invalid in ("", valid + " private", valid + "\n" + valid,
                        valid.replace("db2", "sybase"), valid.replace("sessions=8", "sessions=9")):
            with self.subTest(invalid=invalid), self.assertRaises(SystemExit):
                odbc_gate.vendor_metrics(invalid, "db2")
        self.assertEqual(odbc_gate.vendor_metrics("private\n" + valid, "db2"), valid)

    def test_vendor_results_are_mandatory_and_exact(self):
        for db, n in (("db2", 9), ("sybase", 11)):
            v1 = [f"M2_ALT {db} {client} " + "P"*n
                  for client in ("pyodbc", "arrow_odbc", "polars_odbc")]
            v2 = [f"M2_MIG {db} {route} PPPPPP" for route in
                  ("dedicated", "generic", "arrow311", "rows311", "arrow310", "rows310")]
            if db == "db2":
                v2 += [x.replace("M2_MIG", "M2_RANGE") for x in v2]
            else:
                v2 += ["M2_GUARD sybase dedicated invalid", "M2_GUARD sybase generic ambiguous"]
            seed = Path(__file__).with_name(f"odbc_{db}.sql")
            summary = (f"M2_V1 {db} {sha256(seed.read_bytes()).hexdigest()} "
                       f"total={8*n} failed=0 skipped=0")
            evidence = "\n".join([summary] + v1 + v2)
            odbc_gate.require_evidence(evidence, db)
            if db == "sybase":
                odbc_gate.require_evidence(evidence.replace("invalid", "exact"), db)
                for defect in ("timeout", "invalid", "ambiguous secret"):
                    with self.assertRaises(SystemExit):
                        odbc_gate.require_evidence(evidence.replace("ambiguous", defect), db)
            for bad in (evidence.replace(v1[0], ""), evidence + "\n" + v2[0],
                        evidence.replace(summary, ""), evidence + "\n" + summary,
                        evidence.replace("failed=0", "failed=1"), evidence.replace("skipped=0", "skipped=1"),
                        evidence.replace("total=", "total=0"), evidence.replace(summary.split()[2], "f"*64),
                        evidence + f"\nM2_FAIL {db} generic empty arrow read",
                        evidence.replace(v2[-1], ""), evidence.replace("PP", "PV", 1),
                        evidence.replace("generic PPP", "generic RPP"),
                        evidence.replace("PPPPPP\nM2_", "PPPPPL\nM2_")):
                with self.subTest(db=db), self.assertRaises(SystemExit):
                    odbc_gate.require_evidence(bad, db)

    def test_manual_smoke_reports_filters(self):
        self.assertIn("filtered 5", self.check(filtered=5, selected=("test_a", "test_b")))

    def test_hosted_vendor_job_cannot_fall_back_to_rust_only(self):
        # A lost GITHUB_ENV export must not turn the required wheel checks off.
        rust_only = subprocess.CompletedProcess(
            [], 0, "test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out")
        for backend in ("db2", "sybase"):
            features = f"src_{backend} dst_arrow fptr src_odbc"
            for env in ({"GITHUB_ACTIONS": "true"},
                        {"GITHUB_ACTIONS": "true", "CONNECTORX_VENDOR_PYTHON": "python"},
                        {"GITHUB_ACTIONS": "true", "CONNECTORX_ALT_310": "python3.10"}):
                with (self.subTest(backend=backend, env=env), patch.dict(os.environ, env, clear=True),
                      patch.object(subprocess, "run", return_value=rust_only) as launch):
                    with self.assertRaisesRegex(SystemExit, "both installed probe interpreters"):
                        odbc_gate.run("test_odbc_route_compare", features, 2, True)
                    launch.assert_not_called()

            hosted = {"GITHUB_ACTIONS": "true", "CONNECTORX_VENDOR_PYTHON": "python",
                      "CONNECTORX_ALT_310": "python3.10"}
            with (patch.dict(os.environ, hosted, clear=True),
                  patch.object(subprocess, "run", return_value=rust_only),
                  contextlib.redirect_stdout(io.StringIO()),
                  self.assertRaisesRegex(SystemExit, "ConnectorX qualification")):
                odbc_gate.run("test_odbc_route_compare", features, 2, True)

            # A developer can still run the local Rust-only test target.
            with patch.dict(os.environ, {}, clear=True), patch.object(
                    subprocess, "run", return_value=rust_only), contextlib.redirect_stdout(io.StringIO()):
                odbc_gate.run("test_odbc_route_compare", features, 2, True)


if __name__ == "__main__":
    unittest.main()
