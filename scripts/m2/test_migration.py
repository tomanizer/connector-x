"""An incomplete stream or a changed cell must never qualify a replacement."""
from contextlib import closing
import sqlite3
import unittest
from unittest.mock import patch

import migration

from migration import LOB_ROW, STREAM_ROWS, check_stream, fixture_cases, observed, stream_sql


class MigrationTests(unittest.TestCase):
    def test_piecewise_control_requires_exact_bytes_or_a_known_length_error(self):
        exact = next(fixture_cases("sybase"))[2]
        for route, reason in (("generic", "ambiguous"), ("dedicated", "invalid")):
            with patch("migration.read", return_value=(x for x in [exact])):
                self.assertEqual(migration.piecewise_control(route, RuntimeError), "exact")
            with patch("migration.read", side_effect=RuntimeError(reason + " SQLGetData length")):
                self.assertEqual(migration.piecewise_control(route, RuntimeError), reason)
            with patch("migration.read", side_effect=RuntimeError("timeout")):
                with self.assertRaises(RuntimeError):
                    migration.piecewise_control(route, RuntimeError)
            with patch("migration.read", return_value=(x for x in [exact[:-1]])):
                with self.assertRaises(ValueError):
                    migration.piecewise_control(route, RuntimeError)

            def partial():
                yield exact[:1]
                raise RuntimeError(reason + " SQLGetData length")

            with patch("migration.read", return_value=partial()):
                with self.assertRaises(RuntimeError):
                    migration.piecewise_control(route, RuntimeError)

    def test_stream_statements_cover_every_key_once(self):
        # Run the real generated predicates against independent, tiny cells.
        with closing(sqlite3.connect(":memory:")) as db:
            db.executescript("""
                create table cx_m2_lobs (id int, payload blob, long_text text);
                insert into cx_m2_lobs values (1, X'61', 'z'), (2, null, null);
                create table cx_m2_digits (digit int);
                insert into cx_m2_digits values (0), (1), (2), (3), (4), (5);
            """)
            for windowed, count in ((False, 1), (True, 18)):
                queries = stream_sql(windowed=windowed)
                self.assertEqual(len(queries), count)
                width = STREAM_ROWS // count
                for index, sql in enumerate(queries):
                    self.assertEqual(sorted(db.execute(sql)), [
                        (key, b"a", "z") for key in range(width * index, width * (index + 1))])

    def test_evidence_requires_every_route(self):
        for vendor in ("db2", "sybase"):
            records = [f"M2_MIG {vendor} {route} PPPPPP" for route in
                       ("dedicated", "generic", "arrow311", "rows311", "arrow310", "rows310")]
            if vendor == "db2":
                records += [x.replace("M2_MIG", "M2_RANGE") for x in records]
            self.assertEqual(observed(vendor, "\n".join(records)), records)
            for bad in (records[:-1], records + records[:1], [*records[:-1], records[-1] + " secret"],
                        [*records[:-1], "M2_MIG db2 rows310 PPS"]):
                with self.assertRaises(ValueError):
                    observed(vendor, "\n".join(bad))

    def test_stream_checks_every_chunk(self):
        self.assertGreater(STREAM_ROWS * sum(len(v) for v in LOB_ROW), 384 * 2**20)
        def batches(rows):
            return [rows[i:i+13] for i in range(0, len(rows), 13)]

        rows = [(i, *LOB_ROW) for i in reversed(range(STREAM_ROWS))]
        check_stream(batches(rows))
        check_stream([rows[:5]], partial=True)
        a, b = LOB_ROW
        for row in ((a[:-1], b), (a, b[:-1]), (None, b), (a, None), (a, b + " ")):
            with self.assertRaises(ValueError):
                check_stream(batches([*rows[:-1], (0, *row)]))
        for bad in ([], rows[:-1], rows + rows[:1], [*rows[:-1], rows[0]],
                    [*rows[:-1], (False, *LOB_ROW)], [(STREAM_ROWS, *LOB_ROW)]):
            with self.assertRaises(ValueError):
                check_stream(batches(bad))
        for bad in ([], [[]], [rows[:17]], [[(0, a, "wrong")]]):
            with self.assertRaises(ValueError):
                check_stream(bad, partial=True)

    def test_fixture_coverage(self):
        for db in ("db2", "sybase"):
            cases = list(fixture_cases(db))
            self.assertEqual([c[0] for c in cases], ["lob", "unicode", "temporal"])
            self.assertTrue(any(None in row for row in cases[0][2]))
            self.assertTrue(any(not str(row).isascii() for row in cases[1][2]))
            self.assertTrue(any("+05:45" in row for row in cases[2][2]))


if __name__ == "__main__":
    unittest.main()
