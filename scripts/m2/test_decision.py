"""Guard the retained M2 acceptance evidence, including omitted failures."""
import json
from pathlib import Path
import unittest

from report import compare_routes, validate


class DecisionTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        path = Path(__file__).resolve().parents[2] / "docs/fork/m2/raw.jsonl"
        cls.records = [json.loads(line) for line in path.read_text().splitlines()]

    def test_frozen_study(self):
        summaries = validate(self.records)
        self.assertEqual(len(summaries), 75)
        matches = list(compare_routes(summaries))
        self.assertEqual(len(matches), 11)
        self.assertEqual(round(max(m["rate_margin"] for m in matches)*100, 2), 1.13)
        self.assertLess(max(m["rss_margin"] for m in matches), -0.08)
        self.assertFalse(any(m["qualified"] for m in matches))
        odbc = list(compare_routes(summaries, odbc_only=True))
        self.assertEqual(len(odbc), 11)
        self.assertTrue(all(m["rate_margin"] < 0 and m["rss_margin"] < 0 for m in odbc))

    def test_malformed_or_incomplete(self):
        trial = next(r for r in self.records if r["round"] == 1)
        failure = next(r for r in self.records if r["probe"] == "failure")
        drop = next(r for r in self.records if r["probe"] == "drop")
        for original, changes in [
            (trial, {"rps": trial["rps"]*2}), (trial, {"verify": -1}),
            (trial, {"rss": float("nan")}), (trial, {"ok": "false"}),
            (trial, {"server_cpu": float("inf")}), (trial, {"first": 10**5}),
            (failure, {"probe": "other"}), (failure, {"parts": 2}),
            (failure, {"exception": ""}), (drop, {"close": 10.1}),
            (drop, {"ok": False}), (drop, None), (trial, {"samples": 0}),
            (failure, {"exception": "ImportError"}), (trial, {"batches": 0}),
        ]:
            records = list(self.records)
            index = records.index(original)
            if changes is None:
                records.pop(index)
            else:
                records[index] = dict(original, **changes)
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                validate(records)

    def test_matched_repeat_required(self):
        # Even a stable reader must be rerun when its competitor is noisy.
        with self.assertRaises(ValueError):
            validate([r for r in self.records if r["round"] <= 5 or r["route"] != "upstream"])

    def test_rejects_inconsistent_control_and_server_evidence(self):
        for probe, field, changes in [
            ("failure", "psycopg", {"exception": "RuntimeError"}),
            ("failure", "fork", {"calls": 1}),
            ("drop", "fork", {"calls": 0}),
            ("read", "arrow", {"batches": 2}),
            ("read", "arrow_stream", {"batches": 1}),
            ("read", "arrow", {"db_ms": -1}),
            ("read", "pandas", {"reads": 1.5}),
            ("read", "polars", {"hits": False}),
        ]:
            records = list(self.records)
            index = next(i for i, r in enumerate(records)
                         if r["probe"] == probe and field in (r["kind"], r["route"]))
            records[index] = dict(records[index], **changes)
            with self.subTest(probe=probe, field=field, changes=changes), self.assertRaises(ValueError):
                validate(records)

    def test_no_winner_without_eligible_comparator(self):
        rows = validate(self.records)
        for (route, kind, _, _), row in rows.items():
            if kind == "pandas" and route not in ("native", "fork"):
                row["budget"] = False
        with self.assertRaises(ValueError):
            list(compare_routes(rows))

    def test_variation_and_budget(self):
        rows = validate(self.records)
        key = "native", "pandas", 65536, 1
        row = rows[key]
        reference = rows[("upstream", "pandas", 65536, 1)]["rps"][0]
        for ratio, variation, budget, qualifies in (
                (1.19, 0.01, True, False), (1.25, 0.01, True, True),
                (1.25, 0.01, False, False), (1.25, 0.15, True, False)):
            row.update(rps=[ratio * reference, variation * reference * ratio],
                       budget=budget)
            item = next(m for m in compare_routes(rows) if m["output"] == "pandas")
            self.assertEqual(item["qualified"], qualifies)


if __name__ == "__main__":
    unittest.main()
