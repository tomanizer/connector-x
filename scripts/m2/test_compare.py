import unittest
import pyarrow as pa
from compare import Oracle, queries, summary


class Test(unittest.TestCase):
    def test_bitmap(self):
        for ids, bucket, payload in [([0, 1], [0, 0], "xx"), ([0, 0], [0, 0], "xx"),
                                      ([0, 1], [0, 1], "xx"), ([0, 1], [0, 0], "xy"),
                                      ([0, 2], [0, 0], "xx"), ([0, 1], [0, 0], None)]:
            oracle = Oracle(2, 2)
            batch = pa.record_batch({"id": ids, "bucket": bucket, "payload": [payload]*2})
            if ids == [0, 1] and bucket == [0, 0] and payload == "xx":
                oracle.add(batch)
                oracle.finish()
                with self.assertRaises(ValueError):
                    oracle.add(batch)
            else:
                with self.assertRaises(ValueError):
                    oracle.add(batch)
        with self.assertRaises(ValueError):
            Oracle(1, 2).finish()
        self.assertEqual(len(queries(65536, 8)), 8)

    def test_failed_trial_disqualifies(self):
        self.assertEqual(summary([{"ok": False}])["status"], "failed")


if __name__ == "__main__":
    unittest.main()
