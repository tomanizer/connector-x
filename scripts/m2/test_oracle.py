import datetime as dt
import unittest
from decimal import Decimal

from oracle import compare


class OracleTest(unittest.TestCase):
    def test_exact(self):
        row = (1, Decimal("0.1000"), b"\x00\xff", dt.datetime(2024, 1, 1), None)
        other = (2, *row[1:])
        expected = [row, other, row]
        compare(expected, [row, row, other], False)
        for value in (True, 1.0, 2):
            with self.assertRaises(ValueError):
                compare(expected, [row, other, (value, *row[1:])], False)
        for idx, value in enumerate((False, Decimal("0.1"), b"\x00",
                                     row[3].replace(tzinfo=dt.timezone.utc), "")):
            with self.assertRaises(ValueError):
                compare([row], [(*row[:idx], value, *row[idx+1:])], True)
        with self.assertRaises(ValueError):
            compare(expected, [row, row, other], True)
        with self.assertRaises(ValueError):
            compare(expected, [row, other], False)


if __name__ == "__main__":
    unittest.main()
