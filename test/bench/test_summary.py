import unittest
from summary import aggregate

class SummaryTest(unittest.TestCase):
    # SL-N2. Each repetition must contribute one observation per point.
    def test_median_and_spread(self):
        rows = [[{"case": "B1", "ms": i}] for i in [3, 9, 1]]
        self.assertEqual(aggregate(rows)["B1"]["ms"], [3, 1, 9])
        with self.assertRaises(ValueError):
            aggregate([rows[0], []])
        with self.assertRaises(ValueError):
            aggregate([rows[0] * 2])
