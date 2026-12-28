import sys
import unittest
from pathlib import Path

# Import from this package's own scripts directory. The project root also has
# a top-level `scripts` directory, so `from scripts...` can resolve incorrectly
# when this test is launched from the project root.
PACKAGE_SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
sys.path.insert(0, str(PACKAGE_SCRIPTS))

from package10_core import (
    normalize_group_rows, safe_product, select_safe_ids,
    stable_checksum, summarize_times, validate_elapsed,
)


class Package10Tests(unittest.TestCase):
    def test_product_and_cap(self):
        self.assertEqual(safe_product([2, 3, 4]), 24)
        self.assertGreater(safe_product([100, 100, 100], cap=1000), 1000)

    def test_negative_frequency_rejected(self):
        with self.assertRaises(ValueError):
            safe_product([2, -1])

    def test_safe_ids_respect_caps(self):
        rows = [
            {"movie_id": "b", "cast_info_rows": 2, "movie_info_rows": 2,
             "movie_keyword_rows": 2, "movie_companies_rows": 2},
            {"movie_id": "a", "cast_info_rows": 100, "movie_info_rows": 100,
             "movie_keyword_rows": 100, "movie_companies_rows": 100},
        ]
        selected = select_safe_ids(rows, max_ids=5, per_key_cap=1000, total_cap=1000)
        self.assertEqual([x["movie_id"] for x in selected], ["b"])

    def test_safe_ids_reject_bad_limits(self):
        with self.assertRaises(ValueError):
            select_safe_ids([], max_ids=0)

    def test_group_rows_normalized_and_sorted(self):
        self.assertEqual(normalize_group_rows([(2, 4), (None, 1), (1, 7)]),
                         [("1", 7), ("2", 4), ("<NULL>", 1)])

    def test_checksum_stable(self):
        a = [("x", 2), ("y", 3)]
        self.assertEqual(stable_checksum(a), stable_checksum(list(reversed(a))))

    def test_invalid_elapsed_rejected(self):
        for value in (0, -1, -0.5):
            with self.assertRaises(ValueError):
                validate_elapsed(value)

    def test_time_summary(self):
        med, q1, q3 = summarize_times([5, 1, 3, 2, 4])
        self.assertEqual((med, q1, q3), (3, 2, 4))

    def test_time_summary_rejects_empty(self):
        with self.assertRaises(ValueError):
            summarize_times([])


if __name__ == "__main__":
    unittest.main()
