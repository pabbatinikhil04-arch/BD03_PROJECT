import sys
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
from package9_core import top_rank_count, safe_pair_product, rank_overlap_candidates


class Package9Tests(unittest.TestCase):
    def test_top_rank_count_rounds_up(self):
        self.assertEqual(top_rank_count(101, 0.01), 2)

    def test_top_rank_count_rejects_invalid_fraction(self):
        with self.assertRaises(ValueError):
            top_rank_count(100, 0)

    def test_zero_distinct_keys(self):
        self.assertEqual(top_rank_count(0, 0.01), 0)

    def test_rank_fraction_uses_full_distinct_universe(self):
        left = [(str(i), 1000-i) for i in range(50)]
        right = [(str(i), 2000-i) for i in range(50)]
        result = rank_overlap_candidates(
            left, right, [0.01], 100000,
            total_left_distinct=1000, total_right_distinct=1000,
        )[0]
        self.assertEqual(result["left_top_n"], 10)
        self.assertEqual(result["right_top_n"], 10)

    def test_pair_product_within_cap(self):
        self.assertEqual(safe_pair_product(100, 100, 10000), 10000)

    def test_pair_product_over_cap(self):
        self.assertIsNone(safe_pair_product(101, 100, 10000))

    def test_overlap_finds_shared_top_rank_key(self):
        left = [("A", 100), ("B", 90), ("C", 5)]
        right = [("Z", 110), ("A", 80), ("B", 3)]
        result = rank_overlap_candidates(left, right, [0.67], 10000)[0]
        self.assertEqual(result["movie_id"], "A")
        self.assertEqual(result["estimated_join_rows"], 8000)

    def test_overlap_does_not_select_unsafe_key(self):
        left = [("A", 1000), ("B", 1)]
        right = [("A", 1000), ("B", 1)]
        result = rank_overlap_candidates(left, right, [0.5, 1.0], 100)[-1]
        self.assertEqual(result["safe_candidate_count"], 1)
        self.assertEqual(result["movie_id"], "B")

    def test_tie_break_is_deterministic(self):
        left = [("B", 10), ("A", 10)]
        right = [("B", 10), ("A", 10)]
        result = rank_overlap_candidates(left, right, [1.0], 1000)[0]
        self.assertEqual(result["movie_id"], "A")


if __name__ == "__main__":
    unittest.main(verbosity=2)
