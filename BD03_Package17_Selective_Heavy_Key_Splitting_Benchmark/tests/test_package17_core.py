import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scripts"))
from package17_core import select_hot_keys, stable_salt, salted_join_pair_count, signature_digest


class Package17Tests(unittest.TestCase):
    def test_top_quartile_hot_keys(self):
        self.assertEqual(select_hot_keys({1: 10, 2: 40, 3: 20, 4: 0}, 0.25), [2])

    def test_ties_are_deterministic(self):
        self.assertEqual(select_hot_keys({"b": 9, "a": 9, "c": 1}, 0.5), ["a", "b"])

    def test_empty_frequencies(self):
        self.assertEqual(select_hot_keys({}, 0.25), [])

    def test_zero_only_frequencies(self):
        self.assertEqual(select_hot_keys({1: 0, 2: 0}), [])

    def test_invalid_fraction_rejected(self):
        with self.assertRaises(ValueError):
            select_hot_keys({1: 2}, 0)

    def test_negative_count_rejected(self):
        with self.assertRaises(ValueError):
            select_hot_keys({1: -1})

    def test_salt_is_deterministic_and_bounded(self):
        a = stable_salt(99, (1, "payload"), 8)
        self.assertEqual(a, stable_salt(99, (1, "payload"), 8))
        self.assertTrue(0 <= a < 8)

    def test_salt_bucket_validation(self):
        with self.assertRaises(ValueError):
            stable_salt(1, 2, 0)

    def test_salted_pair_count_preserves_inner_join_cardinality(self):
        self.assertEqual(salted_join_pair_count([3, 4, 5, 2], 7), (3 + 4 + 5 + 2) * 7)

    def test_zero_right_count(self):
        self.assertEqual(salted_join_pair_count([2, 3], 0), 0)

    def test_negative_pair_count_rejected(self):
        with self.assertRaises(ValueError):
            salted_join_pair_count([1, -1], 2)

    def test_signature_digest_order_independent(self):
        self.assertEqual(signature_digest([(1, 5), (2, 9)]), signature_digest([(2, 9), (1, 5)]))


if __name__ == "__main__":
    unittest.main(verbosity=2)
