import unittest

from package21_core import (
    bpag_allocations, broadcast_allocations, broadcast_feasibility, broadcast_probe_chunks,
    check_conservation, expected_join_pairs, frequencies, hash_allocations,
    hot_keys, metrics, salting_allocations, signature, zipf_keys,
)


class Package21CoreTests(unittest.TestCase):
    def setUp(self):
        self.left = {1: 80, 2: 15, 3: 5}
        self.right = {1: 50, 2: 20, 3: 10}
        self.pairs = expected_join_pairs(self.left, self.right)
        self.total = sum(self.pairs.values())

    def test_zipf_generation_is_deterministic(self):
        self.assertEqual(zipf_keys(100, 20, 1.2, 7), zipf_keys(100, 20, 1.2, 7))

    def test_frequency_counts_conserve_rows(self):
        values = zipf_keys(1000, 30, 1.0, 9)
        self.assertEqual(sum(frequencies(values).values()), 1000)

    def test_join_pairs_are_per_key_products(self):
        self.assertEqual(self.pairs, {1: 4000, 2: 300, 3: 50})

    def test_hash_allocations_conserve_per_key_pairs(self):
        allocations = hash_allocations(self.pairs, 8)
        self.assertTrue(check_conservation(self.pairs, allocations))

    def test_bpag_allocations_conserve_per_key_pairs(self):
        allocations = bpag_allocations(self.pairs, 8)
        self.assertTrue(check_conservation(self.pairs, allocations))
        self.assertLessEqual(len({pid for pid, key, amount in allocations if key == 1}), 1)

    def test_salting_splits_hot_key_and_conserves(self):
        allocations = salting_allocations(self.pairs, 8, 4)
        self.assertTrue(check_conservation(self.pairs, allocations))
        self.assertGreater(len([x for x in allocations if x[1] == 1]), 1)

    def test_broadcast_allocation_conserves(self):
        allocations = broadcast_allocations(self.pairs, 8)
        self.assertTrue(check_conservation(self.pairs, allocations))

    def test_broadcast_probe_chunks_are_valid_pair_rdd_records(self):
        chunks = broadcast_probe_chunks({1: 11, 2: 5}, 4)
        self.assertTrue(chunks)
        self.assertTrue(all(isinstance(row, tuple) and len(row) == 2 for row in chunks))
        self.assertTrue(all(isinstance(row[1], tuple) and len(row[1]) == 2 for row in chunks))
        self.assertEqual(sum(value[1] for _, value in chunks), 16)
        self.assertEqual({partition_id for partition_id, _ in chunks}, {0, 1, 2, 3})

    def test_broadcast_probe_chunks_reject_invalid_partition_count(self):
        with self.assertRaises(ValueError):
            broadcast_probe_chunks({1: 5}, 0)

    def test_broadcast_feasibility_boundaries(self):
        self.assertTrue(broadcast_feasibility(100, 100)[0])
        self.assertFalse(broadcast_feasibility(101, 100)[0])

    def test_hot_key_count_is_top_one_percent_minimum_one(self):
        self.assertEqual(hot_keys(self.pairs), {1})

    def test_signature_order_independent(self):
        self.assertEqual(signature({2: 3, 1: 4}), signature({1: 4, 2: 3}))

    def test_metrics_include_conserved_total(self):
        stats = metrics([3, 4, 5])
        self.assertEqual(stats["total_join_pairs"], 12)
        self.assertEqual(stats["max_to_mean"], 1.25)

    def test_reject_invalid_salt_factor(self):
        with self.assertRaises(ValueError):
            salting_allocations(self.pairs, 8, 1)

    def test_reject_invalid_partition_count(self):
        with self.assertRaises(ValueError):
            hash_allocations(self.pairs, 0)

    def test_reject_bad_zipf_arguments(self):
        with self.assertRaises(ValueError):
            zipf_keys(0, 10, 1.0, 1)

    def test_check_conservation_detects_changed_mass(self):
        altered = [(0, 1, 3999), (1, 2, 300), (2, 3, 50)]
        self.assertFalse(check_conservation(self.pairs, altered))


if __name__ == "__main__":
    unittest.main()
