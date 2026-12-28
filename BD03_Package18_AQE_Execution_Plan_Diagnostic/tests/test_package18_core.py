import unittest
import sys
from pathlib import Path

# Import the package's local helper module directly. This avoids collisions
# with unrelated top-level Python packages named "scripts".
SCRIPTS_DIR = Path(__file__).resolve().parents[1] / "scripts"
sys.path.insert(0, str(SCRIPTS_DIR))
from package18_core import output_signature, median, plan_features, check_signature, strategy_specs

class Package18Tests(unittest.TestCase):
    def test_signature_order_independent(self):
        self.assertEqual(output_signature([(2, 5), (1, 3)]), output_signature([(1, 3), (2, 5)]))

    def test_signature_sensitive_to_counts(self):
        self.assertNotEqual(output_signature([(1, 3)]), output_signature([(1, 4)]))

    def test_median_even(self):
        self.assertEqual(median([4, 1, 3, 2]), 2.5)

    def test_median_empty_rejected(self):
        with self.assertRaises(ValueError):
            median([])

    def test_plan_detection_broadcast(self):
        self.assertTrue(plan_features("BroadcastHashJoin")["has_broadcast_hash_join"])

    def test_plan_detection_sort_merge(self):
        self.assertTrue(plan_features("SortMergeJoin")["has_sort_merge_join"])

    def test_plan_detection_coalesced(self):
        self.assertTrue(plan_features("AQEShuffleRead coalesced")["has_coalesced_shuffle_reader"])

    def test_plan_detection_skew(self):
        self.assertTrue(plan_features("AQEShuffleRead skewed")["has_skew_partition_reader"])

    def test_signature_compare(self):
        sig = output_signature([(1, 1)])
        self.assertTrue(check_signature(sig, sig))
        self.assertFalse(check_signature(sig, "other"))

    def test_strategy_names_unique(self):
        names = [s["name"] for s in strategy_specs()]
        self.assertEqual(len(names), len(set(names)))

    def test_has_static_and_aqe_controls(self):
        names = {s["name"] for s in strategy_specs()}
        self.assertIn("AQE_DEFAULT", names)
        self.assertIn("AQE_SKEW_OFF", names)
        self.assertIn("STATIC_SORTMERGE", names)

    def test_no_plan_flags_for_empty_text(self):
        self.assertFalse(any(plan_features("").values()))

if __name__ == "__main__":
    unittest.main()
