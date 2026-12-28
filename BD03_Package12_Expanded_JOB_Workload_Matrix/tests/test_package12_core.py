import math
import unittest

from package12_core import (normalize_group_rows, safe_product, select_stratified_cohorts,
                            stable_checksum, summarize_times, validate_elapsed, workload_specs)


class Package12Tests(unittest.TestCase):
    def make_rows(self, n=90):
        rows = []
        for i in range(n):
            base = 1 + i
            rows.append({
                "movie_id": str(100000 + i),
                "cast_info_rows": base,
                "movie_info_rows": 1,
                "movie_keyword_rows": 1,
                "movie_companies_rows": 1,
            })
        return rows

    def test_safe_product(self):
        self.assertEqual(safe_product([2, 3, 4]), 24)
        with self.assertRaises(ValueError):
            safe_product([2, -1])

    def test_three_disjoint_strata(self):
        rows = self.make_rows(90)
        cohorts = select_stratified_cohorts(rows, cohort_size=8, per_key_cap=1000, total_cap=10000)
        self.assertEqual(set(cohorts), {"LOW_EXPANSION", "MID_EXPANSION", "HIGH_EXPANSION"})
        ids = [r["movie_id"] for band in cohorts.values() for r in band]
        self.assertEqual(len(ids), len(set(ids)))
        self.assertTrue(all(len(v) == 8 for v in cohorts.values()))

    def test_total_cap_enforced(self):
        rows = self.make_rows(90)
        cohorts = select_stratified_cohorts(rows, cohort_size=8, per_key_cap=1000, total_cap=300)
        for selected in cohorts.values():
            self.assertLessEqual(sum(r["estimated_4way_rows"] for r in selected), 300)
            self.assertGreaterEqual(len(selected), 3)

    def test_insufficient_candidates_rejected(self):
        with self.assertRaises(ValueError):
            select_stratified_cohorts(self.make_rows(8), cohort_size=8, min_ids=3)

    def test_normalize_and_checksum(self):
        rows = normalize_group_rows([(2, 5), (None, 3), (1, 4)])
        self.assertEqual(rows, [("1", 4), ("2", 5), ("<NULL>", 3)])
        self.assertEqual(stable_checksum(rows), stable_checksum(list(reversed(rows))))

    def test_elapsed_rejects_invalid(self):
        for x in (0, -1, float("nan"), float("inf")):
            with self.assertRaises(ValueError):
                validate_elapsed(x)

    def test_time_summary(self):
        med, q1, q3 = summarize_times([1, 2, 3, 4, 5])
        self.assertEqual(med, 3)
        self.assertLessEqual(q1, med)
        self.assertGreaterEqual(q3, med)

    def test_six_workload_templates(self):
        specs = workload_specs()
        self.assertEqual(len(specs), 6)
        self.assertTrue(all(len(tables) in (3, 4) for tables, _ in specs.values()))


if __name__ == "__main__":
    unittest.main()
