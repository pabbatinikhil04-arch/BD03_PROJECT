import math
import unittest
from package23_core import (_wilcoxon_exact, holm_adjust, rankdata, friedman_test,
                            nemenyi_pairs, _gammaincc, paired_statistics, STRATEGIES)


class Package23StatisticsTests(unittest.TestCase):
    def test_rankdata_average_ties(self):
        ranks, ties = rankdata([3, 1, 1, 5])
        self.assertEqual(ranks, [3.0, 1.5, 1.5, 4.0])
        self.assertEqual(ties, [2])

    def test_wilcoxon_exact_all_positive(self):
        result = _wilcoxon_exact([1, 2, 3, 4])
        self.assertEqual(result['n_nonzero'], 4)
        self.assertAlmostEqual(result['p_value'], 0.125)
        self.assertAlmostEqual(result['rank_biserial'], 1.0)

    def test_wilcoxon_zero_differences_removed(self):
        result = _wilcoxon_exact([0, 0, 1, -1])
        self.assertEqual(result['n_nonzero'], 2)
        self.assertAlmostEqual(result['p_value'], 1.0)

    def test_wilcoxon_all_zero(self):
        result = _wilcoxon_exact([0, 0, 0])
        self.assertEqual(result['p_value'], 1.0)
        self.assertEqual(result['n_nonzero'], 0)

    def test_holm_adjustment_monotonic(self):
        adjusted = holm_adjust([0.01, 0.04, 0.03])
        self.assertEqual(adjusted, [0.03, 0.06, 0.06])

    def test_chi_square_tail_reference(self):
        # Q(2, 9.4877/2) is approximately 0.05 for chi-square with 4 df.
        self.assertAlmostEqual(_gammaincc(2.0, 9.4877 / 2.0), 0.05, delta=0.001)

    def test_friedman_detects_consistent_order(self):
        matrix = [[1, 2, 3], [1.1, 2.1, 3.1], [0.9, 1.9, 2.9], [1.2, 2.2, 3.2]]
        result = friedman_test(matrix, ['A', 'B', 'C'])
        self.assertGreater(result['friedman_chi_square'], 0)
        self.assertLess(result['average_ranks']['A'], result['average_ranks']['B'])
        self.assertLess(result['average_ranks']['B'], result['average_ranks']['C'])

    def test_friedman_rejects_incomplete_matrix(self):
        with self.assertRaises(ValueError):
            friedman_test([[1, 2]], ['A', 'B'])

    def test_nemenyi_cd_positive(self):
        rows = nemenyi_pairs({'A': 1, 'B': 2, 'C': 3}, 18)
        self.assertEqual(len(rows), 3)
        self.assertTrue(all(r['critical_difference'] > 0 for r in rows))

    def test_paired_statistics_returns_all_pairs(self):
        rows = []
        for w in range(4):
            for i, strategy in enumerate(STRATEGIES):
                rows.append({'workload': f'w{w}', 'strategy': strategy,
                             'median_runtime_seconds': str((i + 1) * (w + 1))})
        result = paired_statistics(rows)
        self.assertEqual(len(result[2]), 10)
        self.assertEqual(len(result[3]), 10)
        self.assertEqual(result[1]['n_blocks'], 4)

    def test_friedman_pvalue_bounded(self):
        result = friedman_test([[1, 2, 3], [1, 2, 3], [1, 2, 3]], ['A', 'B', 'C'])
        self.assertGreaterEqual(result['p_value_chi_square_approx'], 0)
        self.assertLessEqual(result['p_value_chi_square_approx'], 1)


if __name__ == '__main__':
    unittest.main()
