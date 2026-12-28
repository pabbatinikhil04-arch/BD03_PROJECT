"""Mock-RDD integration tests for the Spark adapter's broadcast path."""
import importlib
import sys
import types
import unittest

# The assistant-side validation container does not ship PySpark. On that
# container only, provide a type-only stub; WSL/Spark keeps the real PySpark.
try:
    import pyspark.sql  # noqa: F401
except ModuleNotFoundError:
    pyspark_mod = types.ModuleType("pyspark")
    pyspark_sql_mod = types.ModuleType("pyspark.sql")
    pyspark_sql_mod.SparkSession = object
    pyspark_mod.sql = pyspark_sql_mod
    sys.modules.setdefault("pyspark", pyspark_mod)
    sys.modules.setdefault("pyspark.sql", pyspark_sql_mod)

pipeline = importlib.import_module("package21_pipeline")


class FakeBroadcast:
    def __init__(self, value):
        self.value = value
        self.unpersisted = False

    def unpersist(self, blocking=False):
        self.unpersisted = True


class FakeCollectedRDD:
    def __init__(self, items):
        self.items = list(items)

    def collect(self):
        return self.items


class FakePartitionedRDD:
    def __init__(self, partitions):
        self.partitions = partitions

    def mapPartitionsWithIndex(self, fn):
        result = []
        for pid, partition in enumerate(self.partitions):
            result.extend(fn(pid, iter(partition)))
        return FakeCollectedRDD(result)


class FakeRDD:
    def __init__(self, items, partitions):
        self.items = list(items)
        self.partition_count = partitions

    def partitionBy(self, partitions, partitionFunc):
        grouped = [[] for _ in range(partitions)]
        for record in self.items:
            # Exactly the validation enforced by PySpark's add_shuffle_key.
            if not isinstance(record, tuple) or len(record) != 2:
                raise ValueError("too many values to unpack (expected 2)")
            key, value = record
            grouped[int(partitionFunc(key)) % partitions].append((key, value))
        return FakePartitionedRDD(grouped)


class FakeSparkContext:
    def __init__(self):
        self.broadcast_values = []

    def broadcast(self, value):
        handle = FakeBroadcast(value)
        self.broadcast_values.append(handle)
        return handle

    def parallelize(self, items, partitions):
        return FakeRDD(items, partitions)


class Package21SparkAdapterTests(unittest.TestCase):
    def _run_case(self, left, right, expected_broadcast):
        sc = FakeSparkContext()
        observed, loads = pipeline.spark_broadcast_output(sc, left, right, 4)
        expected = {key: left[key] * right[key] for key in left.keys() & right.keys()}
        self.assertEqual(observed, expected)
        self.assertEqual(sum(loads), sum(expected.values()))
        self.assertEqual(sc.broadcast_values[0].value, expected_broadcast)
        self.assertTrue(sc.broadcast_values[0].unpersisted)

    def test_broadcasts_left_frequency_map_when_smaller(self):
        left = {1: 20, 2: 5}
        right = {1: 50, 2: 10}
        self._run_case(left, right, left)

    def test_broadcasts_right_frequency_map_when_smaller(self):
        left = {1: 50, 2: 10}
        right = {1: 20, 2: 5}
        self._run_case(left, right, right)


if __name__ == "__main__":
    unittest.main()
