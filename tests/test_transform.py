import unittest

from pyspark.sql import SparkSession
from src.transform import clean, clean_with_duplicates, aggregates
from src.quality import build_report


class TransformTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.master('local[1]').appName('tests').getOrCreate()
        cls.spark.sparkContext.setLogLevel('ERROR')

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_validation_deduplication_and_totals(self):
        rows = [
            ('a', '2023-01-01T10:00:00.000', '2023-01-01T10:10:00.000', '600', '2', '8', '10', '2', '12'),
            ('a', '2023-01-01T10:00:00.000', '2023-01-01T10:10:00.000', '600', '2', '8', '10', '2', '12'),
            ('b', '2023-01-01T11:00:00.000', '2023-01-01T11:20:00.000', '1200', '3', '8', '20', '3', '23'),
            ('bad', '2023-01-01T11:00:00.000', '2023-01-01T11:20:00.000', '1200', '3', '8', '-1', '0', '-1'),
        ]
        names = ['trip_id', 'trip_start_timestamp', 'trip_end_timestamp', 'trip_seconds', 'trip_miles', 'pickup_community_area', 'fare', 'tips', 'trip_total']
        valid, rejected = clean(self.spark.createDataFrame(rows, names))
        self.assertEqual(valid.count(), 2)
        self.assertEqual(rejected.count(), 1)
        daily, duration, zones = aggregates(valid)
        self.assertEqual(daily.first().trip_count, 2)
        self.assertEqual(float(daily.first().revenue), 35.0)
        self.assertEqual(duration.first().avg_duration_seconds, 900.0)
        self.assertEqual(zones.first().trip_count, 2)

    def test_duplicate_rows_are_counted_separately_from_rejections(self):
        rows = [
            ('a', '2023-01-01T10:00:00', '2023-01-01T10:10:00', '600', '2', '8', '10', '2', '12'),
            ('a', '2023-01-01T10:00:00', '2023-01-01T10:10:00', '600', '2', '8', '10', '2', '12'),
            ('bad', '2023-01-01T10:00:00', '2023-01-01T10:10:00', '600', '2', '8', '-1', '0', '12'),
        ]
        names = ['trip_id', 'trip_start_timestamp', 'trip_end_timestamp', 'trip_seconds', 'trip_miles', 'pickup_community_area', 'fare', 'tips', 'trip_total']
        valid, rejected, duplicates = clean_with_duplicates(self.spark.createDataFrame(rows, names))
        self.assertEqual((valid.count(), rejected.count(), duplicates.count()), (1, 1, 1))

    def test_reconciliation_and_threshold(self):
        passed = build_report(100, 94, 5, 1, 0.05)
        self.assertTrue(passed['passed'])
        self.assertAlmostEqual(passed['rejection_rate'], 0.05)
        self.assertFalse(build_report(100, 93, 6, 1, 0.05)['passed'])
        self.assertFalse(build_report(101, 94, 5, 1, 0.05)['passed'])
        self.assertFalse(build_report(0, 0, 0, 0, 0.05)['passed'])
        with self.assertRaises(ValueError):
            build_report(100, 94, 5, 1, 1.1)


if __name__ == '__main__':
    unittest.main()
