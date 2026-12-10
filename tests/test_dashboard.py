import io
import unittest

from dashboard.data import load_parts, quality_summary


class FakePaginator:
    def paginate(self, **kwargs):
        return [{'Contents': [{'Key': 'gold/table/_SUCCESS'}, {'Key': 'gold/table/part-1.parquet'}]}]


class FakeClient:
    def get_paginator(self, name):
        return FakePaginator()

    def get_object(self, **kwargs):
        return {'Body': io.BytesIO(b'data')}


class DashboardTest(unittest.TestCase):
    def test_loads_only_parquet_parts(self):
        result = load_parts(FakeClient(), 'bucket', 'gold/table/', lambda data: data.decode())
        self.assertEqual(result, ['data'])

    def test_missing_data_explains_pipeline_needs_to_run(self):
        class EmptyPaginator:
            def paginate(self, **kwargs):
                return [{}]

        class EmptyClient(FakeClient):
            def get_paginator(self, name):
                return EmptyPaginator()

        with self.assertRaisesRegex(ValueError, 'gold/table/'):
            load_parts(EmptyClient(), 'bucket', 'gold/table/', lambda data: data)

    def test_quality_counts_separate_valid_and_rejected(self):
        result = quality_summary(100, {'invalid_fare': 3, 'invalid_duration': 2})
        self.assertEqual(result, {'valid': 100, 'rejected': 5, 'total': 105})


if __name__ == '__main__':
    unittest.main()
