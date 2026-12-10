import unittest
from unittest.mock import Mock

from src.ingest import fetch_pages


class IngestTest(unittest.TestCase):
    def test_pagination_keeps_each_csv_response_unchanged(self):
        responses = [b'id,name\n1,A\n2,B\n', b'id,name\n3,C\n']
        client = Mock(side_effect=responses)
        pages = list(fetch_pages('2023-01-01', '2023-02-01', 2, client))
        self.assertEqual(pages, responses)
        self.assertEqual(client.call_count, 2)
        self.assertEqual(client.call_args_list[1].args[0]['$offset'], 2)

    def test_empty_result_fails(self):
        with self.assertRaisesRegex(ValueError, 'No trips'):
            list(fetch_pages('2023-01-01', '2023-02-01', 2, lambda params: b'id\n'))


if __name__ == '__main__':
    unittest.main()
