import unittest
from datetime import datetime, timezone, timedelta

from cloud.bigquery_sink import BigQuerySink


class FakeJob:
    def __init__(self, rows):
        self.rows = rows

    def result(self):
        return self.rows


class FakeBigQueryClient:
    def __init__(self, query_rows=None):
        self.inserts = []
        self.query_rows = query_rows or []

    def insert_rows_json(self, table_id, rows, row_ids):
        self.inserts.append((table_id, rows, row_ids))
        return []

    def query(self, _query, job_config=None):
        return FakeJob(self.query_rows)


class BigQuerySinkTests(unittest.TestCase):
    def test_batch_rows_are_utc_and_have_repeatable_ids(self):
        client = FakeBigQueryClient()
        sink = BigQuerySink("project-123456", "analytics", client=client)
        start = datetime(2019, 11, 26, 14, 0, tzinfo=timezone(timedelta(hours=7)))
        row = {
            "window_start": start,
            "window_end": start + timedelta(minutes=5),
            "corridor": "5H",
            "readings": 10,
            "invalid_readings": 1,
            "active_buses": 3,
            "avg_speed": 12.5,
            "slow_readings": 2,
        }

        sink.append_stats("run-a", 4, [row])
        first_id = client.inserts[-1][2][0]
        sink.append_stats("run-a", 4, [row])

        table, inserted, second_ids = client.inserts[-1]
        self.assertEqual(table, sink.stats_table)
        self.assertEqual(inserted[0]["window_start"], "2019-11-26T07:00:00+00:00")
        self.assertEqual(first_id, second_ids[0])

    def test_load_stats_restores_naive_utc_keys(self):
        window_start = datetime(2019, 11, 26, 7, 0, tzinfo=timezone.utc)
        client = FakeBigQueryClient([{
            "window_start": window_start,
            "window_end": window_start + timedelta(minutes=5),
            "corridor": "5H",
            "readings": 10,
            "invalid_readings": 1,
            "active_buses": 3,
            "avg_speed": 12.5,
            "slow_readings": 2,
        }])
        stats = BigQuerySink("project-123456", "analytics", client=client).load_stats("run-a")

        self.assertIn((datetime(2019, 11, 26, 7, 0), "5H"), stats)
        self.assertEqual(stats[(datetime(2019, 11, 26, 7, 0), "5H")]["readings"], 10)


if __name__ == "__main__":
    unittest.main()
