import unittest
from datetime import datetime, timezone

from dashboard.data_source import load_bigquery_results


class FakeJob:
    def __init__(self, rows):
        self.rows = rows

    def result(self):
        return self.rows


class FakeBigQueryClient:
    def __init__(self):
        self.calls = 0

    def query(self, _query, job_config=None):
        self.calls += 1
        if self.calls == 1:
            return FakeJob([{"run_id": "run-a"}])
        if self.calls == 2:
            return FakeJob([{
                "window_start": datetime(2019, 11, 26, 7, 0, tzinfo=timezone.utc),
                "window_end": datetime(2019, 11, 26, 7, 5, tzinfo=timezone.utc),
                "corridor": "5H",
                "readings": 10,
                "invalid_readings": 0,
                "active_buses": 3,
                "avg_speed": 12.5,
                "slow_readings": 2,
                "updated_at": datetime(2019, 11, 26, 7, 6, tzinfo=timezone.utc),
            }])
        return FakeJob([])


class DashboardDataSourceTests(unittest.TestCase):
    def test_empty_quality_results_keep_expected_columns(self):
        stats, quality, updated_at = load_bigquery_results(
            "project-123456", "analytics", client=FakeBigQueryClient()
        )

        self.assertEqual(len(stats), 1)
        self.assertTrue(quality.empty)
        self.assertIn("flagged", quality.columns)
        self.assertEqual(updated_at, stats["updated_at"].max())

    def test_project_and_dataset_ids_are_validated(self):
        with self.assertRaises(ValueError):
            load_bigquery_results("bad project", "analytics", client=FakeBigQueryClient())


if __name__ == "__main__":
    unittest.main()
