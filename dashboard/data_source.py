"""Dashboard data loaders for local CSV files and BigQuery."""

import re

import pandas as pd
from google.cloud import bigquery

_PROJECT_RE = re.compile(r"^[a-z][a-z0-9-]{4,28}[a-z0-9]$")
_DATASET_RE = re.compile(r"^[A-Za-z0-9_]+$")
_STATS_COLUMNS = [
    "window_start", "window_end", "corridor", "readings", "invalid_readings",
    "active_buses", "avg_speed", "slow_readings", "updated_at",
]
_QUALITY_COLUMNS = [
    "window_start", "window_end", "readings", "baseline_median", "ratio", "flagged",
    "updated_at",
]


def load_csv(path, **kwargs):
    try:
        return pd.read_csv(path, **kwargs)
    except (FileNotFoundError, pd.errors.EmptyDataError):
        return None


def _frame(rows, columns):
    return pd.DataFrame([dict(row.items()) for row in rows], columns=columns)


def load_bigquery_results(project, dataset, client=None):
    if not _PROJECT_RE.fullmatch(project):
        raise ValueError("Invalid BigQuery project ID")
    if not _DATASET_RE.fullmatch(dataset):
        raise ValueError("Invalid BigQuery dataset ID")

    client = client or bigquery.Client(project=project)
    runs_table = "{}.{}.pipeline_runs".format(project, dataset)
    stats_table = "{}.{}.corridor_stats".format(project, dataset)
    quality_table = "{}.{}.data_quality".format(project, dataset)

    run_rows = list(client.query("""
        SELECT run_id
        FROM `{table}`
        ORDER BY started_at DESC
        LIMIT 1
    """.format(table=runs_table)).result())
    if not run_rows:
        return pd.DataFrame(columns=_STATS_COLUMNS), pd.DataFrame(columns=_QUALITY_COLUMNS), None

    run_id = run_rows[0]["run_id"]
    query_config = bigquery.QueryJobConfig(
        query_parameters=[bigquery.ScalarQueryParameter("run_id", "STRING", run_id)]
    )
    stats = _frame(client.query("""
        SELECT window_start, window_end, corridor, readings, invalid_readings,
               active_buses, avg_speed, slow_readings, updated_at
        FROM `{table}`
        WHERE run_id = @run_id
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY window_start, corridor
            ORDER BY batch_id DESC, updated_at DESC
        ) = 1
        ORDER BY window_start, corridor
    """.format(table=stats_table), job_config=query_config).result(), _STATS_COLUMNS)
    quality = _frame(client.query("""
        SELECT window_start, window_end, readings, baseline_median, ratio, flagged, updated_at
        FROM `{table}`
        WHERE run_id = @run_id
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY window_start
            ORDER BY batch_id DESC, updated_at DESC
        ) = 1
        ORDER BY window_start
    """.format(table=quality_table), job_config=query_config).result(), _QUALITY_COLUMNS)

    updated_at = stats["updated_at"].max() if not stats.empty else None
    return stats, quality, updated_at
