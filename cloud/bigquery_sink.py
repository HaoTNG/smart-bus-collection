"""Append-only BigQuery sink for Spark streaming snapshots."""

import hashlib
import re
from datetime import datetime, timezone

from google.cloud import bigquery


_PROJECT_RE = re.compile(r"^[a-z][a-z0-9-]{4,28}[a-z0-9]$")
_DATASET_RE = re.compile(r"^[A-Za-z0-9_]+$")
_INSERT_CHUNK_SIZE = 500


def _utc_iso(value):
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat()


def _naive_utc(value):
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if value.tzinfo is not None:
        return value.astimezone(timezone.utc).replace(tzinfo=None)
    return value


def _row_id(*parts):
    value = ":".join(str(part) for part in parts)
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


class BigQuerySink:
    """Persist per-batch window updates and reconstruct state after a restart."""

    def __init__(self, project, dataset, client=None):
        if not _PROJECT_RE.fullmatch(project):
            raise ValueError("Invalid BigQuery project ID")
        if not _DATASET_RE.fullmatch(dataset):
            raise ValueError("Invalid BigQuery dataset ID")

        self.project = project
        self.dataset = dataset
        self.client = client or bigquery.Client(project=project)
        self.stats_table = "{}.{}.corridor_stats".format(project, dataset)
        self.quality_table = "{}.{}.data_quality".format(project, dataset)
        self.runs_table = "{}.{}.pipeline_runs".format(project, dataset)

    def ensure_tables(self):
        schemas = {
            self.stats_table: [
                bigquery.SchemaField("run_id", "STRING", mode="REQUIRED"),
                bigquery.SchemaField("batch_id", "INT64", mode="REQUIRED"),
                bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
                bigquery.SchemaField("window_start", "TIMESTAMP", mode="REQUIRED"),
                bigquery.SchemaField("window_end", "TIMESTAMP", mode="REQUIRED"),
                bigquery.SchemaField("corridor", "STRING", mode="REQUIRED"),
                bigquery.SchemaField("readings", "INT64", mode="REQUIRED"),
                bigquery.SchemaField("invalid_readings", "INT64", mode="REQUIRED"),
                bigquery.SchemaField("active_buses", "INT64", mode="REQUIRED"),
                bigquery.SchemaField("avg_speed", "FLOAT64"),
                bigquery.SchemaField("slow_readings", "INT64", mode="REQUIRED"),
            ],
            self.quality_table: [
                bigquery.SchemaField("run_id", "STRING", mode="REQUIRED"),
                bigquery.SchemaField("batch_id", "INT64", mode="REQUIRED"),
                bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
                bigquery.SchemaField("window_start", "TIMESTAMP", mode="REQUIRED"),
                bigquery.SchemaField("window_end", "TIMESTAMP", mode="REQUIRED"),
                bigquery.SchemaField("readings", "INT64", mode="REQUIRED"),
                bigquery.SchemaField("baseline_median", "FLOAT64"),
                bigquery.SchemaField("ratio", "FLOAT64"),
                bigquery.SchemaField("flagged", "BOOL", mode="REQUIRED"),
            ],
            self.runs_table: [
                bigquery.SchemaField("run_id", "STRING", mode="REQUIRED"),
                bigquery.SchemaField("started_at", "TIMESTAMP", mode="REQUIRED"),
            ],
        }
        for table_id, schema in schemas.items():
            self.client.create_table(
                bigquery.Table(table_id, schema=schema),
                exists_ok=True,
            )

    def register_run(self, run_id, started_at):
        row = {
            "run_id": run_id,
            "started_at": _utc_iso(started_at),
        }
        self._insert(self.runs_table, [row], [_row_id(run_id, _utc_iso(started_at))])

    def latest_run_id(self):
        query = """
            SELECT run_id
            FROM `{table}`
            ORDER BY started_at DESC
            LIMIT 1
        """.format(table=self.runs_table)
        rows = list(self.client.query(query).result())
        return rows[0]["run_id"] if rows else None

    def load_stats(self, run_id):
        query = """
            SELECT window_start, window_end, corridor, readings, invalid_readings,
                   active_buses, avg_speed, slow_readings
            FROM `{table}`
            WHERE run_id = @run_id
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY window_start, corridor
                ORDER BY batch_id DESC, updated_at DESC
            ) = 1
        """.format(table=self.stats_table)
        config = bigquery.QueryJobConfig(
            query_parameters=[bigquery.ScalarQueryParameter("run_id", "STRING", run_id)]
        )
        stats = {}
        for row in self.client.query(query, job_config=config).result():
            start = _naive_utc(row["window_start"])
            stats[(start, row["corridor"])] = {
                "window_end": _naive_utc(row["window_end"]),
                "readings": row["readings"],
                "invalid_readings": row["invalid_readings"],
                "active_buses": row["active_buses"],
                "avg_speed": row["avg_speed"],
                "slow_readings": row["slow_readings"],
            }
        return stats

    def append_stats(self, run_id, batch_id, rows):
        updated_at = _utc_iso(datetime.now(timezone.utc))
        records = []
        row_ids = []
        for row in rows:
            window_start = _utc_iso(row["window_start"])
            corridor = str(row["corridor"])
            records.append({
                "run_id": run_id,
                "batch_id": batch_id,
                "updated_at": updated_at,
                "window_start": window_start,
                "window_end": _utc_iso(row["window_end"]),
                "corridor": corridor,
                "readings": int(row["readings"]),
                "invalid_readings": int(row["invalid_readings"]),
                "active_buses": int(row["active_buses"]),
                "avg_speed": None if row["avg_speed"] is None else float(row["avg_speed"]),
                "slow_readings": int(row["slow_readings"]),
            })
            row_ids.append(_row_id(run_id, batch_id, window_start, corridor))
        self._insert(self.stats_table, records, row_ids)

    def append_quality(self, run_id, batch_id, rows):
        updated_at = _utc_iso(datetime.now(timezone.utc))
        records = []
        row_ids = []
        for row in rows:
            window_start = _utc_iso(row["window_start"])
            records.append({
                "run_id": run_id,
                "batch_id": batch_id,
                "updated_at": updated_at,
                "window_start": window_start,
                "window_end": _utc_iso(row["window_end"]),
                "readings": int(row["readings"]),
                "baseline_median": (
                    None if row["baseline"] is None else float(row["baseline"])
                ),
                "ratio": None if row["ratio"] is None else float(row["ratio"]),
                "flagged": bool(row["flagged"]),
            })
            row_ids.append(_row_id(run_id, batch_id, window_start))
        self._insert(self.quality_table, records, row_ids)

    def _insert(self, table_id, rows, row_ids):
        for start in range(0, len(rows), _INSERT_CHUNK_SIZE):
            end = start + _INSERT_CHUNK_SIZE
            errors = self.client.insert_rows_json(
                table_id,
                rows[start:end],
                row_ids=row_ids[start:end],
            )
            if errors:
                raise RuntimeError(
                    "BigQuery insert into {} failed: {}".format(table_id, errors)
                )
