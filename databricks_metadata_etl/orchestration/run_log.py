"""Append-only pipeline run log and Delta write metrics.

Concurrency: every event is a blind ``INSERT`` that never reads or updates the
log, so parallel tasks cannot cause write conflicts on it. Logging is
best-effort: a failed log write is reported as a warning and never fails the
data load. Lakeflow Jobs run history remains the authoritative task status.
"""

from __future__ import annotations

import logging
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

logger = logging.getLogger(__name__)
RUN_EVENTS_TABLE = "pipeline_run_events"
_MAX_MESSAGE = 1000
_HISTORY_LIMIT = 1000

COLUMNS: tuple[tuple[str, str], ...] = (
    ("event_id", "STRING NOT NULL"),
    ("event_type", "STRING NOT NULL"),
    ("event_time", "TIMESTAMP NOT NULL"),
    ("environment", "STRING NOT NULL"),
    ("load_group", "STRING"),
    ("job_run_id", "STRING NOT NULL"),
    ("task_run_id", "STRING"),
    ("pipeline_id", "STRING NOT NULL"),
    ("definition_version", "STRING NOT NULL"),
    ("layer", "STRING NOT NULL"),
    ("target_table", "STRING NOT NULL"),
    ("action", "STRING"),
    ("rows_inserted", "BIGINT"),
    ("rows_updated", "BIGINT"),
    ("rows_deleted", "BIGINT"),
    ("rows_quarantined", "BIGINT"),
    ("target_version", "BIGINT"),
    ("quality_status", "STRING"),
    ("duration_ms", "BIGINT"),
    ("error_class", "STRING"),
    ("error_message", "STRING"),
)
_MERGE_OPERATIONS = {"MERGE"}
_APPEND_OPERATIONS = {
    "WRITE", "CREATE TABLE AS SELECT", "REPLACE TABLE AS SELECT",
    "CREATE OR REPLACE TABLE AS SELECT", "STREAMING UPDATE",
}


@dataclass(frozen=True)
class WriteMetrics:
    """Row counts summed from the Delta commits made after a known version."""

    rows_inserted: int
    rows_updated: int
    rows_deleted: int
    commits: int
    target_version: int | None


@dataclass(frozen=True)
class RunContext:
    environment: str
    load_group: str | None
    job_run_id: str
    task_run_id: str | None
    pipeline_id: str
    definition_version: str
    layer: str
    target_table: str


def table_version(spark: Any, table: str) -> int | None:
    """Return the latest Delta version, or None when the table does not exist."""
    if not spark.catalog.tableExists(table):
        return None
    rows = spark.sql(f"DESCRIBE HISTORY {_quote(table)} LIMIT 1").collect()
    return int(rows[0]["version"]) if rows else None


def write_metrics(spark: Any, table: str, after_version: int | None) -> WriteMetrics:
    """Sum operation metrics of commits newer than ``after_version``.

    Correct only while this task is the table's single writer, which load
    groups enforce. ``after_version=None`` means the table did not exist before.
    """
    if not spark.catalog.tableExists(table):
        return WriteMetrics(0, 0, 0, 0, None)
    rows = spark.sql(
        f"DESCRIBE HISTORY {_quote(table)} LIMIT {_HISTORY_LIMIT}"
    ).collect()
    newer = [row for row in rows if after_version is None or int(row["version"]) > after_version]
    if len(rows) == _HISTORY_LIMIT and newer and len(newer) == len(rows):
        logger.warning("More than %d commits since the last run of %s; counts are partial",
                       _HISTORY_LIMIT, table)
    inserted = updated = deleted = 0
    for row in newer:
        counts = operation_counts(str(row["operation"]), row["operationMetrics"] or {})
        inserted += counts[0]
        updated += counts[1]
        deleted += counts[2]
    latest = max((int(row["version"]) for row in rows), default=None)
    return WriteMetrics(inserted, updated, deleted, len(newer), latest)


class RunEventLog:
    """Best-effort append-only writer of run events for one task."""

    def __init__(self, spark: Any, table: str, context: RunContext) -> None:
        self._spark = spark
        self._table = table
        self._context = context
        self._ready = False

    def emit(self, event_type: str, **fields: object) -> bool:
        """Append one event; return False (and warn) instead of raising."""
        try:
            self._ensure_table()
            values: dict[str, object] = {
                "event_id": str(uuid.uuid4()),
                "event_type": event_type,
                "event_time": datetime.now(UTC).replace(tzinfo=None).isoformat(sep=" "),
                "environment": self._context.environment,
                "load_group": self._context.load_group,
                "job_run_id": self._context.job_run_id,
                "task_run_id": self._context.task_run_id,
                "pipeline_id": self._context.pipeline_id,
                "definition_version": self._context.definition_version,
                "layer": self._context.layer,
                "target_table": self._context.target_table,
            }
            unknown = set(fields) - {name for name, _ in COLUMNS}
            if unknown:
                raise ValueError(f"unknown run event fields: {', '.join(sorted(unknown))}")
            values.update(fields)
            if isinstance(values.get("error_message"), str):
                values["error_message"] = str(values["error_message"])[:_MAX_MESSAGE]
            self._spark.sql(*insert_statement(self._table, values))
            return True
        except Exception as exc:  # noqa: BLE001 - logging must never fail the load
            logger.warning(
                "Run event %s for %s was not recorded: %s",
                event_type, self._context.pipeline_id, type(exc).__name__,
            )
            return False

    def _ensure_table(self) -> None:
        if not self._ready:
            ensure_run_events_table(self._spark, self._table)
            self._ready = True


def ensure_run_events_table(spark: Any, table: str) -> None:
    columns = ", ".join(f"{name} {data_type}" for name, data_type in COLUMNS)
    try:
        spark.sql(f"CREATE TABLE IF NOT EXISTS {_quote(table)} ({columns}) USING DELTA")
    except Exception:
        # Parallel tasks may race to create the table; losing the race is fine.
        if not spark.catalog.tableExists(table):
            raise


def insert_statement(table: str, values: Mapping[str, object]) -> tuple[str, dict[str, object]]:
    """Build a parameterized blind INSERT for one event row."""
    names: list[str] = []
    markers: list[str] = []
    args: dict[str, object] = {}
    for name, data_type in COLUMNS:
        value = values.get(name)
        names.append(name)
        if value is None:
            markers.append(f"CAST(NULL AS {data_type.split()[0]})")
        else:
            args[name] = value
            markers.append(f"CAST(:{name} AS {data_type.split()[0]})")
    sql = (
        f"INSERT INTO {_quote(table)} ({', '.join(names)}) VALUES ({', '.join(markers)})"
    )
    return sql, args


def view_statements(events_table: str, quality_table: str, view_prefix: str) -> tuple[str, ...]:
    """SQL creating the load-overview views next to the control tables.

    ``view_prefix`` is ``catalog.schema.<control_table_prefix>``.
    """
    events = _quote(events_table)
    quality = _quote(quality_table)
    runs = _quote(f"{view_prefix}v_pipeline_runs")
    latest = _quote(f"{view_prefix}v_pipeline_latest_runs")
    groups = _quote(f"{view_prefix}v_load_group_runs")
    results = _quote(f"{view_prefix}v_pipeline_quality_results")
    return (
        f"""CREATE OR REPLACE VIEW {runs}
COMMENT 'One row per task attempt. status running = no end event yet (in progress, or the task was killed).'
AS SELECT s.environment, s.load_group, s.job_run_id, s.task_run_id, s.pipeline_id,
  s.definition_version, s.layer, s.target_table,
  s.event_time AS started_at, e.event_time AS ended_at,
  coalesce(e.event_type, 'running') AS status,
  e.action, e.rows_inserted, e.rows_updated, e.rows_deleted, e.rows_quarantined,
  e.target_version, e.quality_status, e.duration_ms, e.error_class, e.error_message
FROM {events} s
LEFT JOIN {events} e
  ON e.job_run_id = s.job_run_id AND e.pipeline_id = s.pipeline_id
  AND e.task_run_id <=> s.task_run_id AND e.event_type IN ('succeeded', 'failed')
WHERE s.event_type = 'started'""",
        f"""CREATE OR REPLACE VIEW {latest}
COMMENT 'Latest attempt of each pipeline in each job run (retries collapsed).'
AS SELECT * FROM {runs}
QUALIFY row_number() OVER (PARTITION BY job_run_id, pipeline_id ORDER BY started_at DESC) = 1""",
        f"""CREATE OR REPLACE VIEW {groups}
COMMENT 'One row per load-group job run, from the latest attempt of each pipeline.'
AS SELECT environment, load_group, job_run_id,
  min(started_at) AS started_at, max(ended_at) AS ended_at,
  count(*) AS pipelines_run,
  count_if(status = 'succeeded') AS pipelines_succeeded,
  count_if(status = 'failed') AS pipelines_failed,
  count_if(status = 'running') AS pipelines_unfinished,
  sum(rows_inserted) AS rows_inserted, sum(rows_updated) AS rows_updated,
  sum(rows_deleted) AS rows_deleted, sum(rows_quarantined) AS rows_quarantined,
  array_sort(collect_set(CASE WHEN status = 'failed' THEN pipeline_id END)) AS failed_pipelines
FROM {latest}
GROUP BY environment, load_group, job_run_id""",
        f"""CREATE OR REPLACE VIEW {results}
COMMENT 'Latest result per quality_result_id; replays of a run append duplicates.'
AS SELECT * FROM {quality}
QUALIFY row_number() OVER (PARTITION BY quality_result_id ORDER BY evaluated_at DESC) = 1""",
    )


def quality_status(statuses: Sequence[str]) -> str:
    """Worst rule status, or ``none`` when no rules ran."""
    for status in ("failed", "quarantined", "warned", "tolerated", "passed"):
        if status in statuses:
            return status
    return "none"


def operation_counts(operation: str, metrics: Mapping[str, object]) -> tuple[int, int, int]:
    """Map one commit's operation metrics to (inserted, updated, deleted).

    MERGE also reports ``numOutputRows``, which includes rewritten unchanged
    rows, so the mapping depends on the operation. Maintenance commits such as
    OPTIMIZE change no rows and count as zero.
    """
    if operation in _MERGE_OPERATIONS:
        return (
            _metric(metrics, "numTargetRowsInserted"),
            _metric(metrics, "numTargetRowsUpdated"),
            _metric(metrics, "numTargetRowsDeleted"),
        )
    if operation in _APPEND_OPERATIONS:
        # A replaceWhere overwrite also removes rows and may rewrite (copy)
        # unchanged rows from touched files; copied rows are not new data.
        return (
            _metric(metrics, "numOutputRows") - _metric(metrics, "numCopiedRows"),
            0,
            _metric(metrics, "numDeletedRows"),
        )
    if operation == "UPDATE":
        return 0, _metric(metrics, "numUpdatedRows"), 0
    if operation == "DELETE":
        return 0, 0, _metric(metrics, "numDeletedRows")
    return 0, 0, 0


def _metric(metrics: Mapping[str, object], key: str) -> int:
    value = metrics.get(key)
    return int(str(value)) if value is not None else 0


def _quote(table: str) -> str:
    return ".".join(f"`{part.replace('`', '``')}`" for part in table.split("."))
