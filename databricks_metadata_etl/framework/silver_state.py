"""Durable checkpoint state for Silver Delta Change Data Feed consumers."""

import re
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from databricks_metadata_etl.metadata import SilverProcessingError


class CdfRow(Protocol):
    def __getitem__(self, key: str) -> object: ...


class CdfQueryResult(Protocol):
    def collect(self) -> list[CdfRow]: ...


class CdfSparkSession(Protocol):
    def sql(
        self, sqlQuery: str, args: dict[str, object] | None = None
    ) -> CdfQueryResult: ...


@dataclass(frozen=True)
class CdfState:
    status: str
    last_processed_version: int | None
    pending_kind: str | None
    pending_start_version: int | None
    pending_end_version: int | None


class CdfProgressStore(Protocol):
    def initialize(self) -> None: ...

    def read(self) -> CdfState | None: ...

    def reserve_bootstrap(self, version: int) -> None: ...

    def reserve_changes(self, last_version: int, start_version: int, end_version: int) -> None: ...

    def complete(self, version: int) -> None: ...


@dataclass(frozen=True)
class WatermarkState:
    watermark_type: str
    last_watermark: datetime | int | None
    last_source_version: int


class WatermarkProgressStore(Protocol):
    def initialize(self) -> None: ...

    def read(self) -> WatermarkState | None: ...

    def complete(self, last_watermark: datetime | int | None, source_version: int) -> None: ...


def _progress_table(catalog: str, schema: str, table: str) -> str:
    identifiers = (catalog, schema, table)
    if not all(re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", x) for x in identifiers):
        raise SilverProcessingError("progress table names must be safe SQL identifiers")
    return ".".join(f"`{part}`" for part in identifiers)


class DeltaCdfProgressStore:
    """Persist one stream's pending and committed source versions in Delta."""

    def __init__(
        self,
        spark: CdfSparkSession,
        *,
        catalog: str,
        schema: str,
        table: str,
        pipeline_id: str,
        source_id: str,
        target: str,
    ) -> None:
        self._spark = spark
        self._table = _progress_table(catalog, schema, table)
        self._stream: dict[str, object] = {
            "pipeline_id": pipeline_id,
            "source_id": source_id,
            "target": target.casefold(),
        }

    def initialize(self) -> None:
        self._spark.sql(
            f"""CREATE TABLE IF NOT EXISTS {self._table} (
                pipeline_id STRING NOT NULL,
                source_id STRING NOT NULL,
                target STRING NOT NULL,
                status STRING NOT NULL,
                last_processed_version BIGINT,
                pending_kind STRING,
                pending_start_version BIGINT,
                pending_end_version BIGINT
            ) USING DELTA"""
        ).collect()

    def read(self) -> CdfState | None:
        rows = self._spark.sql(
            f"""SELECT status, last_processed_version, pending_kind,
                       pending_start_version, pending_end_version
                FROM {self._table}
                WHERE pipeline_id = :pipeline_id AND source_id = :source_id
                  AND target = :target""",
            self._stream,
        ).collect()
        if not rows:
            return None
        if len(rows) != 1:
            raise SilverProcessingError("CDF progress stream has duplicate state rows")
        row = rows[0]
        status = row["status"]
        last = row["last_processed_version"]
        kind = row["pending_kind"]
        start = row["pending_start_version"]
        end = row["pending_end_version"]
        if (
            not isinstance(status, str)
            or (last is not None and not isinstance(last, int))
            or (kind is not None and not isinstance(kind, str))
            or (start is not None and not isinstance(start, int))
            or (end is not None and not isinstance(end, int))
        ):
            raise SilverProcessingError("CDF progress stream contains invalid values")
        return CdfState(status, last, kind, start, end)

    def reserve_bootstrap(self, version: int) -> None:
        self._spark.sql(
            f"""INSERT INTO {self._table}
                (pipeline_id, source_id, target, status, last_processed_version,
                 pending_kind, pending_start_version, pending_end_version)
                VALUES (:pipeline_id, :source_id, :target, 'pending',
                        NULL, 'bootstrap', :version, :version)""",
            {**self._stream, "version": version},
        ).collect()

    def reserve_changes(
        self,
        last_version: int,
        start_version: int,
        end_version: int,
    ) -> None:
        self._spark.sql(
            f"""UPDATE {self._table}
                SET status = 'pending', pending_kind = 'changes',
                    pending_start_version = :start_version,
                    pending_end_version = :end_version
                WHERE pipeline_id = :pipeline_id AND source_id = :source_id
                  AND target = :target AND status = 'completed'
                  AND last_processed_version = :last_version""",
            {
                **self._stream,
                "last_version": last_version,
                "start_version": start_version,
                "end_version": end_version,
            },
        ).collect()

    def complete(self, version: int) -> None:
        self._spark.sql(
            f"""UPDATE {self._table}
                SET status = 'completed', last_processed_version = :version,
                    pending_kind = NULL, pending_start_version = NULL,
                    pending_end_version = NULL
                WHERE pipeline_id = :pipeline_id AND source_id = :source_id
                  AND target = :target AND status = 'pending'
                  AND pending_end_version = :version""",
            {**self._stream, "version": version},
        ).collect()


class DeltaWatermarkProgressStore:
    """Persist one stream's last committed watermark value in Delta."""

    def __init__(
        self,
        spark: CdfSparkSession,
        *,
        catalog: str,
        schema: str,
        table: str,
        pipeline_id: str,
        source_id: str,
        target: str,
        watermark_type: str,
    ) -> None:
        if watermark_type not in {"timestamp", "integer"}:
            raise SilverProcessingError("watermark type must be timestamp or integer")
        self._spark = spark
        self._table = _progress_table(catalog, schema, table)
        self._watermark_type = watermark_type
        self._stream: dict[str, object] = {
            "pipeline_id": pipeline_id,
            "source_id": source_id,
            "target": target.casefold(),
        }

    def initialize(self) -> None:
        self._spark.sql(
            f"""CREATE TABLE IF NOT EXISTS {self._table} (
                pipeline_id STRING NOT NULL,
                source_id STRING NOT NULL,
                target STRING NOT NULL,
                watermark_type STRING NOT NULL,
                last_timestamp TIMESTAMP,
                last_integer BIGINT,
                last_source_version BIGINT NOT NULL
            ) USING DELTA"""
        ).collect()

    def read(self) -> WatermarkState | None:
        rows = self._spark.sql(
            f"""SELECT watermark_type, last_timestamp, last_integer, last_source_version
                FROM {self._table}
                WHERE pipeline_id = :pipeline_id AND source_id = :source_id
                  AND target = :target""",
            self._stream,
        ).collect()
        if not rows:
            return None
        if len(rows) != 1:
            raise SilverProcessingError("watermark progress stream has duplicate state rows")
        row = rows[0]
        if row["watermark_type"] != self._watermark_type:
            raise SilverProcessingError("watermark progress type does not match the metadata")
        version = row["last_source_version"]
        if not isinstance(version, int):
            raise SilverProcessingError("watermark progress stream contains invalid values")
        if self._watermark_type == "timestamp":
            value = row["last_timestamp"]
            if value is not None and not isinstance(value, datetime):
                raise SilverProcessingError("watermark progress stream contains invalid values")
        else:
            value = row["last_integer"]
            if value is not None and not isinstance(value, int):
                raise SilverProcessingError("watermark progress stream contains invalid values")
        return WatermarkState(self._watermark_type, value, version)

    def complete(self, last_watermark: datetime | int | None, source_version: int) -> None:
        if self._watermark_type == "timestamp":
            timestamp_value, integer_value = last_watermark, None
        else:
            timestamp_value, integer_value = None, last_watermark
        self._spark.sql(
            f"""MERGE INTO {self._table} AS t
                USING (
                  SELECT :pipeline_id AS pipeline_id, :source_id AS source_id,
                         :target AS target, :watermark_type AS watermark_type,
                         CAST(:last_timestamp AS TIMESTAMP) AS last_timestamp,
                         CAST(:last_integer AS BIGINT) AS last_integer,
                         CAST(:source_version AS BIGINT) AS last_source_version
                ) AS s
                ON t.pipeline_id = s.pipeline_id AND t.source_id = s.source_id
                   AND t.target = s.target
                WHEN MATCHED THEN UPDATE SET *
                WHEN NOT MATCHED THEN INSERT *""",
            {
                **self._stream,
                "watermark_type": self._watermark_type,
                "last_timestamp": timestamp_value,
                "last_integer": integer_value,
                "source_version": source_version,
            },
        ).collect()

