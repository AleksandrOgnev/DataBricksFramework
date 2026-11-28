"""Durable progress for serialized, immutable CSV batches."""

import hashlib
import json
import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Protocol

from databricks_metadata_etl.framework.bronze import BronzeResult
from databricks_metadata_etl.metadata.errors import BronzeProcessingError
from databricks_metadata_etl.metadata.models import PipelineDefinition


class BatchProgressError(BronzeProcessingError):
    """Batch ordering or durable progress is invalid."""


@dataclass(frozen=True)
class BatchEntry:
    sequence: int
    batch_id: str
    source_hash: str
    definition_hash: str
    status: str


class BatchStore(Protocol):
    """Persist reservations and completions for one pipeline/source/target stream."""

    def read(self) -> Sequence[BatchEntry]: ...

    def reserve(self, batch: BatchEntry, run_id: str) -> None: ...

    def complete(self, batch: BatchEntry, run_id: str) -> None: ...


class SqlRow(Protocol):
    def __getitem__(self, key: str) -> object: ...


class SqlResult(Protocol):
    def collect(self) -> list[SqlRow]: ...


class SqlSession(Protocol):
    def sql(
        self, sqlQuery: str, args: dict[str, object] | None = None
    ) -> SqlResult: ...


class DeltaBatchStore:
    """Store batch reservations and completions in a dedicated Delta table."""

    def __init__(
        self,
        spark: SqlSession,
        *,
        catalog: str,
        schema: str,
        table: str,
        pipeline_id: str,
        source_id: str,
        target: str,
    ) -> None:
        identifiers = (catalog, schema, table)
        if not all(re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", x) for x in identifiers):
            raise BatchProgressError("state table names must be safe SQL identifiers")
        self._spark = spark
        self._table = ".".join(f"`{identifier}`" for identifier in identifiers)
        self._stream: dict[str, object] = {
            "pipeline_id": pipeline_id,
            "source_id": source_id,
            "target": target.casefold(),
        }

    def initialize(self) -> None:
        """Create the dedicated progress table if it does not yet exist."""
        self._spark.sql(
            f"""CREATE TABLE IF NOT EXISTS {self._table} (
                pipeline_id STRING NOT NULL,
                source_id STRING NOT NULL,
                target STRING NOT NULL,
                batch_sequence BIGINT NOT NULL,
                batch_id STRING NOT NULL,
                source_hash STRING NOT NULL,
                definition_hash STRING NOT NULL,
                status STRING NOT NULL,
                run_id STRING NOT NULL
            ) USING DELTA"""
        ).collect()

    def read(self) -> Sequence[BatchEntry]:
        rows = self._spark.sql(
            f"""SELECT batch_sequence, batch_id, source_hash, definition_hash, status
                FROM {self._table}
                WHERE pipeline_id = :pipeline_id AND source_id = :source_id
                  AND target = :target
                ORDER BY batch_sequence""",
            self._stream,
        ).collect()
        entries = []
        for row in rows:
            sequence, batch_id, source_hash, definition_hash, status = (
                row["batch_sequence"], row["batch_id"], row["source_hash"],
                row["definition_hash"], row["status"],
            )
            if (
                not isinstance(sequence, int)
                or not isinstance(batch_id, str)
                or not isinstance(source_hash, str)
                or not isinstance(definition_hash, str)
                or not isinstance(status, str)
            ):
                raise BatchProgressError("progress table contains invalid values")
            entries.append(BatchEntry(sequence, batch_id, source_hash, definition_hash, status))
        return entries

    def reserve(self, batch: BatchEntry, run_id: str) -> None:
        args = {
            **self._stream,
            "sequence": batch.sequence,
            "batch_id": batch.batch_id,
            "source_hash": batch.source_hash,
            "definition_hash": batch.definition_hash,
            "run_id": run_id,
        }
        self._spark.sql(
            f"""INSERT INTO {self._table}
                (pipeline_id, source_id, target, batch_sequence, batch_id,
                 source_hash, definition_hash, status, run_id)
                VALUES (:pipeline_id, :source_id, :target, :sequence, :batch_id,
                        :source_hash, :definition_hash, 'pending', :run_id)""",
            args,
        ).collect()

    def complete(self, batch: BatchEntry, run_id: str) -> None:
        args = {
            **self._stream,
            "sequence": batch.sequence,
            "batch_id": batch.batch_id,
            "source_hash": batch.source_hash,
            "definition_hash": batch.definition_hash,
            "run_id": run_id,
        }
        self._spark.sql(
            f"""UPDATE {self._table} SET status = 'completed', run_id = :run_id
                WHERE pipeline_id = :pipeline_id AND source_id = :source_id
                  AND target = :target AND batch_sequence = :sequence
                  AND batch_id = :batch_id AND source_hash = :source_hash
                  AND definition_hash = :definition_hash AND status = 'pending'""",
            args,
        ).collect()


def run_ordered_batch(
    definition: PipelineDefinition,
    *,
    store: BatchStore,
    target_exists: Callable[[], bool],
    process: Callable[[], BronzeResult],
    source_path: str,
    batch_id: str,
    sequence: int,
    run_id: str,
) -> BronzeResult:
    """Reserve, process, and complete one batch under a single-writer policy."""
    if (
        not definition.enabled
        or definition.source_type != "csv"
        or definition.target_layer != "bronze"
        or definition.load_mode != "incremental"
        or definition.write_mode != "merge"
        or not definition.primary_key
        or not definition.watermark_column
    ):
        raise BatchProgressError("ordered batches require an enabled incremental CSV Bronze merge")
    if definition.dependencies or definition.document["quality_rules"] or definition.document["transformations"]:
        raise BatchProgressError("ordered batches do not execute dependencies, quality rules, or transformations")
    if (
        not source_path.strip()
        or any(marker in source_path for marker in ("<", ">", "${", "{{"))
        or not run_id.strip()
    ):
        raise BatchProgressError("source path and run ID must be resolved and non-empty")
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", batch_id):
        raise BatchProgressError("batch ID must be a non-empty safe identifier")
    if isinstance(sequence, bool) or not 1 <= sequence <= 9223372036854775807:
        raise BatchProgressError("batch sequence must be a positive 64-bit integer")

    source_hash = hashlib.sha256(source_path.encode("utf-8")).hexdigest()
    canonical = json.dumps(definition.to_dict(), sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    definition_hash = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    batch = BatchEntry(sequence, batch_id, source_hash, definition_hash, "pending")
    entries = store.read()
    for index, entry in enumerate(entries, start=1):
        if entry.sequence != index or entry.status not in {"pending", "completed"}:
            raise BatchProgressError("progress history is inconsistent")
        if entry.status == "pending" and index != len(entries):
            raise BatchProgressError("progress history contains an unfinished earlier batch")
    if len({entry.batch_id for entry in entries}) != len(entries):
        raise BatchProgressError("progress history contains reused batch IDs")

    exists = target_exists()
    if not entries and exists:
        raise BatchProgressError("cannot start a new progress stream against an existing target")
    if entries and not exists and (entries[-1].status == "completed" or len(entries) > 1):
        raise BatchProgressError("target table is missing for an existing progress stream")

    if entries and sequence == entries[-1].sequence:
        previous = entries[-1]
        if (previous.batch_id, previous.source_hash, previous.definition_hash) != (
            batch_id, source_hash, definition_hash
        ):
            raise BatchProgressError("retry does not match the recorded batch")
        if previous.status == "completed":
            return BronzeResult(
                definition.pipeline_id, definition.source_id,
                f"{definition.target_catalog}.{definition.target_schema}.{definition.target_table}",
                "skipped",
            )
    else:
        if entries and entries[-1].status == "pending":
            raise BatchProgressError("the unfinished batch must be retried first")
        if sequence != len(entries) + 1:
            raise BatchProgressError("batch sequence must be the next contiguous sequence")
        if any(entry.batch_id == batch_id for entry in entries):
            raise BatchProgressError("batch ID was already used in this stream")
        store.reserve(batch, run_id)
        if tuple(store.read()) != (*entries, batch):
            raise BatchProgressError("batch reservation was not recorded correctly")

    result = process()
    store.complete(batch, run_id)
    completed = BatchEntry(sequence, batch_id, source_hash, definition_hash, "completed")
    prior = entries[:-1] if entries and entries[-1].status == "pending" else entries
    if tuple(store.read()) != (*prior, completed):
        raise BatchProgressError("batch completion was not recorded correctly")
    return result
