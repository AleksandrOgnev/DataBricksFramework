"""Tests for ordered-batch reservations, recovery, and progress."""

from dataclasses import replace
from pathlib import Path

import pytest

from databricks_metadata_etl.framework.bronze import BronzeResult
from databricks_metadata_etl.framework.incremental import (
    BatchEntry,
    BatchProgressError,
    run_ordered_batch,
)
from databricks_metadata_etl.metadata import MetadataManager

ROOT = Path(__file__).resolve().parents[1]
DEFINITION = MetadataManager(
    ROOT / "config" / "metadata" / "schemas" / "pipeline-definition.schema.json"
).load_file(ROOT / "config" / "metadata" / "examples" / "customers-bronze-incremental.json")


class MemoryStore:
    def __init__(self) -> None:
        self.entries: list[BatchEntry] = []
        self.fail_complete = False

    def read(self) -> list[BatchEntry]:
        return list(self.entries)

    def reserve(self, batch: BatchEntry, run_id: str) -> None:
        self.entries.append(batch)

    def complete(self, batch: BatchEntry, run_id: str) -> None:
        if self.fail_complete:
            raise RuntimeError("completion failed")
        self.entries[-1] = replace(batch, status="completed")


class Harness:
    def __init__(self) -> None:
        self.store = MemoryStore()
        self.exists = False
        self.process_calls = 0

    def run(
        self,
        sequence: int,
        batch_id: str,
        source_path: str = "/approved/batch.csv",
    ) -> BronzeResult:
        def process() -> BronzeResult:
            self.process_calls += 1
            self.exists = True
            return BronzeResult("pipeline", "source", "catalog.schema.table", "merged")

        return run_ordered_batch(
            DEFINITION,
            store=self.store,
            target_exists=lambda: self.exists,
            process=process,
            source_path=source_path,
            batch_id=batch_id,
            sequence=sequence,
            run_id="run-1",
        )


def test_contiguous_batches_and_completed_retry() -> None:
    harness = Harness()
    harness.run(1, "first", "/approved/first.csv")
    assert harness.run(1, "first", "/approved/first.csv").action == "skipped"
    harness.run(2, "second", "/approved/second.csv")

    assert harness.process_calls == 2
    assert [entry.status for entry in harness.store.entries] == ["completed", "completed"]
    with pytest.raises(BatchProgressError, match="next contiguous"):
        harness.run(1, "first", "/approved/first.csv")
    with pytest.raises(BatchProgressError, match="next contiguous"):
        harness.run(4, "fourth")
    with pytest.raises(BatchProgressError, match="already used"):
        harness.run(3, "first")


def test_failed_completion_reserves_batch_and_allows_exact_retry() -> None:
    harness = Harness()
    harness.store.fail_complete = True
    with pytest.raises(RuntimeError, match="completion failed"):
        harness.run(1, "first")
    assert harness.store.entries[0].status == "pending"
    assert harness.exists

    with pytest.raises(BatchProgressError, match="unfinished"):
        harness.run(2, "second")
    with pytest.raises(BatchProgressError, match="does not match"):
        harness.run(1, "first", "/approved/other.csv")
    with pytest.raises(BatchProgressError, match="does not match"):
        harness.run(1, "different")

    harness.store.fail_complete = False
    harness.run(1, "first")
    assert harness.store.entries[0].status == "completed"
    assert harness.process_calls == 2


def test_batch_failure_does_not_advance_and_can_be_retried() -> None:
    harness = Harness()

    def fail() -> BronzeResult:
        raise RuntimeError("write failed")

    with pytest.raises(RuntimeError, match="write failed"):
        run_ordered_batch(
            DEFINITION,
            store=harness.store,
            target_exists=lambda: False,
            process=fail,
            source_path="/approved/batch.csv",
            batch_id="first",
            sequence=1,
            run_id="run-1",
        )
    assert harness.store.entries[0].status == "pending"
    harness.run(1, "first")
    assert harness.store.entries[0].status == "completed"


def test_existing_or_missing_target_fails_closed() -> None:
    harness = Harness()
    harness.exists = True
    with pytest.raises(BatchProgressError, match="existing target"):
        harness.run(1, "first")
    assert not harness.store.entries

    harness.exists = False
    harness.run(1, "first")
    harness.exists = False
    with pytest.raises(BatchProgressError, match="target table is missing"):
        harness.run(1, "first")


def test_unexecuted_quality_rules_block_progress() -> None:
    document = DEFINITION.to_dict()
    document["quality_rules"] = [{"id": "not-executed"}]
    definition = replace(DEFINITION, document=document)
    store = MemoryStore()
    with pytest.raises(BatchProgressError, match="quality rules"):
        run_ordered_batch(
            definition,
            store=store,
            target_exists=lambda: False,
            process=lambda: pytest.fail("must not process"),
            source_path="/approved/batch.csv",
            batch_id="first",
            sequence=1,
            run_id="run-1",
        )
    assert not store.entries
