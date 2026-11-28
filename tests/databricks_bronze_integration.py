"""Opt-in live Serverless Bronze test; creates and retains a new test table."""

import json
import os
import re
import tempfile
from pathlib import Path

from databricks.connect import DatabricksSession

from databricks_metadata_etl.framework.bronze import BronzeProcessor
from databricks_metadata_etl.framework.sources import (
    CsvSourceConnector,
    SourceConnectorFactory,
)
from databricks_metadata_etl.metadata import DuplicateMergeKeyError, MetadataManager

ROOT = Path(__file__).resolve().parents[1]


def main() -> None:
    prefix = os.environ["BRONZE_INTEGRATION_PREFIX"]
    table = os.environ["BRONZE_INTEGRATION_TABLE"]
    if not re.fullmatch(r"bronze_incremental_[a-f0-9]{32}", prefix):
        raise ValueError("fixture prefix must be a unique bronze_incremental UUID")
    if not re.fullmatch(r"bronze_integration_[a-f0-9]{32}", table):
        raise ValueError("target must be a unique bronze_integration UUID")

    volume = "/Volumes/alekscatalog/aleksschema/alexvolume"
    target = f"alekscatalog.aleksschema.{table}"
    document = json.loads(
        (ROOT / "config" / "metadata" / "examples" / "customers-bronze.json")
        .read_text(encoding="utf-8")
    )
    document["target"].update(
        catalog="alekscatalog", target_schema="aleksschema", table=table
    )
    document["load"].update(
        mode="incremental", watermark={"column": "updated_at", "type": "integer"}
    )

    with tempfile.TemporaryDirectory() as directory:
        definition_path = Path(directory) / "pipeline.json"
        definition_path.write_text(json.dumps(document), encoding="utf-8")
        definition = MetadataManager(
            ROOT / "config" / "metadata" / "schemas" / "pipeline-definition.schema.json",
            allowed_catalogs={"alekscatalog"},
        ).load_file(definition_path)

    spark = DatabricksSession.builder.profile("DB_DEV").serverless().getOrCreate()
    if spark.catalog.tableExists(target):
        raise RuntimeError(f"refusing to modify existing table {target}")

    def run(batch: str, run_id: str) -> str:
        path = f"{volume}/{prefix}_{batch}.csv"
        connector = CsvSourceConnector(path_resolver=lambda _: path)
        processor = BronzeProcessor(
            connector_factory=SourceConnectorFactory({"csv": connector})
        )
        return processor.process(spark, definition, run_id).action

    def rows() -> dict[str, tuple[str, str, str, object]]:
        result = spark.table(target).select(
            "customer_id", "name", "updated_at", "_ingest_run_id",
            "_ingest_timestamp",
        ).collect()
        assert len(result) == len({row.customer_id for row in result})
        return {
            row.customer_id: (
                row.name, row.updated_at, row._ingest_run_id, row._ingest_timestamp
            )
            for row in result
        }

    print(f"Test table: {target}", flush=True)
    action = run("initial", "initial")
    assert action == "created"
    initial = rows()
    assert {key: value[:3] for key, value in initial.items()} == {
        "1001": ("Ada Example", "1", "initial"),
        "1002": ("Grace Example", "1", "initial"),
    }
    assert all(value[3] is not None for value in initial.values())
    print("Initial load: 2 rows, correct data and provenance", flush=True)

    action = run("changes", "changes")
    assert action == "merged"
    merged = rows()
    assert {key: value[:3] for key, value in merged.items()} == {
        "1001": ("Ada Updated", "2", "changes"),
        "1002": ("Grace Example", "1", "initial"),
        "1003": ("Lin Example", "2", "changes"),
    }
    assert merged["1002"] == initial["1002"]
    assert all(value[3] is not None for value in merged.values())
    print("Incremental merge: 1 update, 1 unchanged, 1 insert", flush=True)

    action = run("changes", "replay")
    assert action == "merged"
    assert rows() == merged
    print("Replay: 3 distinct rows, values and provenance unchanged", flush=True)

    try:
        run("duplicate", "duplicate")
    except DuplicateMergeKeyError:
        pass
    else:
        raise AssertionError("duplicate source keys were not rejected")
    assert rows() == merged
    print("Duplicate source keys: rejected; target unchanged", flush=True)


if __name__ == "__main__":
    main()
