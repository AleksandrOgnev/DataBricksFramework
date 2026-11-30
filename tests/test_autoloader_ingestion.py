"""Unit tests for checkpointed Auto Loader Bronze ingestion."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from databricks_metadata_etl.framework.autoloader import AutoLoaderBronzeProcessor
from databricks_metadata_etl.framework.quality import (
    QualityOutcome,
    QualityRuleResult,
)
from databricks_metadata_etl.framework.sources import AutoLoaderSourceConnector
from databricks_metadata_etl.metadata import (
    BronzeProcessingError,
    DataQualityError,
    MetadataManager,
    MetadataValidationError,
    PipelineDisabledError,
    SourceConfigurationError,
)

ROOT = Path(__file__).resolve().parents[1]
SCHEMA_PATH = ROOT / "config" / "metadata" / "schemas" / "pipeline-definition.schema.json"
SAMPLE_PATH = ROOT / "config" / "metadata" / "examples" / "customers-bronze.json"


def _definition(tmp_path: Path, **updates: object):
    document = json.loads(SAMPLE_PATH.read_text(encoding="utf-8"))
    document["source"]["type"] = "parquet"
    document["transformations"] = []
    document["quality_rules"] = []
    document["load"] = {
        "mode": "incremental",
        "ingestion": "autoloader",
        "primary_key": ["customer_id"],
        "watermark": {"column": "updated_at", "type": "timestamp"},
    }
    for key, value in updates.items():
        target = document
        for part in key.split("__")[:-1]:
            target = target[part]
        target[key.split("__")[-1]] = value
    path = tmp_path / "autoloader.json"
    path.write_text(json.dumps(document), encoding="utf-8")
    return MetadataManager(SCHEMA_PATH).load_file(path)


class FakeField:
    def __init__(self, name: str, data_type: str) -> None:
        self.name = name
        self.dataType = self
        self._type = data_type

    def simpleString(self) -> str:
        return self._type


class FakeBatch:
    def __init__(
        self,
        columns: list[str],
        row_count: int = 1,
        types: dict[str, str] | None = None,
        rescued: int = 0,
    ) -> None:
        self.columns = columns
        self.row_count = row_count
        self.rescued = rescued
        self.expressions: tuple[str, ...] = ()
        self.schema = type("Schema", (), {"fields": [
            FakeField(name, (types or {}).get(name, "string")) for name in columns
        ]})()

    def count(self) -> int:
        return self.row_count

    def filter(self, condition: str) -> FakeBatch:
        return FakeBatch([], row_count=self.rescued if "_rescued_data" in condition else 0)

    def selectExpr(self, *expressions: str) -> FakeBatch:
        result = FakeBatch(self.columns, self.row_count)
        result.expressions = expressions
        return result


class FakeQuery:
    def __init__(self, batches: list[tuple[FakeBatch, int]], function: Any) -> None:
        self._batches = batches
        self._function = function
        self._failure: BaseException | None = None

    def awaitTermination(self) -> None:
        try:
            for batch, epoch_id in self._batches:
                self._function(batch, epoch_id)
        except BaseException as exc:
            self._failure = exc

    def exception(self) -> BaseException | None:
        return self._failure


class FakeStreamWriter:
    def __init__(self, stream: FakeStream) -> None:
        self._stream = stream
        self._function: Any = None
        self.options: dict[str, str | int | float | bool] = {}
        self.trigger_options: dict[str, bool] = {}

    def foreachBatch(self, function: object) -> FakeStreamWriter:
        self._function = function
        return self

    def option(self, key: str, value: str | int | float | bool) -> FakeStreamWriter:
        self.options[key] = value
        return self

    def trigger(self, **trigger_options: bool) -> FakeStreamWriter:
        self.trigger_options = trigger_options
        return self

    def start(self) -> FakeQuery:
        return FakeQuery(self._stream.batches, self._function)


class FakeStream:
    def __init__(self, batches: list[tuple[FakeBatch, int]]) -> None:
        self.batches = batches
        self.writeStream = FakeStreamWriter(self)


class FakeConnector:
    def __init__(self, stream: FakeStream) -> None:
        self.stream = stream
        self.schema_location: str | None = None

    def read(self, _spark: object, _definition: object, schema_location: str):
        self.schema_location = schema_location
        return self.stream


class RecordingSink:
    def __init__(self) -> None:
        self.writes: list[tuple[FakeBatch, str | None]] = []

    def write_guarded(
        self,
        _spark: object,
        dataframe: FakeBatch,
        _definition: object,
        watermark_column: str | None = None,
    ) -> str:
        self.writes.append((dataframe, watermark_column))
        return "created" if len(self.writes) == 1 else "merged"


class RecordingQuality:
    def __init__(self) -> None:
        self.applied: list[tuple[bool, bool]] = []
        self.recorded: tuple[object, ...] | None = None

    def apply(
        self,
        spark: object,
        dataframe: FakeBatch,
        definition: object,
        run_id: str,
        *,
        allow_quarantine: bool = True,
        record_results: bool = True,
    ) -> QualityOutcome:
        self.applied.append((allow_quarantine, record_results))
        result = QualityRuleResult(
            "customer_id_present",
            "bronze",
            "not_null",
            "warning",
            "warn",
            "passed",
            1,
            0,
            0.0,
            0.0,
            "passed",
        )
        return QualityOutcome(dataframe, (result,), 0)

    def record(
        self,
        spark: object,
        definition: object,
        run_id: str,
        results: tuple[QualityRuleResult, ...],
    ) -> None:
        self.recorded = (spark, definition, run_id, results)


class FailingQuality(RecordingQuality):
    def apply(
        self,
        spark: object,
        dataframe: FakeBatch,
        definition: object,
        run_id: str,
        *,
        allow_quarantine: bool = True,
        record_results: bool = True,
    ) -> QualityOutcome:
        self.applied.append((allow_quarantine, record_results))
        raise DataQualityError(("customer_id_present",))


class FakeStreamReader:
    def __init__(self) -> None:
        self.format_name: str | None = None
        self.options_received: dict[str, str | int | float | bool] = {}
        self.path: str | None = None
        self.stream = FakeStream([])

    def format(self, source: str) -> FakeStreamReader:
        self.format_name = source
        return self

    def option(
        self, key: str, value: str | int | float | bool,
    ) -> FakeStreamReader:
        self.options_received[key] = value
        return self

    def options(self, **options: str | int | float | bool) -> FakeStreamReader:
        self.options_received.update(options)
        return self

    def load(self, path: str) -> FakeStream:
        self.path = path
        return self.stream


class FakeSpark:
    def __init__(self) -> None:
        self.readStream = FakeStreamReader()
        self.catalog = FakeCatalog()

    def table(self, _table_name: str) -> FakeBatch:
        return FakeBatch(["_ingest_run_id"], row_count=2)


class FakeCatalog:
    def tableExists(self, _table_name: str) -> bool:
        return False


def test_autoloader_connector_uses_strict_checkpointed_configuration(tmp_path: Path) -> None:
    definition = _definition(tmp_path)
    spark = FakeSpark()
    connector = AutoLoaderSourceConnector(path_resolver=lambda _: "/Volumes/dev/landing")

    stream = connector.read(spark, definition, "/Volumes/dev/schema")

    assert stream is spark.readStream.stream
    assert spark.readStream.format_name == "cloudFiles"
    assert spark.readStream.path == "/Volumes/dev/landing"
    assert spark.readStream.options_received["cloudFiles.format"] == "parquet"
    assert spark.readStream.options_received["cloudFiles.schemaLocation"] == "/Volumes/dev/schema"
    assert (
        spark.readStream.options_received["cloudFiles.schemaEvolutionMode"]
        == "failOnNewColumns"
    )


def test_autoloader_merges_nonempty_micro_batches_with_provenance(
    tmp_path: Path,
) -> None:
    definition = _definition(tmp_path)
    stream = FakeStream(
        [
            (FakeBatch(["customer_id", "updated_at"]), 0),
            (FakeBatch(["customer_id", "updated_at"]), 1),
        ]
    )
    connector = FakeConnector(stream)
    sink = RecordingSink()
    processor = AutoLoaderBronzeProcessor(connector=connector, sink=sink)

    result = processor.process(
        FakeSpark(),
        definition,
        "run-1",
        checkpoint_location="/Volumes/dev/checkpoint",
        schema_location="/Volumes/dev/schema",
    )

    assert result.rows_written == 0
    assert [watermark for _, watermark in sink.writes] == ["updated_at", "updated_at"]
    assert connector.schema_location == "/Volumes/dev/schema"
    expressions = sink.writes[0][0].expressions
    assert "_metadata.file_name AS `_ingest_source_file`" in expressions
    assert any("_ingest_run_id" in expression for expression in expressions)
    assert stream.writeStream.options == {
        "checkpointLocation": "/Volumes/dev/checkpoint"
    }
    assert stream.writeStream.trigger_options == {"availableNow": True}


def test_autoloader_aggregates_quality_after_all_micro_batches(tmp_path: Path) -> None:
    rule = {
        "id": "customer_id_present",
        "stage": "bronze",
        "type": "not_null",
        "columns": ["customer_id"],
        "severity": "warning",
        "action": "warn",
        "threshold": 0.0,
        "parameters": {},
    }
    definition = _definition(tmp_path, quality_rules=[rule])
    quality = RecordingQuality()
    sink = RecordingSink()
    processor = AutoLoaderBronzeProcessor(
        connector=FakeConnector(
            FakeStream([
                (FakeBatch(["customer_id", "updated_at"]), 0),
                (FakeBatch(["customer_id", "updated_at"]), 1),
            ])
        ),
        sink=sink,
        quality=quality,
    )

    result = processor.process(
        FakeSpark(),
        definition,
        "run-1",
        checkpoint_location="/Volumes/dev/checkpoint",
        schema_location="/Volumes/dev/schema",
    )

    assert quality.applied == [(False, False), (False, False)]
    assert quality.recorded is not None
    assert len(result.quality) == 1
    assert (result.quality[0].rows_checked, result.quality[0].rows_failed) == (2, 0)


def test_autoloader_rejects_quarantine_metadata(tmp_path: Path) -> None:
    rule = {
        "id": "customer_id_present",
        "stage": "bronze",
        "type": "not_null",
        "columns": ["customer_id"],
        "severity": "error",
        "action": "quarantine",
        "threshold": 0.0,
        "parameters": {},
    }

    with pytest.raises(MetadataValidationError) as error:
        _definition(tmp_path, quality_rules=[rule])

    assert "autoloader_quarantine_unsupported" in {
        issue.code for issue in error.value.issues
    }


def test_autoloader_rejects_disabled_definition(tmp_path: Path) -> None:
    definition = _definition(tmp_path, pipeline__enabled=False)
    processor = AutoLoaderBronzeProcessor(
        connector=FakeConnector(FakeStream([])),
        sink=RecordingSink(),
    )

    with pytest.raises(PipelineDisabledError):
        processor.process(
            FakeSpark(),
            definition,
            "run-1",
            checkpoint_location="/Volumes/dev/checkpoint",
            schema_location="/Volumes/dev/schema",
        )


@pytest.mark.parametrize(
    "definition_update",
    [
        {"target__layer": "silver"},
        {"target__schema_evolution": "additive"},
    ],
)
def test_autoloader_metadata_rejects_incompatible_definitions(
    tmp_path: Path,
    definition_update: dict[str, object],
) -> None:
    with pytest.raises(MetadataValidationError):
        _definition(tmp_path, **definition_update)


def test_autoloader_rejects_unresolved_runtime_locations(tmp_path: Path) -> None:
    definition = _definition(tmp_path)
    processor = AutoLoaderBronzeProcessor(
        connector=FakeConnector(FakeStream([])),
        sink=RecordingSink(),
    )

    with pytest.raises(SourceConfigurationError, match="checkpoint_location"):
        processor.process(
            FakeSpark(),
            definition,
            "run-1",
            checkpoint_location="<environment-checkpoint>",
            schema_location="/Volumes/dev/schema",
        )


def test_autoloader_rejects_duplicate_keys_before_write(tmp_path: Path) -> None:
    definition = _definition(tmp_path)
    sink = RecordingSink()
    processor = AutoLoaderBronzeProcessor(
        connector=FakeConnector(FakeStream([(FakeBatch(["customer_id", "updated_at"]), 0)])),
        sink=sink,
    )
    processor._sink = DuplicateRejectingSink()

    with pytest.raises(BronzeProcessingError, match="stream failed"):
        processor.process(
            FakeSpark(),
            definition,
            "run-1",
            checkpoint_location="/Volumes/dev/checkpoint",
            schema_location="/Volumes/dev/schema",
        )
    assert not sink.writes


def test_autoloader_quality_failure_stops_before_target_write(tmp_path: Path) -> None:
    rule = {
        "id": "customer_id_present",
        "stage": "bronze",
        "type": "not_null",
        "columns": ["customer_id"],
        "severity": "error",
        "action": "fail",
        "threshold": 0.0,
        "parameters": {},
    }
    definition = _definition(tmp_path, quality_rules=[rule])
    quality = FailingQuality()
    sink = RecordingSink()
    processor = AutoLoaderBronzeProcessor(
        connector=FakeConnector(
            FakeStream([
                (FakeBatch(["customer_id", "updated_at"]), 0),
                (FakeBatch(["customer_id", "updated_at"]), 1),
            ])
        ),
        sink=sink,
        quality=quality,
    )

    with pytest.raises(BronzeProcessingError, match="stream failed") as error:
        processor.process(
            FakeSpark(),
            definition,
            "run-1",
            checkpoint_location="/Volumes/dev/checkpoint",
            schema_location="/Volumes/dev/schema",
        )

    assert isinstance(error.value.__cause__, DataQualityError)
    assert quality.applied == [(False, False)]
    assert sink.writes == []


class DuplicateRejectingSink:
    def write_guarded(self, *_args: object, **_kwargs: object) -> str:
        raise BronzeProcessingError("duplicate keys")


DECLARED = [
    {"name": "customer_id", "type": "string"},
    {"name": "updated_at", "type": "timestamp"},
    {"name": "amount", "type": "decimal(18,2)"},
]


def _run(tmp_path: Path, batch: FakeBatch, **updates: object) -> RecordingSink:
    definition = _definition(tmp_path, source__columns=DECLARED, **updates)
    sink = RecordingSink()
    AutoLoaderBronzeProcessor(connector=FakeConnector(FakeStream([(batch, 0)])), sink=sink).process(
        FakeSpark(), definition, "run-1",
        checkpoint_location="/Volumes/dev/checkpoint", schema_location="/Volumes/dev/schema",
    )
    return sink


def test_declared_columns_become_name_based_schema_hints(tmp_path: Path) -> None:
    spark = FakeSpark()
    connector = AutoLoaderSourceConnector(path_resolver=lambda _: "/Volumes/dev/landing")

    connector.read(spark, _definition(tmp_path, source__columns=DECLARED), "/Volumes/dev/schema")

    assert spark.readStream.options_received["cloudFiles.schemaHints"] == (
        "`customer_id` STRING, `updated_at` TIMESTAMP, `amount` DECIMAL(18,2)"
    )


def test_typed_batch_is_written_without_the_rescued_data_column(tmp_path: Path) -> None:
    batch = FakeBatch(
        ["customer_id", "updated_at", "amount", "_rescued_data"],
        types={"updated_at": "timestamp", "amount": "decimal(18,2)"},
    )

    sink = _run(tmp_path, batch)

    expressions = sink.writes[0][0].expressions
    assert "`amount`" in expressions
    assert not any("_rescued_data" in expression for expression in expressions)


def test_rescued_values_fail_closed_without_logging_them(tmp_path: Path) -> None:
    batch = FakeBatch(
        ["customer_id", "updated_at", "amount", "_rescued_data"],
        types={"updated_at": "timestamp", "amount": "decimal(18,2)"},
        rescued=2,
    )

    with pytest.raises(BronzeProcessingError, match="2 rows contain values that do not match"):
        _run(tmp_path, batch)


def test_stale_schema_location_types_are_rejected(tmp_path: Path) -> None:
    batch = FakeBatch(["customer_id", "updated_at", "amount"], types={"amount": "decimal(18,2)"})

    with pytest.raises(BronzeProcessingError, match="schema location predates"):
        _run(tmp_path, batch)


@pytest.mark.parametrize(
    ("columns", "updates", "code"),
    [
        ([{"name": "updated_at", "type": "integer"}], {}, "watermark_column_type_mismatch"),
        ([{"name": "a", "type": "string"}, {"name": "A", "type": "long"}], {},
         "duplicate_source_column"),
        ([{"name": "_rescued_data", "type": "string"}], {}, "reserved_source_column"),
        ([{"name": "a", "type": "string"}], {"load__ingestion": "batch"},
         "source_columns_unsupported"),
    ],
)
def test_declared_columns_are_validated(tmp_path, columns, updates, code) -> None:
    with pytest.raises(MetadataValidationError) as error:
        _definition(tmp_path, source__columns=columns, **updates)
    assert code in {issue.code for issue in error.value.issues}
