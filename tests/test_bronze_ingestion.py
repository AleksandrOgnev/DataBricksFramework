"""Unit tests for CSV source ingestion and idempotent Bronze writes."""

from __future__ import annotations

import json
import tempfile
from pathlib import Path

import pytest

from databricks_metadata_etl.framework.bronze import (
    BronzeProcessor,
    DeltaBronzeSink,
)
from databricks_metadata_etl.framework.sources import (
    CsvSourceConnector,
    SourceConnectorFactory,
)
from databricks_metadata_etl.framework.types import (
    DataFrameLike,
    DeltaTableLike,
    SparkSessionLike,
)
from databricks_metadata_etl.metadata import (
    BronzeProcessingError,
    DataQualityError,
    DuplicateMergeKeyError,
    MetadataManager,
    NullMergeKeyError,
    PipelineDisabledError,
    SourceConfigurationError,
    UnsupportedLoadConfigurationError,
    UnsupportedSourceTypeError,
)
from databricks_metadata_etl.metadata.models import PipelineDefinition
from jobs.bronze_job import run_batch

ROOT = Path(__file__).resolve().parents[1]
SCHEMA_PATH = ROOT / "config" / "metadata" / "schemas" / "pipeline-definition.schema.json"
SAMPLE_PATH = ROOT / "config" / "metadata" / "examples" / "customers-bronze.json"
FIXTURE_PATH = ROOT / "tests" / "fixtures" / "customers.csv"


class FakeDataFrame:
    """Minimal DataFrame test double for the operations used by this phase."""

    def __init__(
        self,
        columns: list[str],
        *,
        row_count: int = 2,
        has_null_key: bool = False,
        has_duplicate_key: bool = False,
        is_duplicate_count: bool = False,
    ) -> None:
        self.columns = columns
        self.row_count = row_count
        self.has_null_key = has_null_key
        self.has_duplicate_key = has_duplicate_key
        self.is_duplicate_count = is_duplicate_count
        self.expressions: tuple[str, ...] = ()
        self.filters: list[str] = []
        self.group_columns: tuple[str, ...] = ()
        self.alias_name: str | None = None
        self.selected_dataframe: FakeDataFrame | None = None
        self.writer = FakeDataFrameWriter()
        self.schema = FakeSchema(columns)

    @property
    def write(self) -> FakeDataFrameWriter:
        return self.writer

    def alias(self, name: str) -> FakeDataFrame:
        self.alias_name = name
        return self

    def count(self) -> int:
        return self.row_count

    def filter(self, condition: str) -> FakeDataFrame:
        self.filters.append(condition)
        if " IS NULL" in condition:
            count = 1 if self.has_null_key else 0
        elif condition == "count > 1":
            count = 1 if self.is_duplicate_count else 0
        else:
            raise AssertionError(f"Unexpected filter condition: {condition}")
        return FakeDataFrame([], row_count=count)

    def groupBy(self, *cols: str) -> FakeGroupedData:
        self.group_columns = cols
        return FakeGroupedData(self)

    def limit(self, num: int) -> FakeDataFrame:
        return FakeDataFrame(
            self.columns,
            row_count=min(self.row_count, num),
            has_null_key=self.has_null_key,
            has_duplicate_key=self.has_duplicate_key,
            is_duplicate_count=self.is_duplicate_count,
        )

    def selectExpr(self, *expr: str) -> FakeDataFrame:
        selected_columns = [
            expression.rsplit(" AS ", 1)[-1].strip("`")
            if " AS " in expression
            else expression.strip("`")
            for expression in expr
        ]
        result = FakeDataFrame(
            selected_columns,
            row_count=self.row_count,
            has_null_key=self.has_null_key,
            has_duplicate_key=self.has_duplicate_key,
        )
        result.expressions = expr
        self.selected_dataframe = result
        return result


class FakeGroupedData:
    def __init__(self, dataframe: FakeDataFrame) -> None:
        self._dataframe = dataframe

    def count(self) -> FakeDataFrame:
        return FakeDataFrame(
            [*self._dataframe.group_columns, "count"],
            row_count=1 if self._dataframe.has_duplicate_key else 0,
            is_duplicate_count=self._dataframe.has_duplicate_key,
        )


class FakeSchema:
    def __init__(self, columns: list[str]) -> None:
        self.fields = [FakeSchemaField(column) for column in columns]


class FakeSchemaField:
    def __init__(self, name: str) -> None:
        self.name = name
        self.nullable = True
        self.dataType = self

    def simpleString(self) -> str:
        return "string"


class FakeDataFrameWriter:
    def __init__(self) -> None:
        self.format_name: str | None = None
        self.save_mode: str | None = None
        self.table_name: str | None = None

    def format(self, source: str) -> FakeDataFrameWriter:
        self.format_name = source
        return self

    def mode(self, save_mode: str) -> FakeDataFrameWriter:
        self.save_mode = save_mode
        return self

    def saveAsTable(self, name: str) -> None:
        self.table_name = name


class FakeReader:
    def __init__(self, dataframe: FakeDataFrame) -> None:
        self._dataframe = dataframe
        self.options_received: dict[str, str | int | float | bool] = {}
        self.csv_path: str | None = None

    def options(self, **options: str | int | float | bool) -> FakeReader:
        self.options_received.update(options)
        return self

    def csv(self, path: str) -> FakeDataFrame:
        self.csv_path = path
        return self._dataframe


class FakeCatalog:
    def __init__(self, exists: bool) -> None:
        self.exists = exists
        self.checked_table: str | None = None

    def tableExists(self, tableName: str) -> bool:
        self.checked_table = tableName
        return self.exists


class FakeSparkSession:
    def __init__(
        self,
        source: FakeDataFrame,
        *,
        target: FakeDataFrame | None = None,
    ) -> None:
        self.read = FakeReader(source)
        self.catalog = FakeCatalog(target is not None)
        self._target = target
        self.table_name: str | None = None

    def table(self, tableName: str) -> FakeDataFrame:
        self.table_name = tableName
        if self._target is None:
            raise AssertionError("Unexpected target table read")
        return self._target


class FakeMergeBuilder:
    def __init__(self) -> None:
        self.updated = False
        self.update_condition: str | None = None
        self.inserted = False
        self.deleted_by_source = False
        self.update_values = None
        self.executed = False

    def whenMatchedUpdateAll(
        self, condition: str | None = None
    ) -> FakeMergeBuilder:
        self.updated = True
        self.update_condition = condition
        return self

    def whenNotMatchedInsertAll(self) -> FakeMergeBuilder:
        self.inserted = True
        return self

    def whenMatchedUpdate(
        self, condition: str | None = None, set: dict[str, str] | None = None
    ) -> FakeMergeBuilder:
        self.updated = True
        self.update_condition = condition
        self.update_values = set
        return self

    def whenNotMatchedBySourceDelete(
        self, condition: str | None = None
    ) -> FakeMergeBuilder:
        self.deleted_by_source = True
        return self

    def execute(self) -> None:
        self.executed = True


class FakeDeltaTable:
    def __init__(self) -> None:
        self.alias_name: str | None = None
        self.source: DataFrameLike | None = None
        self.condition: str | None = None
        self.loaded_table: str | None = None
        self.loader_spark: SparkSessionLike | None = None
        self.merge_builder = FakeMergeBuilder()

    def alias(self, aliasName: str) -> FakeDeltaTable:
        self.alias_name = aliasName
        return self

    def merge(
        self,
        source: DataFrameLike,
        condition: str,
    ) -> FakeMergeBuilder:
        self.source = source
        self.condition = condition
        return self.merge_builder


def _definition(
    *,
    source_type: str = "csv",
    path: str | None = None,
    enabled: bool = True,
    load_mode: str = "full",
    write_mode: str = "merge",
    batch_sequence_column: str | None = None,
    quality_rules: list[dict[str, object]] | None = None,
) -> PipelineDefinition:
    document = json.loads(SAMPLE_PATH.read_text(encoding="utf-8"))
    # Quality execution is covered in test_quality.py.
    document["quality_rules"] = quality_rules or []
    document["pipeline"]["enabled"] = enabled
    document["source"]["type"] = source_type
    if path is not None:
        document["source"]["path"] = path
    document["load"]["mode"] = load_mode
    if batch_sequence_column is not None:
        document["load"]["batch_sequence_column"] = batch_sequence_column
    if load_mode == "incremental":
        document["load"]["watermark"] = {
            "column": "updated_at",
            "type": "timestamp",
        }
    document["target"]["write_mode"] = write_mode
    if source_type == "jdbc":
        document["source"]["object"] = "dbo.customers"
    with tempfile.TemporaryDirectory() as temp_dir:
        temp = Path(temp_dir) / "pipeline.json"
        temp.write_text(json.dumps(document), encoding="utf-8")
        return MetadataManager(SCHEMA_PATH).load_file(temp)


def _processor(delta_table: FakeDeltaTable | None = None) -> BronzeProcessor:
    if delta_table is None:
        return BronzeProcessor()

    def load_delta_table(
        spark: SparkSessionLike,
        table_name: str,
    ) -> DeltaTableLike:
        delta_table.loader_spark = spark
        delta_table.loaded_table = table_name
        return delta_table

    sink = DeltaBronzeSink(load_delta_table)
    return BronzeProcessor(sink=sink)


class FailingQuality:
    def __init__(self) -> None:
        self.calls = 0

    def apply(
        self,
        _spark: object,
        _dataframe: object,
        _definition: object,
        _run_id: str,
        **_kwargs: object,
    ) -> object:
        self.calls += 1
        raise DataQualityError(("customer_id_present",))


def test_csv_batch_full_load_creates_delta_table() -> None:
    definition = _definition(path=str(FIXTURE_PATH))
    dataframe = FakeDataFrame(["customer_id", "name"])
    spark = FakeSparkSession(dataframe)

    result = _processor().process(spark, definition, "run-001")

    assert result.pipeline_id == "customers_ingest"
    assert result.target_table == "example_catalog.bronze.customers"
    assert result.action == "created"
    assert spark.read.csv_path == str(FIXTURE_PATH)
    assert spark.read.options_received == {
        "header": True,
        "delimiter": ",",
        "mode": "FAILFAST",
    }


def test_environment_path_resolver_can_map_connection_reference() -> None:
    definition = _definition()
    dataframe = FakeDataFrame(["customer_id", "name"])
    spark = FakeSparkSession(dataframe)
    connector = CsvSourceConnector(
        path_resolver=lambda connection_ref: (
            str(FIXTURE_PATH)
            if connection_ref == "customer_file_source"
            else ""
        )
    )
    processor = BronzeProcessor(
        connector_factory=SourceConnectorFactory({"csv": connector})
    )

    processor.process(spark, definition, "run-001-resolved")

    assert spark.read.csv_path == str(FIXTURE_PATH)


def test_bronze_write_adds_safe_ingestion_provenance() -> None:
    definition = _definition(path=str(FIXTURE_PATH))
    dataframe = FakeDataFrame(["customer_id", "name"])
    spark = FakeSparkSession(dataframe)

    _processor().process(spark, definition, "run-'001")

    assert dataframe.columns == ["customer_id", "name"]
    assert dataframe.selected_dataframe is not None
    assert "_ingest_pipeline_id" in dataframe.selected_dataframe.columns
    assert "_ingest_run_id" in dataframe.selected_dataframe.columns
    assert any("run-''001" in expr for expr in dataframe.selected_dataframe.expressions)
    assert dataframe.selected_dataframe.writer.table_name == (
        "`example_catalog`.`bronze`.`customers`"
    )
    assert dataframe.selected_dataframe.writer.save_mode == "error"


def test_batch_sequence_column_is_written_only_when_requested() -> None:
    definition = _definition(path=str(FIXTURE_PATH))
    plain = FakeDataFrame(["customer_id", "name"])
    _processor().process(FakeSparkSession(plain), definition, "run-plain")
    assert not any("_ingest_batch_sequence" in e for e in plain.selected_dataframe.expressions)

    sequenced = FakeDataFrame(["customer_id", "name"])
    _processor().process(FakeSparkSession(sequenced), definition, "run-seq", batch_sequence=3)
    assert "CAST(3 AS BIGINT) AS `_ingest_batch_sequence`" in sequenced.selected_dataframe.expressions

    with pytest.raises(SourceConfigurationError):
        _processor().process(
            FakeSparkSession(FakeDataFrame(["customer_id", "name"])),
            definition,
            "run-bad",
            batch_sequence=0,
        )


def test_custom_batch_sequence_column_name_is_written_and_reserved_names_rejected() -> None:
    definition = _definition(path=str(FIXTURE_PATH), batch_sequence_column="source_batch_seq")
    sequenced = FakeDataFrame(["customer_id", "name"])
    _processor().process(FakeSparkSession(sequenced), definition, "run-custom", batch_sequence=2)
    assert "CAST(2 AS BIGINT) AS `source_batch_seq`" in sequenced.selected_dataframe.expressions

    reserved = _definition(path=str(FIXTURE_PATH), batch_sequence_column="_ingest_run_id")
    with pytest.raises(SourceConfigurationError):
        _processor().process(
            FakeSparkSession(FakeDataFrame(["customer_id", "name"])),
            reserved,
            "run-reserved",
            batch_sequence=2,
        )


def test_existing_target_is_merged_using_declared_keys() -> None:
    definition = _definition(path=str(FIXTURE_PATH))
    source = FakeDataFrame(["customer_id", "name"])
    target = FakeDataFrame(["customer_id", "name"])
    spark = FakeSparkSession(source, target=target)
    delta_table = FakeDeltaTable()

    result = _processor(delta_table).process(spark, definition, "run-002")

    assert result.action == "merged"
    assert delta_table.alias_name == "target"
    assert delta_table.loaded_table == "`example_catalog`.`bronze`.`customers`"
    assert delta_table.loader_spark is spark
    assert delta_table.condition == "target.`customer_id` = source.`customer_id`"
    assert delta_table.merge_builder.updated
    assert delta_table.merge_builder.update_condition is None
    assert delta_table.merge_builder.inserted
    assert delta_table.merge_builder.executed


def test_incremental_batch_creates_target_and_merges_changes() -> None:
    definition = _definition(path=str(FIXTURE_PATH), load_mode="incremental")
    columns = ["customer_id", "name", "updated_at"]
    create_source = FakeDataFrame(columns)
    created = _processor().process(
        FakeSparkSession(create_source), definition, "first"
    )
    assert created.action == "created"

    source = FakeDataFrame(columns)
    target = FakeDataFrame(
        [
            *columns,
            "_ingest_pipeline_id",
            "_ingest_source_id",
            "_ingest_run_id",
            "_ingest_timestamp",
        ]
    )
    delta_table = FakeDeltaTable()
    result = _processor(delta_table).process(
        FakeSparkSession(source, target=target), definition, "second"
    )

    assert result.action == "merged"
    assert delta_table.merge_builder.update_condition == (
        "NOT (target.`customer_id` <=> source.`customer_id`) OR "
        "NOT (target.`name` <=> source.`name`) OR "
        "NOT (target.`updated_at` <=> source.`updated_at`)"
    )
    assert delta_table.merge_builder.inserted
    assert delta_table.merge_builder.executed


def test_autoloader_merge_guards_updates_with_source_watermark() -> None:
    definition = _definition(path=str(FIXTURE_PATH), load_mode="incremental")
    columns = ["customer_id", "name", "updated_at"]
    source = FakeDataFrame(columns)
    target = FakeDataFrame(columns)
    spark = FakeSparkSession(source, target=target)
    delta_table = FakeDeltaTable()

    DeltaBronzeSink(
        lambda _, __: delta_table
    ).write_guarded(
        spark,
        source,
        definition,
        watermark_column="updated_at",
    )

    assert delta_table.merge_builder.update_condition == (
        "(NOT (target.`customer_id` <=> source.`customer_id`) OR "
        "NOT (target.`name` <=> source.`name`) OR "
        "NOT (target.`updated_at` <=> source.`updated_at`)) AND "
        "(source.`updated_at` >= target.`updated_at`)"
    )


def test_autoloader_file_provenance_is_not_treated_as_a_data_change() -> None:
    definition = _definition(path=str(FIXTURE_PATH), load_mode="incremental")
    columns = [
        "customer_id", "updated_at", "_ingest_run_id",
        "_ingest_source_file", "_ingest_file_modification_time",
    ]
    source = FakeDataFrame(columns)
    delta_table = FakeDeltaTable()

    DeltaBronzeSink(lambda _, __: delta_table).write_guarded(
        FakeSparkSession(source, target=FakeDataFrame(columns)), source, definition,
        watermark_column="updated_at",
    )

    assert delta_table.merge_builder.update_condition == (
        "(NOT (target.`customer_id` <=> source.`customer_id`) OR "
        "NOT (target.`updated_at` <=> source.`updated_at`)) AND "
        "(source.`updated_at` >= target.`updated_at`)"
    )


def test_incremental_duplicate_source_keys_fail_before_write() -> None:
    definition = _definition(path=str(FIXTURE_PATH), load_mode="incremental")
    spark = FakeSparkSession(
        FakeDataFrame(
            ["customer_id", "updated_at"],
            has_duplicate_key=True,
        )
    )

    with pytest.raises(DuplicateMergeKeyError):
        _processor().process(spark, definition, "duplicate")

    assert spark.catalog.checked_table is None


def test_failed_quality_gate_does_not_open_the_bronze_target() -> None:
    definition = _definition(
        path=str(FIXTURE_PATH),
        quality_rules=[
            {
                "id": "customer_id_present",
                "stage": "bronze",
                "type": "not_null",
                "columns": ["customer_id"],
                "severity": "error",
                "action": "fail",
                "threshold": 0.0,
                "parameters": {},
            }
        ],
    )
    quality = FailingQuality()
    spark = FakeSparkSession(FakeDataFrame(["customer_id", "name"]))

    with pytest.raises(DataQualityError) as error:
        BronzeProcessor(quality=quality).process(spark, definition, "quality-failure")

    assert error.value.failed_rule_ids == ("customer_id_present",)
    assert quality.calls == 1
    assert spark.catalog.checked_table is None


def test_snapshot_reconciliation_is_one_atomic_delta_merge() -> None:
    document = json.loads(SAMPLE_PATH.read_text(encoding="utf-8"))
    document["source"]["type"] = "delta"
    document["load"]["mode"] = "incremental"
    document["load"]["change_detection"] = {
        "strategy": "full_snapshot",
        "delete_policy": "propagate",
    }
    with tempfile.TemporaryDirectory() as temp_dir:
        path = Path(temp_dir) / "full-snapshot.json"
        path.write_text(json.dumps(document), encoding="utf-8")
        definition = MetadataManager(SCHEMA_PATH).load_file(path)
    source = FakeDataFrame(["customer_id", "updated_at"])
    target = FakeDataFrame(["customer_id", "updated_at"])
    delta_table = FakeDeltaTable()

    result = DeltaBronzeSink(
        lambda spark, table: delta_table
    ).reconcile(FakeSparkSession(source, target=target), source, definition)

    assert result == "reconciled"
    assert delta_table.merge_builder.updated
    assert delta_table.merge_builder.inserted
    assert delta_table.merge_builder.deleted_by_source
    assert delta_table.merge_builder.executed


def test_schema_roles_drive_business_key_merge_and_scd1_updates() -> None:
    document = json.loads(SAMPLE_PATH.read_text(encoding="utf-8"))
    document["load"]["primary_key"] = ["id"]
    document["target"]["output_schema"] = {
        "columns": [
            {"name": "id", "type": "string", "nullable": True, "role": "primary_key"},
            {
                "name": "customer_id",
                "type": "string",
                "nullable": True,
                "role": "business_key",
            },
            {"name": "name", "type": "string", "nullable": True, "role": "scd1"},
        ]
    }
    with tempfile.TemporaryDirectory() as temp_dir:
        path = Path(temp_dir) / "roles.json"
        path.write_text(json.dumps(document), encoding="utf-8")
        definition = MetadataManager(SCHEMA_PATH).load_file(path)

    source = FakeDataFrame(["id", "customer_id", "name"])
    target = FakeDataFrame(["id", "customer_id", "name"])
    delta_table = FakeDeltaTable()
    DeltaBronzeSink(
        lambda spark, table: delta_table
    ).write(FakeSparkSession(source, target=target), source, definition)

    assert delta_table.condition == "target.`customer_id` = source.`customer_id`"
    assert delta_table.merge_builder.update_values == {"name": "source.`name`"}
    assert delta_table.merge_builder.update_condition == "NOT (target.`name` <=> source.`name`)"


def test_incremental_requires_watermark_column_and_matching_target_schema() -> None:
    definition = _definition(path=str(FIXTURE_PATH), load_mode="incremental")
    with pytest.raises(BronzeProcessingError, match="watermark"):
        _processor().process(
            FakeSparkSession(FakeDataFrame(["customer_id"])), definition, "missing"
        )

    source = FakeDataFrame(["customer_id", "updated_at"])
    target = FakeDataFrame(["customer_id", "updated_at"])
    delta_table = FakeDeltaTable()
    with pytest.raises(BronzeProcessingError, match="columns must match"):
        _processor(delta_table).process(
            FakeSparkSession(source, target=target), definition, "schema"
        )
    assert not delta_table.merge_builder.executed


@pytest.mark.parametrize(
    ("dataframe", "error"),
    [
        (FakeDataFrame(["customer_id"], has_null_key=True), NullMergeKeyError),
        (
            FakeDataFrame(["customer_id"], has_duplicate_key=True),
            DuplicateMergeKeyError,
        ),
        (FakeDataFrame(["name"]), BronzeProcessingError),
    ],
)
def test_invalid_source_merge_keys_fail_before_table_write(
    dataframe: FakeDataFrame,
    error: type[Exception],
) -> None:
    definition = _definition(path=str(FIXTURE_PATH))
    spark = FakeSparkSession(dataframe)

    with pytest.raises(error):
        _processor().process(spark, definition, "run-003")

    assert spark.catalog.checked_table is None


def test_invalid_existing_target_keys_fail_before_merge() -> None:
    definition = _definition(path=str(FIXTURE_PATH))
    source = FakeDataFrame(["customer_id", "name"])
    target = FakeDataFrame(["customer_id", "name"], has_duplicate_key=True)
    spark = FakeSparkSession(source, target=target)
    delta_table = FakeDeltaTable()

    with pytest.raises(DuplicateMergeKeyError):
        _processor(delta_table).process(spark, definition, "run-004")

    assert delta_table.condition is None


def test_unresolved_csv_path_is_rejected() -> None:
    definition = _definition()
    spark = FakeSparkSession(FakeDataFrame(["customer_id", "name"]))

    with pytest.raises(SourceConfigurationError):
        _processor().process(spark, definition, "run-005")


def test_disabled_pipeline_cannot_run() -> None:
    definition = _definition(path=str(FIXTURE_PATH), enabled=False)
    spark = FakeSparkSession(FakeDataFrame(["customer_id", "name"]))

    with pytest.raises(PipelineDisabledError):
        _processor().process(spark, definition, "run-006")


def test_non_csv_and_unsupported_load_modes_fail_closed() -> None:
    spark = FakeSparkSession(FakeDataFrame(["customer_id", "name"]))

    with pytest.raises(UnsupportedLoadConfigurationError):
        _processor().process(
            spark,
            _definition(source_type="jdbc"),
            "run-007",
        )

    definition = _definition(path=str(FIXTURE_PATH), write_mode="append")
    with pytest.raises(UnsupportedLoadConfigurationError):
        _processor().process(spark, definition, "run-007")


def test_reserved_provenance_columns_cannot_be_overwritten() -> None:
    definition = _definition(path=str(FIXTURE_PATH))
    dataframe = FakeDataFrame(["customer_id", "_INGEST_RUN_ID"])
    spark = FakeSparkSession(dataframe)

    with pytest.raises(BronzeProcessingError, match="reserved framework columns"):
        _processor().process(spark, definition, "run-008")


def test_empty_run_id_is_rejected() -> None:
    definition = _definition(path=str(FIXTURE_PATH))
    spark = FakeSparkSession(FakeDataFrame(["customer_id", "name"]))

    with pytest.raises(SourceConfigurationError, match="run_id"):
        _processor().process(spark, definition, " ")


def test_source_factory_does_not_execute_unregistered_connectors() -> None:
    with pytest.raises(UnsupportedSourceTypeError):
        SourceConnectorFactory().create("api")


def test_job_resolves_target_and_source_before_processing() -> None:
    source = FakeDataFrame(["customer_id", "name", "updated_at"])
    spark = FakeSparkSession(source)
    result = run_batch(
        spark,
        schema_path=SCHEMA_PATH,
        definition_path=ROOT / "config" / "metadata" / "examples"
        / "customers-bronze-incremental.json",
        source_path=str(FIXTURE_PATH),
        catalog="dev_catalog",
        target_schema="dev_schema",
        table="job_test",
        run_id="job-run-1",
    )
    assert spark.read.csv_path == str(FIXTURE_PATH)
    assert result.target_table == "dev_catalog.dev_schema.job_test"
    assert result.action == "created"


def test_job_revalidates_environment_resolved_target() -> None:
    from databricks_metadata_etl.metadata import MetadataValidationError

    spark = FakeSparkSession(FakeDataFrame(["customer_id"]))
    with pytest.raises(MetadataValidationError):
        run_batch(
            spark,
            schema_path=SCHEMA_PATH,
            definition_path=SAMPLE_PATH,
            source_path=str(FIXTURE_PATH),
            catalog="dev_catalog",
            target_schema="dev_schema",
            table="bad;table",
            run_id="job-run-2",
        )
    assert spark.read.csv_path is None
