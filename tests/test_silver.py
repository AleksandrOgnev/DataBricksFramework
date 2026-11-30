"""Focused tests for Silver transformations and safe Delta writes."""

import json
import re
from pathlib import Path

import pytest

from databricks_metadata_etl.framework.silver import SilverProcessor
from databricks_metadata_etl.framework.silver_state import WatermarkState
from databricks_metadata_etl.metadata import MetadataManager, SilverProcessingError

ROOT = Path(__file__).resolve().parents[1]
SCHEMA = ROOT / "config" / "metadata" / "schemas" / "pipeline-definition.schema.json"
SAMPLE = ROOT / "config" / "metadata" / "examples" / "customers-silver.json"


def definition(change=None, *, cdf=False):
    document = json.loads(SAMPLE.read_text(encoding="utf-8"))
    if not cdf:
        document["load"]["mode"] = "full"
        document["load"].pop("change_detection")
    if change:
        change(document)
    return MetadataManager(SCHEMA).load_document(document)


class FakeType:
    def __init__(self, value):
        self.value = value

    def simpleString(self):
        return self.value


class FakeField:
    def __init__(self, name, data_type):
        self.name = name
        self.dataType = FakeType(data_type)


class FakeSchema:
    def __init__(self, fields):
        self.fields = [FakeField(name, data_type) for name, data_type in fields.items()]


class FakeDataFrame:
    def __init__(self, fields, *, invalid_cast=False, queries=None):
        self.fields = fields
        self.columns = list(fields)
        self.schema = FakeSchema(fields)
        self.invalid_cast = invalid_cast
        self.queries = queries if queries is not None else []

    def selectExpr(self, *expr):
        self.queries.append(expr)
        result = {}
        for expression in expr:
            if expression.startswith("try_cast("):
                source, target = re.match(
                    r"try_cast\(`([^`]+)` AS INT\) AS `([^`]+)`", expression
                ).groups()
                result[target] = "int"
            elif " AS " in expression:
                source, target = re.match(r"`([^`]+)` AS `([^`]+)`", expression).groups()
                result[target] = self.fields[source]
            else:
                source = expression.strip("`")
                result[source] = self.fields[source]
        return FakeDataFrame(result, invalid_cast=self.invalid_cast, queries=self.queries)

    def filter(self, condition):
        self.queries.append(condition)
        return self

    def limit(self, number):
        return self

    def count(self):
        return int(self.invalid_cast)

    def createOrReplaceTempView(self, name):
        self.queries.append(("view", name))


class FakeHistory:
    def __init__(self, version=7, rows=None):
        self.version = version
        self.rows = rows

    def collect(self):
        return self.rows or [{"version": self.version}]


class FakeCatalog:
    def __init__(self, exists):
        self.exists = exists

    def tableExists(self, table_name):
        return self.exists


class FakeSpark:
    def __init__(self, source, target=None):
        self.source = source
        self.target = target
        self.catalog = FakeCatalog(target is not None)
        self.queries = []

    def sql(self, query):
        self.queries.append(query)
        return FakeHistory() if query.startswith("DESCRIBE") else self.source

    def table(self, table_name):
        return self.target


class FakeSink:
    def __init__(self):
        self.dataframe = None
        self.deleted_keys = None
        self.reconciled_dataframe = None

    def write(self, spark, dataframe, definition):
        self.dataframe = dataframe
        return "created"

    def delete_by_keys(self, spark, dataframe, definition):
        self.deleted_keys = dataframe
        return "deleted"

    def reconcile(self, spark, dataframe, definition):
        self.reconciled_dataframe = dataframe
        return "reconciled"


class FakeCdfStore:
    def __init__(self, state=None):
        self.state = state
        self.reservations = []

    def initialize(self):
        pass

    def read(self):
        return self.state

    def reserve_bootstrap(self, version):
        from databricks_metadata_etl.framework.silver_state import CdfState

        self.reservations.append(("bootstrap", version))
        self.state = CdfState("pending", None, "bootstrap", version, version)

    def reserve_changes(self, last_version, start_version, end_version):
        from databricks_metadata_etl.framework.silver_state import CdfState

        self.reservations.append(("changes", start_version, end_version))
        self.state = CdfState(
            "pending", last_version, "changes", start_version, end_version
        )

    def complete(self, version):
        from databricks_metadata_etl.framework.silver_state import CdfState

        self.state = CdfState("completed", version, None, None, None)


class FakeEvents(FakeDataFrame):
    def __init__(self, fields, event_types, *, invalid_cast=False, queries=None):
        super().__init__(fields, invalid_cast=invalid_cast, queries=queries)
        self.event_types = event_types

    def filter(self, condition):
        self.queries.append(condition)
        if "try_cast(" in condition:
            return FakeEvents(
                self.fields,
                [],
                invalid_cast=self.invalid_cast,
                queries=self.queries,
            )
        if condition == "_change_type = 'delete'":
            events = [value for value in self.event_types if value == "delete"]
        elif condition == "_change_type <> 'delete'":
            events = [value for value in self.event_types if value != "delete"]
        else:
            return self
        return FakeEvents(
            self.fields,
            events,
            invalid_cast=self.invalid_cast,
            queries=self.queries,
        )

    def selectExpr(self, *expr):
        self.queries.append(expr)
        result = {}
        for expression in expr:
            if expression.startswith("try_cast("):
                source, target = re.match(
                    r"try_cast\(`([^`]+)` AS INT\) AS `([^`]+)`", expression
                ).groups()
                result[target] = "int"
            elif " AS " in expression:
                source, target = re.match(r"`([^`]+)` AS `([^`]+)`", expression).groups()
                result[target] = self.fields[source]
            else:
                source = expression.strip("`")
                result[source] = self.fields[source]
        return FakeEvents(
            result,
            self.event_types,
            invalid_cast=self.invalid_cast,
            queries=self.queries,
        )

    def limit(self, number):
        return self

    def count(self):
        return int(bool(self.event_types) or self.invalid_cast)


class FakeCdfSpark(FakeSpark):
    def __init__(self, source, changes=None, target=None, version=9, cdf_enabled=True):
        super().__init__(source, target)
        self.changes = changes or FakeEvents(
            source.fields, ["insert", "update_postimage", "delete"]
        )
        self.version = version
        self.cdf_enabled = cdf_enabled

    def sql(self, query):
        self.queries.append(query)
        if query.startswith("SHOW TBLPROPERTIES"):
            return FakeHistory(
                rows=[{"value": "true" if self.cdf_enabled else "false"}]
            )
        if query.startswith("DESCRIBE HISTORY"):
            return FakeHistory(version=self.version)
        if "table_changes(" in query:
            return self.changes
        return self.source

def source(*, invalid_cast=False):
    return FakeDataFrame(
        {
            "customer_id": "string",
            "name": "string",
            "updated_at": "string",
            "_ingest_pipeline_id": "string",
            "_ingest_source_id": "string",
            "_ingest_run_id": "string",
            "_ingest_timestamp": "timestamp",
        },
        invalid_cast=invalid_cast,
    )


def test_silver_applies_ordered_operations_on_pinned_snapshot():
    spark = FakeSpark(source())
    sink = FakeSink()

    result = SilverProcessor(sink).process(spark, definition())

    assert spark.queries == [
        "DESCRIBE HISTORY `example_catalog`.`bronze`.`customers` LIMIT 1",
        "SELECT * FROM `example_catalog`.`bronze`.`customers` VERSION AS OF 7",
    ]
    assert result.source_version == 7
    assert sink.dataframe.columns[:3] == ["customer_id", "customer_name", "updated_at"]
    assert sink.dataframe.fields["updated_at"] == "int"
    assert sink.dataframe.queries[0][1] == "`name` AS `customer_name`"
    assert "try_cast(`updated_at` AS INT) IS NULL" in sink.dataframe.queries[1]


def test_failed_cast_stops_before_writing():
    spark = FakeSpark(source(invalid_cast=True))
    sink = FakeSink()
    with pytest.raises(SilverProcessingError, match="cast failed"):
        SilverProcessor(sink).process(spark, definition())
    assert sink.dataframe is None


@pytest.mark.parametrize(
    "change",
    [
        lambda d: d["transformations"][0]["parameters"].update(target="customer_id"),
        lambda d: d["transformations"][0]["parameters"].update(source="missing"),
        lambda d: d["transformations"][1]["parameters"].update(type="int); DROP TABLE x"),
        lambda d: d["transformations"][2]["parameters"]["columns"].remove("customer_id"),
    ],
)
def test_invalid_operations_fail_before_writing(change):
    sink = FakeSink()
    with pytest.raises(SilverProcessingError):
        SilverProcessor(sink).process(FakeSpark(source()), definition(change))
    assert sink.dataframe is None


def test_existing_target_schema_mismatch_fails_before_merge():
    spark = FakeSpark(source(), target=FakeDataFrame({"customer_id": "string"}))
    sink = FakeSink()
    with pytest.raises(SilverProcessingError, match="column types must match"):
        SilverProcessor(sink).process(spark, definition())
    assert sink.dataframe is None


def test_same_source_and_target_are_rejected():
    def change(document):
        document["target"].update(catalog="example_catalog", target_schema="bronze", table="customers")

    spark = FakeSpark(source())
    with pytest.raises(SilverProcessingError, match="different tables"):
        SilverProcessor(FakeSink()).process(spark, definition(change))
    assert not spark.queries


def full_snapshot_definition(delete_policy="propagate"):
    def change(document):
        document["load"]["mode"] = "incremental"
        document["load"]["change_detection"] = {
            "strategy": "full_snapshot",
            "delete_policy": delete_policy,
        }
        document["load"].pop("watermark", None)

    return definition(change, cdf=True)


def test_full_snapshot_creates_from_pinned_source():
    spark = FakeSpark(source())
    sink = FakeSink()

    result = SilverProcessor(sink).process(
        spark, full_snapshot_definition()
    )

    assert result.source_version == 7
    assert result.action == "created"
    assert sink.dataframe is not None
    assert sink.reconciled_dataframe is None
    assert spark.queries[-1] == (
        "SELECT * FROM `example_catalog`.`bronze`.`customers` VERSION AS OF 7"
    )


def test_full_snapshot_propagates_deletes_in_atomic_reconcile():
    target = FakeDataFrame(
        {
            "customer_id": "string",
            "customer_name": "string",
            "updated_at": "int",
            "_ingest_pipeline_id": "string",
            "_ingest_source_id": "string",
            "_ingest_run_id": "string",
            "_ingest_timestamp": "timestamp",
        }
    )
    sink = FakeSink()

    result = SilverProcessor(sink).process(
        FakeSpark(source(), target=target),
        full_snapshot_definition(),
    )

    assert result.action == "reconciled"
    assert sink.reconciled_dataframe is not None
    assert sink.dataframe is None
    assert sink.deleted_keys is None


def test_full_snapshot_fail_policy_stops_before_write_on_deleted_keys():
    class DeleteCheckingSpark(FakeSpark):
        def sql(self, query):
            self.queries.append(query)
            if query.startswith("DESCRIBE"):
                return FakeHistory()
            if "LEFT ANTI JOIN" in query:
                return FakeDataFrame({}, invalid_cast=True)
            return self.source

    target = FakeDataFrame(
        {
            "customer_id": "string",
            "customer_name": "string",
            "updated_at": "int",
            "_ingest_pipeline_id": "string",
            "_ingest_source_id": "string",
            "_ingest_run_id": "string",
            "_ingest_timestamp": "timestamp",
        }
    )
    sink = FakeSink()
    with pytest.raises(SilverProcessingError, match="found deleted keys"):
        SilverProcessor(sink).process(
            DeleteCheckingSpark(source(), target=target),
            full_snapshot_definition("fail"),
        )

    assert sink.dataframe is None
    assert sink.reconciled_dataframe is None


def test_full_snapshot_ignore_policy_merges_without_deleting():
    target = FakeDataFrame(
        {
            "customer_id": "string",
            "customer_name": "string",
            "updated_at": "int",
            "_ingest_pipeline_id": "string",
            "_ingest_source_id": "string",
            "_ingest_run_id": "string",
            "_ingest_timestamp": "timestamp",
        }
    )
    sink = FakeSink()

    result = SilverProcessor(sink).process(
        FakeSpark(source(), target=target),
        full_snapshot_definition("ignore"),
    )

    assert result.action == "created"
    assert sink.dataframe is not None
    assert sink.reconciled_dataframe is None


@pytest.mark.parametrize(
    "change",
    [
        lambda d: d["target"].update(schema_evolution="additive"),
        lambda d: d["target"].update(partition_by=["updated_at"]),
        lambda d: d["source"].update(format_options={"header": True}),
        lambda d: d["pipeline"].update(dependencies=["bronze_pipeline"]),
    ],
)
def test_unsupported_runtime_settings_fail_before_read(change):
    spark = FakeSpark(source())
    with pytest.raises(SilverProcessingError):
        SilverProcessor(FakeSink()).process(spark, definition(change))
    assert not spark.queries


def cdf_source(*, events=None, invalid_cast=False):
    fields = {
        "customer_id": "string",
        "name": "string",
        "updated_at": "string",
        "_ingest_pipeline_id": "string",
        "_ingest_source_id": "string",
        "_ingest_run_id": "string",
        "_ingest_timestamp": "timestamp",
        "_change_type": "string",
        "_commit_version": "long",
        "_commit_timestamp": "timestamp",
    }
    return FakeEvents(
        fields,
        ["insert", "update_postimage", "delete"] if events is None else events,
        invalid_cast=invalid_cast,
    )


def test_cdf_bootstraps_from_current_snapshot_and_persists_version():
    from databricks_metadata_etl.framework.silver_state import CdfState

    spark = FakeCdfSpark(source(), version=7)
    store = FakeCdfStore()
    sink = FakeSink()

    result = SilverProcessor(sink).process(
        spark, definition(cdf=True), cdf_state=store
    )

    assert store.reservations == [("bootstrap", 7)]
    assert store.state == CdfState("completed", 7, None, None, None)
    assert result.action == "bootstrapped_created"
    assert "VERSION AS OF 7" in spark.queries[-1]


class FakeWatermarkSpark(FakeSpark):
    def __init__(self, *, target=None, version=9, null_rows=0, rows_read=1, high=None):
        super().__init__(source(), target)
        self.version = version
        self.null_rows = null_rows
        self.rows_read = rows_read
        self.high = high
        self.args = []

    def sql(self, query, args=None):
        self.queries.append(query)
        if query.startswith("DESCRIBE"):
            return FakeHistory(version=self.version)
        if "null_rows" in query:
            return FakeHistory(rows=[{"null_rows": self.null_rows}])
        self.args.append(args)
        if "rows_read" in query:
            return FakeHistory(rows=[{"rows_read": self.rows_read, "high_watermark": self.high}])
        return self.source


class FakeWatermarkStore:
    def __init__(self, watermark_type, state=None):
        self.watermark_type = watermark_type
        self.state = state
        self.completions = []

    def initialize(self):
        pass

    def read(self):
        return self.state

    def complete(self, last_watermark, source_version):
        self.completions.append((last_watermark, source_version))
        self.state = WatermarkState(self.watermark_type, last_watermark, source_version)


def watermark_definition(watermark):
    def change(document):
        document["load"]["mode"] = "incremental"
        document["load"]["change_detection"] = {"strategy": "watermark"}
        document["load"]["watermark"] = watermark

    return definition(change, cdf=True)


def test_watermark_bootstrap_reads_all_rows_and_records_maximum():
    spark = FakeWatermarkSpark(high=12, rows_read=3)
    store = FakeWatermarkStore("integer")
    sink = FakeSink()

    result = SilverProcessor(sink).process(
        spark,
        watermark_definition({"column": "updated_at", "type": "integer"}),
        watermark_state=store,
    )

    assert spark.args == [None, None]
    assert store.completions == [(12, 9)]
    assert store.state == WatermarkState("integer", 12, 9)
    assert result.action == "created"
    assert sink.dataframe is not None


def test_watermark_incremental_integer_reads_strictly_above_checkpoint(monkeypatch):
    monkeypatch.setattr(SilverProcessor, "_validate_target_schema", staticmethod(lambda *a: None))
    spark = FakeWatermarkSpark(target=FakeDataFrame({}), version=10, rows_read=2, high=15)
    store = FakeWatermarkStore("integer", WatermarkState("integer", 12, 9))

    result = SilverProcessor(FakeSink()).process(
        spark,
        watermark_definition({"column": "updated_at", "type": "integer"}),
        watermark_state=store,
    )

    assert spark.args[-1] == {"lower": 12}
    assert "WHERE `updated_at` > :lower" in spark.queries[-1]
    assert "VERSION AS OF 10" in spark.queries[-1]
    assert store.completions == [(15, 10)]
    assert result.action == "created"


def test_watermark_no_new_rows_keeps_checkpoint_and_advances_version():
    from datetime import datetime

    spark = FakeWatermarkSpark(target=FakeDataFrame({}), version=11, rows_read=0)
    last = datetime(2026, 1, 1, 12, 0)
    store = FakeWatermarkStore("timestamp", WatermarkState("timestamp", last, 10))
    sink = FakeSink()

    result = SilverProcessor(sink).process(
        spark,
        watermark_definition({"column": "updated_at", "type": "timestamp", "lookback_minutes": 0}),
        watermark_state=store,
    )

    assert store.completions == [(last, 11)]
    assert result.action == "no_changes"
    assert sink.dataframe is None


def test_watermark_lookback_rereads_overlap_without_regressing_checkpoint(monkeypatch):
    from datetime import datetime, timedelta

    monkeypatch.setattr(SilverProcessor, "_validate_target_schema", staticmethod(lambda *a: None))
    last = datetime(2026, 1, 1, 12, 0)
    spark = FakeWatermarkSpark(
        target=FakeDataFrame({}), version=11, rows_read=1, high=last - timedelta(minutes=2)
    )
    store = FakeWatermarkStore("timestamp", WatermarkState("timestamp", last, 10))

    SilverProcessor(FakeSink()).process(
        spark,
        watermark_definition({"column": "updated_at", "type": "timestamp", "lookback_minutes": 5}),
        watermark_state=store,
    )

    assert spark.args[-1] == {"lower": last - timedelta(minutes=5)}
    assert store.completions == [(last, 11)]


def test_watermark_lookback_rereads_integer_overlap_without_regressing_checkpoint(monkeypatch):
    monkeypatch.setattr(SilverProcessor, "_validate_target_schema", staticmethod(lambda *a: None))
    spark = FakeWatermarkSpark(target=FakeDataFrame({}), version=10, rows_read=1, high=11)
    store = FakeWatermarkStore("integer", WatermarkState("integer", 12, 9))

    SilverProcessor(FakeSink()).process(
        spark,
        watermark_definition({"column": "updated_at", "type": "integer", "lookback_value": 3}),
        watermark_state=store,
    )

    assert spark.args[-1] == {"lower": 9}
    assert store.completions == [(12, 10)]


def test_watermark_null_values_fail_before_reading_rows():
    spark = FakeWatermarkSpark(null_rows=1)
    store = FakeWatermarkStore("integer")
    sink = FakeSink()

    with pytest.raises(SilverProcessingError, match="NULL values"):
        SilverProcessor(sink).process(
            spark,
            watermark_definition({"column": "updated_at", "type": "integer"}),
            watermark_state=store,
        )

    assert store.completions == []
    assert sink.dataframe is None


def test_watermark_failed_quality_gate_keeps_checkpoint_uncommitted(monkeypatch):
    from databricks_metadata_etl.metadata import DataQualityError

    def failing_gate(
        self, spark, dataframe, definition, run_id, *, allow_quarantine=True
    ):
        raise DataQualityError(("customer_name_not_null",))

    monkeypatch.setattr(SilverProcessor, "_gate", failing_gate)
    store = FakeWatermarkStore("integer")

    with pytest.raises(DataQualityError):
        SilverProcessor(FakeSink()).process(
            FakeWatermarkSpark(high=12, rows_read=3),
            watermark_definition({"column": "updated_at", "type": "integer"}),
            watermark_state=store,
        )

    assert store.completions == []


def test_watermark_missing_state_for_existing_target_requires_rebootstrap():
    spark = FakeWatermarkSpark(target=FakeDataFrame({}))

    with pytest.raises(SilverProcessingError, match="explicit rebootstrap"):
        SilverProcessor(FakeSink()).process(
            spark,
            watermark_definition({"column": "updated_at", "type": "integer"}),
            watermark_state=FakeWatermarkStore("integer"),
        )


class FakeRows:
    def __init__(self, rows):
        self.rows = rows

    def collect(self):
        return self.rows


class FakeBatchSequenceSpark(FakeSpark):
    def __init__(
        self,
        *,
        target=None,
        version=5,
        sequences=(),
        null_rows=0,
        columns=("id", "customer_name", "_ingest_batch_sequence"),
    ):
        super().__init__(source(), target)
        self.version = version
        self.sequences = list(sequences)
        self.null_rows = null_rows
        self.columns = columns
        self.args = []

    def sql(self, query, args=None):
        self.queries.append(query)
        if query.startswith("DESCRIBE"):
            return FakeRows([{"version": self.version}])
        if "LIMIT 0" in query:
            return FakeDataFrame({name: "string" for name in self.columns})
        if "null_rows" in query:
            return FakeRows([{"null_rows": self.null_rows}])
        if "DISTINCT" in query:
            self.args.append(args)
            lower = args["lower"] if args else None
            return FakeRows(
                [{"_ingest_batch_sequence": s} for s in self.sequences if lower is None or s > lower]
            )
        return self.source


@pytest.fixture
def passthrough_transforms(monkeypatch):
    monkeypatch.setattr(
        "databricks_metadata_etl.framework.silver._apply", lambda dataframe, operations: dataframe
    )
    monkeypatch.setattr(
        "databricks_metadata_etl.framework.silver._require_columns", lambda dataframe, columns: None
    )
    monkeypatch.setattr(SilverProcessor, "_validate_target_schema", staticmethod(lambda *a: None))


def batch_sequence_definition():
    def change(document):
        document["load"]["mode"] = "incremental"
        document["load"]["change_detection"] = {"strategy": "batch_sequence"}
        document["load"].pop("watermark", None)

    return definition(change, cdf=True)


def test_batch_sequence_bootstrap_merges_all_batches_and_records_maximum(passthrough_transforms):
    spark = FakeBatchSequenceSpark(sequences=[1, 2], version=5)
    store = FakeWatermarkStore("integer")
    sink = FakeSink()

    result = SilverProcessor(sink).process(
        spark, batch_sequence_definition(), watermark_state=store
    )

    assert spark.args == [None]
    assert store.completions == [(2, 5)]
    assert result.action == "created"
    assert sink.dataframe is not None


def test_batch_sequence_reads_only_sequences_after_checkpoint(passthrough_transforms):
    spark = FakeBatchSequenceSpark(target=FakeDataFrame({}), sequences=[1, 2, 3], version=6)
    store = FakeWatermarkStore("integer", WatermarkState("integer", 2, 5))

    SilverProcessor(FakeSink()).process(spark, batch_sequence_definition(), watermark_state=store)

    assert spark.args == [{"lower": 2}]
    assert store.completions == [(3, 6)]


def test_batch_sequence_skipped_or_superseded_sequences_are_not_gaps(passthrough_transforms):
    spark = FakeBatchSequenceSpark(target=FakeDataFrame({}), sequences=[4], version=6)
    store = FakeWatermarkStore("integer", WatermarkState("integer", 2, 5))
    sink = FakeSink()

    result = SilverProcessor(sink).process(
        spark, batch_sequence_definition(), watermark_state=store
    )

    assert spark.args == [{"lower": 2}]
    assert store.completions == [(4, 6)]
    assert result.action == "created"


def test_batch_sequence_no_new_batches_keeps_checkpoint(passthrough_transforms):
    spark = FakeBatchSequenceSpark(target=FakeDataFrame({}), sequences=[], version=7)
    store = FakeWatermarkStore("integer", WatermarkState("integer", 3, 5))
    sink = FakeSink()

    result = SilverProcessor(sink).process(
        spark, batch_sequence_definition(), watermark_state=store
    )

    assert store.completions == [(3, 7)]
    assert result.action == "no_changes"
    assert sink.dataframe is None


def test_batch_sequence_failed_quality_gate_keeps_checkpoint_uncommitted(
    monkeypatch, passthrough_transforms
):
    from databricks_metadata_etl.metadata import DataQualityError

    def failing_gate(
        self, spark, dataframe, definition, run_id, *, allow_quarantine=True
    ):
        raise DataQualityError(("customer_name_not_null",))

    monkeypatch.setattr(SilverProcessor, "_gate", failing_gate)
    store = FakeWatermarkStore("integer")

    with pytest.raises(DataQualityError):
        SilverProcessor(FakeSink()).process(
            FakeBatchSequenceSpark(sequences=[1], version=5),
            batch_sequence_definition(),
            watermark_state=store,
        )

    assert store.completions == []


def test_batch_sequence_keeps_latest_batch_per_key_before_applying(passthrough_transforms):
    spark = FakeBatchSequenceSpark(sequences=[1, 2], version=5)

    SilverProcessor(FakeSink()).process(
        spark, batch_sequence_definition(), watermark_state=FakeWatermarkStore("integer")
    )

    dedupe = [q for q in spark.queries if "row_number()" in q]
    assert len(dedupe) == 1
    assert "PARTITION BY" in dedupe[0]
    assert "ORDER BY `_ingest_batch_sequence` DESC" in dedupe[0]


def test_batch_sequence_requires_column_in_source(passthrough_transforms):
    spark = FakeBatchSequenceSpark(columns=("id", "customer_name"), sequences=[1])

    with pytest.raises(SilverProcessingError, match="_ingest_batch_sequence"):
        SilverProcessor(FakeSink()).process(
            spark, batch_sequence_definition(), watermark_state=FakeWatermarkStore("integer")
        )


def test_batch_sequence_uses_configured_sequence_column(passthrough_transforms):
    def change(document):
        document["load"]["mode"] = "incremental"
        document["load"]["change_detection"] = {
            "strategy": "batch_sequence",
            "sequence_column": "source_batch_seq",
        }
        document["load"].pop("watermark", None)

    spark = FakeBatchSequenceSpark(sequences=[1])

    with pytest.raises(SilverProcessingError, match="source_batch_seq"):
        SilverProcessor(FakeSink()).process(
            spark, definition(change, cdf=True), watermark_state=FakeWatermarkStore("integer")
        )


def test_batch_sequence_null_values_fail_before_reading_batches(passthrough_transforms):
    spark = FakeBatchSequenceSpark(null_rows=1, sequences=[1])
    store = FakeWatermarkStore("integer")

    with pytest.raises(SilverProcessingError, match="NULL values"):
        SilverProcessor(FakeSink()).process(
            spark, batch_sequence_definition(), watermark_state=store
        )

    assert store.completions == []


def test_cdf_merges_upserts_propagates_deletes_and_advances_checkpoint():
    from databricks_metadata_etl.framework.silver_state import CdfState

    changes = cdf_source(events=["insert", "update_postimage", "delete"])
    target = FakeDataFrame(
        {
            "customer_id": "string",
            "customer_name": "string",
            "updated_at": "int",
            "_ingest_pipeline_id": "string",
            "_ingest_source_id": "string",
            "_ingest_run_id": "string",
            "_ingest_timestamp": "timestamp",
        }
    )
    spark = FakeCdfSpark(source(), changes=changes, target=target, version=9)
    store = FakeCdfStore(CdfState("completed", 7, None, None, None))
    sink = FakeSink()

    result = SilverProcessor(sink).process(
        spark, definition(cdf=True), cdf_state=store
    )

    assert store.reservations == [("changes", 8, 9)]
    assert store.state == CdfState("completed", 9, None, None, None)
    assert result.action == "created+deleted"
    assert sink.dataframe.columns[:3] == ["customer_id", "customer_name", "updated_at"]
    assert sink.deleted_keys.columns == ["customer_id"]
    assert "table_changes('example_catalog.bronze.customers', 8, 9)" in spark.queries[-1]
    assert "update_preimage" not in spark.queries[-1]


def test_cdf_rejects_disabled_cdf_and_does_not_reserve_progress():
    spark = FakeCdfSpark(source(), cdf_enabled=False)
    store = FakeCdfStore()
    with pytest.raises(SilverProcessingError, match="not enabled"):
        SilverProcessor(FakeSink()).process(
            spark, definition(cdf=True), cdf_state=store
        )
    assert store.reservations == []


def test_cdf_delete_policy_fail_leaves_version_range_pending():
    from databricks_metadata_etl.framework.silver_state import CdfState

    def change(document):
        document["load"]["change_detection"]["delete_policy"] = "fail"

    spark = FakeCdfSpark(
        source(),
        changes=cdf_source(events=["delete"]),
        target=source(),
        version=8,
    )
    store = FakeCdfStore(CdfState("completed", 7, None, None, None))
    with pytest.raises(SilverProcessingError, match="contains deletes"):
        SilverProcessor(FakeSink()).process(
            spark, definition(change, cdf=True), cdf_state=store
        )
    assert store.state.status == "pending"


def test_failed_quality_gate_blocks_cdf_write_and_keeps_checkpoint_pending(monkeypatch):
    from databricks_metadata_etl.framework.silver_state import CdfState
    from databricks_metadata_etl.metadata import DataQualityError

    def failing_gate(self, spark, dataframe, definition, run_id, *, allow_quarantine=True):
        raise DataQualityError(("customer_name_not_null",))

    monkeypatch.setattr(SilverProcessor, "_gate", failing_gate)
    target = FakeDataFrame(
        {
            "customer_id": "string",
            "customer_name": "string",
            "updated_at": "int",
            "_ingest_pipeline_id": "string",
            "_ingest_source_id": "string",
            "_ingest_run_id": "string",
            "_ingest_timestamp": "timestamp",
        }
    )
    spark = FakeCdfSpark(
        source(),
        changes=cdf_source(events=["insert"]),
        target=target,
        version=8,
    )
    store = FakeCdfStore(CdfState("completed", 7, None, None, None))
    sink = FakeSink()

    with pytest.raises(DataQualityError):
        SilverProcessor(sink).process(spark, definition(cdf=True), cdf_state=store)
    assert sink.dataframe is None
    assert store.state.status == "pending"


def test_full_snapshot_propagate_gates_without_quarantine(monkeypatch):
    from databricks_metadata_etl.framework.quality import QualityOutcome

    calls = []

    def recording_gate(self, spark, dataframe, definition, run_id, *, allow_quarantine=True):
        calls.append(allow_quarantine)
        return QualityOutcome(dataframe=dataframe, results=(), quarantined_rows=0)

    monkeypatch.setattr(SilverProcessor, "_gate", recording_gate)
    target = FakeDataFrame(
        {
            "customer_id": "string",
            "customer_name": "string",
            "updated_at": "int",
            "_ingest_pipeline_id": "string",
            "_ingest_source_id": "string",
            "_ingest_run_id": "string",
            "_ingest_timestamp": "timestamp",
        }
    )
    sink = FakeSink()

    result = SilverProcessor(sink).process(
        FakeSpark(source(), target=target), full_snapshot_definition(), run_id="run-1"
    )

    assert calls == [False]
    assert result.action == "reconciled"
    assert result.quality == ()
