"""Tests for liquid clustering, scoped key validation, and job settings."""

import json
from pathlib import Path

import pytest

from databricks_metadata_etl.framework.bronze import (
    DeltaMergeSink,
    create_target_table,
    ensure_clustering,
)
from databricks_metadata_etl.metadata import (
    BronzeProcessingError,
    DuplicateMergeKeyError,
    MetadataManager,
    MetadataValidationError,
)
from databricks_metadata_etl.orchestration.generator import (
    RepositoryLayout,
    generate_job,
    load_definitions,
)
from databricks_metadata_etl.orchestration.graph import LoadGroup, build_graph

ROOT = Path(__file__).resolve().parents[1]
SCHEMA = ROOT / "config" / "metadata" / "schemas" / "pipeline-definition.schema.json"
EXAMPLES = ROOT / "config" / "metadata" / "examples"


def gold(**target):
    document = json.loads((EXAMPLES / "orders-gold.json").read_text(encoding="utf-8"))
    document["target"].update(target)
    return MetadataManager(SCHEMA, allowed_code_refs={"gold/fact_orders.sql"}).load_document(
        document
    )


class Writer:
    def __init__(self):
        self.calls = []

    def format(self, source):
        self.calls.append(("format", source))
        return self

    def clusterBy(self, *columns):
        self.calls.append(("clusterBy", columns))
        return self

    def mode(self, mode):
        self.calls.append(("mode", mode))
        return self

    def saveAsTable(self, name):
        self.calls.append(("saveAsTable", name))


class Frame:
    def __init__(self, rows=0, duplicate_groups=0):
        self.write = Writer()
        self.columns = ["customer_id", "order_id", "amount"]
        self.rows = rows
        self.duplicate_groups = duplicate_groups
        self.joined = None

    def join(self, other, on, how):
        self.joined = (on, how)
        return Frame(duplicate_groups=self.duplicate_groups)

    def selectExpr(self, *_):
        return self

    def filter(self, condition):
        return Frame(rows=self.duplicate_groups if "count" in condition else 0)

    def groupBy(self, *_):
        return Grouped(self.duplicate_groups)

    def limit(self, _):
        return self

    def count(self):
        return self.rows


class Grouped:
    def __init__(self, duplicate_groups):
        self.duplicate_groups = duplicate_groups

    def count(self):
        return Frame(duplicate_groups=self.duplicate_groups)


class Spark:
    def __init__(self, clustering=(), partitions=()):
        self.detail = {"clusteringColumns": list(clustering), "partitionColumns": list(partitions)}
        self.statements = []

    def sql(self, statement):
        self.statements.append(statement)
        return type("Result", (), {"collect": lambda _self: [self.detail]})()


def test_new_tables_are_created_with_declared_clustering():
    frame = Frame()

    create_target_table(frame, "c.s.t", gold())

    assert frame.write.calls == [
        ("format", "delta"), ("clusterBy", ("order_id",)), ("mode", "error"),
        ("saveAsTable", "c.s.t"),
    ]


def test_existing_table_clustering_is_aligned_only_when_it_differs():
    unchanged = Spark(clustering=["order_id"])
    ensure_clustering(unchanged, "c.s.t", gold())
    assert unchanged.statements == ["DESCRIBE DETAIL c.s.t"]

    changed = Spark(clustering=["customer_id"])
    ensure_clustering(changed, "c.s.t", gold())
    assert changed.statements[-1] == "ALTER TABLE c.s.t CLUSTER BY (`order_id`)"


def test_partitioned_tables_are_not_silently_converted():
    with pytest.raises(BronzeProcessingError, match="partitioned"):
        ensure_clustering(Spark(partitions=["order_id"]), "c.s.t", gold())


def test_matched_key_validation_checks_only_rows_the_merge_can_touch():
    target, source = Frame(), Frame()
    sink = DeltaMergeSink()

    sink._validate_target_keys(target, source, ("order_id",), gold())
    assert target.joined == (["order_id"], "left_semi")

    with pytest.raises(DuplicateMergeKeyError, match="matched target"):
        sink._validate_target_keys(
            Frame(duplicate_groups=1), source, ("order_id",), gold()
        )


def test_full_key_validation_remains_the_default():
    target = Frame()

    DeltaMergeSink()._validate_target_keys(
        target, Frame(), ("order_id",), gold(key_validation="full")
    )

    assert target.joined is None


@pytest.mark.parametrize(
    ("target", "code"),
    [
        ({"partition_by": ["customer_id"]}, "cluster_by_with_partition_by"),
        ({"cluster_by": ["missing"]}, "cluster_by_unknown_column"),
    ],
)
def test_clustering_metadata_is_validated(target, code):
    with pytest.raises(MetadataValidationError) as error:
        gold(**target)
    assert code in {issue.code for issue in error.value.issues}


def test_matched_key_validation_is_rejected_for_scd2_targets():
    document = json.loads((EXAMPLES / "customers-gold-scd2.json").read_text(encoding="utf-8"))
    document["target"]["key_validation"] = "matched"

    with pytest.raises(MetadataValidationError) as error:
        MetadataManager(SCHEMA, allowed_code_refs={"gold/dim_customer_scd2.sql"}).load_document(
            document
        )
    assert "key_validation_history_unsupported" in {i.code for i in error.value.issues}


def test_environment_job_settings_override_generated_jobs():
    from databricks_metadata_etl.orchestration.environment import load_environment

    layout = RepositoryLayout.default(ROOT)
    group = LoadGroup("customers_daily", "", ("fact_orders_gold",))
    environment = load_environment(ROOT / "config" / "environments" / "dev.yaml")

    document = generate_job(group, build_graph(group, load_definitions(layout)), [environment],
                            layout)

    job = document["targets"]["dev"]["resources"]["jobs"]["load_group_customers_daily"]
    assert job["performance_target"] == "PERFORMANCE_OPTIMIZED"
    assert job["trigger"]["pause_status"] == "PAUSED"
