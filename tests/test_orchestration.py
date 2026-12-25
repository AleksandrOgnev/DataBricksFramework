"""Tests for load-group dependency inference, environment mapping, and job generation."""

from dataclasses import replace
from pathlib import Path

import pytest

from databricks_metadata_etl.orchestration.environment import (
    EnvironmentConfigurationError,
    SchemaMapping,
    load_environment,
    resolve_document,
)
from databricks_metadata_etl.orchestration.generator import (
    RepositoryLayout,
    generate_all,
    generate_job,
    load_definitions,
    validate_environment,
)
from databricks_metadata_etl.orchestration.graph import (
    LoadGroup,
    LoadGroupError,
    build_graph,
    load_group,
    undeclared_table_references,
)
from databricks_metadata_etl.orchestration.run_log import (
    RunContext,
    RunEventLog,
    insert_statement,
    operation_counts,
    quality_status,
)

ROOT = Path(__file__).resolve().parents[1]
LAYOUT = RepositoryLayout.default(ROOT)
DEFINITIONS = load_definitions(LAYOUT)
DEV = load_environment(ROOT / "config" / "environments" / "dev.yaml")


def group(*pipelines):
    return LoadGroup("test_group", "", tuple(pipelines))


def test_dependencies_are_inferred_from_declared_lineage():
    tasks = build_graph(
        group("customers_gold", "customers_silver_full_snapshot", "customers_autoloader_ingest",
              "fact_orders_gold"),
        DEFINITIONS,
    )

    assert [(t.pipeline_id, t.depends_on) for t in tasks] == [
        ("customers_autoloader_ingest", ()),
        ("customers_silver_full_snapshot", ("customers_autoloader_ingest",)),
        ("customers_gold", ("customers_silver_full_snapshot",)),
        ("fact_orders_gold", ()),
    ]
    assert tasks[-1].external_inputs == ("example_catalog.silver.orders",)


def test_orders_branch_runs_from_landed_files_to_both_gold_models():
    tasks = build_graph(load_group(ROOT / "config" / "load_groups" / "customers_daily.yaml"),
                        DEFINITIONS)
    upstream = {t.pipeline_id: t.depends_on for t in tasks}

    assert upstream["orders_autoloader_ingest"] == ()
    assert upstream["orders_silver_full_snapshot"] == ("orders_autoloader_ingest",)
    assert upstream["fact_orders_gold"] == ("orders_silver_full_snapshot",)
    assert upstream["fact_orders_window_gold"] == ("orders_silver_full_snapshot",)
    assert all(not t.external_inputs for t in tasks)


def test_two_writers_of_one_table_are_rejected():
    with pytest.raises(LoadGroupError, match="one writer"):
        build_graph(group("customers_silver_hash", "customers_silver_watermark"), DEFINITIONS)


def test_explicit_dependency_outside_the_group_is_rejected():
    path, definition = DEFINITIONS["customers_gold"]
    definitions = {**DEFINITIONS, "customers_gold": (path, replace(
        definition, dependencies=("customers_silver_hash",)
    ))}

    with pytest.raises(LoadGroupError, match="not in load group"):
        build_graph(group("customers_gold"), definitions)


def test_dependency_cycles_are_rejected():
    path, silver = DEFINITIONS["customers_silver_hash"]
    definitions = {**DEFINITIONS, "customers_silver_hash": (path, replace(
        silver, dependencies=("customers_gold",)
    ))}

    with pytest.raises(LoadGroupError, match="cycle among: customers_gold, customers_silver_hash"):
        build_graph(group("customers_silver_hash", "customers_gold"), definitions)


def test_ordered_batch_bronze_cannot_run_unattended():
    with pytest.raises(LoadGroupError, match="caller-supplied batches"):
        build_graph(group("customers_incremental_ingest"), DEFINITIONS)


def test_environment_maps_targets_sources_and_model_inputs():
    _, gold = DEFINITIONS["customers_gold"]
    document = gold.to_dict()
    document["transformations"][0]["parameters"]["inputs"] = {
        "orders": "example_catalog.silver.orders"
    }

    resolved = resolve_document(document, DEV)

    assert resolved["source"]["object"] == "framework_dev.etl.slv_customers"
    assert resolved["target"]["table"] == "gld_customer_summary"
    assert resolved["transformations"][0]["parameters"]["inputs"] == {
        "orders": "framework_dev.etl.slv_orders"
    }
    with pytest.raises(EnvironmentConfigurationError, match="does not map logical schema"):
        DEV.physical_table("other_catalog.silver.customers")


@pytest.mark.parametrize("name", ["dev", "staging", "prod"])
def test_file_sources_resolve_under_each_environments_own_landing_root(name):
    environment = load_environment(ROOT / "config" / "environments" / f"{name}.yaml")
    source = DEFINITIONS["customers_autoloader_ingest"][1].document["source"]

    assert environment.source_location(source) == (
        f"/Volumes/framework_{name}/etl/files/landing/customers/"
    )
    assert environment.physical_table("example_catalog.bronze.customers") == (
        f"framework_{name}.etl.brz_customers"
    )


@pytest.mark.parametrize(
    "path", [None, "", "/customers/", "../customers/", "a/./b", "a//b", "<placeholder>", "s3://b/c"]
)
def test_landing_path_must_stay_under_the_landing_root(path):
    with pytest.raises(EnvironmentConfigurationError, match="relative to landing_root"):
        DEV.source_location({"connection_ref": "landing", "path": path})


def test_other_connection_references_must_still_be_mapped():
    source = {"connection_ref": "partner_drop", "path": "customers/"}
    with pytest.raises(EnvironmentConfigurationError, match="does not map connection_ref"):
        DEV.source_location(source)

    mapped = replace(DEV, connections={"partner_drop": "s3://partner/customers/"})
    assert mapped.source_location(source) == "s3://partner/customers/"


def test_generation_fails_when_an_environment_has_no_landing_root():
    test_group = group("customers_autoloader_ingest")
    tasks = build_graph(test_group, DEFINITIONS)

    with pytest.raises(LoadGroupError, match="customers_autoloader_ingest.*landing_root"):
        validate_environment(
            test_group, tasks, replace(DEV, landing_root=""), LAYOUT.schema_path
        )


def test_environment_rejects_targets_that_collide_after_mapping():
    shared = SchemaMapping("alekscatalog", "aleksschema")
    environment = replace(DEV, schemas={**DEV.schemas, "example_catalog.bronze": shared,
                                        "example_catalog.silver": shared})
    test_group = group("customers_autoloader_ingest", "customers_silver_hash")
    tasks = build_graph(test_group, DEFINITIONS)

    with pytest.raises(LoadGroupError, match="both map to"):
        validate_environment(test_group, tasks, environment, LAYOUT.schema_path)


def test_generated_job_skips_only_dependents_and_deploys_triggers_paused():
    test_group = LoadGroup("customers_daily", "", ("customers_autoloader_ingest",
                                                   "customers_silver_hash"))
    document = generate_job(test_group, build_graph(test_group, DEFINITIONS), [DEV], LAYOUT)

    job = document["resources"]["jobs"]["load_group_customers_daily"]
    assert job["name"] == "${bundle.target}-load-group-customers_daily"
    silver = job["tasks"][1]
    assert silver["depends_on"] == [{"task_key": "customers_autoloader_ingest"}]
    assert silver["run_if"] == "ALL_SUCCESS"
    assert "{{job.run_id}}" in silver["spark_python_task"]["parameters"]
    trigger = document["targets"]["dev"]["resources"]["jobs"]["load_group_customers_daily"]
    assert trigger["trigger"]["pause_status"] == "PAUSED"


def test_materialized_view_uses_normal_generated_python_task():
    test_group = group("orders_daily_materialized")
    tasks = build_graph(test_group, DEFINITIONS)
    document = generate_job(test_group, tasks, [DEV], LAYOUT)

    task = document["resources"]["jobs"]["load_group_test_group"]["tasks"][0]
    assert tasks[0].external_inputs == ("example_catalog.silver.orders",)
    assert task["spark_python_task"]["python_file"] == "../../jobs/run_pipeline.py"
    assert "--definition-path" in task["spark_python_task"]["parameters"]


def test_committed_generated_jobs_are_current():
    outputs, _ = generate_all(LAYOUT)

    stale = [p.name for p, text in outputs.items() if p.read_text(encoding="utf-8") != text]
    assert not stale, "run: python -m databricks_metadata_etl.orchestration.generator"


def test_sql_lineage_guard_reports_direct_table_names_only_in_code():
    sql = """-- reads main.sales.orders in a comment
    SELECT o.id, 'cat.sch.tbl' AS literal
    FROM orders o JOIN main.sales.customers c ON o.id = c.id"""

    assert undeclared_table_references(sql) == ("main.sales.customers",)


@pytest.mark.parametrize(
    ("operation", "metrics", "expected"),
    [
        ("MERGE", {"numTargetRowsInserted": "1", "numTargetRowsUpdated": "2",
                   "numTargetRowsDeleted": "3", "numOutputRows": "99"}, (1, 2, 3)),
        ("CREATE TABLE AS SELECT", {"numOutputRows": "5"}, (5, 0, 0)),
        ("WRITE", {"numOutputRows": "4"}, (4, 0, 0)),
        ("WRITE", {"numOutputRows": "3", "numCopiedRows": "1", "numDeletedRows": "2"},
         (2, 0, 2)),
        ("UPDATE", {"numUpdatedRows": "2"}, (0, 2, 0)),
        ("DELETE", {"numDeletedRows": "7"}, (0, 0, 7)),
        ("OPTIMIZE", {"numOutputRows": "1000"}, (0, 0, 0)),
    ],
)
def test_write_metrics_depend_on_the_commit_operation(operation, metrics, expected):
    assert operation_counts(operation, metrics) == expected


class FailingSpark:
    def sql(self, *args):
        raise RuntimeError("log table unavailable")


def test_run_log_failure_never_fails_the_load(caplog):
    context = RunContext("dev", "g", "1", None, "p", "1.0.0", "gold", "c.s.t")

    assert RunEventLog(FailingSpark(), "c.s.events", context).emit("started") is False
    assert "was not recorded" in caplog.text


def test_run_event_is_a_parameterized_blind_insert():
    sql, args = insert_statement("c.s.events", {"event_id": "e", "error_message": "x' OR 1=1"})

    assert sql.startswith("INSERT INTO `c`.`s`.`events` (event_id, ")
    assert "x' OR 1=1" not in sql and args["error_message"] == "x' OR 1=1"
    assert "CAST(NULL AS BIGINT)" in sql
    assert "MERGE" not in sql and "UPDATE" not in sql


def test_quality_status_reports_the_worst_rule_outcome():
    assert quality_status(["passed", "warned", "quarantined"]) == "quarantined"
    assert quality_status([]) == "none"
