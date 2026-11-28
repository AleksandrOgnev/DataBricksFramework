"""Run one pipeline of a generated load-group Lakeflow Job."""

import argparse
import logging
from pathlib import Path

from databricks_metadata_etl.metadata import MetadataManager
from databricks_metadata_etl.orchestration.environment import load_environment
from databricks_metadata_etl.orchestration.runner import run_task


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    for argument in (
        "schema-path", "definition-path", "environment-path", "sql-model-root",
        "load-group", "run-id",
    ):
        parser.add_argument(f"--{argument}", required=True)
    parser.add_argument("--effective-at", default=None)
    parser.add_argument("--task-run-id", default=None)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)

    sql_model_root = Path(args.sql_model_root)
    code_refs = {
        path.relative_to(sql_model_root).as_posix() for path in sql_model_root.rglob("*.sql")
    }
    schema_path = Path(args.schema_path)
    definition = MetadataManager(schema_path, allowed_code_refs=code_refs).load_file(
        Path(args.definition_path)
    )

    from pyspark.sql import SparkSession

    result = run_task(
        SparkSession.builder.getOrCreate(),
        definition,
        load_environment(Path(args.environment_path)),
        schema_path=schema_path,
        sql_model_root=sql_model_root,
        run_id=args.run_id,
        effective_at=args.effective_at or None,
        load_group=args.load_group,
        task_run_id=args.task_run_id,
    )
    print(
        f"Load group {args.load_group}: {result.pipeline_id} ({result.layer}) "
        f"{result.action} {result.target_table}",
        flush=True,
    )


if __name__ == "__main__":
    main()
