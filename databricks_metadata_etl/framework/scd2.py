"""Metadata-generated SCD2 preparation and Delta MERGE SQL."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
from typing import Protocol, cast

from databricks_metadata_etl.framework.bronze import (
    DeltaMergeSink,
    _quote_identifier,
    _target_table_name,
    create_target_table,
    ensure_clustering,
)
from databricks_metadata_etl.framework.schema_contract import (
    ColumnContract,
    ContractDataFrame,
    column_contracts,
    validate_output_schema,
    validate_target_schema,
)
from databricks_metadata_etl.framework.types import DataFrameLike, SparkSessionLike
from databricks_metadata_etl.metadata import PipelineDefinition, SchemaContractError

_SOURCE_VIEW = "_scd2_model_output"
_ACTION = "_merge_action"


class Scd2DataFrame(DataFrameLike, Protocol):
    def createOrReplaceTempView(self, name: str) -> None: ...

    @property
    def schema(self): ...


class Scd2SparkSession(SparkSessionLike, Protocol):
    def sql(
        self, sqlQuery: str, args: dict[str, object] | None = None
    ) -> Scd2DataFrame: ...


class Scd2MergeSink:
    """Generate and execute effective-dated MERGE SQL from schema roles."""

    def __init__(self, key_validator: DeltaMergeSink | None = None) -> None:
        self._key_validator = key_validator or DeltaMergeSink()

    def write(
        self,
        spark: Scd2SparkSession,
        dataframe: Scd2DataFrame,
        definition: PipelineDefinition,
        effective_at: str,
    ) -> str:
        """Create initial history or atomically expire, update, and insert versions."""
        effective_at = _validate_effective_at(effective_at)
        validate_output_schema(dataframe, definition)
        contracts = column_contracts(definition)
        history = _history_config(definition)
        business_keys = tuple(c.name for c in contracts if c.role == "business_key")
        self._key_validator._validate_merge_keys(dataframe, business_keys, "source")

        target = _target_table_name(definition)
        if not spark.catalog.tableExists(target):
            if history.get("input_scope", "full") == "changed_keys":
                raise SchemaContractError(
                    "changed_keys SCD2 requires an existing fully bootstrapped target"
                )
            initial = dataframe.selectExpr(*(
                _initial_expression(column, business_keys, effective_at, history)
                for column in contracts
            ))
            validate_target_schema(cast(ContractDataFrame, initial), definition)
            create_target_table(initial, target, definition)
            return "created"

        ensure_clustering(spark, target, definition)
        validate_target_schema(cast(ContractDataFrame, spark.table(target)), definition)
        self._key_validator._validate_merge_keys(
            spark.table(target), definition.primary_key, "target"
        )
        dataframe.createOrReplaceTempView(_SOURCE_VIEW)
        duplicates = spark.sql(
            f"""SELECT 1 AS duplicate_key FROM (
                  SELECT {', '.join(_q(str(k)) for k in business_keys)}
                  FROM {_q(target, qualified=True)}
                  WHERE {_q(str(history['current_flag_column']))} = true
                  GROUP BY {', '.join(_q(str(k)) for k in business_keys)}
                  HAVING count(*) > 1
                ) duplicates LIMIT 1"""
        ).limit(1).count()
        if duplicates:
            raise SchemaContractError(
                "SCD2 target contains duplicate current rows for a business key"
            )

        invariants = spark.sql(
            f"""SELECT 1 AS invalid_history
                FROM {_q(target, qualified=True)}
                WHERE {_q(str(history['surrogate_key_column']))} IS NULL
                   OR { ' OR '.join(_q(key) + ' IS NULL' for key in business_keys) }
                   OR {_q(str(history['effective_from_column']))} IS NULL
                   OR {_q(str(history['current_flag_column']))} IS NULL
                   OR (
                     {_q(str(history['current_flag_column']))} = true
                     AND {_q(str(history['effective_to_column']))} IS NOT NULL
                   )
                   OR (
                     {_q(str(history['current_flag_column']))} = false
                     AND {_q(str(history['effective_to_column']))} IS NULL
                   )
                LIMIT 1"""
        ).limit(1).count()
        if invariants:
            raise SchemaContractError(
                "SCD2 target contains invalid effective-date or current-row state"
            )

        scd2 = tuple(c.name for c in contracts if c.role == "scd2")
        changed = " OR ".join(
            f"NOT (t.{_q(column)} <=> s.{_q(column)})" for column in scd2
        )
        late = spark.sql(
            f"""SELECT 1 AS late_change
                FROM {_SOURCE_VIEW} s
                JOIN {_q(target, qualified=True)} t ON {' AND '.join(
                    f't.{_q(k)} = s.{_q(k)}' for k in business_keys
                )}
                  AND t.{_q(str(history['current_flag_column']))} = true
                WHERE CAST(:effective_at AS TIMESTAMP) <
                      t.{_q(str(history['effective_from_column']))}
                   OR (
                     CAST(:effective_at AS TIMESTAMP) =
                       t.{_q(str(history['effective_from_column']))}
                     AND ({changed})
                   )
                LIMIT 1""",
            {"effective_at": effective_at},
        ).limit(1).count()
        if late:
            raise SchemaContractError(
                "SCD2 effective_at must be later than the current version"
            )

        if history["delete_policy"] == "fail":
            missing = spark.sql(
                f"""SELECT 1 AS missing_key
                    FROM {_q(target, qualified=True)} t
                    LEFT ANTI JOIN {_SOURCE_VIEW} s ON {' AND '.join(
                        f't.{_q(k)} = s.{_q(k)}' for k in business_keys
                    )}
                    WHERE t.{_q(str(history['current_flag_column']))} = true
                    LIMIT 1"""
            ).limit(1).count()
            if missing:
                raise SchemaContractError(
                    "SCD2 source is missing current target keys and delete_policy is fail"
                )

        merge_sql = build_scd2_merge_sql(definition)
        spark.sql(merge_sql, {"effective_at": effective_at})
        return "merged"


def build_scd2_merge_sql(definition: PipelineDefinition) -> str:
    """Build MERGE SQL without embedding table or value input into model SQL."""
    contracts = column_contracts(definition)
    history = _history_config(definition)
    business_keys = tuple(c.name for c in contracts if c.role == "business_key")
    scd1 = tuple(c.name for c in contracts if c.role == "scd1")
    scd2 = tuple(c.name for c in contracts if c.role == "scd2")
    key_join = " AND ".join(
        f"t.{_q(key)} = s.{_q(key)}" for key in business_keys
    )
    changed = " OR ".join(
        f"NOT (t.{_q(column)} <=> s.{_q(column)})" for column in scd2
    )
    scd1_changed = " OR ".join(
        f"NOT (t.{_q(column)} <=> s.{_q(column)})" for column in scd1
    ) or "false"
    surrogate = str(history["surrogate_key_column"])
    effective_from = str(history["effective_from_column"])
    effective_to = str(history["effective_to_column"])
    current = str(history["current_flag_column"])
    source = _SOURCE_VIEW
    target = _target_table_name(definition)
    key_json = ", ".join(f"s.{_q(key)}" for key in business_keys)
    source_columns = tuple(c.name for c in contracts if c.source)
    all_columns = [c.name for c in contracts]

    def values(perspective: str, action: str, effective: str) -> str:
        values_by_column: list[str] = []
        for column in contracts:
            if column.name == surrogate:
                if action == "insert":
                    expression = (
                        f"sha2(concat(to_json(struct({key_json})), '|', "
                        "CAST(:effective_at AS STRING)), 256)"
                    )
                else:
                    expression = f"t.{_q(surrogate)}"
            elif column.name == effective_from:
                expression = effective
            elif column.name == effective_to:
                expression = "CAST(NULL AS TIMESTAMP)" if action != "expire" else "CAST(:effective_at AS TIMESTAMP)"
            elif column.name == current:
                expression = "false" if action == "expire" else "true"
            elif column.name in source_columns:
                expression = (
                    f"s.{_q(column.name)}"
                    if perspective == "source"
                    else f"t.{_q(column.name)}"
                )
            else:
                expression = "CAST(NULL AS STRING)"
            values_by_column.append(f"{expression} AS {_q(column.name)}")
        values_by_column.append(f"'{action}' AS {_q(_ACTION)}")
        return ", ".join(values_by_column)

    inserts = f"""SELECT {values('source', 'insert', 'CAST(:effective_at AS TIMESTAMP)')}
        FROM {source} s
        LEFT JOIN {target} t ON {key_join}
          AND t.{_q(current)} = true
        WHERE t.{_q(surrogate)} IS NULL OR ({changed})"""
    expires = f"""SELECT {values('target', 'expire', 'CAST(:effective_at AS TIMESTAMP)')}
        FROM {source} s
        JOIN {target} t ON {key_join}
          AND t.{_q(current)} = true
        WHERE {changed}"""
    updates = f"""SELECT {values('source', 'update', 't.' + _q(effective_from))}
        FROM {source} s
        JOIN {target} t ON {key_join}
          AND t.{_q(current)} = true
        WHERE NOT ({changed}) AND ({scd1_changed})"""
    branches = [inserts, expires]
    if scd1:
        branches.append(updates)

    delete_policy = str(history["delete_policy"])
    if delete_policy == "expire":
        branches.append(
            f"""SELECT {values('target', 'delete', 't.' + _q(effective_from))}
                FROM {target} t
                LEFT ANTI JOIN {source} s ON {' AND '.join(
                    f't.{_q(k)} = s.{_q(k)}' for k in business_keys
                )}
                WHERE t.{_q(current)} = true"""
        )
    merge_source = "\nUNION ALL\n".join(branches)
    update_clauses = []
    if scd1:
        update_clauses.append(
            f"WHEN MATCHED AND s.{_q(_ACTION)} = 'update' THEN UPDATE SET "
            + ", ".join(
                f"{_q(column)} = s.{_q(column)}" for column in scd1
            )
        )
    update_clauses.insert(
        0,
        f"WHEN MATCHED AND s.{_q(_ACTION)} IN ('expire', 'delete') THEN UPDATE SET "
        f"{_q(effective_to)} = CAST(:effective_at AS TIMESTAMP), "
        f"{_q(current)} = false",
    )
    return f"""MERGE INTO {target} t
USING (
{merge_source}
) s
ON t.{_q(surrogate)} <=> s.{_q(surrogate)}
{' '.join(update_clauses)}
WHEN NOT MATCHED AND s.{_q(_ACTION)} = 'insert' THEN INSERT ({', '.join(_q(c) for c in all_columns)})
VALUES ({', '.join('s.' + _q(c) for c in all_columns)})"""


def _initial_expression(
    column: ColumnContract,
    business_keys: tuple[str, ...],
    effective_at: str,
    history: Mapping[str, object],
) -> str:
    if column.source:
        return _q(column.name)
    expression = _generated_initial_value(column, business_keys, effective_at, history)
    if column.nullable:
        # Spark marks literals as non-nullable; match the declared contract instead.
        expression = f"CASE WHEN true THEN {expression} END"
    return f"{expression} AS {_q(column.name)}"


def _generated_initial_value(
    column: ColumnContract,
    business_keys: tuple[str, ...],
    effective_at: str,
    history: Mapping[str, object],
) -> str:
    if column.role == "primary_key":
        key_json = ", ".join(_q(key) for key in business_keys)
        return (
            f"sha2(concat(to_json(struct({key_json})), '|', "
            f"CAST('{effective_at}' AS STRING)), 256)"
        )
    if column.name == history["effective_to_column"]:
        return "CAST(NULL AS TIMESTAMP)"
    if column.name == history["current_flag_column"]:
        return "true"
    if column.name == history["effective_from_column"]:
        return f"CAST('{effective_at}' AS TIMESTAMP)"
    raise SchemaContractError(
        f"generated SCD2 column {column.name!r} is not mapped by target.history"
    )


def _history_config(definition: PipelineDefinition) -> Mapping[str, object]:
    target = definition.document["target"]
    if not isinstance(target, Mapping) or not isinstance(target.get("history"), Mapping):
        raise SchemaContractError("SCD2 history metadata is required")
    return target["history"]


def _validate_effective_at(value: str) -> str:
    try:
        datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise SchemaContractError("effective_at must be an ISO-8601 timestamp") from exc
    return value


def _q(value: str, *, qualified: bool = False) -> str:
    if qualified:
        return value
    return _quote_identifier(value)
