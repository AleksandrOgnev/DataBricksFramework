"""Execute reviewed, parameterized Gold SQL models through metadata."""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any, Protocol, cast

from databricks_metadata_etl.framework.bronze import DeltaMergeSink
from databricks_metadata_etl.framework.materialized_view import (
    MaterializedViewSink,
    materialized_view_statement,
)
from databricks_metadata_etl.framework.quality import (
    QualityEngine,
    QualityRuleResult,
    apply_quality_gate,
)
from databricks_metadata_etl.framework.scd2 import (
    Scd2MergeSink,
    Scd2SparkSession,
)
from databricks_metadata_etl.framework.schema_contract import (
    ContractDataFrame,
    validate_output_schema,
)
from databricks_metadata_etl.framework.types import DataFrameLike, SparkSessionLike
from databricks_metadata_etl.framework.window_refresh import (
    WINDOW_START_ARGUMENT,
    WindowReplaceSink,
    resolve_window,
    window_config,
)
from databricks_metadata_etl.metadata import GoldProcessingError, PipelineDefinition

_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_LEADING_COMMENT = re.compile(
    r"^\s*(?:(?:--[^\n]*(?:\n|$))|(?:/\*.*?\*/))*\s*",
    re.DOTALL,
)


class GoldDataFrame(DataFrameLike, Protocol):
    @property
    def schema(self) -> Any: ...

    def createOrReplaceTempView(self, name: str) -> None: ...


class GoldSparkSession(Protocol):
    @property
    def catalog(self): ...

    def table(self, tableName: str) -> GoldDataFrame: ...

    def sql(
        self, sqlQuery: str, args: dict[str, object] | None = None
    ) -> GoldDataFrame: ...


class SqlModelRegistry:
    """Resolve only explicitly allowlisted SQL files beneath a trusted root."""

    def __init__(self, root: Path, allowed_refs: set[str]) -> None:
        self._root = root.resolve()
        self._allowed_refs = frozenset(allowed_refs)
        if not self._root.is_dir():
            raise GoldProcessingError("SQL model root does not exist")

    @property
    def allowed_refs(self) -> set[str]:
        return set(self._allowed_refs)

    def load(self, code_ref: str) -> str:
        if code_ref not in self._allowed_refs:
            raise GoldProcessingError("SQL model code reference is not allowlisted")
        relative = Path(code_ref)
        if relative.is_absolute() or ".." in relative.parts or relative.suffix != ".sql":
            raise GoldProcessingError("SQL model code reference must be a relative .sql path")
        path = (self._root / relative).resolve()
        if not path.is_relative_to(self._root):
            raise GoldProcessingError("SQL model path escapes the configured root")
        if path.is_symlink() or not path.is_file():
            raise GoldProcessingError("SQL model file is missing or is a symbolic link")
        try:
            text = path.read_text(encoding="utf-8")
        except (OSError, UnicodeError) as exc:
            raise GoldProcessingError(f"unable to read SQL model {code_ref}") from exc
        _validate_read_only_sql(text)
        return text


@dataclass(frozen=True)
class GoldResult:
    pipeline_id: str
    model_ref: str
    target_table: str
    action: str
    quality: tuple[QualityRuleResult, ...] = ()


class GoldProcessor:
    """Execute a registered SQL model and write its result through a safe sink."""

    def __init__(
        self,
        sql_models: SqlModelRegistry,
        sink: DeltaMergeSink | None = None,
        scd2_sink: Scd2MergeSink | None = None,
        quality: QualityEngine | None = None,
        window_sink: WindowReplaceSink | None = None,
        materialized_view_sink: MaterializedViewSink | None = None,
    ) -> None:
        self._sql_models = sql_models
        self._sink = sink or DeltaMergeSink()
        self._scd2_sink = scd2_sink or Scd2MergeSink()
        self._quality = quality
        self._window_sink = window_sink or WindowReplaceSink()
        self._materialized_view_sink = (
            materialized_view_sink or MaterializedViewSink()
        )

    def process(
        self,
        spark: GoldSparkSession,
        definition: PipelineDefinition,
        *,
        effective_at: str | None = None,
        run_id: str | None = None,
        window_start: date | None = None,
    ) -> GoldResult:
        refresh = window_config(definition)
        strategy = refresh.get("strategy") if refresh is not None else None
        windowed = strategy == "window_replace"
        materialized = strategy == "materialized_view"
        managed_mode = "managed" if materialized else (
            "overwrite" if windowed else "merge"
        )
        keyed = not materialized
        if (
            not definition.enabled
            or definition.source_type != "delta"
            or definition.target_layer != "gold"
            or definition.load_mode != "full"
            or definition.write_mode != managed_mode
            or (keyed and not definition.primary_key)
        ):
            raise GoldProcessingError(
                "Gold SQL models require an enabled full Delta-to-Gold keyed merge, "
                "an overwrite with a window_replace refresh, or a managed "
                "materialized view"
            )
        if definition.dependencies:
            raise GoldProcessingError("Gold does not execute dependencies")

        transformations = definition.document["transformations"]
        if not isinstance(transformations, tuple) or len(transformations) != 1:
            raise GoldProcessingError("Gold requires exactly one SQL model transformation")
        operation = transformations[0]
        if (
            not isinstance(operation, Mapping)
            or operation.get("operation") != "sql_model"
            or operation.get("stage") != "gold"
        ):
            raise GoldProcessingError("Gold transformation must be an allowlisted SQL model")
        code_ref = operation.get("code_ref")
        parameters = operation.get("parameters")
        if not isinstance(code_ref, str) or not isinstance(parameters, Mapping):
            raise GoldProcessingError("SQL model metadata is invalid")
        if set(parameters) != {"inputs", "arguments"}:
            raise GoldProcessingError(
                "SQL model parameters must contain exactly inputs and arguments"
            )
        inputs = parameters["inputs"]
        arguments = parameters["arguments"]
        if not isinstance(inputs, Mapping) or not isinstance(arguments, Mapping):
            raise GoldProcessingError("SQL model inputs and arguments must be objects")

        source = definition.document["source"]
        if not isinstance(source, Mapping) or not isinstance(source.get("object"), str):
            raise GoldProcessingError("Gold requires a fully qualified primary source table")
        primary_alias = source.get("id")
        if not isinstance(primary_alias, str):
            raise GoldProcessingError("Gold source ID is missing")
        table_inputs = {primary_alias: source["object"]}
        for alias, table in inputs.items():
            if not isinstance(alias, str) or alias in table_inputs or not isinstance(table, str):
                raise GoldProcessingError("Gold SQL model input aliases must be unique strings")
            table_inputs[alias] = table
        for alias, table in table_inputs.items():
            _register_view(spark, alias, table)

        bound_arguments = dict(arguments)
        if any(not _IDENTIFIER.fullmatch(name) for name in bound_arguments):
            raise GoldProcessingError("SQL argument names must be simple identifiers")
        if any(
            value is not None
            and not isinstance(value, (str, int, float, bool))
            for value in bound_arguments.values()
        ):
            raise GoldProcessingError("SQL arguments must contain only scalar values")
        window = None
        if windowed:
            if WINDOW_START_ARGUMENT in bound_arguments:
                raise GoldProcessingError(
                    f"{WINDOW_START_ARGUMENT!r} is reserved for the refresh window"
                )
            window = resolve_window(
                definition, effective_at=effective_at, window_start=window_start
            )
            bound_arguments[WINDOW_START_ARGUMENT] = window.start

        model = self._sql_models.load(code_ref)
        target = (
            f"{definition.target_catalog}.{definition.target_schema}."
            f"{definition.target_table}"
        )
        if materialized:
            materialized_view_statement(
                target,
                model,
                table_inputs,
                str(refresh.get("policy", "auto")) if refresh is not None else "auto",
            )
        dataframe = spark.sql(model, bound_arguments)
        validate_output_schema(cast(ContractDataFrame, dataframe), definition)
        target_metadata = definition.document["target"]
        history = (
            target_metadata.get("history")
            if isinstance(target_metadata, Mapping)
            else None
        )
        if materialized and history is not None:
            raise GoldProcessingError("materialized views cannot use SCD2 history")
        if history is not None and effective_at is None:
            raise GoldProcessingError(
                "SCD2 Gold models require an effective_at timestamp"
            )
        # Quarantined keys would look like deletions to an SCD2 expire/fail policy,
        # and would be removed from a replaced window.
        allow_quarantine = not materialized and window is None and (history is None or (
            isinstance(history, Mapping) and history.get("delete_policy") == "ignore"
        ))
        outcome = apply_quality_gate(
            self._quality, cast(Any, spark), cast(Any, dataframe), definition, run_id,
            allow_quarantine=allow_quarantine,
            reference_inputs=(
                tuple(table_inputs)
                if any(
                    isinstance(rule, Mapping)
                    and rule.get("type") == "referential_integrity"
                    for rule in cast(
                        Sequence[object], definition.document["quality_rules"]
                    )
                )
                else ()
            ),
        )
        dataframe = cast(GoldDataFrame, outcome.dataframe)
        if materialized:
            self._validate_target_schema(spark, target, dataframe)
            action = self._materialized_view_sink.write(
                cast(Any, spark),
                definition,
                model,
                table_inputs,
                bound_arguments,
            )
            if refresh is not None and refresh.get("post_quality", False):
                persisted = spark.table(target)
                validate_output_schema(
                    cast(ContractDataFrame, persisted), definition
                )
                post_outcome = apply_quality_gate(
                    self._quality,
                    cast(Any, spark),
                    cast(Any, persisted),
                    definition,
                    run_id,
                    allow_quarantine=False,
                    reference_inputs=tuple(table_inputs),
                )
                outcome = post_outcome
        elif history is not None:
            action = self._scd2_sink.write(
                cast(Scd2SparkSession, spark),
                dataframe,
                definition,
                cast(str, effective_at),
            )
        elif window is not None:
            self._validate_target_schema(spark, target, dataframe)
            action = self._window_sink.write(spark, dataframe, definition, window)
        else:
            self._validate_target_schema(spark, target, dataframe)
            action = self._sink.write(cast(SparkSessionLike, spark), dataframe, definition)
        return GoldResult(definition.pipeline_id, code_ref, target, action, outcome.results)

    @staticmethod
    def _validate_target_schema(
        spark: GoldSparkSession,
        target: str,
        dataframe: GoldDataFrame,
    ) -> None:
        if not spark.catalog.tableExists(target):
            return
        existing = spark.table(target)
        if {str(field.dataType.simpleString()) for field in dataframe.schema.fields} != {
            str(field.dataType.simpleString()) for field in existing.schema.fields
        } or {field.name for field in dataframe.schema.fields} != {
            field.name for field in existing.schema.fields
        }:
            raise GoldProcessingError("Gold model output and target schemas must match")


def _register_view(spark: GoldSparkSession, alias: str, table: str) -> None:
    if not _IDENTIFIER.fullmatch(alias):
        raise GoldProcessingError("Gold SQL input aliases must be simple identifiers")
    parts = table.split(".")
    if len(parts) != 3 or not all(_IDENTIFIER.fullmatch(part) for part in parts):
        raise GoldProcessingError("Gold SQL inputs must be safe three-part table names")
    spark.table(".".join(parts)).createOrReplaceTempView(alias)


def _validate_read_only_sql(sql: str) -> None:
    without_comments = _LEADING_COMMENT.sub("", sql)
    if not without_comments.strip():
        raise GoldProcessingError("SQL model is empty")
    if ";" in without_comments or not re.match(
        r"^(?:SELECT|WITH)\b", without_comments, re.IGNORECASE
    ):
        raise GoldProcessingError("SQL models must be one read-only SELECT statement")
