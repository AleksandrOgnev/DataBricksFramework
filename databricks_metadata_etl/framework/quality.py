"""Metadata-driven data quality rules evaluated before a target write.

Rules are evaluated in one Spark pass over the outgoing DataFrame. Every
evaluation is recorded; a failed rule stops the run before the target write,
and quarantined rows are diverted to a sibling ``<target>_quarantine`` table.
"""

from __future__ import annotations

import logging
import re
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Protocol

from databricks_metadata_etl.metadata.errors import (
    DataQualityError,
    QualityConfigurationError,
)
from databricks_metadata_etl.metadata.models import PipelineDefinition

logger = logging.getLogger(__name__)

SUPPORTED_RULE_TYPES = frozenset(
    {"not_null", "unique", "accepted_values", "referential_integrity"}
)
_DEFERRED_RULE_TYPES = frozenset({"custom"})
_SEVERITY_BY_ACTION = {"warn": "warning", "fail": "error", "quarantine": "error"}
_FRAMEWORK_PREFIX = "_dq_"
_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_RULE_ID = re.compile(r"^[a-z][a-z0-9_-]*$")
_RUN_ID = re.compile(r"^[A-Za-z0-9_-]{1,128}$")
QUARANTINE_SUFFIX = "_quarantine"

QualityValue = str | int | float | bool


class QualityRow(Protocol):
    def __getitem__(self, key: str) -> object: ...


class QualityWriter(Protocol):
    def format(self, source: str) -> QualityWriter: ...

    def mode(self, save_mode: str) -> QualityWriter: ...

    def option(self, key: str, value: str) -> QualityWriter: ...

    def saveAsTable(self, name: str) -> None: ...


class QualityDataFrame(Protocol):
    @property
    def columns(self) -> list[str]: ...

    @property
    def write(self) -> QualityWriter: ...

    def createOrReplaceTempView(self, name: str) -> None: ...

    def selectExpr(self, *expr: str) -> QualityDataFrame: ...

    def filter(self, condition: str) -> QualityDataFrame: ...

    def collect(self) -> list[QualityRow]: ...


class QualityCatalog(Protocol):
    def tableExists(self, tableName: str) -> bool: ...


class QualitySparkSession(Protocol):
    @property
    def catalog(self) -> QualityCatalog: ...

    def sql(self, sqlQuery: str, args: dict[str, object] | None = None) -> QualityDataFrame: ...


@dataclass(frozen=True)
class QualityRule:
    """One validated, executable quality rule."""

    rule_id: str
    stage: str
    rule_type: str
    columns: tuple[str, ...]
    severity: str
    action: str
    threshold: float
    accepted_values: tuple[QualityValue, ...] = ()
    reference_input: str | None = None
    reference_column: str | None = None


@dataclass(frozen=True)
class QualityRuleResult:
    """Recorded outcome of one rule; contains counts, never row values."""

    rule_id: str
    stage: str
    rule_type: str
    severity: str
    action: str
    status: str
    rows_checked: int
    rows_failed: int
    threshold: float
    failed_fraction: float
    message: str


@dataclass(frozen=True)
class QualityOutcome:
    """Rows approved for the target write plus the recorded rule results."""

    dataframe: object
    results: tuple[QualityRuleResult, ...]
    quarantined_rows: int


class QualityResultSink(Protocol):
    def write(
        self,
        spark: QualitySparkSession,
        definition: PipelineDefinition,
        run_id: str,
        results: Sequence[QualityRuleResult],
    ) -> None: ...


class QuarantineSink(Protocol):
    def write(
        self,
        spark: QualitySparkSession,
        dataframe: QualityDataFrame,
        definition: PipelineDefinition,
        run_id: str,
    ) -> None: ...


def quality_rules(definition: PipelineDefinition) -> tuple[QualityRule, ...]:
    """Parse and validate the definition's rules against the supported registry."""
    raw_rules = definition.document["quality_rules"]
    if not isinstance(raw_rules, Sequence):
        raise QualityConfigurationError("quality_rules must be an array")
    rules: list[QualityRule] = []
    seen: set[str] = set()
    for raw in raw_rules:
        if not isinstance(raw, Mapping):
            raise QualityConfigurationError("quality rule must be an object")
        rule_id = raw.get("id")
        rule_type = raw.get("type")
        action = raw.get("action")
        severity = raw.get("severity")
        columns = raw.get("columns")
        threshold = raw.get("threshold")
        parameters = raw.get("parameters")
        stage = raw.get("stage")
        if not isinstance(rule_id, str) or not _RULE_ID.fullmatch(rule_id):
            raise QualityConfigurationError("quality rule id is invalid")
        if rule_id in seen:
            raise QualityConfigurationError(f"quality rule id {rule_id!r} is duplicated")
        seen.add(rule_id)
        if rule_type in _DEFERRED_RULE_TYPES:
            raise QualityConfigurationError(
                f"quality rule {rule_id!r}: type {rule_type!r} is not supported yet"
            )
        if rule_type not in SUPPORTED_RULE_TYPES:
            raise QualityConfigurationError(f"quality rule {rule_id!r}: unknown type")
        if not isinstance(action, str) or _SEVERITY_BY_ACTION.get(action) != severity:
            raise QualityConfigurationError(
                f"quality rule {rule_id!r}: action 'warn' requires severity 'warning'; "
                "'fail' and 'quarantine' require severity 'error'"
            )
        if (
            not isinstance(columns, Sequence)
            or isinstance(columns, str)
            or not columns
            or not all(isinstance(column, str) and column for column in columns)
        ):
            raise QualityConfigurationError(f"quality rule {rule_id!r}: columns are invalid")
        if (
            isinstance(threshold, bool)
            or not isinstance(threshold, int | float)
            or not 0 <= threshold <= 1
        ):
            raise QualityConfigurationError(f"quality rule {rule_id!r}: threshold is invalid")
        if not isinstance(parameters, Mapping) or not isinstance(stage, str):
            raise QualityConfigurationError(f"quality rule {rule_id!r}: metadata is invalid")

        values: tuple[QualityValue, ...] = ()
        reference_input: str | None = None
        reference_column: str | None = None
        if rule_type == "accepted_values":
            if len(columns) != 1 or set(parameters) != {"values"}:
                raise QualityConfigurationError(
                    f"quality rule {rule_id!r}: accepted_values requires one column "
                    "and exactly a 'values' parameter"
                )
            raw_values = parameters["values"]
            if (
                not isinstance(raw_values, Sequence)
                or isinstance(raw_values, str)
                or not raw_values
                or not all(isinstance(value, str | int | float) for value in raw_values)
                or len(set(raw_values)) != len(raw_values)
            ):
                raise QualityConfigurationError(
                    f"quality rule {rule_id!r}: values must be a non-empty list of "
                    "unique scalar values"
                )
            values = tuple(raw_values)
        elif rule_type == "referential_integrity":
            if (
                len(columns) != 1
                or set(parameters) != {"input", "column"}
                or not isinstance(parameters["input"], str)
                or not isinstance(parameters["column"], str)
                or not _IDENTIFIER.fullmatch(parameters["input"])
                or not _IDENTIFIER.fullmatch(parameters["column"])
            ):
                raise QualityConfigurationError(
                    f"quality rule {rule_id!r}: referential_integrity requires one "
                    "column and exactly identifier 'input' and 'column' parameters"
                )
            reference_input = parameters["input"]
            reference_column = parameters["column"]
        elif parameters:
            raise QualityConfigurationError(
                f"quality rule {rule_id!r}: {rule_type} does not accept parameters"
            )
        rules.append(
            QualityRule(
                rule_id, stage, str(rule_type), tuple(columns),
                _SEVERITY_BY_ACTION[action], action, float(threshold), values,
                reference_input, reference_column,
            )
        )
    return tuple(rules)


def failure_predicate(
    rule: QualityRule,
    index: int,
    args: dict[str, object],
) -> str:
    """Return a non-null boolean SQL expression that is true for failing rows.

    Accepted values are bound into ``args`` as named parameters and are never
    interpolated into SQL text.
    """
    columns = [_q(column) for column in rule.columns]
    if rule.rule_type == "not_null":
        return " OR ".join(f"{column} IS NULL" for column in columns)
    if rule.rule_type == "unique":
        present = " AND ".join(f"{column} IS NOT NULL" for column in columns)
        return f"({present}) AND count(1) OVER (PARTITION BY {', '.join(columns)}) > 1"
    if rule.rule_type == "accepted_values":
        markers = []
        for position, value in enumerate(rule.accepted_values):
            name = f"dq_{index}_{position}"
            args[name] = value
            markers.append(f":{name}")
        return f"{columns[0]} IS NOT NULL AND NOT ({columns[0]} IN ({', '.join(markers)}))"
    if rule.rule_type == "referential_integrity":
        if rule.reference_input is None or rule.reference_column is None:
            raise QualityConfigurationError(
                "referential integrity rule is missing its input mapping"
            )
        reference = f"_dq_reference_{index}"
        return (
            f"{columns[0]} IS NOT NULL AND NOT EXISTS ("
            f"SELECT 1 FROM {_q(rule.reference_input)} AS {_q(reference)} "
            f"WHERE {_q(reference)}.{_q(rule.reference_column)} = "
            f"{_q('_dq_source')}.{columns[0]}"
            ")"
        )
    raise QualityConfigurationError(f"quality rule type {rule.rule_type!r} is not executable")


def evaluate_rule(rule: QualityRule, rows_checked: int, rows_failed: int) -> QualityRuleResult:
    """Classify a rule outcome from its counts.

    The threshold is the maximum tolerated failing-row fraction: a rule breaches
    only when ``rows_failed / rows_checked`` is strictly greater than it.
    """
    fraction = rows_failed / rows_checked if rows_checked else 0.0
    if rows_failed == 0:
        status = "passed"
    elif rule.action == "warn":
        status = "warned"
    elif fraction > rule.threshold:
        status = "failed"
    elif rule.action == "quarantine":
        status = "quarantined"
    else:
        status = "tolerated"
    message = (
        f"{rows_failed} of {rows_checked} rows failed {rule.rule_type} "
        f"on {', '.join(rule.columns)} (threshold {rule.threshold:g})"
    )
    return QualityRuleResult(
        rule.rule_id, rule.stage, rule.rule_type, rule.severity, rule.action, status,
        rows_checked, rows_failed, rule.threshold, fraction, message,
    )


def aggregate_quality_results(
    definition: PipelineDefinition,
    batch_results: Sequence[Sequence[QualityRuleResult]],
) -> tuple[QualityRuleResult, ...]:
    """Combine per-batch outcomes into one run-level result per rule."""
    rules = quality_rules(definition)
    if not rules:
        return ()
    if not batch_results:
        return ()
    expected = {rule.rule_id for rule in rules}
    grouped: dict[str, list[QualityRuleResult]] = {rule.rule_id: [] for rule in rules}
    for results in batch_results:
        observed = {result.rule_id for result in results}
        if observed != expected:
            raise QualityConfigurationError(
                "quality batch results do not match the definition's rule set"
            )
        for result in results:
            grouped[result.rule_id].append(result)
    return tuple(
        evaluate_rule(
            rule,
            sum(result.rows_checked for result in grouped[rule.rule_id]),
            sum(result.rows_failed for result in grouped[rule.rule_id]),
        )
        for rule in rules
    )


class QualityEngine:
    """Evaluate a definition's quality rules and route rows by outcome."""

    def __init__(
        self,
        results_sink: QualityResultSink,
        quarantine_sink: QuarantineSink | None = None,
    ) -> None:
        self._results_sink = results_sink
        self._quarantine_sink = quarantine_sink or DeltaQuarantineSink()

    def apply(
        self,
        spark: QualitySparkSession,
        dataframe: QualityDataFrame,
        definition: PipelineDefinition,
        run_id: str,
        *,
        allow_quarantine: bool = True,
        record_results: bool = True,
        reference_inputs: Sequence[str] = (),
    ) -> QualityOutcome:
        rules = quality_rules(definition)
        if not rules:
            return QualityOutcome(dataframe, (), 0)
        if not _RUN_ID.fullmatch(run_id):
            raise QualityConfigurationError(
                "quality run_id must be 1-128 letters, digits, '_' or '-'"
            )
        if not allow_quarantine and any(rule.action == "quarantine" for rule in rules):
            raise QualityConfigurationError(
                "quarantine is not allowed for a write that deletes or expires rows "
                "missing from the input"
            )
        data_columns = list(dataframe.columns)
        if any(column.casefold().startswith(_FRAMEWORK_PREFIX) for column in data_columns):
            raise QualityConfigurationError(
                f"input columns must not use the reserved {_FRAMEWORK_PREFIX!r} prefix"
            )
        available = {column.casefold() for column in data_columns}
        for rule in rules:
            missing = [c for c in rule.columns if c.casefold() not in available]
            if missing:
                raise QualityConfigurationError(
                    f"quality rule {rule.rule_id!r} references missing columns: "
                    + ", ".join(missing)
                )
        missing_inputs = sorted({
            rule.reference_input
            for rule in rules
            if rule.reference_input is not None
            and rule.reference_input not in reference_inputs
        })
        if missing_inputs:
            raise QualityConfigurationError(
                "referential integrity inputs are not registered: "
                + ", ".join(missing_inputs)
            )

        view = f"_dq_input_{uuid.uuid4().hex}"
        dataframe.createOrReplaceTempView(view)
        args: dict[str, object] = {}
        flags = [f"_dq_flag_{index}" for index in range(len(rules))]
        predicates = [
            f"({failure_predicate(rule, index, args)}) AS {_q(flag)}"
            for index, (rule, flag) in enumerate(zip(rules, flags, strict=True))
        ]
        flagged = spark.sql(
            f"SELECT {_q('_dq_source')}.*, {', '.join(predicates)} "
            f"FROM {_q(view)} AS {_q('_dq_source')}",
            args,
        )
        quarantine_rule_flags = [
            flag for rule, flag in zip(rules, flags, strict=True) if rule.action == "quarantine"
        ]
        # A quarantine rule with failures is either quarantined or fails the run,
        # so this union is the exact number of rows diverted on success.
        quarantine_union = " OR ".join(_q(flag) for flag in quarantine_rule_flags) or "false"
        counts = flagged.selectExpr(
            "count(1) AS rows_checked",
            *(
                f"coalesce(sum(CASE WHEN {_q(flag)} THEN 1 ELSE 0 END), 0) AS {_q(flag)}"
                for flag in flags
            ),
            f"coalesce(sum(CASE WHEN {quarantine_union} THEN 1 ELSE 0 END), 0) "
            "AS _dq_quarantine_rows",
        ).collect()[0]
        rows_checked = _count(counts["rows_checked"])
        results = tuple(
            evaluate_rule(rule, rows_checked, _count(counts[flag]))
            for rule, flag in zip(rules, flags, strict=True)
        )
        for result in results:
            log = logger.warning if result.status in {"failed", "warned"} else logger.info
            log("Quality rule %s %s: %s", result.rule_id, result.status, result.message)

        failed = tuple(result.rule_id for result in results if result.status == "failed")
        if failed:
            self._results_sink.write(spark, definition, run_id, results)
            raise DataQualityError(failed)

        quarantine_flags = [
            flag
            for flag, result in zip(flags, results, strict=True)
            if result.status == "quarantined"
        ]
        quarantined_rows = 0
        approved = flagged
        if quarantine_flags:
            any_failure = " OR ".join(_q(flag) for flag in quarantine_flags)
            rule_ids = ", ".join(
                f"CASE WHEN {_q(flag)} THEN '{result.rule_id}' END"
                for flag, result in zip(flags, results, strict=True)
                if result.status == "quarantined"
            )
            quarantined = flagged.filter(any_failure).selectExpr(
                *(_q(column) for column in data_columns),
                f"filter(array({rule_ids}), rule_id -> rule_id IS NOT NULL) AS _dq_rule_ids",
                f"'{run_id}' AS _dq_run_id",
                "current_timestamp() AS _dq_quarantined_at",
            )
            self._quarantine_sink.write(spark, quarantined, definition, run_id)
            quarantined_rows = _count(counts["_dq_quarantine_rows"])
            approved = flagged.filter(f"NOT ({any_failure})")
        if record_results:
            self.record(spark, definition, run_id, results)
        return QualityOutcome(
            approved.selectExpr(*(_q(column) for column in data_columns)),
            results,
            quarantined_rows,
        )

    def record(
        self,
        spark: QualitySparkSession,
        definition: PipelineDefinition,
        run_id: str,
        results: Sequence[QualityRuleResult],
    ) -> None:
        """Persist an evaluated outcome outside an individual write boundary."""
        self._results_sink.write(spark, definition, run_id, results)


def apply_quality_gate(
    engine: QualityEngine | None,
    spark: QualitySparkSession,
    dataframe: QualityDataFrame,
    definition: PipelineDefinition,
    run_id: str | None,
    *,
    allow_quarantine: bool = True,
    record_results: bool = True,
    reference_inputs: Sequence[str] = (),
) -> QualityOutcome:
    """Run configured rules, failing closed when rules exist but cannot execute."""
    if not definition.document["quality_rules"]:
        return QualityOutcome(dataframe, (), 0)
    if engine is None:
        raise QualityConfigurationError(
            "pipeline declares quality rules but no QualityEngine is configured"
        )
    if run_id is None:
        raise QualityConfigurationError("quality rules require a run_id")
    if record_results:
        if reference_inputs:
            return engine.apply(
                spark, dataframe, definition, run_id,
                allow_quarantine=allow_quarantine,
                reference_inputs=reference_inputs,
            )
        return engine.apply(
            spark, dataframe, definition, run_id,
            allow_quarantine=allow_quarantine,
        )
    if reference_inputs:
        return engine.apply(
            spark, dataframe, definition, run_id,
            allow_quarantine=allow_quarantine,
            record_results=False,
            reference_inputs=reference_inputs,
        )
    return engine.apply(
        spark, dataframe, definition, run_id,
        allow_quarantine=allow_quarantine,
        record_results=False,
    )


class DeltaQualityResultSink:
    """Append rule results to ``pipeline_quality_results`` with blind INSERTs.

    Parallel load-group tasks write this table concurrently; blind appends
    cannot conflict, whereas MERGE reads the table and can. Replays append
    rows with the same deterministic ``quality_result_id``; the
    ``v_pipeline_quality_results`` view keeps the latest one.
    """

    COLUMNS = (
        ("quality_result_id", "STRING"),
        ("run_id", "STRING"),
        ("pipeline_id", "STRING"),
        ("stage_id", "STRING"),
        ("rule_id", "STRING"),
        ("severity", "STRING"),
        ("status", "STRING"),
        ("rows_checked", "BIGINT"),
        ("rows_failed", "BIGINT"),
        ("threshold", "DOUBLE"),
        ("measured_value", "STRING"),
        ("evaluated_at", "TIMESTAMP"),
        ("message", "STRING"),
    )
    _NULLABLE = frozenset({"rows_checked", "rows_failed", "threshold", "measured_value", "message"})

    def __init__(self, table_name: str) -> None:
        parts = table_name.split(".")
        if len(parts) != 3 or not all(_IDENTIFIER.fullmatch(part) for part in parts):
            raise QualityConfigurationError(
                "quality results table must be a safe three-part table name"
            )
        self._table = ".".join(_q(part) for part in parts)

    def write(
        self,
        spark: QualitySparkSession,
        definition: PipelineDefinition,
        run_id: str,
        results: Sequence[QualityRuleResult],
    ) -> None:
        if not results:
            return
        self.ensure_table(spark)
        evaluated_at = datetime.now(UTC).replace(tzinfo=None).isoformat(sep=" ")
        args: dict[str, object] = {}
        rows = []
        for index, result in enumerate(results):
            values = {
                "quality_result_id": str(
                    uuid.uuid5(
                        uuid.NAMESPACE_URL,
                        f"{run_id}|{definition.pipeline_id}|{result.stage}|{result.rule_id}",
                    )
                ),
                "run_id": run_id,
                "pipeline_id": definition.pipeline_id,
                "stage_id": result.stage,
                "rule_id": result.rule_id,
                "severity": result.severity,
                "status": result.status,
                "rows_checked": result.rows_checked,
                "rows_failed": result.rows_failed,
                "threshold": result.threshold,
                "measured_value": f"{result.failed_fraction:.6f}",
                "evaluated_at": evaluated_at,
                "message": result.message,
            }
            markers = []
            for name, data_type in self.COLUMNS:
                marker = f"r{index}_{name}"
                args[marker] = values[name]
                markers.append(f"CAST(:{marker} AS {data_type})")
            rows.append(f"({', '.join(markers)})")
        names = ", ".join(name for name, _ in self.COLUMNS)
        spark.sql(f"INSERT INTO {self._table} ({names}) VALUES {', '.join(rows)}", args)

    def ensure_table(self, spark: QualitySparkSession) -> None:
        columns_ddl = ", ".join(
            f"{name} {data_type}{'' if name in self._NULLABLE else ' NOT NULL'}"
            for name, data_type in self.COLUMNS
        )
        try:
            spark.sql(f"CREATE TABLE IF NOT EXISTS {self._table} ({columns_ddl}) USING DELTA")
        except Exception:
            # Parallel tasks may race to create the table; losing the race is fine.
            if not spark.catalog.tableExists(self._table.replace("`", "")):
                raise


class DeltaQuarantineSink:
    """Write quarantined rows to ``<target>_quarantine``, replacing the same run."""

    def write(
        self,
        spark: QualitySparkSession,
        dataframe: QualityDataFrame,
        definition: PipelineDefinition,
        run_id: str,
    ) -> None:
        if not _RUN_ID.fullmatch(run_id):
            raise QualityConfigurationError("quarantine run_id is invalid")
        table = quarantine_table_name(definition)
        if not spark.catalog.tableExists(table):
            dataframe.write.format("delta").mode("error").saveAsTable(table)
            return
        (
            dataframe.write.format("delta")
            .mode("overwrite")
            .option("replaceWhere", f"_dq_run_id = '{run_id}'")
            .saveAsTable(table)
        )


def quarantine_table_name(definition: PipelineDefinition) -> str:
    parts = (
        definition.target_catalog,
        definition.target_schema,
        definition.target_table + QUARANTINE_SUFFIX,
    )
    if not all(_IDENTIFIER.fullmatch(part) for part in parts):
        raise QualityConfigurationError("quarantine table name is not a safe identifier")
    return ".".join(parts)


def _count(value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise QualityConfigurationError("quality count query returned a non-integer value")
    return value


def _q(identifier: str) -> str:
    return f"`{identifier.replace('`', '``')}`"
