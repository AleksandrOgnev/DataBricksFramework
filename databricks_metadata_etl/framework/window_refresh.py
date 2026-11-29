"""Window-replace refresh: recompute a recent date window and replace it atomically.

The Gold SQL model receives ``:window_start`` and must return only rows with
``<column> >= :window_start``. The framework then replaces exactly that range
of the target in one Delta commit (``replaceWhere``). Rows older than the
window are never read by the write and never changed.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Any

from databricks_metadata_etl.framework.bronze import (
    DeltaMergeSink,
    _quote_identifier,
    _target_table_name,
    create_target_table,
    ensure_clustering,
)
from databricks_metadata_etl.framework.schema_contract import column_contracts
from databricks_metadata_etl.metadata import GoldProcessingError, PipelineDefinition

logger = logging.getLogger(__name__)
WINDOW_START_ARGUMENT = "window_start"


@dataclass(frozen=True)
class RefreshWindow:
    column: str
    column_type: str
    start: date
    allow_empty: bool

    @property
    def predicate(self) -> str:
        """Replacement predicate built only from validated metadata and a date."""
        literal = (
            f"DATE'{self.start.isoformat()}'"
            if self.column_type == "date"
            else f"TIMESTAMP'{self.start.isoformat()} 00:00:00'"
        )
        return f"{_quote_identifier(self.column)} >= {literal}"


def window_config(definition: PipelineDefinition) -> Mapping[str, object] | None:
    target = definition.document["target"]
    refresh = target.get("refresh") if isinstance(target, Mapping) else None
    return refresh if isinstance(refresh, Mapping) else None


def resolve_window(
    definition: PipelineDefinition,
    *,
    effective_at: str | None,
    window_start: date | None = None,
) -> RefreshWindow:
    """Compute the window from the run time, or use an explicit backfill start."""
    refresh = window_config(definition)
    if refresh is None or refresh.get("strategy") != "window_replace":
        raise GoldProcessingError("definition does not declare a window_replace refresh")
    column = str(refresh["column"])
    contract = next((c for c in column_contracts(definition) if c.name == column), None)
    if contract is None or contract.data_type not in {"date", "timestamp"}:
        raise GoldProcessingError(
            "window column must be a date or timestamp column in target.output_schema"
        )
    if window_start is None:
        if effective_at is None:
            raise GoldProcessingError("window_replace requires effective_at or window_start")
        try:
            anchor = datetime.fromisoformat(effective_at.replace("Z", "+00:00")).date()
        except ValueError as exc:
            raise GoldProcessingError("effective_at must be an ISO-8601 timestamp") from exc
        window_start = anchor - timedelta(days=int(str(refresh["lookback_days"])))
    return RefreshWindow(
        column, contract.data_type, window_start, bool(refresh.get("allow_empty_window", False))
    )


class WindowReplaceSink:
    """Validate a window result and replace the matching target range."""

    def __init__(self, key_validator: DeltaMergeSink | None = None) -> None:
        self._keys = key_validator or DeltaMergeSink()

    def write(
        self, spark: Any, dataframe: Any, definition: PipelineDefinition, window: RefreshWindow
    ) -> str:
        predicate = window.predicate
        if dataframe.filter(f"NOT ({predicate}) OR {_quote_identifier(window.column)} IS NULL") \
                .limit(1).count():
            raise GoldProcessingError(
                f"SQL model returned rows outside the refresh window ({window.column} < "
                f"{window.start.isoformat()} or NULL); filter the model on :window_start"
            )
        keys = definition.primary_key
        self._keys._validate_merge_keys(dataframe, keys, "source")

        table = _target_table_name(definition)
        if not spark.catalog.tableExists(table):
            create_target_table(dataframe, table, definition)
            logger.info("Created window-refreshed table for pipeline %s", definition.pipeline_id)
            return "created"

        ensure_clustering(spark, table, definition)
        target = spark.table(table)
        if not window.allow_empty and dataframe.limit(1).count() == 0 \
                and target.filter(predicate).limit(1).count():
            raise GoldProcessingError(
                "SQL model returned no rows but the target window has data; refusing to "
                "empty the window. Set target.refresh.allow_empty_window if this is expected"
            )
        # A key already stored before the window would be duplicated by the insert.
        older = target.filter(f"NOT ({predicate}) OR {_quote_identifier(window.column)} IS NULL")
        moved = older.join(
            dataframe.selectExpr(*map(_quote_identifier, keys)), list(keys), "left_semi"
        ).limit(1).count()
        if moved:
            raise GoldProcessingError(
                "window rows reuse primary keys stored before the window; the window "
                "column must not change for an existing key"
            )
        (
            dataframe.write.format("delta")
            .mode("overwrite")
            .option("replaceWhere", predicate)
            .saveAsTable(table)
        )
        logger.info(
            "Replaced window %s of pipeline %s target", predicate, definition.pipeline_id
        )
        return "replaced"
