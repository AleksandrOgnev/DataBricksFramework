"""Small structural interfaces for Spark operations used by this package."""

from __future__ import annotations

from typing import Any, Protocol


class DataFrameWriterLike(Protocol):
    """DataFrame writer operations required for safe Delta table creation."""

    def format(self, source: str) -> DataFrameWriterLike: ...

    def mode(self, save_mode: str) -> DataFrameWriterLike: ...

    def clusterBy(self, *cols: str) -> DataFrameWriterLike: ...

    def saveAsTable(self, name: str) -> None: ...


class GroupedDataLike(Protocol):
    """Grouped DataFrame aggregation operations used for key validation."""

    def count(self) -> DataFrameLike: ...


class DataFrameLike(Protocol):
    """Spark DataFrame operations used by source and Bronze components."""

    @property
    def columns(self) -> list[str]: ...

    @property
    def write(self) -> DataFrameWriterLike: ...

    def alias(self, name: str) -> DataFrameLike: ...

    def count(self) -> int: ...

    def filter(self, condition: str) -> DataFrameLike: ...

    def groupBy(self, *cols: str) -> GroupedDataLike: ...

    def join(self, other: Any, on: Any = None, how: Any = None) -> DataFrameLike: ...

    def limit(self, num: int) -> DataFrameLike: ...

    def selectExpr(self, *expr: str) -> DataFrameLike: ...


class DataFrameReaderLike(Protocol):
    """Reader operations used to load a source file."""

    def options(
        self,
        **options: str | int | float | bool,
    ) -> DataFrameReaderLike: ...

    def csv(self, path: str) -> DataFrameLike: ...


class DataFrameStreamReaderLike(Protocol):
    """Reader operations used to create an Auto Loader stream."""

    def format(self, source: str) -> DataFrameStreamReaderLike: ...

    def option(
        self, key: str, value: str | int | float | bool,
    ) -> DataFrameStreamReaderLike: ...

    def options(
        self, **options: str | int | float | bool,
    ) -> DataFrameStreamReaderLike: ...

    def load(self, path: str) -> StreamingDataFrameLike: ...


class StreamingQueryLike(Protocol):
    """Streaming query lifecycle operations required by Auto Loader."""

    def awaitTermination(self) -> None: ...

    def exception(self) -> BaseException | None: ...


class StreamingDataFrameWriterLike(Protocol):
    """Available-now stream writer operations."""

    def foreachBatch(
        self, function: object,
    ) -> StreamingDataFrameWriterLike: ...

    def option(
        self, key: str, value: str | int | float | bool,
    ) -> StreamingDataFrameWriterLike: ...

    def trigger(self, **trigger_options: bool) -> StreamingDataFrameWriterLike: ...

    def start(self) -> StreamingQueryLike: ...


class StreamingDataFrameLike(Protocol):
    """Spark streaming DataFrame used as the Auto Loader source."""

    @property
    def writeStream(self) -> StreamingDataFrameWriterLike: ...


class CatalogLike(Protocol):
    """Catalog metadata operations used by the Bronze table sink."""

    def tableExists(self, tableName: str) -> bool: ...


class SparkSessionLike(Protocol):
    """Spark session operations required by this phase."""

    @property
    def catalog(self) -> CatalogLike: ...

    @property
    def read(self) -> DataFrameReaderLike: ...

    @property
    def readStream(self) -> DataFrameStreamReaderLike: ...

    def table(self, tableName: str) -> DataFrameLike: ...


class MergeBuilderLike(Protocol):
    """Delta merge builder operations required by the Bronze sink."""

    def whenMatchedUpdateAll(
        self, condition: str | None = None
    ) -> MergeBuilderLike: ...

    def whenNotMatchedInsertAll(self) -> MergeBuilderLike: ...

    def whenMatchedUpdate(
        self, condition: str | None = None, set: dict[str, str] | None = None
    ) -> MergeBuilderLike: ...

    def whenNotMatchedBySourceDelete(
        self, condition: str | None = None
    ) -> MergeBuilderLike: ...

    def whenMatchedDelete(self, condition: str | None = None) -> MergeBuilderLike: ...

    def execute(self) -> None: ...


class DeltaTableLike(Protocol):
    """Delta table operations required by the Bronze sink."""

    def alias(self, aliasName: str) -> DeltaTableLike: ...

    def merge(self, source: DataFrameLike, condition: str) -> MergeBuilderLike: ...
