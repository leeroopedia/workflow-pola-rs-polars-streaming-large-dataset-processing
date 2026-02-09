"""Query pipeline builder for constructing lazy transformations.

Provides a fluent interface for building query pipelines on top of
Polars LazyFrames. All operations are lazy and compatible with the
streaming execution engine.

Usage:
    builder = QueryBuilder(lf)
    result_lf = (
        builder
        .add_filter(pl.col("amount") > 100)
        .add_columns(pl.col("price") * pl.col("quantity"))
        .add_group_by(["category"], agg_exprs=[pl.col("amount").sum()])
        .add_sort("amount", descending=True)
        .build()
    )
"""

import logging
from typing import Optional

import polars as pl

logger = logging.getLogger(__name__)


class QueryBuilder:
    """Fluent builder for constructing streaming-compatible query pipelines.

    Wraps a Polars LazyFrame and provides chainable methods for building
    complex query pipelines that will be executed by the streaming engine.

    Args:
        lf: The source LazyFrame to build the pipeline on.

    Examples:
        >>> lf = pl.scan_csv("data.csv")
        >>> builder = QueryBuilder(lf)
        >>> result = builder.add_filter(pl.col("x") > 0).build()
    """

    def __init__(self, lf: pl.LazyFrame) -> None:
        self._lf = lf
        self._step_count = 0

    def _log_step(self, name: str) -> None:
        self._step_count += 1
        logger.debug("Pipeline step %d: %s", self._step_count, name)

    def add_filter(self, predicate: pl.Expr) -> "QueryBuilder":
        """Add a filter predicate to the pipeline.

        Filtering early in the pipeline reduces the volume of data
        processed by downstream operations.

        Args:
            predicate: A Polars expression that evaluates to a boolean mask.

        Returns:
            Self for method chaining.
        """
        self._log_step("filter")
        self._lf = self._lf.filter(predicate)
        return self

    def add_select(self, *exprs: pl.Expr | str) -> "QueryBuilder":
        """Select specific columns or expressions.

        Projection pushdown ensures only the required columns are read
        from the source files.

        Args:
            *exprs: Column names or expressions to select.

        Returns:
            Self for method chaining.
        """
        self._log_step("select")
        self._lf = self._lf.select(*exprs)
        return self

    def add_columns(self, *exprs: pl.Expr) -> "QueryBuilder":
        """Add or overwrite columns using expressions.

        Args:
            *exprs: Expressions defining new or replacement columns.

        Returns:
            Self for method chaining.
        """
        self._log_step("with_columns")
        self._lf = self._lf.with_columns(*exprs)
        return self

    def add_group_by(
        self,
        by: list[str | pl.Expr],
        agg_exprs: list[pl.Expr],
        maintain_order: bool = False,
    ) -> "QueryBuilder":
        """Add a group-by aggregation to the pipeline.

        Args:
            by: Column names or expressions to group by.
            agg_exprs: Aggregation expressions (e.g. pl.col("x").sum()).
            maintain_order: Whether to preserve group order from input.

        Returns:
            Self for method chaining.
        """
        self._log_step("group_by")
        self._lf = self._lf.group_by(*by, maintain_order=maintain_order).agg(
            *agg_exprs
        )
        return self

    def add_join(
        self,
        other: pl.LazyFrame,
        on: Optional[str | list[str]] = None,
        left_on: Optional[str | list[str]] = None,
        right_on: Optional[str | list[str]] = None,
        how: str = "inner",
    ) -> "QueryBuilder":
        """Add a join operation to the pipeline.

        Args:
            other: The right-side LazyFrame to join with.
            on: Column name(s) to join on (when both sides share the name).
            left_on: Left join key(s).
            right_on: Right join key(s).
            how: Join type: "inner", "left", "right", "full", "cross".

        Returns:
            Self for method chaining.
        """
        self._log_step(f"join ({how})")
        self._lf = self._lf.join(
            other, on=on, left_on=left_on, right_on=right_on, how=how
        )
        return self

    def add_sort(
        self,
        by: str | list[str],
        descending: bool = False,
    ) -> "QueryBuilder":
        """Add a sort operation to the pipeline.

        Args:
            by: Column name(s) to sort by.
            descending: Sort in descending order.

        Returns:
            Self for method chaining.
        """
        self._log_step("sort")
        self._lf = self._lf.sort(by, descending=descending)
        return self

    def add_limit(self, n: int) -> "QueryBuilder":
        """Limit the result to the first n rows.

        Args:
            n: Maximum number of rows.

        Returns:
            Self for method chaining.
        """
        self._log_step(f"head({n})")
        self._lf = self._lf.head(n)
        return self

    def build(self) -> pl.LazyFrame:
        """Return the constructed LazyFrame pipeline.

        Returns:
            The LazyFrame with all pipeline operations applied.
        """
        logger.info("Pipeline built with %d steps", self._step_count)
        return self._lf
