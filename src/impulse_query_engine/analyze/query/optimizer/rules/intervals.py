"""Pushdown rules for operations on intervals: ``debounce``, ``merge_intervals`` and ``filter``."""

from __future__ import annotations

import math
from collections.abc import Mapping
from typing import Any, ClassVar

import pyspark.sql.functions as F
from pyspark.sql import Column

from impulse_query_engine.analyze.metadata.time_series_expression import (
    TimeSeriesExpression,
    TimeSeriesOp,
)

from ..context import RowsContext, Sample, SeriesContext, StepContext
from ..contract import LinkContract, Phase, Shape
from ..pushdown import (
    Operand,
    Pushdown,
    PushdownContext,
    PushdownRule,
    intervals_input,
    real_scalar,
)
from ._common import empty, greater_equal, less, run_ends, run_start

_D = "d"


class _IntervalsRule(PushdownRule):
    """``intervals.<name>(d)`` on the intervals of another pushdown, e.g. a comparison.

    The operation runs on the finished rows of its source, after the container
    repartition: the intervals of one series in order, as pandas holds them.  A negative
    ``d`` is not matched, so pandas raises its error as without pushdown.
    """

    #: The link contract of every pushdown of the rule.
    CONTRACT: ClassVar[LinkContract]

    def match(self, node: TimeSeriesExpression, operand: Operand) -> Pushdown | None:
        operation = _operation(node, self.name)
        if operation is None:
            return None
        intervals, d = operation
        source = intervals_input(operand(intervals))
        if source is None:
            return None
        return Pushdown(
            rule=self,
            selector=source.selector,
            params=((_D, d),),
            consumed=source.consumed,
            sources=source.sources,
        )

    def contract(self, pushdown: Pushdown) -> LinkContract:
        return self.CONTRACT

    def supports(self, pushdown: Pushdown, context: PushdownContext) -> bool:
        return context.numeric_times

    def data_params(self, pushdown: Pushdown) -> frozenset[str]:
        # Only compared, NaN included: one expression serves every d.
        return frozenset({_D})

    def emit(self, ctx: SeriesContext) -> Column:
        raise TypeError(f"{self.name} computes on another pushdown's intervals, not on samples")


class DebouncePushdownRule(_IntervalsRule):
    """Pushes ``intervals.debounce(d)`` down to Spark.

    pandas keeps a block once an interval of it lasts at least ``d`` and extends it with
    the intervals that follow less than ``d`` after its end.  On sorted, merged intervals
    this is: runs of intervals, each starting less than ``d`` after the previous one's
    ``tend`` (as for ``merge_intervals``); a run with an interval lasting at least ``d``
    becomes ``[tstart of the first such interval, tend of the run's last]``, the others
    are dropped.  Comparisons follow numpy: a NaN gap starts a run, a NaN duration is
    short.
    """

    name = "debounce"
    CONTRACT = LinkContract(
        (Phase.CONTAINER,),
        reads=Shape.INTERVALS,
        emits=Shape.INTERVALS,
        keeps_order=True,
        may_emit_nothing=True,
    )

    def finish_columns(self, ctx: RowsContext) -> Mapping[str, Column]:
        d, starts, run = ctx.col("d"), ctx.col("starts"), ctx.col("run")
        long, long_run = ctx.col("long"), ctx.col("long_run")
        return {
            "d": ctx.param(_D),
            "starts": _starts_run(ctx, d),
            "run": F.sum(starts.cast("long")).over(ctx.running),
            "long": greater_equal(ctx.tend - ctx.tstart, d),
            # The latest run with a long interval, up to the row.
            "long_run": F.last(F.when(long, run), ignorenulls=True).over(ctx.running),
            # The first long interval of its run starts the block.
            "first_long": long & F.coalesce(F.lag(long_run).over(ctx.series) != run, F.lit(True)),
            "start": run_start(ctx, ctx.col("first_long")),
            "ends": run_ends(ctx, starts),
        }

    def finish_keep(self, ctx: RowsContext) -> Column:
        has_long = F.coalesce(ctx.col("long_run") == ctx.col("run"), F.lit(False))
        return ctx.col("ends") & has_long & ~empty(ctx, ctx.col("start").getField("t"))

    def finish_row(self, ctx: RowsContext) -> Column:
        return ctx.element(tstart=ctx.col("start").getField("t"), value=F.lit(None))


class MergeIntervalsPushdownRule(_IntervalsRule):
    """Pushes ``intervals.merge_intervals(d)`` down to Spark.

    Runs of intervals, each starting less than ``d`` after the previous one's ``tend``,
    become ``[tstart of the run's first, tend of its last]``, as pandas merges them; a
    NaN gap starts a run.
    """

    name = "merge_intervals"
    CONTRACT = LinkContract(
        (Phase.CONTAINER,), reads=Shape.INTERVALS, emits=Shape.INTERVALS, keeps_order=True
    )

    def finish_columns(self, ctx: RowsContext) -> Mapping[str, Column]:
        starts = ctx.col("starts")
        return {
            "d": ctx.param(_D),
            "starts": _starts_run(ctx, ctx.col("d")),
            "start": run_start(ctx, starts),
            "ends": run_ends(ctx, starts),
        }

    def finish_keep(self, ctx: RowsContext) -> Column:
        return ctx.col("ends") & ~empty(ctx, ctx.col("start").getField("t"))

    def finish_row(self, ctx: RowsContext) -> Column:
        return ctx.element(tstart=ctx.col("start").getField("t"), value=F.lit(None))


class FilterPushdownRule(_IntervalsRule):
    """Pushes ``intervals.filter(d)`` down to Spark: the intervals lasting at least ``d``.

    A row-local step on the finished intervals; a NaN duration is dropped, as in numpy.
    """

    name = "filter"
    CONTRACT = LinkContract(
        (Phase.ROW,),
        reads=Shape.INTERVALS,
        emits=Shape.INTERVALS,
        keeps_order=True,
        may_emit_nothing=True,
    )

    def step_keep(self, pushdown: Pushdown, row: Sample, ctx: StepContext) -> Column:
        return greater_equal(row.tend - row.tstart, F.lit(dict(pushdown.params)[_D]))


def _starts_run(ctx: RowsContext, d: Column) -> Column:
    """Whether the row starts a run: it is the first, or not less than *d* after the previous
    row's ``tend`` (numpy: ``tstarts[1:] - tends[:-1] < d``)."""
    return ctx.is_first | ~less(ctx.tstart - ctx.prev.tend, d)


def _operation(node: TimeSeriesExpression, name: str) -> tuple[TimeSeriesExpression, float] | None:
    """``(intervals, d)`` if *node* is ``intervals.<name>(d)`` with a real ``d`` pandas accepts.

    A NaN ``d`` is one NaN object, so equal operations have equal variant keys.
    """
    if type(node) is not TimeSeriesOp or node.optype != "cls" or node.operation != name:
        return None
    args: tuple[Any, ...] = node.args
    if len(args) == 2 and not node.kwargs:
        intervals, d = args
    elif len(args) == 1 and set(node.kwargs) == {_D}:
        intervals, d = args[0], node.kwargs[_D]
    else:
        return None
    if not isinstance(intervals, TimeSeriesExpression):
        return None
    d = real_scalar(d)
    if d is None:
        return None
    if math.isnan(d):
        return intervals, math.nan
    # pandas raises for a negative d.
    return None if d < 0 else (intervals, d)
