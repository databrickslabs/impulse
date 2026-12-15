"""Comparisons as numpy evaluates them, and runs of intervals, shared by the rules."""

from __future__ import annotations

import pyspark.sql.functions as F
from pyspark.sql import Column

from ..context import RowsContext


def numpy_compared(compared: Column, a: Column, b: Column) -> Column:
    """*compared* as numpy evaluates it on *a* and *b*: false with NaN or null; never null."""
    return F.coalesce(~F.isnan(a) & ~F.isnan(b) & compared, F.lit(False))


def less(a: Column, b: Column) -> Column:
    return numpy_compared(a < b, a, b)


def at_most(a: Column, b: Column) -> Column:
    return numpy_compared(a <= b, a, b)


def greater(a: Column, b: Column) -> Column:
    return numpy_compared(a > b, a, b)


def greater_equal(a: Column, b: Column) -> Column:
    return numpy_compared(a >= b, a, b)


def equal(a: Column, b: Column) -> Column:
    return numpy_compared(a == b, a, b)


def run_start(ctx: RowsContext, starts: Column) -> Column:
    """The ``tstart`` of the latest row where *starts* holds, up to the row, in a struct
    (field ``t``) so that a null ``tstart`` is not skipped."""
    return F.last(F.when(starts, F.struct(ctx.tstart.alias("t"))), ignorenulls=True).over(
        ctx.running
    )


def run_ends(ctx: RowsContext, starts: Column) -> Column:
    """Whether the next row starts a run (*starts*) or the row is the series' last."""
    return F.coalesce(F.lead(starts).over(ctx.series), F.lit(True))


def empty(ctx: RowsContext, start: Column) -> Column:
    """Whether ``[start, tend]`` is an interval the ``Intervals`` constructor drops.

    It drops empty intervals, the last one only if it ends before it starts.
    """
    return F.when(ctx.is_last, greater(start, ctx.tend)).otherwise(greater_equal(start, ctx.tend))
