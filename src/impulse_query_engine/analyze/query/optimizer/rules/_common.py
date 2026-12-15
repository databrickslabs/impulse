"""Arguments, comparisons as numpy evaluates them, and runs of intervals, shared by the rules."""

from __future__ import annotations

import math
from collections.abc import Mapping
from typing import Any

import pyspark.sql.functions as F
from pyspark.sql import Column

from ..context import RowsContext
from ..pushdown import real_scalar

_REQUIRED = object()


def scalar_argument(
    args: tuple, kwargs: Mapping[str, Any], name: str, default: Any = _REQUIRED
) -> float | None:
    """The one argument of a call such as ``resample(sample_rate)``, as :func:`real_scalar` reads it.

    Given by position or as *name*, else *default* if there is one.  NaN is one NaN object,
    so equal calls have equal variant keys.  ``None`` if there are other arguments, none
    without a *default*, or it is not a real scalar.
    """
    if len(args) > 1 or set(kwargs) - {name} or (args and kwargs):
        return None
    if args:
        value = args[0]
    elif name in kwargs:
        value = kwargs[name]
    elif default is _REQUIRED:
        return None
    else:
        value = default
    scalar = real_scalar(value)
    if scalar is None:
        return None
    return math.nan if math.isnan(scalar) else scalar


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


def run_keep(ctx: RowsContext) -> Column:
    """Ship the row ending a run (column ``ends``), unless its interval from the run's ``start``
    column is one the ``Intervals`` constructor drops."""
    return ctx.col("ends") & ~empty(ctx, ctx.col("start").getField("t"))


def run_row(ctx: RowsContext) -> Column:
    """The interval of a run: from its ``start`` column to the row's ``tend``."""
    return ctx.element(tstart=ctx.col("start").getField("t"), value=F.lit(None))


def empty(ctx: RowsContext, start: Column) -> Column:
    """Whether ``[start, tend]`` is an interval the ``Intervals`` constructor drops.

    It drops empty intervals, the last one only if it ends before it starts.
    """
    return F.when(ctx.is_last, greater(start, ctx.tend)).otherwise(greater_equal(start, ctx.tend))
