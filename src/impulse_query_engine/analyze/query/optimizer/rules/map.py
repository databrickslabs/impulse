"""Pushdown rule computing scalar arithmetic on a series natively in Spark."""

from __future__ import annotations

import math
import operator

import pyspark.sql.functions as F
from pyspark.sql import Column

from impulse_query_engine.analyze.metadata.time_series_expression import (
    SeriesType,
    TimeSeriesExpression,
)

from ..context import Sample, SeriesContext, StepContext
from ..contract import LinkContract, Phase
from ..pushdown import (
    Operand,
    Pushdown,
    PushdownContext,
    PushdownRule,
    series_and_scalar,
    series_input,
)

_OP, _SCALAR, _SCALAR_FIRST, _ALIAS = "op", "scalar", "scalar_first", "alias"
#: The operations by parameter name.
_OPS = {"add": operator.add, "sub": operator.sub, "mul": operator.mul, "div": operator.truediv}
_OP_NAMES = {fn: name for name, fn in _OPS.items()}
#: Operations whose operands commute bit for bit in IEEE arithmetic.
_COMMUTATIVE = {"add", "mul"}
#: The contracts by alias flag: one row per row read, aliased maps on converted values.
_CONTRACTS = {
    alias: LinkContract((Phase.ROW,), keeps_order=True, keeps_row_count=True, converted=alias)
    for alias in (False, True)
}


class MapPushdownRule(PushdownRule):
    """Pushes ``series op scalar`` (``+``, ``-``, ``*``, ``/``) down to Spark.

    The series is a continuous physical or aliased selection, or a pushdown whose
    derived rows are its samples (e.g. ``rpm.resample(1e6) * 60``).  The scalar may come
    first for ``+``, ``-`` and ``*`` (``5000 - rpm``); ``/`` needs the series first and a
    scalar other than zero.  A ``-0.0`` scalar stays in pandas.  The result is what pandas
    computes: the same samples, each value combined with the scalar in float64
    arithmetic, in the same order of operands.  Aliased selections compute on
    unit-converted values.

    The derived rows are the samples with their mapped values.  A map ships as many
    rows as it reads; it is pushed down as part of a composition (e.g.
    ``rpm * 60 > 4000``), or where it ships no rows the UDF gets anyway
    (:class:`~..query_optimizer.QueryOptimizer`).
    """

    name = "map"

    def match(self, node: TimeSeriesExpression, operand: Operand) -> Pushdown | None:
        arithmetic = _arithmetic(node)
        if arithmetic is None:
            return None
        series, op, scalar, scalar_first = arithmetic
        # The channel's samples, or a source's rows (computed by the step).
        source = series_input(operand(series))
        if source is None or source.selector.series_type is not SeriesType.CONTINUOUS:
            return None
        return Pushdown(
            rule=self,
            selector=source.selector,
            # The alias flag is part of the variant key: the selector id ignores it.
            params=(
                (_OP, op),
                (_SCALAR, scalar),
                (_SCALAR_FIRST, scalar_first),
                (_ALIAS, bool(source.selector.uses_alias)),
            ),
            consumed=source.consumed,
            sources=source.sources,
        )

    def contract(self, pushdown: Pushdown) -> LinkContract:
        return _CONTRACTS[dict(pushdown.params)[_ALIAS]]

    def supports(self, pushdown: Pushdown, context: PushdownContext) -> bool:
        return context.numeric

    def data_params(self, pushdown: Pushdown) -> frozenset[str]:
        # The scalar is read per row; the operation, its side and the alias shape the expression.
        return frozenset({_SCALAR})

    def emit(self, ctx: SeriesContext) -> Column:
        # Times left out keep the sample's own.
        value = ctx.converted_value
        return F.array(ctx.element(value=ctx.per_variant(lambda p: _apply(p, value))))

    def step_row(self, pushdown: Pushdown, row: Sample, ctx: StepContext) -> Column:
        return ctx.element(value=_apply(pushdown, ctx.converted(row.value)))


def _arithmetic(
    node: TimeSeriesExpression,
) -> tuple[TimeSeriesExpression, str, float, bool] | None:
    """``(series, op, scalar, scalar_first)`` if *node* combines a series with a real scalar.

    ``scalar_first`` is ``False`` for commutative operations, so ``2 * x`` and ``x * 2``
    share a variant.
    """
    operands = series_and_scalar(node, _OP_NAMES)
    if operands is None:
        return None
    series, op, scalar, scalar_first = operands
    # -0.0 equals 0.0 with the same hash, so it would share their variant key.
    if scalar == 0 and math.copysign(1.0, scalar) < 0:
        return None
    # Spark divides by zero differently from numpy (null, or an error under ANSI).
    if op == "div" and (scalar_first or scalar == 0):
        return None
    return series, op, scalar, scalar_first and op not in _COMMUTATIVE


def _apply(pushdown: Pushdown, value: Column) -> Column:
    """*value* combined with the pushdown's scalar, operands in the expression's order."""
    params = dict(pushdown.params)
    scalar = F.lit(params[_SCALAR])
    first, second = (scalar, value) if params[_SCALAR_FIRST] else (value, scalar)
    return _OPS[params[_OP]](first, second)
