"""Pushdown rules synchronizing several inputs: ``where``, ``&``, ``|`` and two-series operations.

Each rule matches a node with two series operands and builds a *sync node*: a pushdown whose
sources are its inputs, computed by the sync pass (:mod:`..sync`).  A raw operand is a
:class:`RawInputRule` pushdown on its selector.
"""

from __future__ import annotations

import math
import operator
from collections.abc import Mapping

import pyspark.sql.functions as F
from pyspark.sql import Column, Window

from impulse_query_engine.analyze.metadata.time_series_expression import (
    SeriesType,
    TimeSeriesExpression,
    TimeSeriesOp,
    TimeSeriesSelector,
)

from ..context import RowsContext, SeriesContext, nan_to_null
from ..contract import LinkContract, Phase, Shape
from ..pushdown import Operand, Pushdown, PushdownContext, PushdownRule
from ._common import at_most, equal, run_ends, run_keep, run_row, run_start


class RawInputRule(PushdownRule):
    """A channel's samples as the input of a sync node; never matched by itself."""

    name = "raw_input"

    def match(self, node, operand):
        return None

    def contract(self, pushdown: Pushdown) -> LinkContract:
        return LinkContract((Phase.ROW,), keeps_order=True, keeps_row_count=True)

    def supports(self, pushdown: Pushdown, context: PushdownContext) -> bool:
        return context.numeric

    def emit(self, ctx: SeriesContext) -> Column:
        return F.array(ctx.element(value=ctx.value))


RAW_INPUT = RawInputRule()


def raw_input(selector: TimeSeriesSelector) -> Pushdown:
    """The samples of *selector*'s channel as a sync node's input."""
    return Pushdown(
        rule=RAW_INPUT,
        selector=selector,
        params=(("alias", bool(selector.uses_alias)),),
        consumed=(selector,),
    )


def sync_input(classified, shape: Shape) -> Pushdown | None:
    """The input a sync node reads for an operand classified as *classified*, or ``None``.

    A continuous channel is read as its samples; a pushdown as its rows, if it emits *shape*.
    """
    if isinstance(classified, TimeSeriesSelector):
        if shape is Shape.SAMPLES and classified.series_type is SeriesType.CONTINUOUS:
            return raw_input(classified)
        return None
    if isinstance(classified, Pushdown) and classified.contract.emits is shape:
        return classified
    return None


def _node(rule: PushdownRule, params, inputs: tuple[Pushdown, ...]) -> Pushdown:
    return Pushdown(
        rule=rule,
        selector=inputs[0].selector,
        params=tuple(params),
        consumed=tuple(s for p in inputs for s in p.consumed),
        sources=inputs,
    )


class SyncRule(PushdownRule):
    """A rule whose pushdowns synchronize their inputs (sync nodes)."""

    sync = True
    #: The shape of each input.
    input_shapes: tuple[Shape, ...] = (Shape.SAMPLES, Shape.SAMPLES)
    #: What the node's rows are.
    emits: Shape = Shape.SAMPLES
    #: Whether the node finishes after the container repartition.
    finishing: bool = False

    def contract(self, pushdown: Pushdown) -> LinkContract:
        phases = (Phase.SYNC, Phase.CONTAINER) if self.finishing else (Phase.SYNC,)
        return LinkContract(
            phases,
            reads=self.input_shapes[0],
            emits=self.emits,
            keeps_order=True,
            may_emit_nothing=True,
        )

    def supports(self, pushdown: Pushdown, context: PushdownContext) -> bool:
        return context.numeric

    def emit(self, ctx: SeriesContext) -> Column:  # pragma: no cover - not a pass producer
        raise NotImplementedError("sync nodes are computed by the sync pass")

    def _inputs(self, node, operand) -> tuple[Pushdown, ...] | None:
        if type(node) is not TimeSeriesOp or node.kwargs or len(node.args) != 2:
            return None
        if not all(isinstance(a, TimeSeriesExpression) for a in node.args):
            return None
        inputs = tuple(
            sync_input(operand(arg), shape)
            for arg, shape in zip(node.args, self.input_shapes, strict=True)
        )
        return None if any(i is None for i in inputs) else inputs

    # --- the sweep: one fold step, ``value`` of the combined segment ----------------

    def combine(self, pushdown: Pushdown, left: Column, right: Column) -> Column | None:
        """The value of a segment from the left and right values; ``None``: no value."""
        return None

    def holds(self, pushdown: Pushdown, left: Column, right: Column) -> Column | None:
        """Whether a segment is kept, from the left and right values; ``None``: always."""
        return None


class WherePushdownRule(SyncRule):
    """``x.where(c)``: the samples of ``x`` clipped to the intervals of ``c``."""

    name = "where"
    input_shapes = (Shape.SAMPLES, Shape.INTERVALS)

    def match(self, node, operand):
        if type(node) is not TimeSeriesOp or node.optype != "cls" or node.operation != "where":
            return None
        inputs = self._inputs(node, operand)
        return None if inputs is None else _node(self, (), inputs)

    def combine(self, pushdown, left, right):
        return left


class IntervalAndPushdownRule(SyncRule):
    """``a & b`` of two interval chains."""

    name = "interval_and"
    input_shapes = (Shape.INTERVALS, Shape.INTERVALS)
    emits = Shape.INTERVALS

    def match(self, node, operand):
        if type(node) is not TimeSeriesOp or node.optype != "builtin":
            return None
        if node.operation is not operator.and_:
            return None
        inputs = self._inputs(node, operand)
        return None if inputs is None else _node(self, (), inputs)


class IntervalOrPushdownRule(SyncRule):
    """``a | b`` of two interval chains: both conditions' merged intervals, merged again.

    The union merges intervals sorted by start whose start is at most the running maximum of
    the earlier ends (NaN ends ignored), so nested intervals stay inside the outer one.
    """

    name = "interval_or"
    input_shapes = (Shape.INTERVALS, Shape.INTERVALS)
    emits = Shape.INTERVALS
    finishing = True

    def match(self, node, operand):
        if type(node) is not TimeSeriesOp or node.optype != "builtin":
            return None
        if node.operation is not operator.or_:
            return None
        inputs = self._inputs(node, operand)
        return None if inputs is None else _node(self, (), inputs)

    def finish_columns(self, ctx: RowsContext) -> Mapping[str, Column]:
        before = ctx.series.rowsBetween(Window.unboundedPreceding, -1)
        reach = F.max(nan_to_null(ctx.tend)).over(before)
        starts = ctx.col("starts")
        # merge_overlaps keeps a trailing zero-duration interval ending with the previous one apart.
        trailing_point = ctx.is_last & equal(ctx.tstart, ctx.tend) & equal(ctx.prev.tend, ctx.tend)
        return {
            "starts": ctx.is_first | ~at_most(ctx.tstart, reach) | trailing_point,
            "start": run_start(ctx, starts),
            "ends": run_ends(ctx, starts),
            # The largest end so far, NaN ignored: the earlier runs end before the run starts.
            "reach": F.max(nan_to_null(ctx.tend)).over(ctx.running),
        }

    def finish_keep(self, ctx: RowsContext) -> Column:
        return ctx.col("ends")

    def finish_row(self, ctx: RowsContext) -> Column:
        start, reach = ctx.col("start").getField("t"), ctx.col("reach")
        # A reach below the run's start comes from earlier runs: all the run's ends are NaN.
        end = F.when(at_most(start, reach), reach).otherwise(F.lit(math.nan))
        return ctx.element(tstart=start, tend=end, value=F.lit(None))


_ARITHMETIC = {
    operator.add: "add",
    operator.sub: "sub",
    operator.mul: "mul",
    operator.truediv: "div",
}
_COMPARISONS = {
    operator.gt: "gt",
    operator.ge: "ge",
    operator.lt: "lt",
    operator.le: "le",
    operator.eq: "eq",
    operator.ne: "ne",
}


def _ieee_div(a: Column, b: Column) -> Column:
    """``a / b`` as numpy divides float64: infinities and NaN for zero divisors (ANSI-safe)."""
    # atan2(0, -0.0) is pi: the sign of a zero divisor.
    negative = F.when(b == 0, F.atan2(F.lit(0.0), b) > 0).otherwise(b < 0)
    sign_a = F.when(a > 0, 1).when(a < 0, -1).otherwise(0)
    infinite = F.when((sign_a == 0) | F.isnan(a), F.lit(math.nan)).otherwise(
        F.when((sign_a > 0) != negative, F.lit(math.inf)).otherwise(F.lit(-math.inf))
    )
    return F.when(b == 0, infinite).otherwise(a / F.when(b != 0, b))


class SeriesArithmeticPushdownRule(SyncRule):
    """``a op b`` (``+``, ``-``, ``*``, ``/``) of two series, on their synchronized samples."""

    name = "series_arithmetic"

    def match(self, node, operand):
        if type(node) is not TimeSeriesOp or node.optype != "builtin":
            return None
        op = _ARITHMETIC.get(node.operation)
        if op is None:
            return None
        inputs = self._inputs(node, operand)
        return None if inputs is None else _node(self, (("op", op),), inputs)

    def combine(self, pushdown, left, right):
        op = dict(pushdown.params)["op"]
        if op == "div":
            return _ieee_div(left, right)
        return {"add": operator.add, "sub": operator.sub, "mul": operator.mul}[op](left, right)


class SeriesComparisonPushdownRule(SyncRule):
    """``a cmp b`` of two series: their synchronized segments where it holds, merged."""

    name = "series_comparison"
    emits = Shape.INTERVALS
    finishing = True

    def match(self, node, operand):
        if type(node) is not TimeSeriesOp or node.optype != "builtin":
            return None
        op = _COMPARISONS.get(node.operation)
        if op is None:
            return None
        inputs = self._inputs(node, operand)
        return None if inputs is None else _node(self, (("op", op),), inputs)

    def holds(self, pushdown, left, right):
        op = dict(pushdown.params)["op"]
        missing = left.isNull() | F.isnan(left) | right.isNull() | F.isnan(right)
        if op == "ne":
            return missing | (left != right)
        fn = {
            "gt": operator.gt,
            "ge": operator.ge,
            "lt": operator.lt,
            "le": operator.le,
            "eq": operator.eq,
        }[op]
        return ~missing & F.coalesce(fn(left, right), F.lit(False))

    # The kept segments are the pieces of the condition's merge (ConditionPushdownRule).
    def finish_columns(self, ctx: RowsContext) -> Mapping[str, Column]:
        starts = ctx.col("starts")
        trailing_point = ctx.is_last & equal(ctx.tstart, ctx.tend) & equal(ctx.prev.tend, ctx.tend)
        return {
            "starts": ctx.is_first | ~at_most(ctx.tstart, ctx.prev.tend) | trailing_point,
            "start": run_start(ctx, starts),
            "ends": run_ends(ctx, starts),
        }

    def finish_keep(self, ctx: RowsContext) -> Column:
        return run_keep(ctx)

    def finish_row(self, ctx: RowsContext) -> Column:
        return run_row(ctx)


def sync_rules() -> tuple[PushdownRule, ...]:
    """The built-in sync rules."""
    return (
        WherePushdownRule(),
        IntervalAndPushdownRule(),
        IntervalOrPushdownRule(),
        SeriesArithmeticPushdownRule(),
        SeriesComparisonPushdownRule(),
    )
