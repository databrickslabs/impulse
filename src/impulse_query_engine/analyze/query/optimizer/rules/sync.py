"""Pushdown rules synchronizing two inputs, computed by the sync pass (:mod:`..sync`)."""

from __future__ import annotations

import math
import operator
from collections.abc import Callable, Mapping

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
from ._common import (
    COMPARISONS,
    at_most,
    compared,
    empty,
    equal,
    merge_columns,
    run_ends,
    run_keep,
    run_row,
    run_start,
)
from .map import _OP_NAMES as _ARITHMETIC_NAMES
from .map import _OPS as _ARITHMETIC

_ALIAS = "alias"
_RAW_CONTRACT = LinkContract((Phase.ROW,), keeps_order=True, keeps_row_count=True)


class RawInputRule(PushdownRule):
    """A channel's samples as an input of a sync node; never matches a node itself."""

    name = "raw_input"

    def match(self, node: TimeSeriesExpression, operand: Operand) -> Pushdown | None:
        return None

    def contract(self, pushdown: Pushdown) -> LinkContract:
        return _RAW_CONTRACT

    def supports(self, pushdown: Pushdown, context: PushdownContext) -> bool:
        return context.numeric

    def emit(self, ctx: SeriesContext) -> Column:
        return F.array(ctx.element(value=ctx.value))


RAW_INPUT = RawInputRule()


def raw_input(selector: TimeSeriesSelector) -> Pushdown:
    """The samples of *selector*'s channel as an input of a sync node."""
    return Pushdown(
        rule=RAW_INPUT,
        selector=selector,
        # The alias flag is part of the variant key: the selector id ignores it.
        params=((_ALIAS, bool(selector.uses_alias)),),
        consumed=(selector,),
    )


def sync_input(classified: TimeSeriesSelector | Pushdown | None, shape: Shape) -> Pushdown | None:
    """The input a sync node reads for an operand classified as *classified*, or ``None``.

    A continuous channel is read as its samples; a pushdown as its rows if it emits *shape*.
    """
    if isinstance(classified, TimeSeriesSelector):
        if shape is Shape.SAMPLES and classified.series_type is SeriesType.CONTINUOUS:
            return raw_input(classified)
        return None
    if isinstance(classified, Pushdown) and classified.contract.emits is shape:
        return classified
    return None


class SyncRule(PushdownRule):
    """A rule whose pushdowns synchronize two inputs: sync nodes, swept by the sync pass.

    The pass pairs the inputs' elements as ``SampleSeries.synchronized`` does and keeps a
    segment for each pair where :meth:`holds`; :meth:`combine` gives the segment's value.
    A node that is not :attr:`finishing` may be an input of another sync node.
    """

    sync = True
    #: The shape of each input, in operand order.
    input_shapes: tuple[Shape, Shape] = (Shape.SAMPLES, Shape.SAMPLES)
    #: The shape of the node's rows.
    emits: Shape = Shape.SAMPLES
    #: Whether the node's rows are finished after the container repartition: then it is the
    #: root of its tree.
    finishing: bool = False
    #: Whether the pass ships each input's rows, for the finishing pass to combine, instead of
    #: the synchronized segments.
    ships_inputs: bool = False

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

    def combine(self, pushdown: Pushdown, left: Column, right: Column) -> Column | None:
        """A segment's value from its *left* and *right* inputs' values; ``None``: no value."""
        return None

    def holds(self, pushdown: Pushdown, left: Column, right: Column) -> Column | None:
        """Whether a segment of the root is kept, from its inputs' values; ``None``: always."""
        return None

    def _inputs(self, node: TimeSeriesExpression, operand: Operand) -> tuple[Pushdown, ...] | None:
        """The node's two inputs (:func:`sync_input`), or ``None``."""
        if type(node) is not TimeSeriesOp or node.kwargs or len(node.args) != 2:
            return None
        if not all(isinstance(arg, TimeSeriesExpression) for arg in node.args):
            return None
        inputs = tuple(
            sync_input(operand(arg), shape)
            for arg, shape in zip(node.args, self.input_shapes, strict=True)
        )
        return None if any(i is None for i in inputs) else inputs

    def _node(self, inputs: tuple[Pushdown, ...], params: tuple = ()) -> Pushdown:
        """The sync node on *inputs*, shipped on the first input's channel."""
        return Pushdown(
            rule=self,
            selector=inputs[0].selector,
            params=params,
            consumed=tuple(s for i in inputs for s in i.consumed),
            sources=inputs,
        )


def _operator(node: TimeSeriesExpression) -> Callable | None:
    """The operator function a builtin *node* applies (e.g. ``operator.and_``), or ``None``."""
    if type(node) is not TimeSeriesOp or node.optype != "builtin" or not callable(node.operation):
        return None
    return node.operation


class WherePushdownRule(SyncRule):
    """Pushes ``x.where(c)`` down to Spark, ``c`` intervals on the same or another channel.

    ``x`` is a continuous physical or aliased selection, scalar maps of one, or a sync node
    computed in the pass (e.g. ``a * b``); ``c`` a comparison with a scalar
    (:class:`~.condition.ConditionPushdownRule`) on such a series, or ``&`` of such
    intervals.  The result is what pandas computes: the samples of ``x`` clipped to the
    merged intervals of ``c``, each with the value of ``x``.  The sync pass computes the
    merged intervals of comparisons as runs of the selected samples, so the result is final in
    the pass.

    It ships at most as many rows as ``x`` has samples plus ``c`` has merged intervals,
    and ``c``'s channels ship nothing for it; where an input's channel is needed raw, the
    every-use policy refuses it (:class:`~..query_optimizer.QueryOptimizer`).  No row rule
    applies: it does not keep the row count.
    """

    name = "where"
    input_shapes = (Shape.SAMPLES, Shape.INTERVALS)

    def match(self, node: TimeSeriesExpression, operand: Operand) -> Pushdown | None:
        if type(node) is not TimeSeriesOp or node.optype != "cls" or node.operation != "where":
            return None
        inputs = self._inputs(node, operand)
        return None if inputs is None else self._node(inputs)

    def combine(self, pushdown: Pushdown, left: Column, right: Column) -> Column:
        return left


class IntervalAndPushdownRule(SyncRule):
    """Pushes ``a & b`` of two intervals down to Spark, e.g. ``(rpm > 3000) & (spd > 0)``.

    Each input is a comparison with a scalar on a continuous physical, aliased or mapped
    selection, or ``&`` of such intervals.  The result is what pandas computes: the pairwise
    intersections of both inputs' merged intervals, in time order, final in the sync pass.
    """

    name = "interval_and"
    input_shapes = (Shape.INTERVALS, Shape.INTERVALS)
    emits = Shape.INTERVALS

    def match(self, node: TimeSeriesExpression, operand: Operand) -> Pushdown | None:
        if _operator(node) is not operator.and_:
            return None
        inputs = self._inputs(node, operand)
        return None if inputs is None else self._node(inputs)


class IntervalOrPushdownRule(SyncRule):
    """Pushes ``a | b`` of two intervals down to Spark, inputs as for ``&``
    (:class:`IntervalAndPushdownRule`).

    The sync pass ships both inputs' merged intervals; the finishing pass merges them as
    pandas does: sorted by start, an interval joins the union's current interval if it starts
    at or before the largest earlier end (NaN ends ignored), so nested intervals stay inside
    the outer one.  A zero-duration last interval at that largest end stays apart.
    """

    name = "interval_or"
    input_shapes = (Shape.INTERVALS, Shape.INTERVALS)
    emits = Shape.INTERVALS
    finishing = True
    ships_inputs = True

    def match(self, node: TimeSeriesExpression, operand: Operand) -> Pushdown | None:
        if _operator(node) is not operator.or_:
            return None
        inputs = self._inputs(node, operand)
        return None if inputs is None else self._node(inputs)

    def finish_columns(self, ctx: RowsContext) -> Mapping[str, Column]:
        reach_before = F.max(nan_to_null(ctx.tend)).over(
            ctx.series.rowsBetween(Window.unboundedPreceding, -1)
        )
        starts = ctx.col("starts")
        trailing_point = ctx.is_last & equal(ctx.tstart, ctx.tend) & equal(reach_before, ctx.tend)
        return {
            "starts": ctx.is_first | ~at_most(ctx.tstart, reach_before) | trailing_point,
            "start": run_start(ctx, starts),
            "ends": run_ends(ctx, starts),
            # The largest end so far, NaN ignored: earlier intervals end before the run starts.
            "reach": F.max(nan_to_null(ctx.tend)).over(ctx.running),
        }

    def finish_keep(self, ctx: RowsContext) -> Column:
        return ctx.col("ends") & ~empty(ctx, _start(ctx), _union_end(ctx))

    def finish_row(self, ctx: RowsContext) -> Column:
        return ctx.element(tstart=_start(ctx), tend=_union_end(ctx), value=F.lit(None))


def _start(ctx: RowsContext) -> Column:
    return ctx.col("start").getField("t")


def _union_end(ctx: RowsContext) -> Column:
    """The end of the union's interval ending at the row: its largest end, NaN if all are.

    A missing start sorts last, so its interval is that row alone.
    """
    start, reach = _start(ctx), ctx.col("reach")
    return (
        F.when(start.isNull() | F.isnan(start), ctx.tend)
        .when(at_most(start, reach), reach)
        .otherwise(F.lit(math.nan))
    )


def _ieee_div(a: Column, b: Column) -> Column:
    """``a / b`` as numpy divides float64, also by zero: infinities and NaN.

    Spark raises on a division by zero (ANSI mode), so zero divisors never reach ``/``: for
    them ``a / b`` is ``a * pow(b, -1)``, as ``pow(-0.0, -1)`` is ``-inf``.
    """
    return F.when(b == 0, a * F.pow(b, F.lit(-1.0))).otherwise(a / F.when(b != 0, b))


class SeriesArithmeticPushdownRule(SyncRule):
    """Pushes ``a op b`` (``+``, ``-``, ``*``, ``/``) of two series down to Spark.

    Each input is a continuous physical or aliased selection, scalar maps of one, or a sync
    node computed in the pass.  The result is what pandas computes: the synchronized
    segments, each with ``op`` of both inputs' values (numpy's division, also by zero).
    """

    name = "series_arithmetic"

    def match(self, node: TimeSeriesExpression, operand: Operand) -> Pushdown | None:
        op = _ARITHMETIC_NAMES.get(_operator(node))
        if op is None:
            return None
        inputs = self._inputs(node, operand)
        return None if inputs is None else self._node(inputs, (("op", op),))

    def combine(self, pushdown: Pushdown, left: Column, right: Column) -> Column:
        op = dict(pushdown.params)["op"]
        if op == "div":
            return _ieee_div(left, right)
        return _ARITHMETIC[op](left, right)


_COMPARISON_NAMES = {fn: name for name, fn in COMPARISONS.items()}


class SeriesComparisonPushdownRule(SyncRule):
    """Pushes ``a cmp b`` (``>``, ``>=``, ``<``, ``<=``, ``==``, ``!=``) of two series down to
    Spark, inputs as for :class:`SeriesArithmeticPushdownRule`.

    The result is what pandas computes: the synchronized segments where the comparison holds
    as numpy compares (NaN and null satisfy only ``!=``), merged by the finishing pass as
    ``merge_overlaps`` merges them.
    """

    name = "series_comparison"
    emits = Shape.INTERVALS
    finishing = True

    def match(self, node: TimeSeriesExpression, operand: Operand) -> Pushdown | None:
        op = _COMPARISON_NAMES.get(_operator(node))
        if op is None:
            return None
        inputs = self._inputs(node, operand)
        return None if inputs is None else self._node(inputs, (("op", op),))

    def holds(self, pushdown: Pushdown, left: Column, right: Column) -> Column:
        missing = left.isNull() | F.isnan(left) | right.isNull() | F.isnan(right)
        return compared(dict(pushdown.params)["op"], left, right, missing)

    def finish_columns(self, ctx: RowsContext) -> Mapping[str, Column]:
        return merge_columns(ctx)

    def finish_keep(self, ctx: RowsContext) -> Column:
        return run_keep(ctx)

    def finish_row(self, ctx: RowsContext) -> Column:
        return run_row(ctx)
