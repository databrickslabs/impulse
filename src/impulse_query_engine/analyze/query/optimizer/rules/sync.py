"""Pushdown rules synchronizing two inputs, computed by the sync pass (:mod:`..sync`)."""

from __future__ import annotations

import pyspark.sql.functions as F
from pyspark.sql import Column

from impulse_query_engine.analyze.metadata.time_series_expression import (
    SeriesType,
    TimeSeriesExpression,
    TimeSeriesOp,
    TimeSeriesSelector,
)

from ..context import SeriesContext
from ..contract import LinkContract, Phase, Shape
from ..pushdown import Operand, Pushdown, PushdownContext, PushdownRule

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
    segment for each pair; :meth:`combine` gives the segment's value.
    """

    sync = True
    #: The shape of each input, in operand order.
    input_shapes: tuple[Shape, Shape] = (Shape.SAMPLES, Shape.SAMPLES)
    #: The shape of the node's rows.
    emits: Shape = Shape.SAMPLES

    def contract(self, pushdown: Pushdown) -> LinkContract:
        return LinkContract(
            (Phase.SYNC,),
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

    def _node(self, inputs: tuple[Pushdown, ...]) -> Pushdown:
        """The sync node on *inputs*, shipped on the first input's channel."""
        return Pushdown(
            rule=self,
            selector=inputs[0].selector,
            params=(),
            consumed=tuple(s for i in inputs for s in i.consumed),
            sources=inputs,
        )


class WherePushdownRule(SyncRule):
    """Pushes ``x.where(c)`` down to Spark, ``c`` a condition on the same or another channel.

    ``x`` is a continuous physical or aliased selection, or scalar maps of one; ``c`` a
    comparison with a scalar (:class:`~.condition.ConditionPushdownRule`) on such a series.
    The result is what pandas computes: the samples of ``x`` clipped to the merged intervals
    of ``c``, each with the value of ``x``.  The sync pass computes the merged intervals as
    runs of the selected samples, so the result is final in the pass.

    It ships at most as many rows as ``x`` has samples plus ``c`` has merged intervals,
    and ``c``'s channel ships nothing for it; where ``x`` or ``c`` is needed raw, the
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
