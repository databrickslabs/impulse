"""Building blocks of Spark pushdown rules."""

from __future__ import annotations

import abc
import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, ClassVar

import numpy as np
import pyspark.sql.functions as F
import pyspark.sql.types as T
from pyspark.sql import Column

from impulse_query_engine.analyze.metadata.time_series_expression import (
    TimeSeriesExpression,
    TimeSeriesSelector,
)
from impulse_query_engine.model.series.sample_series import SampleSeries

if TYPE_CHECKING:
    from impulse_query_engine.analyze.query.solvers.default_solver import TimeSeriesCache

    from .plan import PushedNode
    from impulse_query_engine.analyze.query.solvers.solver_config import SolverConfig

    from .context import RowsContext, RunBreak, Sample, SeriesContext, StepContext

#: Column tagging each channel-data row with the series variant it belongs to.
VARIANT_COL = "__impulse_variant"
#: Column listing the variant ids a matched channel ships, one row per channel.
VARIANTS_COL = "__impulse_variants"
#: Variant id of the unmodified (raw) channel data.
RAW_VARIANT = 0
#: Variant id of the presence rows: one row per channel shipping a variant of a rule
#: that may emit nothing (:attr:`PushdownRule.may_emit_nothing`), so that its container
#: still reaches the UDF.  No node reads these rows.
PRESENCE_VARIANT = -1
#: Optional column of the variants frame: the channel's unit-conversion factor.
FACTOR_COL = "__impulse_factor"

#: Spark types of time columns the rules compute on: integral times convert to double
#: exactly as numpy converts them.
TIME_TYPES = (T.ByteType, T.ShortType, T.IntegerType, T.LongType, T.DoubleType)
#: Spark types of value columns the rules compute on, as double like ``SampleSeries``.
VALUE_TYPES = (
    T.ByteType,
    T.ShortType,
    T.IntegerType,
    T.LongType,
    T.FloatType,
    T.DoubleType,
)

_NAME = re.compile(r"[a-z][a-z0-9]*(_[a-z0-9]+)*")


#: Scalar types numpy compares with float64 values as their float64 value, like Spark: Python
#: and numpy integers and floats up to double precision.  Not ``Fraction`` (compared exactly)
#: or ``numpy.longdouble`` (compared in extended precision).
_SCALAR_TYPES = (int, float, np.integer, np.float16, np.float32, np.float64)


def real_scalar(value: Any) -> float | None:
    """*value* as the float numpy computes with, or ``None`` unless Spark can use it as is.

    Accepts integers and floats (Python or numpy, up to double precision); booleans are not
    numbers here.
    """
    if isinstance(value, bool) or not isinstance(value, _SCALAR_TYPES):
        return None
    try:
        return float(value)
    except OverflowError:
        return None


def check_name(kind: str, name: str) -> str:
    """Return *name* if it is a valid rule, rule column or run name, else raise.

    Names are lowercase letters, digits and single underscores, starting with a
    letter.  Pipeline columns join them with ``__``, which a name never contains,
    so names of different rules cannot collide.
    """
    if not isinstance(name, str) or not _NAME.fullmatch(name):
        raise ValueError(
            f"{kind} name {name!r} must consist of lowercase letters, digits and single "
            "underscores, starting with a letter"
        )
    return name


@dataclass(frozen=True)
class PushdownContext:
    """Plan-time facts about the channel data a pushdown would run on.

    Parameters
    ----------
    tstart_type, tend_type : pyspark.sql.types.DataType
        Spark types of the channel-data ``tstart`` / ``tend`` columns.
    value_type : pyspark.sql.types.DataType, optional
        Spark type of the channel-data value column; defaults to double.
    """

    tstart_type: T.DataType
    tend_type: T.DataType
    value_type: T.DataType = T.DoubleType()

    @staticmethod
    def from_schema(schema: T.StructType, config: SolverConfig) -> PushdownContext:
        """Build the context from the column-mapped channel-data schema."""
        return PushdownContext(
            tstart_type=schema[config.tstart_col].dataType,
            tend_type=schema[config.tend_col].dataType,
            value_type=schema[config.value_col].dataType,
        )

    @property
    def numeric_times(self) -> bool:
        """Whether both time columns have a type of :data:`TIME_TYPES`."""
        return all(isinstance(t, TIME_TYPES) for t in (self.tstart_type, self.tend_type))


@dataclass(frozen=True, eq=False)
class Pushdown:
    """A subtree that a :class:`PushdownRule` computes natively in Spark.

    Expression nodes overload ``==``, so pushdowns compare by identity; use
    :attr:`variant_key` to identify equivalent pushdowns.

    A pushdown reads the samples of its channel, possibly absorbing pushed
    operands into that pass, or computes on the results of other pushdowns, its
    sources (:attr:`sources`).  The pipeline computes chains (:attr:`chain`): a
    producer reading the samples, and above it links with a row-local step
    (:meth:`PushdownRule.step_keep`, :meth:`PushdownRule.step_row`).

    Parameters
    ----------
    rule : PushdownRule
        The rule that matched the subtree.
    selector : TimeSeriesSelector
        The physical channel selector the subtree reads.
    params : tuple of (str, Any)
        Canonical, hashable operation parameters (e.g. ``(("sample_rate", 1e6),)``).
    consumed : tuple of TimeSeriesSelector
        Every selector occurrence inside the subtree (its ``get_selectors()``).
    sources : tuple of Pushdown
        The pushdowns whose results this one computes on; empty when it reads the
        channel's samples.  *selector* is the channel whose rows ship the result.
    """

    rule: PushdownRule
    selector: TimeSeriesSelector
    params: tuple[tuple[str, Any], ...]
    consumed: tuple[TimeSeriesSelector, ...]
    sources: tuple[Pushdown, ...] = ()

    @property
    def variant_key(self) -> tuple:
        """Identity of the derived series, independent of the input channel."""
        key = (self.rule.name, self.params)
        if not self.sources:
            return key
        return (*key, tuple(source.variant_key for source in self.sources))

    def describe(self) -> str:
        """Human-readable ``rule(param=value, ...)`` label."""
        params = ", ".join(f"{k}={v}" for k, v in self.params)
        label = f"{self.rule.name}({params})"
        if not self.sources:
            return label
        if len(self.sources) == 1:
            return f"{label} on {self.sources[0].describe()}"
        return f"{label} on ({', '.join(source.describe() for source in self.sources)})"

    @property
    def chain(self) -> tuple[Pushdown, ...] | None:
        """The links from the producer up to this pushdown, or ``None`` unless a chain.

        A chain's links have at most one source each; its first link, the
        producer, has none and reads the channel's samples.
        """
        links = [self]
        while links[-1].sources:
            if len(links[-1].sources) > 1:
                return None
            links.append(links[-1].sources[0])
        return tuple(reversed(links))


#: Classification of an operand of the node a rule matches: the selector of a
#: channel, the :class:`Pushdown` computing the operand, or ``None`` when the
#: operand is evaluated in pandas or is not an expression.
Operand = Callable[[Any], "TimeSeriesSelector | Pushdown | None"]


@dataclass(frozen=True, eq=False)
class SeriesInput:
    """How a rule reads a series operand: the channel itself, or a pushdown's rows.

    Attributes
    ----------
    selector : TimeSeriesSelector
        The channel whose rows the rule's result ships on.
    consumed : tuple of TimeSeriesSelector
        The selector occurrences the operand covers, for the rule's ``consumed``.
    sources : tuple of Pushdown
        The pushdown the rule computes on (a chain's source), or empty for the channel.
    """

    selector: TimeSeriesSelector
    consumed: tuple[TimeSeriesSelector, ...]
    sources: tuple[Pushdown, ...]


def series_input(classified: TimeSeriesSelector | Pushdown | None) -> SeriesInput | None:
    """The series an operand classified as *classified* gives a rule, or ``None``.

    A channel is read as its samples; a pushdown whose derived rows are its result's
    samples (:meth:`PushdownRule.emits_result_rows`) is read as the source of a chain.
    Other operands are not series a rule can compute on in Spark.
    """
    if isinstance(classified, TimeSeriesSelector):
        return SeriesInput(classified, (classified,), ())
    if isinstance(classified, Pushdown) and classified.rule.emits_result_rows(classified):
        return SeriesInput(classified.selector, classified.consumed, (classified,))
    return None


class PushdownRule(abc.ABC):
    """Recognizes a subtree and computes it in Spark ahead of the pandas UDF.

    Planning and decoding run in Python: :meth:`match` recognizes a node on the
    driver from its operands' classification; :meth:`decode` builds, in the UDF,
    the object the subtree evaluates to from its variant's derived rows.  The
    result must equal evaluating the subtree in pandas on the same channel data.
    Only built-in rules can be decoded in the UDF (:func:`~.query_optimizer.builtin_rules`).

    The Spark side is a set of hooks returning columns, evaluated by the shared
    pushdown pipeline (:mod:`.pipeline`) for the samples of the rule's variants,
    one series (channel and variant) at a time, with a :class:`SeriesContext`:

    1. :meth:`row_columns` per sample;
    2. :meth:`keep` selects the samples that go on;
    3. :meth:`kept_columns` per kept sample;
    4. :meth:`emit` the derived rows of a kept sample.

    A rule that sets :attr:`finishes` also gets a second pass over its derived
    rows, all of a series in order, once they are grouped by container
    (:func:`~.pipeline.finish_rows`, with a :class:`RowsContext`):

    5. :meth:`finish_columns` per derived row;
    6. :meth:`finish_keep` selects the rows that are shipped;
    7. :meth:`finish_row` the shipped row.

    A rule with a row-local step (:meth:`has_step`: :meth:`step_keep` and
    :meth:`step_row`, each seeing one row) can also compute on the derived rows of
    another pushdown (its source), in the source's pass: e.g. a comparison of a
    resampled channel.  A finishing rule whose ordered hooks only see the chunk
    (:attr:`chunk_local`) then also runs them on the stepped rows, chunk by chunk,
    so that fewer rows reach its finishing pass.

    Rules never handle DataFrames, so every rule shares the pipeline's reads and
    shuffles.  Derived rows have the channel-data shape
    ``(container_id, channel_id, variant, tstart, tend, value)``.
    """

    #: Unique rule name, part of every :attr:`Pushdown.variant_key`; lowercase
    #: letters, digits and single underscores (see :func:`check_name`).
    name: ClassVar[str]
    #: Whether the rule needs its series in order (neighbours, runs, series
    #: facts).  Per-sample rules set ``False`` and skip the series scan.
    ordered: ClassVar[bool] = True
    #: Whether a series may emit no derived rows although it has samples (e.g. a
    #: comparison that never holds).  The pipeline then ships a presence row per
    #: channel (:data:`PRESENCE_VARIANT`), so the container still reaches the UDF.
    #: Only ordered rules may set it (checked by :class:`~.query_optimizer.QueryOptimizer`).
    may_emit_nothing: ClassVar[bool] = False
    #: Whether the rule has the finishing pass (:meth:`finish_columns`,
    #: :meth:`finish_keep`, :meth:`finish_row`).  Only ordered rules can finish (checked
    #: by :class:`~.query_optimizer.QueryOptimizer`).
    finishes: ClassVar[bool] = False
    #: Whether the rule's ordered hooks only see the sample's chunk: the in-chunk
    #: window, :attr:`~.context.SeriesContext.first_in_chunk`, and the neighbours of
    #: samples inside their chunk.  As the last link of a chain, the rule then also
    #: runs them chunk by chunk on the rows its step leaves, which must be
    #: rows its finishing pass completes to the same result: they ship fewer rows.
    #: The result must not depend on where chunk edges fall, and the source must
    #: emit its rows in series order (resample does): each chunk then holds
    #: consecutive rows.  Only finishing rules can set it (checked by
    #: the :class:`~.query_optimizer.QueryOptimizer`).
    chunk_local: ClassVar[bool] = False

    @abc.abstractmethod
    def match(self, node: TimeSeriesExpression, operand: Operand) -> Pushdown | None:
        """Return the pushdown for *node*, or ``None`` if the rule does not apply.

        Nodes are classified bottom-up: *operand* returns the classification of
        any operand of *node*.  A pushdown reading the channel's samples sets no
        ``sources``; when it absorbs a pushed operand into that pass, its
        ``consumed`` includes the operand's and :meth:`supports` covers both.  A
        pushdown computing on a pushed operand's result lists it in ``sources``;
        the pipeline computes it when the rule has a step (:meth:`has_step`; a
        chain, see the pushdown's :attr:`Pushdown.chain`).  Every link's :meth:`supports`
        must hold.

        Purely syntactic and driver-only: checks of the channel data belong in
        :meth:`supports`.
        """

    def supports(self, pushdown: Pushdown, context: PushdownContext) -> bool:
        """Whether *pushdown* can run on channel data described by *context*."""
        return True

    def result_type(self, pushdown: Pushdown) -> type:
        """Core-model class :meth:`decode` returns for *pushdown*."""
        return SampleSeries

    def needs_factor(self, pushdown: Pushdown) -> bool:
        """Whether *pushdown* computes on unit-converted values in Spark.

        The pipeline then provides the channel's conversion factor, and
        :attr:`SeriesContext.converted_value` applies it like the UDF's cache does.
        Rules returning ``False`` see raw values; their :meth:`decode` converts.
        """
        return False

    def runs(self) -> Mapping[str, RunBreak]:
        """Run definitions beyond the built-in continuous blocks, by name.

        Each maps ``(prev, cur)`` samples to whether ``cur`` starts a new run;
        :meth:`SeriesContext.run` then describes the sample's run.  Names follow
        :func:`check_name` and only need to be unique within the rule.
        """
        return {}

    def row_columns(self, ctx: SeriesContext) -> Mapping[str, Column]:
        """Columns computed for every sample, in order; refer to them via ``ctx.col``.

        Column names follow :func:`check_name` and only need to be unique within
        the rule.
        """
        return {}

    def keep(self, ctx: SeriesContext) -> Column:
        """Whether a sample can emit rows; the others are dropped early."""
        return F.lit(True)

    def kept_columns(self, ctx: SeriesContext) -> Mapping[str, Column]:
        """Columns computed for the kept samples, in order (``ctx.block_end`` available)."""
        return {}

    def finish_columns(self, ctx: RowsContext) -> Mapping[str, Column]:
        """Columns computed for every derived row in the finishing pass, in order."""
        return {}

    def finish_keep(self, ctx: RowsContext) -> Column:
        """Whether a derived row is shipped after the finishing pass."""
        return F.lit(True)

    def finish_row(self, ctx: RowsContext) -> Column:
        """The shipped row: one :data:`~.context.ELEMENT_TYPE` struct.

        Times left out keep the row's own ``tstart`` / ``tend``; the value is the
        element's.
        """
        return ctx.element(value=ctx.value)

    def has_step(self, pushdown: Pushdown) -> bool:
        """Whether *pushdown* can run as a row-local step on its source's rows.

        The step is :meth:`step_keep`, then :meth:`step_row` on the rows it keeps.
        It is unary and row-local: it sees one derived row of one series at a time,
        never other rows or channels.  The pipeline applies the steps of a chain
        (:attr:`Pushdown.chain`) to the rows its producer emits, in the same pass; a
        finishing link (the outermost only) then finishes the stepped rows.
        """
        return False

    def emits_in_order(self, pushdown: Pushdown) -> bool:
        """Whether *pushdown*'s rows keep the series order, chunk by chunk.

        As a producer: the rows its samples emit follow each other in series order,
        and the rows of a chunk precede those of the next.  As a step: it keeps the
        order of the rows it is given.  A chunk-local last link
        (:attr:`chunk_local`) needs every link below it to keep the order, as it
        joins the rows of each chunk.  Default ``False``.
        """
        return False

    def step_keep(self, pushdown: Pushdown, row: Sample, ctx: StepContext) -> Column:
        """Whether the step of *pushdown* keeps a derived *row* of its source.

        Parameters
        ----------
        pushdown : Pushdown
            A pushdown for which :meth:`has_step` holds.
        row : Sample
            The row's times and value as double.  The value is as the producer emits
            it, before the alias conversion, which :meth:`StepContext.converted`
            applies.
        ctx : StepContext
            The conversion factor of the row's channel.
        """
        return F.lit(True)

    def step_row(self, pushdown: Pushdown, row: Sample, ctx: StepContext) -> Column:
        """The row the step of *pushdown* makes of a kept *row* of its source.

        Parameters are those of :meth:`step_keep`.

        Returns
        -------
        Column
            One :data:`~.context.ELEMENT_TYPE` struct built with
            :meth:`StepContext.element`.  Times left out keep the row's own; the value
            is the element's.
        """
        return ctx.element(value=row.value)

    @abc.abstractmethod
    def emit(self, ctx: SeriesContext) -> Column:
        """The derived rows of a kept sample.

        Returns
        -------
        Column
            An array of :data:`~.context.ELEMENT_TYPE` structs built with
            :meth:`SeriesContext.element`; empty or null emits nothing.  Times
            left out keep the sample's own ``tstart`` / ``tend``.
        """

    @abc.abstractmethod
    def decode(self, pushed: PushedNode, cache: TimeSeriesCache) -> Any:
        """Build a pushed-down node's result in the UDF from its variant's derived rows.

        ``selector.build(cache, variant=pushed.variant)`` loads them like raw rows.  Only
        called when each selector's channel has derived rows in the container; otherwise
        the node is evaluated normally.
        """

    @abc.abstractmethod
    def emits_result_rows(self, pushdown: Pushdown) -> bool:
        """Whether *pushdown*'s derived rows are its result's samples as they are.

        ``True`` only if :meth:`decode` returns them unchanged as a :class:`SampleSeries`
        (apart from the alias conversion factor).  Calculated channels that are such a
        pushdown as a whole are then emitted from Spark, without :meth:`decode`.
        """

    def has_native_value(self, pushdown: Pushdown) -> bool:
        """Whether :meth:`native_value` can produce *pushdown*'s ``solve()`` result in Spark.

        A solve whose every selection is such a pushdown as a whole runs without
        the pandas UDF.
        """
        return False

    def native_value(self, pushdown: Pushdown, rows: Column) -> Column:
        """*pushdown*'s ``solve()`` result for one container, built in Spark.

        Parameters
        ----------
        pushdown : Pushdown
            A pushdown for which :meth:`has_native_value` holds.
        rows : Column
            The series' shipped rows: an array of :data:`~.context.ELEMENT_TYPE`
            structs in series order; empty when the container has none.

        Returns
        -------
        Column
            The value the UDF would emit for the selection, NaN encoded as the UDF's
            Arrow output encodes it.
        """
        raise NotImplementedError(f"{self.name}: no native solve() value")
