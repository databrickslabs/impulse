"""Building blocks of Spark pushdown rules."""

from __future__ import annotations

import abc
import math
import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from functools import cached_property
from typing import TYPE_CHECKING, Any, ClassVar

import numpy as np
import pyspark.sql.functions as F
import pyspark.sql.types as T
from pyspark.sql import Column

from impulse_query_engine.analyze.metadata.time_series_expression import (
    TimeSeriesExpression,
    TimeSeriesOp,
    TimeSeriesSelector,
)

from .contract import LinkContract, Phase, Shape

if TYPE_CHECKING:
    from impulse_query_engine.analyze.query.solvers.solver_config import SolverConfig

    from .context import RowsContext, RunBreak, Sample, SeriesContext, StepContext

#: Column tagging each channel-data row with the series variant it belongs to.
VARIANT_COL = "__impulse_variant"
#: Column listing the variant ids a matched channel ships, one row per channel.
VARIANTS_COL = "__impulse_variants"
#: Variant id of the unmodified (raw) channel data.
RAW_VARIANT = 0
#: Variant id of the presence rows: one row per channel shipping a variant that may emit
#: nothing (:attr:`~.contract.LinkContract.may_emit_nothing`), so that its container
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


def series_and_scalar(
    node: TimeSeriesExpression, op_names: Mapping[Callable, str]
) -> tuple[TimeSeriesExpression, str, float, bool] | None:
    """``(series, op, scalar, scalar_first)`` if *node* applies an operation of *op_names*
    (operator function to name) to one series and a real scalar (:func:`real_scalar`).

    NaN scalars are one NaN object, so equal operations have equal variant keys.
    """
    if (
        type(node) is not TimeSeriesOp
        or node.optype != "builtin"
        or node.kwargs
        or len(node.args) != 2
        or not callable(node.operation)
    ):
        return None
    op = op_names.get(node.operation)
    if op is None:
        return None
    first, second = node.args
    if isinstance(first, TimeSeriesExpression) and not isinstance(second, TimeSeriesExpression):
        series, other, scalar_first = first, second, False
    elif isinstance(second, TimeSeriesExpression) and not isinstance(first, TimeSeriesExpression):
        series, other, scalar_first = second, first, True
    else:
        return None
    scalar = real_scalar(other)
    if scalar is None:
        return None
    return series, op, math.nan if math.isnan(scalar) else scalar, scalar_first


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

    @property
    def numeric(self) -> bool:
        """Whether the times and the value have types rules compute on (:data:`VALUE_TYPES`)."""
        return self.numeric_times and isinstance(self.value_type, VALUE_TYPES)


@dataclass(frozen=True, eq=False)
class Pushdown:
    """A subtree that a :class:`PushdownRule` computes natively in Spark.

    Expression nodes overload ``==``, so pushdowns compare by identity; use
    :attr:`variant_key` to identify equivalent pushdowns.

    A pushdown reads the samples of its channel, possibly absorbing pushed
    operands into that pass, or computes on the results of other pushdowns, its
    sources (:attr:`sources`).  The pipeline computes chains (:attr:`chain`): a
    producer reading the samples, and above it links computing on its rows.  Each link
    declares its phases and shapes (:attr:`contract`).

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

    @cached_property
    def contract(self) -> LinkContract:
        """What the pushdown declares as a link (:meth:`PushdownRule.contract`)."""
        return self.rule.contract(self)

    @cached_property
    def sync_base(self) -> Pushdown | None:
        """The sync node its links build on, or ``None``: the first link, down single sources,
        whose rule synchronizes several inputs (:attr:`PushdownRule.sync`)."""
        link = self
        while not link.rule.sync:
            if len(link.sources) != 1:
                return None
            link = link.sources[0]
        return link

    @cached_property
    def links(self) -> tuple[Pushdown, ...] | None:
        """:attr:`chain`, or the sync node (:attr:`sync_base`) and the links above it."""
        chain = self.chain
        if chain is not None:
            return chain
        base = self.sync_base
        if base is None:
            return None
        links = [self]
        while links[-1] is not base:
            links.append(links[-1].sources[0])
        return tuple(reversed(links))

    @property
    def finishes(self) -> bool:
        """Whether the pushdown's rows need the finishing pass: a link has a ``CONTAINER`` phase."""
        head = self.pass_head
        return Phase.CONTAINER in (self if head is None else head).contract.phases

    @cached_property
    def pass_chain(self) -> tuple[Pushdown, ...] | None:
        """The links of :attr:`links` a pass computes, or ``None`` unless a chain or sync chain.

        Up to the first link with a ``CONTAINER`` phase, the :attr:`pass_head`; all links
        when none has one.  The links above it (:attr:`tail`) compute on its finished rows.
        """
        chain = self.links
        if chain is None:
            return None
        for i, link in enumerate(chain):
            if Phase.CONTAINER in link.contract.phases:
                return chain[: i + 1]
        return chain

    @property
    def pass_head(self) -> Pushdown | None:
        """The last link the pass computes: its rows are what the pass ships for the variant."""
        links = self.pass_chain
        return None if links is None else links[-1]

    @property
    def tail(self) -> tuple[Pushdown, ...]:
        """The links above the :attr:`pass_head`, computed in the finishing pass."""
        chain, links = self.links, self.pass_chain
        return () if chain is None else chain[len(links) :]

    @cached_property
    def on_converted_values(self) -> bool:
        """Whether it computes on converted values: its contract says so, its selector is aliased.

        A sync node never does: its inputs carry converted values.
        """
        return not self.rule.sync and self.contract.converted and bool(self.selector.uses_alias)

    @cached_property
    def values_converted(self) -> bool:
        """Whether its rows carry unit-converted values: it or a link below it converts.

        A sync node's always do: the sync pass converts the values of aliased inputs.
        """
        if self.rule.sync:
            return True
        return self.on_converted_values or any(s.values_converted for s in self.sources)

    @cached_property
    def converts(self) -> bool:
        """Whether this link applies the conversion factor: no link below it converts."""
        return self.on_converted_values and not any(s.values_converted for s in self.sources)

    @cached_property
    def row_source(self) -> Pushdown | None:
        """The link whose rows it ships, the topmost one not keeping the row count; ``None``
        when every link keeps it: as many rows as the raw channel."""
        for link in reversed(self.links or (self,)):
            if not link.contract.keeps_row_count:
                return link
        return None

    @property
    def variant_key(self) -> tuple:
        """Identity of the derived series, independent of the input channel.

        A link that converts its values is a series of its own: its key says so.  A sync
        node's key holds its inputs' selector ids: its rows depend on several channels.
        """
        key = (self.rule.name, self.params)
        if self.on_converted_values:
            key = (*key, "converted")
        if not self.sources:
            return key
        key = (*key, tuple(source.variant_key for source in self.sources))
        if self.rule.sync:
            # Its rows depend on every input's channel, not only the one they ship on.
            key = (*key, tuple(source.selector.selector_id for source in self.sources))
        return key

    @property
    def template(self) -> tuple:
        """What the hooks build their expressions from: the key without the data parameters.

        Pushdowns with the same template differ only in their data parameters
        (:meth:`PushdownRule.data_params`), theirs or their sources', so one expression
        serves them all.
        """
        data = self.rule.data_params(self)
        structure = tuple((name, value) for name, value in self.params if name not in data)
        key = (self.rule.name, tuple(sorted(data)), structure)
        # Like the variant key: a link that converts its values builds other expressions.
        if self.on_converted_values:
            key = (*key, "converted")
        if not self.sources:
            return key
        return (*key, tuple(source.template for source in self.sources))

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

    A channel is read as its samples; a pushdown emitting samples
    (:attr:`~.contract.LinkContract.emits`) is read as the source of a chain.  Other
    operands are not series a rule can compute on in Spark.
    """
    if isinstance(classified, TimeSeriesSelector):
        return SeriesInput(classified, (classified,), ())
    if isinstance(classified, Pushdown) and classified.contract.emits is Shape.SAMPLES:
        return SeriesInput(classified.selector, classified.consumed, (classified,))
    return None


def intervals_input(classified: TimeSeriesSelector | Pushdown | None) -> SeriesInput | None:
    """The intervals an operand classified as *classified* gives a rule, or ``None``.

    A pushdown emitting intervals (e.g. a comparison) is read as the source of a chain;
    other operands are not intervals a rule can compute on in Spark.
    """
    if isinstance(classified, Pushdown) and classified.contract.emits is Shape.INTERVALS:
        return SeriesInput(classified.selector, classified.consumed, (classified,))
    return None


class PushdownRule(abc.ABC):
    """Recognizes a subtree and computes it in Spark ahead of the pandas UDF.

    :meth:`match` recognizes a node on the driver from its operands' classification.
    The result must equal evaluating the subtree in pandas on the same channel data.

    Each pushdown declares its contract (:meth:`contract`): the phases it runs in, the
    shapes of the rows it reads and emits, and whether it keeps their order.  The
    shared pushdown pipeline (:mod:`.pipeline`) runs one hook family of the rule per
    phase (:class:`~.contract.Phase`); every hook returns columns:

    * ``CHANNEL``, and ``ROW`` of a chain's first link: the sample hooks, for the
      samples of one series (channel and producer) at a time, with a
      :class:`SeriesContext`: :meth:`row_columns` per sample, :meth:`keep` selects the
      samples that go on, :meth:`kept_columns` per kept sample, :meth:`emit` the derived
      rows of a kept sample.  ``CHANNEL`` sees the series in order, ``ROW`` one sample.
    * ``ROW`` on a source: the step, :meth:`step_keep` and :meth:`step_row`, each seeing
      one derived row of the source, in the source's pass (e.g. a comparison of a
      resampled channel), or, above a link with a ``CONTAINER`` phase, one finished row
      of it in the finishing pass (e.g. ``(rpm > 4000).filter(1e6)``).
    * ``CHUNK``: the sample hooks once more, on the stepped rows of each chunk in series
      order; they may only see the sample's chunk (the in-chunk window,
      :attr:`~.context.SeriesContext.first_in_chunk`, the neighbours inside the
      chunk), and the result must not depend on where chunk edges fall.  The rows they
      leave must be rows the ``CONTAINER`` phase completes to the same result.
    * ``CONTAINER``: the finishing hooks, over all derived rows of a series in order,
      once they are grouped by container (:func:`~.pipeline.finish_rows`, with a
      :class:`RowsContext`): :meth:`finish_columns` per derived row, :meth:`finish_keep`
      selects the rows that are shipped, :meth:`finish_row` the shipped row.  Links
      above the first such link of a chain see its finished rows, one ``CONTAINER``
      phase after the other (e.g. ``(rpm > 4000).debounce(1e6).merge_intervals(2e6)``).

    How the result leaves Spark depends only on the shape the pushdown emits
    (:mod:`.codecs`), so any rule's result can be decoded in the UDF.

    Rules never handle DataFrames, so every rule shares the pipeline's reads and
    shuffles.  Derived rows have the channel-data shape
    ``(container_id, channel_id, variant, tstart, tend, value)``.
    """

    #: Unique rule name, part of every :attr:`Pushdown.variant_key`; lowercase
    #: letters, digits and single underscores (see :func:`check_name`).
    name: ClassVar[str]
    #: Whether its pushdowns synchronize several inputs, computed by the sync pass (:mod:`.sync`).
    sync: ClassVar[bool] = False

    @abc.abstractmethod
    def match(self, node: TimeSeriesExpression, operand: Operand) -> Pushdown | None:
        """Return the pushdown for *node*, or ``None`` if the rule does not apply.

        Nodes are classified bottom-up: *operand* returns the classification of
        any operand of *node*.  A pushdown reading the channel's samples sets no
        ``sources``; when it absorbs a pushed operand into that pass, its
        ``consumed`` includes the operand's and :meth:`supports` covers both.  A
        pushdown computing on a pushed operand's result lists it in ``sources``;
        the pipeline computes it when it runs the phases of the chain's links
        (:attr:`Pushdown.chain`, :meth:`contract`).  Every link's :meth:`supports`
        must hold.

        Purely syntactic and driver-only: checks of the channel data belong in
        :meth:`supports`.
        """

    @abc.abstractmethod
    def contract(self, pushdown: Pushdown) -> LinkContract:
        """The phases *pushdown* runs in, the shapes it reads and emits, and its row order."""

    def supports(self, pushdown: Pushdown, context: PushdownContext) -> bool:
        """Whether *pushdown* can run on channel data described by *context*."""
        return True

    def data_params(self, pushdown: Pushdown) -> frozenset[str]:
        """Parameters of *pushdown* that its hooks may receive as columns of the row's value.

        The pipeline builds each hook once per template (:attr:`Pushdown.template`) instead of
        once per variant, so the generated code does not grow with the solve.  Where the
        variants of a template differ in these parameters, the hooks see them in
        ``pushdown.params``, or a source's ``params``, as columns that look the value up by
        the row's variant.  Hooks must use them as Spark values (``F.lit`` takes a column
        too), never as Python values.
        """
        return frozenset()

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

    def step_keep(self, pushdown: Pushdown, row: Sample, ctx: StepContext) -> Column:
        """Whether the step of *pushdown* keeps a derived *row* of its source.

        Parameters
        ----------
        pushdown : Pushdown
            A pushdown with a ``ROW`` phase on a source.
        row : Sample
            The row's times and value as double.  The value is as the source emits
            it; :meth:`StepContext.converted` converts it where this link converts
            (:attr:`Pushdown.converts`).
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
