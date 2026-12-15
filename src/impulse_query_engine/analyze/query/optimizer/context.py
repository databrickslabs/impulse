"""What a pushdown rule sees of the samples it computes on.

A rule never handles DataFrames.  The pipeline (:mod:`.pipeline`) evaluates the
rule's hooks with a :class:`SeriesContext`, whose properties are Spark columns
describing the current sample of one of the rule's series: its times and value,
its neighbours, the run (e.g. continuous block) it belongs to, and facts about
the whole series.  Columns returned by a hook become part of the shared pass
over the channel data.
"""

from __future__ import annotations

import dataclasses
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import pyspark.sql.functions as F
import pyspark.sql.types as T
from pyspark.sql import Column, Window, WindowSpec

from .pushdown import FACTOR_COL, VARIANT_COL

if TYPE_CHECKING:
    from .pushdown import Pushdown, PushdownRule

#: Element type of the arrays returned by :meth:`PushdownRule.emit`.
ELEMENT_TYPE = T.StructType(
    [
        T.StructField("tstart", T.DoubleType()),
        T.StructField("tend", T.DoubleType()),
        T.StructField("value", T.DoubleType()),
    ]
)

#: Name of the built-in run of continuous samples.
BLOCK = "block"

# Columns the pipeline provides, shared by all rules.
TS, TE = "_pd_ts", "_pd_te"
CHUNK = "_pd_chunk"
FIRST_IN_CHUNK, LAST_IN_CHUNK = "_pd_first_in_chunk", "_pd_last_in_chunk"
PREV_TS, PREV_TE, PREV_VALUE = "_pd_prev_ts", "_pd_prev_te", "_pd_prev_value"
NEXT_TS, NEXT_TE, NEXT_VALUE = "_pd_next_ts", "_pd_next_te", "_pd_next_value"
COUNT = "_pd_n"
LAST = "_pd_last"
BLOCK_END = "_pd_block_end"


def nan_to_null(col: Column) -> Column:
    """*col* with NaN as null, as ``numpy.nanmin`` / ``nanmax`` skip it and Arrow encodes it."""
    return F.when(~F.isnan(col), col)


def converted(value: Column, factor: Column, applies: Column) -> Column:
    """*value* times the unit-conversion *factor* where *applies*, as the UDF's cache converts.

    Like ``TimeSeriesCache.to_sample_series``: a null or NaN factor leaves the value as it is.
    """
    applies = applies & factor.isNotNull() & ~F.isnan(factor)
    return F.when(applies, value * factor).otherwise(value)


def element(
    tstart: Column | None = None, tend: Column | None = None, value: Column | None = None
) -> Column:
    """One emitted row; ``tstart`` / ``tend`` left out keep the row's own times."""

    def field(col: Column | None, name: str) -> Column:
        return (F.lit(None) if col is None else col).cast("double").alias(name)

    return F.struct(field(tstart, "tstart"), field(tend, "tend"), field(value, "value"))


def _lookup(values: Mapping[int, Any], key: Column) -> Column:
    """``values[key]``, null for keys not in *values*.

    A literal array over the ids from the smallest to the largest, indexed by ``key`` minus
    the smallest (``F.get`` is 0-based and null out of range, also for negative indices).
    The literal is a constant, so the generated code is the same for any number of ids.
    """
    if not values:
        raise ValueError("a lookup needs at least one id")
    lo, hi = min(values), max(values)
    array = F.array(*[F.lit(values.get(i)) for i in range(lo, hi + 1)])
    return F.get(array, key if lo == 0 else key - F.lit(lo))


def _member(ids: Iterable[int], key: Column) -> Column:
    """Whether *key* is one of *ids*; never null.

    A lookup (:func:`_lookup`) rather than an ``IN`` list: Spark compiles an ``IN`` list of
    integers into a switch over its values, whose code grows with them.
    """
    ids = sorted(set(ids))
    if not ids:
        return F.lit(False)
    return F.coalesce(_lookup(dict.fromkeys(ids, True), key), F.lit(False))


def active_name(rule: PushdownRule, finishing: bool = False) -> str:
    """Pipeline column holding whether a row belongs to one of *rule*'s variants.

    The pipeline computes it once per pass (:attr:`SeriesContext.active_value`), so the
    many hook columns guarded by it stay small.
    """
    return f"_pd_{'finish_active' if finishing else 'active'}__{rule.name}"


def _per_variant(
    variants: Mapping[int, Pushdown],
    column: Callable[[Pushdown], Column],
    key: Column | None = None,
) -> Column:
    """``column(pushdown)`` for the variant *key* (default: the row's), null for others.

    A CASE over the variants' templates (:attr:`~.pushdown.Pushdown.template`), each branch
    built once from a pushdown whose differing data parameters look their value up by *key*
    (:func:`_templated`), so its size does not grow with the variants.
    """
    key = F.col(VARIANT_COL) if key is None else key
    by_template: dict[tuple, list[int]] = {}
    for vid, pushdown in sorted(variants.items()):
        by_template.setdefault(pushdown.template, []).append(vid)
    groups = list(by_template.values())
    cases = []
    if groups:
        index = _lookup({vid: i for i, vids in enumerate(groups) for vid in vids}, key)
        cases = [
            (index == F.lit(i), column(_templated(variants, vids, key)))
            for i, vids in enumerate(groups)
        ]
    result = None
    for branch, value in cases:
        result = F.when(branch, value) if result is None else result.when(branch, value)
    return F.lit(None) if result is None else result


def _param(variants: Mapping[int, Pushdown], name: str) -> Column:
    """The parameter *name* of the row's variant among *variants*."""
    values = {vid: dict(pushdown.params)[name] for vid, pushdown in variants.items()}
    return _lookup(values, F.col(VARIANT_COL))


def _templated(variants: Mapping[int, Pushdown], vids: Sequence[int], key: Column) -> Pushdown:
    """The pushdown of ``vids[0]``, standing for all *vids*, which share its template.

    Each data parameter whose value differs among *vids*, its own or its sources', is a
    column looking it up by the variant *key*.
    """
    first = variants[vids[0]]
    columns = {}
    for name in first.rule.data_params(first):
        values = {vid: dict(variants[vid].params)[name] for vid in vids}
        if len(set(values.values())) > 1:
            columns[name] = _lookup(values, key)
    sources = tuple(
        _templated({vid: variants[vid].sources[i] for vid in vids}, vids, key)
        for i in range(len(first.sources))
    )
    if not columns and all(s is f for s, f in zip(sources, first.sources, strict=True)):
        return first
    params = tuple((name, columns.get(name, value)) for name, value in first.params)
    return dataclasses.replace(first, params=params, sources=sources)


def run_col(run: str, name: str) -> str:
    """Name of the pipeline column *name* of the run *run*."""
    return f"_pd_run__{run}__{name}"


@dataclass(frozen=True)
class Sample:
    """One sample as columns: ``tstart`` and ``tend`` as double, and its value as double."""

    tstart: Column
    tend: Column
    value: Column


#: A run definition: whether the sample *cur* starts a new run after *prev*.  It
#: is called with ``prev`` columns that are null before the series' first
#: sample; a null result counts as a break.
RunBreak = Callable[[Sample, Sample], Column]


@dataclass(frozen=True)
class Run:
    """Where the current sample sits in its run, a maximal stretch without a break.

    Attributes
    ----------
    starts : Column
        The sample starts its run.
    id : Column
        Number of the run within the series, from 1.
    start : Column
        ``tstart`` of the run's first sample.
    next_starts : Column
        The next sample starts a new run; null for the series' last sample.
    is_last : Column
        The run is the last of its series.
    """

    starts: Column
    id: Column
    start: Column
    next_starts: Column
    is_last: Column


def block_break(prev: Sample, cur: Sample) -> Column:
    """Continuous blocks: a sample continues its block when it starts where the previous ended."""
    return prev.tend.isNull() | ((cur.tstart - prev.tend) != 0)


class SeriesContext:
    """Columns a rule's hooks build on, for the current sample of one of its series.

    Every series is one channel's samples of one variant, ordered by
    ``(tstart, tend, value)``; all variants of a channel have the same samples.
    Rules running in series order (``ordered``) see neighbours, runs and series
    facts; per-sample rules see only the sample.  Chunk by chunk (``chunk_local``),
    the "samples" are the rows another pushdown emitted for the variant, and only
    the chunk's own rows are visible.

    Parameters
    ----------
    rule : PushdownRule
        The rule the hooks belong to.
    variants : Mapping[int, Pushdown]
        The rule's variants in this solve.
    key : Sequence[str]
        Columns identifying a series.
    order : Sequence[str]
        The channel-data ``tstart``, ``tend`` and value columns: the series order.
    ordered : bool
        Whether the pipeline runs the rule in series order.
    runs : Mapping[str, str]
        The rule's run names to pipeline run names.
    kept : bool
        Whether the hook runs on the kept samples (``kept_columns``, ``emit``).
    has_factor : bool
        Whether the rows carry the channel's conversion factor (:data:`FACTOR_COL`).
    chunk_local : bool
        Whether the hooks run chunk by chunk on another pushdown's rows (the
        ``CHUNK`` phase, :class:`~.contract.Phase`): the in-chunk services
        only, with :attr:`prev` and :attr:`next` null at the chunk's edges.
    """

    def __init__(
        self,
        rule: PushdownRule,
        variants: Mapping[int, Pushdown],
        key: Sequence[str],
        order: Sequence[str],
        ordered: bool,
        runs: Mapping[str, str],
        kept: bool = False,
        has_factor: bool = False,
        chunk_local: bool = False,
    ):
        self._rule = rule
        self._variants = variants
        self._key = tuple(key)
        self._order = tuple(order)
        self._ordered = ordered
        self._runs = dict(runs)
        self._kept = kept
        self._has_factor = has_factor
        self._chunk_local = chunk_local

    def kept_stage(self) -> SeriesContext:
        """This context, for the hooks that run on the kept samples."""
        return SeriesContext(
            self._rule,
            self._variants,
            self._key,
            self._order,
            self._ordered,
            self._runs,
            kept=True,
            has_factor=self._has_factor,
            chunk_local=self._chunk_local,
        )

    # --- always available -------------------------------------------------------

    @property
    def active(self) -> Column:
        """The sample belongs to one of the rule's variants.

        A column the pipeline computes once per pass from :attr:`active_value`.
        """
        return F.col(active_name(self._rule))

    @property
    def active_value(self) -> Column:
        """What :attr:`active` holds: the row's variant is one of the rule's."""
        return _member(self._variants, F.col(VARIANT_COL))

    def name(self, column: str) -> str:
        """Pipeline name of the rule's column *column*."""
        return f"_pd_rule__{self._rule.name}__{column}"

    def col(self, column: str) -> Column:
        """The rule's column *column*, defined by an earlier hook entry."""
        return F.col(self.name(column))

    def param(self, name: str) -> Column:
        """The pushdown parameter *name* of the sample's variant."""
        return _param(self._variants, name)

    def per_variant(self, column: Callable[[Pushdown], Column]) -> Column:
        """``column(pushdown)`` for the sample's variant: a CASE over the rule's templates.

        *column* is called once per template, with the data parameters that differ among
        its variants, theirs or their sources', as columns
        (:meth:`~.pushdown.PushdownRule.data_params`).
        """
        return _per_variant(self._variants, column)

    @property
    def tstart(self) -> Column:
        """The sample's ``tstart`` as double."""
        return F.col(TS)

    @property
    def tend(self) -> Column:
        """The sample's ``tend`` as double."""
        return F.col(TE)

    @property
    def value(self) -> Column:
        """The sample's value as double."""
        return F.col(self._order[2]).cast("double")

    @property
    def converted_value(self) -> Column:
        """The sample's value as the UDF's cache loads it for the variant's selector.

        Multiplied by the channel's conversion factor for variants whose pushdown
        converts (:attr:`~.pushdown.Pushdown.converts`), unless the factor is null or
        NaN; otherwise :attr:`value`.
        """
        value = self.value
        converting = sorted(vid for vid, p in self._variants.items() if p.converts)
        if not self._has_factor or not converting:
            return value
        if len(converting) == len(self._variants):
            # Every variant converts; the active flag already masks other rows.
            return converted(value, F.col(FACTOR_COL).cast("double"), F.lit(True))
        return converted(
            value, F.col(FACTOR_COL).cast("double"), _member(converting, F.col(VARIANT_COL))
        )

    @property
    def sample(self) -> Sample:
        """The current sample."""
        return Sample(self.tstart, self.tend, self.value)

    element = staticmethod(element)

    # --- rules running in series order --------------------------------------------

    def _require_ordered(self, what: str) -> None:
        if not self._ordered:
            raise TypeError(f"{self._rule.name}: {what} needs an ordered rule")

    def _require_series(self, what: str) -> None:
        """Like :meth:`_require_ordered`, for services that see beyond the chunk."""
        self._require_ordered(what)
        if self._chunk_local:
            raise TypeError(f"{self._rule.name}: {what} is not available chunk by chunk")

    @property
    def prev(self) -> Sample:
        """The previous sample of the series; null columns for its first sample.

        Chunk by chunk (``chunk_local``), the previous sample of the chunk.
        """
        self._require_ordered("prev")
        return Sample(F.col(PREV_TS), F.col(PREV_TE), F.col(PREV_VALUE))

    @property
    def next(self) -> Sample:
        """The next sample of the series; null columns for its last sample.

        Chunk by chunk (``chunk_local``), the next sample of the chunk.
        """
        self._require_ordered("next")
        return Sample(F.col(NEXT_TS), F.col(NEXT_TE), F.col(NEXT_VALUE))

    @property
    def n(self) -> Column:
        """Number of samples in the series."""
        self._require_series("n")
        return F.col(COUNT)

    @property
    def last(self) -> Sample:
        """The series' last sample."""
        self._require_series("last")
        last = F.col(LAST)
        return Sample(last.getField("tstart"), last.getField("tend"), last.getField("value"))

    @property
    def first_in_chunk(self) -> Column:
        """The sample is the first of its chunk."""
        self._require_ordered("first_in_chunk")
        return F.col(FIRST_IN_CHUNK)

    @property
    def in_chunk(self) -> WindowSpec:
        """Window over the sample's chunk in series order, for local neighbour access.

        Chunks are consecutive slices of a channel, the same for all its series.  In
        the ordered pass, use :attr:`prev`, :attr:`next` and runs for anything that
        must see across chunk boundaries; chunk by chunk (``chunk_local``), nothing
        crosses them: ``prev`` and ``next`` are null at the chunk's edges and runs are
        not available.
        """
        self._require_ordered("in_chunk")
        return Window.partitionBy(*self._key, CHUNK).orderBy(*self._order)

    @property
    def block(self) -> Run:
        """The continuous block the sample belongs to (gaps end blocks)."""
        self._require_series("block")
        return _run(BLOCK)

    def run(self, name: str) -> Run:
        """The sample's run of the rule's run definition *name* (see :meth:`PushdownRule.runs`)."""
        self._require_series("run")
        return _run(self._runs[name])

    @property
    def block_end(self) -> Column:
        """``nanmax`` of the ``tend`` values of the sample's block (kept samples only)."""
        self._require_series("block_end")
        if not self._kept:
            raise TypeError(f"{self._rule.name}: block_end is available to kept samples only")
        return F.col(BLOCK_END)


class StepContext:
    """What a rule's row-local step sees besides its row.

    The step is :meth:`~.pushdown.PushdownRule.step_keep` and
    :meth:`~.pushdown.PushdownRule.step_row`.

    Parameters
    ----------
    converts : bool
        Whether the step's link converts (:attr:`~.pushdown.Pushdown.converts`) and the
        rows carry the channel's conversion factor (:data:`FACTOR_COL`).
    """

    def __init__(self, converts: bool):
        self._converts = converts

    def converted(self, value: Column) -> Column:
        """*value* (a derived row's) as the UDF's cache converts the channel's values.

        Multiplied by the channel's conversion factor where the step's link converts,
        unless the factor is null or NaN; otherwise *value* unchanged.
        """
        if not self._converts:
            return value
        return converted(value, F.col(FACTOR_COL).cast("double"), F.lit(True))

    element = staticmethod(element)


#: Columns of the finishing pass, shared by all finishing rules.
ROW_TS, ROW_TE, ROW_VALUE = "_pd_row_ts", "_pd_row_te", "_pd_row_value"
ROW_PREV_TS, ROW_PREV_TE, ROW_PREV_VALUE = (
    "_pd_row_prev_ts",
    "_pd_row_prev_te",
    "_pd_row_prev_value",
)
ROW_NEXT_TS, ROW_NEXT_TE, ROW_NEXT_VALUE = (
    "_pd_row_next_ts",
    "_pd_row_next_te",
    "_pd_row_next_value",
)
ROW_FIRST, ROW_LAST = "_pd_row_first", "_pd_row_last"


class RowsContext:
    """Columns a rule's finishing hooks build on, for one derived row of one of its series.

    The finishing pass (:func:`~.pipeline.finish_rows`) sees all derived rows of a
    series (one channel's rows of one variant in a container), ordered like the
    UDF's cache orders them: by ``tstart``, then ``tend``, NaN and null last.  Above
    its first level, the rows are those the level below shipped, in the same order.

    Parameters
    ----------
    rule : PushdownRule
        The rule the hooks belong to.
    variants : Mapping[int, Pushdown]
        The links the rule computes at this level of the finishing pass, by variant id.
    series : WindowSpec
        Window over the row's series in order.
    """

    def __init__(self, rule: PushdownRule, variants: Mapping[int, Pushdown], series: WindowSpec):
        self._rule = rule
        self._variants = variants
        self._series = series

    @property
    def active(self) -> Column:
        """The row belongs to one of the rule's variants.

        A column the finishing pass computes once from :attr:`active_value`.
        """
        return F.col(active_name(self._rule, finishing=True))

    @property
    def active_value(self) -> Column:
        """What :attr:`active` holds: the row's variant is one of the rule's."""
        return _member(self._variants, F.col(VARIANT_COL))

    def name(self, column: str) -> str:
        """Pipeline name of the rule's finishing column *column*."""
        return f"_pd_finish__{self._rule.name}__{column}"

    def col(self, column: str) -> Column:
        """The rule's finishing column *column*, defined by an earlier hook entry."""
        return F.col(self.name(column))

    def param(self, name: str) -> Column:
        """The pushdown parameter *name* of the row's variant."""
        return _param(self._variants, name)

    def per_variant(self, column: Callable[[Pushdown], Column]) -> Column:
        """``column(pushdown)`` for the row's variant: a CASE over the rule's templates.

        *column* is called once per template, with the data parameters that differ among
        its variants, theirs or their sources', as columns
        (:meth:`~.pushdown.PushdownRule.data_params`).
        """
        return _per_variant(self._variants, column)

    element = staticmethod(element)

    @property
    def tstart(self) -> Column:
        """The row's ``tstart`` as double."""
        return F.col(ROW_TS)

    @property
    def tend(self) -> Column:
        """The row's ``tend`` as double."""
        return F.col(ROW_TE)

    @property
    def value(self) -> Column:
        """The row's value as double."""
        return F.col(ROW_VALUE)

    @property
    def prev(self) -> Sample:
        """The previous row of the series; null columns for its first row."""
        return Sample(F.col(ROW_PREV_TS), F.col(ROW_PREV_TE), F.col(ROW_PREV_VALUE))

    @property
    def next(self) -> Sample:
        """The next row of the series; null columns for its last row."""
        return Sample(F.col(ROW_NEXT_TS), F.col(ROW_NEXT_TE), F.col(ROW_NEXT_VALUE))

    @property
    def is_first(self) -> Column:
        """The row is the first of its series."""
        return F.col(ROW_FIRST)

    @property
    def is_last(self) -> Column:
        """The row is the last of its series."""
        return F.col(ROW_LAST)

    @property
    def running(self) -> WindowSpec:
        """Window from the series' first row up to the current row."""
        return self._series.rowsBetween(Window.unboundedPreceding, Window.currentRow)

    @property
    def series(self) -> WindowSpec:
        """Window over the row's series in order, for ``lag`` / ``lead``."""
        return self._series


def _run(run: str) -> Run:
    return Run(
        starts=F.col(run_col(run, "starts")),
        id=F.col(run_col(run, "id")),
        start=F.col(run_col(run, "start")),
        next_starts=F.col(run_col(run, "next_starts")),
        is_last=F.col(run_col(run, "is_last")),
    )
