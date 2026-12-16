"""Spark execution of a pushdown plan: one shared pass for all rules.

:func:`apply_pushdowns` turns the channel data of a solve into the rows the
solver ships: raw rows where still needed, plus every rule's derived rows, each
tagged with its variant.  Rules contribute columns only (see
:class:`~.pushdown.PushdownRule`), so the number of reads of the channel data
does not grow with the number of rules:

* **Ordered rules** (:class:`SeriesPipeline`) read the channel data once in full
  and once narrowly (channel boundaries, aggregated before their shuffle).  Each
  sample is shuffled once, by channel and chunk, however many variants its
  channel ships, and processed per chunk in parallel.
* **Raw rows and per-sample rules** share one more read, only when present.

The ordered pass, per channel (its samples ordered by ``(tstart, tend, value)``):

1. Channel boundaries give each sample its chunk: equal time slices holding
   about ``chunk_rows`` / k samples on average for a channel with k producers.
2. A window per chunk derives each sample's neighbours and run breaks.
3. One summary row per chunk, scanned in chunk order, carries what crosses chunk
   boundaries: neighbours at chunk edges, run numbers and starts, the channel's
   sample count and last sample, and block ends.
4. The samples fan out into one row per producer (:class:`~.plan.ProducerGroup`):
   a series, one channel's samples for one producer.  Variants with the same
   producer (e.g. two comparisons of one resample) share the copy.  Stages 1 to 3
   are the same for every producer of a channel, so they run once; a chunk again
   holds about ``chunk_rows`` rows.
5. Rules add per-sample columns (``row_columns``) and select samples (``keep``).
6. Kept samples get their block end; rules add ``kept_columns``.
7. Rules ``emit`` the derived rows; the row-local steps of chained variants
   (:attr:`~.pushdown.Pushdown.chain`) filter and map them, row by row.  Each
   variant of the producer that the sample's channel ships gets its rows, tagged
   with its variant id.
8. A chain's last link with a ``CHUNK`` phase (:class:`~.contract.Phase`) runs its
   hooks once more, on the stepped rows of each chunk (one more sort, no shuffle).

The pass computes a chain up to its first link with a ``CONTAINER`` phase
(:attr:`~.pushdown.Pushdown.pass_chain`); that link and the links above it run in the
finishing pass (:func:`finish_rows`), after the container repartition.

Windows never span more than a chunk of samples (or the chunk summaries of a
channel), so the memory per task is bounded by the chunk size.  The window of
step 8 spans the rows a chunk's samples emit for one variant, so its bound grows
with what the producer emits per sample (e.g. an upsampling resample).

Keeping one full read for the chunk pass and its summaries relies on both
seeing the same plan below the shuffle:

* The same projected rows: the raw sample columns and a chunk id that cannot be
  null.  Windows over the samples read raw columns only; a derived window input
  is computed before the shuffle, and each consumer would keep only the inputs
  it uses.
* The same runtime filters: the full read is joined with *variants* like the
  narrow read, so both copies are pruned alike, and the summaries are joined on
  keys the planner cannot trace to the scan, so no filter on the chunk pass is
  built from its own summaries.
* The value as the last sort key, and summaries that depend on the chunk window.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from functools import reduce

import pyspark.sql.functions as F
import pyspark.sql.types as T
from pyspark.sql import Column, DataFrame, Window, WindowSpec

from .context import (
    BLOCK,
    BLOCK_END,
    CHUNK,
    COUNT,
    FIRST_IN_CHUNK,
    LAST,
    LAST_IN_CHUNK,
    NEXT_TE,
    NEXT_TS,
    NEXT_VALUE,
    PREV_TE,
    PREV_TS,
    PREV_VALUE,
    ROW_FIRST,
    ROW_LAST,
    ROW_NEXT_TE,
    ROW_NEXT_TS,
    ROW_NEXT_VALUE,
    ROW_PREV_TE,
    ROW_PREV_TS,
    ROW_PREV_VALUE,
    ROW_TE,
    ROW_TS,
    ROW_VALUE,
    TE,
    TS,
    RowsContext,
    RunBreak,
    Sample,
    SeriesContext,
    StepContext,
    _lookup,
    _member,
    _per_variant,
    _templated,
    active_name,
    block_break,
    nan_to_null,
    run_col,
)
from .context import ELEMENT_TYPE as _ELEMENT_TYPE
from .contract import LinkContract, Phase, order_kept, shapes_match
from .plan import ProducerGroup, PushdownPlan, _grouped, producer_groups
from .pushdown import (
    FACTOR_COL,
    PRESENCE_VARIANT,
    RAW_VARIANT,
    VALUE_TYPES,
    VARIANT_COL,
    VARIANTS_COL,
    Pushdown,
    PushdownRule,
    check_name,
)

#: Default ``chunk_rows``: average rows per chunk of a channel, a sample counted once per producer.
CHUNK_ROWS = 500_000

_ELEMENT = "_pd_element"
_KEPT = "_pd_kept"
#: The producer group whose copy of a channel's first sample ships the channel's presence row.
_PRESENT_IN = "_pd_present_in"
#: The ids a channel's samples are copied for: its producer groups, and raw rows.
_COPIES = "_pd_copies"
#: Field of tagged elements: the variant a row ships as (null: the row's own).
_TAG = "variant"
#: The rows a sample emits, before the steps of chained variants.
_EMITTED = "_pd_emitted"


def apply_pushdowns(
    rows: DataFrame,
    variants: DataFrame,
    plan: PushdownPlan,
    config,
    include_raw: bool = True,
    chunk_rows: int = CHUNK_ROWS,
    sync_chunk_rows: int | None = None,
) -> DataFrame:
    """The rows a solve ships: raw rows (when *include_raw*) and all derived rows.

    Parameters
    ----------
    rows : pyspark.sql.DataFrame
        Channel data ``(container_id, channel_id, tstart, tend, value)``, one row
        per sample.
    variants : pyspark.sql.DataFrame
        ``(container_id, channel_id, VARIANTS_COL)``: the variant ids each matched
        channel ships, one row per channel (see :meth:`PushdownPlan.channel_variants`).
        Channels without a row are dropped.  An optional :data:`FACTOR_COL` holds the
        channel's unit-conversion factor, for links that convert
        (:attr:`~.pushdown.Pushdown.converts`).
    plan : PushdownPlan
        The solve's pushdown plan.
    config : SolverConfig
        Provides the internal column names.
    include_raw : bool
        Whether to keep the raw rows (variant 0).
    chunk_rows : int
        Average number of rows per chunk of a channel in the ordered pass, counting a
        sample once per producer (:class:`~.plan.ProducerGroup`).

    Returns
    -------
    pyspark.sql.DataFrame
        Rows with the columns of *rows* plus :data:`VARIANT_COL`, typed like *rows*
        except a numeric value column (:data:`~.pushdown.VALUE_TYPES`), which is double:
        derived values are computed as double, like ``SampleSeries`` values.  Every
        channel shipping a variant that may emit nothing
        (:attr:`~.contract.LinkContract.may_emit_nothing`) also ships one row of
        :data:`PRESENCE_VARIANT`.  Variants with a ``CONTAINER`` phase still need
        :func:`finish_rows`.

    Raises
    ------
    ValueError
        If the pipeline cannot compute a variant's chain (:func:`computes`).
    """
    from .sync import FEEDS_COL, SyncPass

    layout = plan.sync_layout
    feeds = None
    if FEEDS_COL in variants.columns:
        if not layout.is_empty:
            factor = [FACTOR_COL] if FACTOR_COL in variants.columns else []
            feeds = variants.select(
                config.container_id_col, config.channel_id_col, FEEDS_COL, *factor
            )
        variants = variants.drop(FEEDS_COL)
    for vid, pushdown in plan.pushdowns_by_variant.items():
        if pushdown.chain is None or vid in plan.stages:
            continue
        if not computes(pushdown.chain):
            phases = " ".join(link.contract.letters for link in pushdown.chain)
            raise ValueError(
                f"the pipeline cannot compute {pushdown.describe()} (phases {phases})"
            )
    ordered, per_sample = _partition(plan.producer_groups())
    key = [config.container_id_col, config.channel_id_col]
    schema = _output_schema(rows, config)
    parts = []
    copies = {RAW_VARIANT: RAW_VARIANT} if include_raw else {}
    copies.update(_group_of(per_sample))
    if copies:
        # Only the channels shipping a row-branch variant, so the join drops the others.
        # Per-sample chains may convert; raw rows never do.
        converting = _converts(p for group in per_sample for p in group.variants.values())
        factor = [FACTOR_COL] if converting and FACTOR_COL in variants.columns else []
        # The variants of a shared producer are told apart by what the channel ships.
        shipped = [VARIANTS_COL] if _shared(per_sample) else []
        shipping = variants.select(*key, _copy_ids(copies).alias(_COPIES), *shipped, *factor)
        tagged = rows.join(F.broadcast(shipping.where(F.size(_COPIES) > 0)), on=key).select(
            *rows.columns, *shipped, *factor, F.explode(_COPIES).alias(VARIANT_COL)
        )
        parts.append(_row_branch(tagged, per_sample, config, schema, has_factor=bool(factor)))
    derived = None
    # The passes' rows of internal variants feed later stages and are not shipped.
    internal = plan.internal_variants
    later: list[DataFrame] = []
    stage_sources = sorted({source for source, _ in plan.stages.values()})

    def ship(df: DataFrame) -> DataFrame:
        if stage_sources:
            later.append(df.where(_member(stage_sources, F.col(VARIANT_COL))))
        return df.where(~_member(internal, F.col(VARIANT_COL))) if internal else df

    if ordered:
        passed = SeriesPipeline(ordered, config, chunk_rows).run(rows, variants)
        if layout.source_of:
            # Stages: the rows of the sync leaves' prefixes feed the sync pass; prefixes that
            # finish (conditions) are finished first, per container, on their few rows.
            sources = sorted(set(layout.source_of.values()))
            finishing = [v for v in sources if layout.prefixes[v].finishes]
            direct = [v for v in sources if v not in finishing]
            parts_in = []
            if direct:
                parts_in.append(passed.where(_member(direct, F.col(VARIANT_COL))))
            if finishing:
                pieces = passed.where(_member(finishing, F.col(VARIANT_COL)))
                pieces = pieces.repartition(config.container_id_col)
                parts_in.append(finish_rows(pieces, plan, config))
            derived = reduce(lambda a, b: a.unionByName(b), parts_in)
            if STAGE_EXCHANGE:
                # One exchange that the sync pass's consumers (bounds, rows) share, so the
                # first pass is not recomputed for each of them.
                derived = derived.repartition(config.container_id_col, config.channel_id_col)
        parts.append(ship(passed))
    if not layout.is_empty:
        if feeds is None:
            raise ValueError(f"the plan synchronizes channels: *variants* needs {FEEDS_COL}")
        sync = SyncPass(layout, config, sync_chunk_rows or chunk_rows)
        parts.append(ship(sync.run(rows, feeds, schema, derived=derived)))
    if plan.stages:
        source_rows = reduce(lambda a, b: a.unionByName(b), [_typed(d, schema) for d in later])
        parts.append(_second_stage(source_rows, variants, plan, config, chunk_rows, schema))
    if not parts:
        parts.append(rows.withColumn(VARIANT_COL, F.lit(None).cast(T.IntegerType())).limit(0))
    return reduce(lambda a, b: a.unionByName(b), [_typed(part, schema) for part in parts])


#: Experiment switch: an exchange of a stage's input rows shared by all its consumers.
STAGE_EXCHANGE = False


def _second_stage(
    rows: DataFrame,
    variants: DataFrame,
    plan: PushdownPlan,
    config,
    chunk_rows: int,
    schema: T.StructType,
) -> DataFrame:
    """The rows of the plan's stages: an ordered pass over other variants' rows.

    Each series of the stage is one channel's rows of one source variant, keyed by
    ``struct(channel, variant)`` in the channel column for the pass and mapped back after it.
    """
    from .context import _lookup

    cid, chid = config.container_id_col, config.channel_id_col
    readers: dict[int, list[int]] = {}
    for vid, (source, _) in sorted(plan.stages.items()):
        readers.setdefault(source, []).append(vid)
    sources = sorted(readers)
    keyed = F.struct(F.col(chid).alias("channel"), F.col(VARIANT_COL).alias("variant"))
    stage_rows = rows.select(
        cid, keyed.alias(chid), config.tstart_col, config.tend_col, config.value_col
    )
    # The series of each channel shipping a source variant, from the (small) variants frame.
    series = variants.select(
        cid, chid, F.explode(F.filter(VARIANTS_COL, lambda v: _member(sources, v))).alias("_v")
    )
    lookup = _lookup({s: [int(v) for v in vids] for s, vids in readers.items()}, F.col("_v"))
    stage_variants = series.select(
        cid,
        F.struct(F.col(chid).alias("channel"), F.col("_v").alias("variant")).alias(chid),
        lookup.cast("array<int>").alias(VARIANTS_COL),
    )
    if STAGE_EXCHANGE:
        # One exchange of the stage's rows, shared by the pass's bounds and chunk shuffle.
        stage_rows = stage_rows.repartition(cid, chid)
    groups = producer_groups({vid: upper for vid, (_, upper) in plan.stages.items()})
    out = SeriesPipeline(groups, config, chunk_rows).run(stage_rows, stage_variants)
    return out.withColumn(chid, F.col(chid).getField("channel"))


#: The phase sequences of a chain the pipeline runs, as the letters of its links' phases:
#: a producer, row-local steps, then a chunk-local stage and the finishing pass, which may
#: continue with row-local steps and further finishing links on the finished rows.
_RUNNABLE = re.compile(r"[RC]R*(L?K(R|K)*)?")


def runs(links: Sequence[LinkContract]) -> bool:
    """Whether the pipeline runs the phases of a chain's *links*, producer first, in this order.

    Raises
    ------
    ValueError
        If a per-sample producer finishes or may emit nothing: presence rows and the
        finishing pass need an ordered producer.
    """
    producer = links[0]
    if producer.phases[0] is Phase.ROW and (len(producer.phases) > 1 or producer.may_emit_nothing):
        raise ValueError(
            f"a per-sample producer (phases {producer.letters!r}) can neither finish nor "
            "emit nothing: both need an ordered producer"
        )
    return _RUNNABLE.fullmatch("".join(link.letters for link in links)) is not None


def computes(chain: Sequence[Pushdown]) -> bool:
    """Whether the pipeline computes *chain*, producer first, by its links' contracts.

    Each link reads the shape the one below it emits, the links below a ``CHUNK`` phase
    or below a further finishing link keep the series order
    (:func:`~.contract.order_kept`), the pipeline runs the links' phases in this order
    (:func:`runs`, which raises for a per-sample producer that finishes or may emit
    nothing), and no link of the finishing pass converts: its rows carry no conversion
    factor.
    """
    links = [link.contract for link in chain]
    if not (shapes_match(links) and order_kept(links) and runs(links)):
        return False
    return not any(link.converts for link in chain[-1].tail)


def _converts(pushdowns: Iterable[Pushdown]) -> bool:
    """Whether a link of the chains of *pushdowns* converts, so it needs the factor."""
    return any(link.converts for pushdown in pushdowns for link in pushdown.chain)


def _may_emit_nothing(pushdown: Pushdown) -> bool:
    """Whether a link of the variant's chain may emit nothing, so it ships presence rows."""
    return any(link.contract.may_emit_nothing for link in pushdown.chain)


def _needs_ordered_pass(pushdown: Pushdown) -> bool:
    """Whether the variant ships presence rows or the pass ends with a ``CHUNK`` phase."""
    return _may_emit_nothing(pushdown) or Phase.CHUNK in pushdown.pass_head.contract.phases


def _partition(
    groups: Sequence[ProducerGroup],
) -> tuple[list[ProducerGroup], list[ProducerGroup]]:
    """The producer *groups* that run in the ordered pass, and the others.

    A group runs in the ordered pass if its producer needs the series in order (a
    ``CHANNEL`` phase), or one of its chains may emit nothing or has a ``CHUNK`` phase:
    presence rows and the chunk-by-chunk stage come from the ordered pass.
    """
    ordered: list[ProducerGroup] = []
    per_sample: list[ProducerGroup] = []
    for group in groups:
        in_order = group.producer.contract.phases[0] is Phase.CHANNEL or any(
            map(_needs_ordered_pass, group.variants.values())
        )
        (ordered if in_order else per_sample).append(group)
    return ordered, per_sample


def _by_rule(groups: Sequence[ProducerGroup]) -> list[tuple[PushdownRule, dict[int, Pushdown]]]:
    """The producers of *groups* by rule, each under its group's id: what the hooks compute."""
    return _grouped({group.id: group.producer for group in groups}, lambda producer: producer.rule)


def _group_of(groups: Sequence[ProducerGroup]) -> dict[int, int]:
    """The group id of every variant of *groups*."""
    return {vid: group.id for group in groups for vid in group.variants}


def _shared(groups: Sequence[ProducerGroup]) -> bool:
    """Whether a producer of *groups* computes several variants."""
    return any(len(group.variants) > 1 for group in groups)


def _copy_ids(copies: Mapping[int, int]) -> Column:
    """The distinct ids ``copies[variant]`` of the variants a channel ships.

    Read from the channel's :data:`VARIANTS_COL`: the ids its samples are copied for.
    """
    shipped = _shipped(sorted(copies))
    if all(vid == copy for vid, copy in copies.items()):
        return shipped
    return F.array_distinct(F.transform(shipped, lambda vid: _lookup(copies, vid)))


def _step(link: Pushdown, rows: Column, has_factor: bool) -> Column:
    """*rows*, the array a sample emits, through the row-local step of *link*.

    The step's hooks see each row with its times resolved (null times stand for the
    sample's own); the stepped rows keep null times the step does not set.  A hook the
    rule does not override costs no pass over the array.  A link without a ``ROW`` phase
    has no step.
    """
    if Phase.ROW not in link.contract.phases:
        return rows
    rule = link.rule
    ctx = StepContext(has_factor and link.converts)

    def view(e: Column) -> Sample:
        return _step_view(e, F.col(TS), F.col(TE))

    if _overrides(rule, "step_keep"):
        rows = F.filter(rows, lambda e: _step_keep(link, view(e), ctx))
    if _overrides(rule, "step_row"):
        rows = F.transform(rows, lambda e: _step_row(link, e, view(e), ctx))
    return rows


def _step_view(e: Column, tstart: Column, tend: Column) -> Sample:
    """The row *e* as a step's hooks see it: null times stand for *tstart* / *tend*."""
    return Sample(F.coalesce(e["tstart"], tstart), F.coalesce(e["tend"], tend), e["value"])


def _step_keep(link: Pushdown, view: Sample, ctx: StepContext) -> Column:
    """Whether the step of *link* keeps the row seen as *view*; never null."""
    return F.coalesce(link.rule.step_keep(link, view, ctx), F.lit(False))


def _step_row(link: Pushdown, e: Column, view: Sample, ctx: StepContext) -> Column:
    """The row the step of *link* makes of *e* (seen as *view*); times it leaves out stay *e*'s."""
    row = link.rule.step_row(link, view, ctx)
    return F.struct(
        F.coalesce(row["tstart"], e["tstart"]).alias("tstart"),
        F.coalesce(row["tend"], e["tend"]).alias("tend"),
        row["value"].alias("value"),
    )


def _overrides(rule: PushdownRule, hook: str) -> bool:
    """Whether *rule* defines *hook* itself, rather than inheriting the default."""
    return getattr(type(rule), hook) is not getattr(PushdownRule, hook)


def _shipped(ids: Sequence[int]) -> Column:
    """The variant ids among *ids* that a channel ships, from its :data:`VARIANTS_COL`."""
    return F.filter(F.col(VARIANTS_COL), lambda vid: _member(ids, vid))


def _fan_out(
    df: DataFrame,
    variants: DataFrame,
    key: Sequence[str],
    copies: Mapping[int, int],
    presence: Mapping[int, int],
    keep_shipped: bool,
):
    """*df* with one row per producer group of its channel, the group id in :data:`VARIANT_COL`.

    *copies* maps the variants of the pass to their group id; channels shipping none
    of them are dropped.  Unlike ``explode``, ``explode_outer`` adds no inferred
    filter to the broadcast side of the join, so the pipeline's joins with *variants*
    share one broadcast.  With *presence* (the variants that may emit nothing, to
    their group id), :data:`_PRESENT_IN` names the smallest group of the channel that
    has one (null if none).  The channel's conversion factor (:data:`FACTOR_COL`), if
    *variants* has it, comes along, and with *keep_shipped* the variants it ships
    (:data:`VARIANTS_COL`).
    """
    df = df.join(F.broadcast(variants), on=key)
    if presence:
        df = df.withColumn(_PRESENT_IN, F.array_min(_copy_ids(presence)))
    df = df.withColumn(VARIANT_COL, F.explode_outer(_copy_ids(copies))).where(
        F.col(VARIANT_COL).isNotNull()
    )
    return df if keep_shipped else df.drop(VARIANTS_COL)


def _opaque_join(df: DataFrame, small: DataFrame, on: Sequence[str]) -> DataFrame:
    """*df* joined with the broadcast *small* on keys the planner cannot trace to a scan.

    *df*'s keys are copied behind an always-true non-deterministic guard, so no
    runtime filter built from *small* reaches *df*'s scans.  When *small* is
    computed from *df*, such a filter would make the two copies of *df*'s plan
    differ and keep them from sharing their shuffle.  The keys must not be null.
    """
    guarded = {c: f"_pd_join_{c}" for c in on}
    # spark_partition_id() is never negative; Spark folds comparisons on rand() away.
    guard = F.spark_partition_id() >= 0
    left = df.select("*", *[F.when(guard, F.col(c)).alias(g) for c, g in guarded.items()])
    right = small.select(*[F.col(c).alias(guarded.get(c, c)) for c in small.columns])
    return left.join(F.broadcast(right), on=list(guarded.values())).drop(*guarded.values())


def _output_schema(rows: DataFrame, config) -> T.StructType:
    """The shipped rows' columns: those of *rows* (a numeric value as double) and the variant."""
    fields = [
        (
            T.StructField(f.name, T.DoubleType(), f.nullable)
            if f.name == config.value_col and isinstance(f.dataType, VALUE_TYPES)
            else f
        )
        for f in rows.schema.fields
    ]
    return T.StructType([*fields, T.StructField(VARIANT_COL, T.IntegerType())])


def _typed(df: DataFrame, schema: T.StructType) -> DataFrame:
    """*df* with the column types of *schema*; unchanged if they already match."""
    types = {f.name: f.dataType for f in df.schema.fields}
    if all(types[f.name] == f.dataType for f in schema.fields):
        return df
    return df.select(
        *[
            F.col(f.name) if types[f.name] == f.dataType else F.col(f.name).cast(f.dataType)
            for f in schema.fields
        ]
    )


@dataclass(frozen=True)
class _Run:
    """A run definition of the pipeline."""

    name: str
    breaks: RunBreak


class SeriesPipeline:
    """The ordered pass shared by all rules that need their series in order.

    Chunking and everything that crosses chunk edges runs once per channel; its
    samples fan out into one series per producer only for the rules' hooks.  The
    shuffle therefore carries each sample once, while a task after it processes
    about k rows per shuffled sample of a channel with k producers (chunks are k
    times smaller to keep the rows per chunk at *chunk_rows*).  Variants with the
    same producer share its series; each gets its rows when they are emitted.

    Rule runs are computed for every channel of the pass; a rule only reads its
    own runs, on its own series.

    Parameters
    ----------
    groups : Sequence of ProducerGroup
        The producers of the pass with their variants in this solve
        (:func:`~.plan.producer_groups`).
    config : SolverConfig
        Provides the internal column names.
    chunk_rows : int
        Average number of rows per chunk of a channel, counting a sample once per producer.
    """

    def __init__(
        self,
        groups: Sequence[ProducerGroup],
        config,
        chunk_rows: int = CHUNK_ROWS,
    ):
        if chunk_rows < 1:
            raise ValueError(f"chunk_rows must be >= 1, got {chunk_rows}")
        self.groups = list(groups)
        # The producers by rule, under their group ids: the series of the pass.
        self.rules = _by_rule(self.groups)
        self.config = config
        self.chunk_rows = chunk_rows
        self.channel_key = [config.container_id_col, config.channel_id_col]
        self.key = [*self.channel_key, VARIANT_COL]
        self.order = [config.tstart_col, config.tend_col, config.value_col]
        variants = {vid: p for group in self.groups for vid, p in group.variants.items()}
        self.group_of = _group_of(self.groups)
        self.presence_of = {
            vid: self.group_of[vid] for vid, p in variants.items() if _may_emit_nothing(p)
        }
        self.converts = _converts(variants.values())
        # Chains whose last link in the pass also runs its hooks chunk by chunk on the
        # stepped rows, by that link.
        self.staged = {
            vid: p.pass_head
            for vid, p in variants.items()
            if Phase.CHUNK in p.pass_head.contract.phases
        }
        self.runs = [_Run(BLOCK, block_break)]
        self.rule_runs: dict[str, dict[str, str]] = {}
        for rule, _ in self.rules:
            names = {}
            for name, breaks in rule.runs().items():
                names[name] = f"{rule.name}__{check_name('run', name)}"
                self.runs.append(_Run(names[name], breaks))
            self.rule_runs[rule.name] = names

    def _context(
        self,
        rule: PushdownRule,
        variants: Mapping[int, Pushdown],
        has_factor: bool,
        chunk_local: bool = False,
    ) -> SeriesContext:
        """The context of *rule*'s hooks computing *variants*' pushdowns.

        *variants* are keyed by what :data:`VARIANT_COL` holds: the producers by group
        id in the pass, the staged variants chunk by chunk.
        """
        return SeriesContext(
            rule,
            variants,
            self.key,
            self.order,
            True,
            # Chunk by chunk, no runs are available.
            {} if chunk_local else self.rule_runs[rule.name],
            has_factor=has_factor,
            chunk_local=chunk_local,
        )

    def run(self, rows: DataFrame, variants: DataFrame) -> DataFrame:
        """Replace the samples of the groups' variants with their derived rows.

        *rows* holds the channel data, one row per sample; *variants* the variant
        ids of each channel (see :func:`apply_pushdowns`).  Only channels shipping a
        variant of the groups are processed.
        """
        df = self._chunked(rows, variants)
        df = self._chunk_scan(df)
        df = _opaque_join(df, self._chunk_summaries(df), [*self.channel_key, CHUNK])
        df = self._resolve_neighbours_and_runs(df)
        # The rules' columns read the producer group (SeriesContext.active, .param).  The
        # conversion factor is only kept where a rule computes on converted values.
        has_factor = self.converts and FACTOR_COL in variants.columns
        if FACTOR_COL in variants.columns and not has_factor:
            variants = variants.drop(FACTOR_COL)
        df = _fan_out(
            df,
            variants,
            self.channel_key,
            self.group_of,
            self.presence_of,
            keep_shipped=_shared(self.groups),
        )
        contexts = [
            (rule, self._context(rule, producers, has_factor)) for rule, producers in self.rules
        ]
        df = _with_active(df, contexts)
        for rule, ctx in contexts:
            df = _with_rule_columns(df, ctx, rule.row_columns(ctx))
        # The channel's first sample, in one copy, ships the channel's presence row: the
        # start of its first block, in whichever chunk (all-NaN tstarts are in the last).
        presence = None
        if self.presence_of:
            presence = (
                F.coalesce(F.col(run_col(BLOCK, "starts")), F.lit(False))
                & (F.col(run_col(BLOCK, "id")) == 1)
                & F.coalesce(F.col(VARIANT_COL) == F.col(_PRESENT_IN), F.lit(False))
            )
        extra = _flag(run_col(BLOCK, "ends"))
        df = _keep(df, contexts, extra=extra if presence is None else extra | presence)
        df = self._with_block_end(df)
        kept = [(rule, ctx.kept_stage()) for rule, ctx in contexts]
        for rule, ctx in kept:
            df = _with_rule_columns(df, ctx, rule.kept_columns(ctx))
        schema = _output_schema(rows, self.config)
        # Staged rows keep their chunk (and factor) for the chunk-by-chunk stage.
        carried = [CHUNK, *([FACTOR_COL] if has_factor else [])] if self.staged else []
        df = _emit(
            df,
            kept,
            schema,
            self.order,
            raw=None,
            presence=presence,
            groups=self.groups,
            has_factor=has_factor,
            carried=carried,
        )
        return self._chunk_stage(df, schema, has_factor) if self.staged else df

    def _chunk_stage(self, df: DataFrame, schema: T.StructType, has_factor: bool) -> DataFrame:
        """The staged variants' rows after their last link's hooks, run chunk by chunk.

        *df* holds the emitted rows with their chunk; rows of other variants and
        presence rows pass unchanged.  The hooks see the rows of a chunk in series
        order, as they see samples (the ``CHUNK`` phase).  The
        window is partitioned like the chunk pass, so it adds a sort, no shuffle.
        """
        in_chunk = Window.partitionBy(*self.key, CHUNK).orderBy(*self.order)
        df = _with_neighbours(
            _with_times(df, self.order).withColumn(
                FIRST_IN_CHUNK, F.row_number().over(in_chunk) == 1
            ),
            in_chunk,
            self.order,
            (PREV_TS, PREV_TE, PREV_VALUE, NEXT_TS, NEXT_TE, NEXT_VALUE),
        )
        contexts = [
            (rule, self._context(rule, variants, has_factor, chunk_local=True))
            for rule, variants in _grouped(self.staged, lambda pushdown: pushdown.rule)
        ]
        passing = ~_member(self.staged, F.col(VARIANT_COL))
        df, kept = _rule_pass(df, contexts, extra=passing)
        return _emit(df, kept, schema, self.order, raw=passing)

    # --- stages ----------------------------------------------------------------------

    def _chunked(self, rows: DataFrame, variants: DataFrame) -> DataFrame:
        """Channel boundaries and each sample's chunk, with the raw sample columns.

        A channel with k producers gets k times as many chunks: its samples fan out
        per chunk before the rules' hooks (see :meth:`run`).
        """
        ts, te, value = self.order
        ts_d, te_d = F.col(ts).cast("double"), F.col(te).cast("double")
        matched = rows.join(F.broadcast(variants), on=self.channel_key)
        # The time range spans the finite times; a channel without a finite tend is
        # still cut by its tstart range.
        series = (
            matched.groupBy(*self.channel_key).agg(
                F.min(nan_to_null(ts_d)).alias("_pd_first"),
                F.greatest(F.max(nan_to_null(te_d)), F.max(nan_to_null(ts_d))).alias("_pd_end"),
                F.count(F.lit(1)).alias("_pd_count"),
                F.max(F.size(_copy_ids(self.group_of))).alias("_pd_k"),
            )
            # Only the channels shipping a variant of the groups; filtering the aggregate
            # keeps the broadcast of *variants* the same as for the other joins.
            .where(F.col("_pd_k") > 0)
        )
        first, end = F.col("_pd_first"), F.col("_pd_end")
        n_chunks = F.ceil(F.col("_pd_count") * F.col("_pd_k") / F.lit(self.chunk_rows))
        position = F.least(F.floor((ts_d - first) / (end - first) * n_chunks), n_chunks - 1)
        # Null and NaN tstarts go where the series order puts them: first and last.
        chunk = F.coalesce(
            F.when(ts_d.isNull(), F.lit(0).cast("long"))
            .when(F.isnan(ts_d), n_chunks - 1)
            .when(end > first, position),
            F.lit(0).cast("long"),
        )
        return matched.join(F.broadcast(series), on=self.channel_key).select(
            *self.channel_key, ts, te, value, chunk.alias(CHUNK)
        )

    def _chunk_scan(self, df: DataFrame) -> DataFrame:
        """Neighbours within the chunk, and each run's breaks and segments."""
        ts, te, value = self.order
        in_chunk = Window.partitionBy(*self.channel_key, CHUNK).orderBy(*self.order)
        running = in_chunk.rowsBetween(Window.unboundedPreceding, Window.currentRow)
        # The neighbour windows read the raw columns and cast their results.
        df = (
            df.withColumn(FIRST_IN_CHUNK, F.row_number().over(in_chunk) == 1)
            .withColumn(LAST_IN_CHUNK, F.lead(F.lit(True)).over(in_chunk).isNull())
            .withColumn("_pd_lag_ts", F.lag(ts).over(in_chunk).cast("double"))
            .withColumn("_pd_lag_te", F.lag(te).over(in_chunk).cast("double"))
            .withColumn("_pd_lag_value", F.lag(value).over(in_chunk))
            .withColumn("_pd_lead_ts", F.lead(ts).over(in_chunk).cast("double"))
            .withColumn("_pd_lead_te", F.lead(te).over(in_chunk).cast("double"))
            .withColumn("_pd_lead_value", F.lead(value).over(in_chunk))
            .withColumn(TS, F.col(ts).cast("double"))
            .withColumn(TE, F.col(te).cast("double"))
        )
        prev = Sample(
            F.col("_pd_lag_ts"), F.col("_pd_lag_te"), F.col("_pd_lag_value").cast("double")
        )
        cur = Sample(F.col(TS), F.col(TE), F.col(value).cast("double"))
        for run in self.runs:
            brk = F.col(run_col(run.name, "brk"))
            df = (
                df.withColumn(
                    run_col(run.name, "brk"),
                    F.when(F.col(FIRST_IN_CHUNK), F.lit(0).cast("long")).otherwise(
                        _breaks(run, prev, cur)
                    ),
                )
                .withColumn(run_col(run.name, "seg"), F.sum(brk).over(running))
                .withColumn(
                    run_col(run.name, "seg_start"),
                    F.last(F.when(brk == 1, F.col(TS)), ignorenulls=True).over(running),
                )
                .withColumn(run_col(run.name, "lead_brk"), F.lead(brk).over(in_chunk))
            )
        return df

    def _chunk_summaries(self, df: DataFrame) -> DataFrame:
        """One row per chunk with everything that crosses chunk boundaries."""
        order = F.struct(*self.order)
        sample = F.struct(
            F.col(TS).alias("tstart"),
            F.col(TE).alias("tend"),
            F.col(self.order[2]).cast("double").alias("value"),
        )
        block_brk, block_seg = F.col(run_col(BLOCK, "brk")), F.col(run_col(BLOCK, "seg"))
        # Head and tail are taken via the chunk window's flags, so the summaries always
        # run on the chunk-partitioned samples and share their read.
        head = F.when(F.col(FIRST_IN_CHUNK), F.lit(1))
        tail = F.when(F.col(LAST_IN_CHUNK), F.lit(1))
        aggregates = [
            F.max_by(sample, head).alias("_pd_head"),
            F.max_by(sample, tail).alias("_pd_tail"),
            F.max_by(block_brk, tail).alias("_pd_tail_brk"),
            F.count(F.lit(1)).alias("_pd_chunk_count"),
            # The block of the chunk's first sample: its last sample within the chunk.
            F.max_by(sample, F.when(block_seg == 0, order)).alias("_pd_seg0_last"),
            F.sum(F.when(block_seg == 0, 1).otherwise(0)).alias("_pd_seg0_count"),
        ]
        for run in self.runs:
            brk = F.col(run_col(run.name, "brk"))
            aggregates += [
                F.sum(brk).alias(run_col(run.name, "inner")),
                F.max(F.when(brk == 1, F.col(TS))).alias(run_col(run.name, "last_start")),
            ]
        chunks = df.groupBy(*self.channel_key, CHUNK).agg(*aggregates)

        by_chunk = Window.partitionBy(*self.channel_key).orderBy(CHUNK)
        before = by_chunk.rowsBetween(Window.unboundedPreceding, -1)
        so_far = by_chunk.rowsBetween(Window.unboundedPreceding, Window.currentRow)
        everything = by_chunk.rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
        later = (
            Window.partitionBy(*self.channel_key)
            .orderBy(F.col(CHUNK).desc())
            .rowsBetween(Window.unboundedPreceding, -1)
        )
        head, tail = F.col("_pd_head"), F.col("_pd_tail")
        for field in ("tstart", "tend", "value"):
            chunks = chunks.withColumn(
                f"_pd_prev_tail_{field}", F.lag(tail.getField(field)).over(by_chunk)
            ).withColumn(f"_pd_next_head_{field}", F.lead(head.getField(field)).over(by_chunk))
        prev_tail = Sample(*(F.col(f"_pd_prev_tail_{f}") for f in ("tstart", "tend", "value")))
        head_sample = Sample(*(head.getField(f) for f in ("tstart", "tend", "value")))
        keep = [*self.channel_key, CHUNK, "_pd_head", "_pd_tail"]
        keep += [f"_pd_prev_tail_{f}" for f in ("tstart", "tend", "value")]
        keep += [f"_pd_next_head_{f}" for f in ("tstart", "tend", "value")]
        for run in self.runs:
            head_brk = F.col(run_col(run.name, "head_brk"))
            inner = F.col(run_col(run.name, "inner"))
            starts_here = F.coalesce(
                F.col(run_col(run.name, "last_start")),
                F.when(head_brk == 1, head.getField("tstart")),
            )
            chunks = (
                chunks.withColumn(
                    run_col(run.name, "head_brk"),
                    _breaks(run, prev_tail, head_sample),
                )
                .withColumn(run_col(run.name, "breaks"), head_brk + inner)
                .withColumn(
                    run_col(run.name, "base"),
                    F.sum(run_col(run.name, "breaks")).over(so_far) - inner,
                )
                .withColumn(
                    run_col(run.name, "head_start"),
                    F.when(head_brk == 1, head.getField("tstart")).otherwise(
                        F.last(starts_here, ignorenulls=True).over(before)
                    ),
                )
                .withColumn(run_col(run.name, "next_head_brk"), F.lead(head_brk).over(by_chunk))
                .withColumn(
                    run_col(run.name, "total"), F.sum(run_col(run.name, "breaks")).over(everything)
                )
            )
            keep += [
                run_col(run.name, c)
                for c in ("head_brk", "base", "head_start", "next_head_brk", "total")
            ]

        # Block ends, from the block's last sample (see _block_end_at), wrapped in a
        # struct: a block's end may be null, and must not be mistaken for none.
        head_brk = F.col(run_col(BLOCK, "head_brk")) == 1
        count = F.col("_pd_chunk_count")
        tail_single = F.when(count == 1, head_brk).otherwise(F.col("_pd_tail_brk") == 1)
        seg0_single = (F.col("_pd_seg0_count") == 1) & head_brk
        tail_ends = F.coalesce(F.col(run_col(BLOCK, "next_head_brk")) == 1, F.lit(True))
        tail_end = _found(_block_end_at(tail, tail_single))
        chunks = (
            chunks.withColumn(COUNT, F.sum(count).over(everything))
            .withColumn(LAST, F.last(tail).over(everything))
            # The end of the block the chunk starts in, if that block ends here.
            .withColumn(
                "_pd_first_end",
                F.when(
                    F.col(run_col(BLOCK, "inner")) > 0,
                    _found(_block_end_at(F.col("_pd_seg0_last"), seg0_single)),
                ).when(tail_ends, tail_end),
            )
            .withColumn(
                "_pd_tail_block_end",
                F.when(tail_ends, tail_end).otherwise(
                    F.last("_pd_first_end", ignorenulls=True).over(later)
                ),
            )
        )
        return chunks.select(*keep, COUNT, LAST, "_pd_tail_block_end")

    def _resolve_neighbours_and_runs(self, df: DataFrame) -> DataFrame:
        """Neighbours and run facts of every sample, across chunk boundaries."""
        first, last = F.col(FIRST_IN_CHUNK), F.col(LAST_IN_CHUNK)
        df = (
            df.withColumn(
                PREV_TS,
                F.when(first, F.col("_pd_prev_tail_tstart")).otherwise(F.col("_pd_lag_ts")),
            )
            .withColumn(
                PREV_TE, F.when(first, F.col("_pd_prev_tail_tend")).otherwise(F.col("_pd_lag_te"))
            )
            .withColumn(
                PREV_VALUE,
                F.when(first, F.col("_pd_prev_tail_value")).otherwise(
                    F.col("_pd_lag_value").cast("double")
                ),
            )
            .withColumn(
                NEXT_TS,
                F.when(last, F.col("_pd_next_head_tstart")).otherwise(F.col("_pd_lead_ts")),
            )
            .withColumn(
                NEXT_TE, F.when(last, F.col("_pd_next_head_tend")).otherwise(F.col("_pd_lead_te"))
            )
            .withColumn(
                NEXT_VALUE,
                F.when(last, F.col("_pd_next_head_value")).otherwise(
                    F.col("_pd_lead_value").cast("double")
                ),
            )
        )
        for run in self.runs:

            def c(name: str, run: _Run = run) -> Column:
                return F.col(run_col(run.name, name))

            df = (
                df.withColumn(
                    run_col(run.name, "starts"),
                    F.when(first, c("head_brk") == 1).otherwise(c("brk") == 1),
                )
                .withColumn(run_col(run.name, "id"), c("base") + c("seg"))
                .withColumn(
                    run_col(run.name, "start"), F.coalesce(c("seg_start"), c("head_start"))
                )
                .withColumn(
                    run_col(run.name, "next_starts"),
                    F.when(last, c("next_head_brk") == 1).otherwise(c("lead_brk") == 1),
                )
                .withColumn(run_col(run.name, "is_last"), c("id") == c("total"))
            )
        # The last sample of a block (also the series' last sample).
        return df.withColumn(
            run_col(BLOCK, "ends"),
            F.coalesce(F.col(run_col(BLOCK, "next_starts")), F.lit(True)),
        )

    def _with_block_end(self, df: DataFrame) -> DataFrame:
        """Each kept sample's block end: the nearest block end at or after it.

        Every block's last sample is kept, so within a chunk a reverse scan over
        the kept samples finds it; a block that continues past the chunk ends
        where the chunk summary says.
        """
        reverse = (
            Window.partitionBy(*self.key, CHUNK)
            .orderBy(*[F.col(c).desc() for c in self.order])
            .rowsBetween(Window.unboundedPreceding, Window.currentRow)
        )
        here = F.when(
            F.col(run_col(BLOCK, "ends")),
            _found(
                _block_end_at(
                    F.struct(F.col(TS).alias("tstart"), F.col(TE).alias("tend")),
                    F.col(run_col(BLOCK, "starts")),
                )
            ),
        )
        found = F.coalesce(
            F.last(here, ignorenulls=True).over(reverse), F.col("_pd_tail_block_end")
        )
        return df.withColumn(BLOCK_END, found.getField("end"))


def _row_branch(
    rows: DataFrame,
    groups: Sequence[ProducerGroup],
    config,
    schema: T.StructType,
    has_factor: bool = False,
) -> DataFrame:
    """Raw rows unchanged, and the derived rows of the per-sample producer *groups*.

    *rows* are tagged with :data:`VARIANT_COL`, one copy per group (and the raw rows);
    *schema* gives the output columns.  *has_factor* tells whether *rows* carry
    :data:`FACTOR_COL`.
    """
    if not groups:
        return rows
    key = [config.container_id_col, config.channel_id_col, VARIANT_COL]
    order = [config.tstart_col, config.tend_col, config.value_col]
    contexts = [
        (rule, SeriesContext(rule, producers, key, order, False, {}, has_factor=has_factor))
        for rule, producers in _by_rule(groups)
    ]
    df, kept = _rule_pass(
        _with_times(rows, order), contexts, extra=F.col(VARIANT_COL) == RAW_VARIANT
    )
    return _emit(
        df,
        kept,
        schema,
        order,
        raw=F.col(VARIANT_COL) == RAW_VARIANT,
        groups=groups,
        has_factor=has_factor,
    )


@dataclass(frozen=True)
class FinishLevel:
    """One level of the finishing pass.

    Attributes
    ----------
    links : Mapping[int, Pushdown]
        By variant id, the link whose ``CONTAINER`` hooks run at this level.
    steps : Mapping[int, tuple of Pushdown]
        By variant id, the links whose row-local steps then run on the finished rows, in
        order.
    """

    links: Mapping[int, Pushdown]
    steps: Mapping[int, tuple[Pushdown, ...]]


def finish_levels(plan: PushdownPlan) -> list[FinishLevel]:
    """The levels of the plan's finishing pass, from the first.

    A variant that finishes runs the ``CONTAINER`` hooks of its pass head
    (:attr:`~.pushdown.Pushdown.pass_head`) at the first level.  Above it, a link's
    ``ROW`` phase is a step on the finished rows of the current level and its
    ``CONTAINER`` phase runs at the next level.
    """
    links: list[dict[int, Pushdown]] = []
    steps: list[dict[int, list[Pushdown]]] = []
    for vid, pushdown in sorted(plan.pushdowns_by_variant.items()):
        if not pushdown.finishes:
            continue
        level = -1
        head = pushdown.pass_head
        for link in (head, *pushdown.tail):
            # The pass head's other phases ran in the pass; computes() admits only ROW and
            # CONTAINER phases above it.
            for phase in (Phase.CONTAINER,) if link is head else link.contract.phases:
                if phase is Phase.CONTAINER:
                    level += 1
                    if level == len(links):
                        links.append({})
                        steps.append({})
                    links[level][vid] = link
                else:
                    steps[level].setdefault(vid, []).append(link)
    return [
        FinishLevel(level_links, {vid: tuple(s) for vid, s in level_steps.items()})
        for level_links, level_steps in zip(links, steps, strict=True)
    ]


def series_order(config) -> list[Column]:
    """Sort keys of a channel's rows as the UDF's cache orders them.

    By ``tstart``, then ``tend``, NaN and null last and equal to each other, as
    ``numpy.lexsort`` orders float64 arrays.
    """

    def keys(col: str) -> list[Column]:
        as_double = F.col(col).cast("double")
        missing = as_double.isNull() | F.isnan(as_double)
        return [missing, F.when(~missing, as_double)]

    return [*keys(config.tstart_col), *keys(config.tend_col)]


def finish_rows(df: DataFrame, plan: PushdownPlan, config) -> DataFrame:
    """Apply the finishing pass of the plan's rules to the shipped rows *df*.

    Each finishing rule sees all derived rows of each of its series (one channel's
    rows of one variant in a container) in order (:func:`series_order`), through a
    :class:`~.context.RowsContext`, and decides which rows are shipped and what
    they hold.  Rows of other variants pass unchanged; all columns of *df* are kept.

    The pass runs in levels (:func:`finish_levels`): links above a chain's first link
    with a ``CONTAINER`` phase see the rows the level below shipped, and row-local steps
    run on a level's finished rows.

    The window is partitioned by container, channel and variant: called on rows
    already partitioned by container, it adds one sort, no shuffle, and leaves the
    rows sorted by container, channel and variant.  Every level reuses its sort keys:
    a link with a finishing link above it keeps the series order
    (:func:`~.contract.order_kept`), so the keys order the rows of every level.

    Parameters
    ----------
    df : pyspark.sql.DataFrame
        Shipped rows with :data:`VARIANT_COL` (see :func:`apply_pushdowns`), possibly
        with further columns.
    plan : PushdownPlan
        The solve's pushdown plan.
    config : SolverConfig
        Provides the internal column names.

    Returns
    -------
    pyspark.sql.DataFrame
        *df* with the finishing rules' rows replaced by their finished rows.
    """
    levels = finish_levels(plan)
    if not levels:
        return df
    columns = df.columns
    # Read once: the levels keep the columns' types.
    types = {field.name: field.dataType for field in df.schema.fields}
    # The sort keys as columns: windows ordered by the same columns share one sort.
    order = series_order(config)
    keys = [f"_pd_row_key{i}" for i in range(len(order))]
    for name, key in zip(keys, order, strict=True):
        df = df.withColumn(name, key)
    series = Window.partitionBy(
        config.container_id_col, config.channel_id_col, VARIANT_COL
    ).orderBy(*keys)
    for number, level in enumerate(levels, start=1):
        # The next level orders by the same keys.
        kept = columns if number == len(levels) else [*columns, *keys]
        df = _finish_level(df, level, series, config, types, kept)
    return df


def _finish_level(
    df: DataFrame,
    level: FinishLevel,
    series: WindowSpec,
    config,
    types: Mapping[str, T.DataType],
    columns: Sequence[str],
) -> DataFrame:
    """*df* after the finishing level *level*, with only *columns*."""
    ts, te, val = config.tstart_col, config.tend_col, config.value_col
    # Each level drops its own columns, so the next one can reuse their names.
    contexts = [
        (rule, RowsContext(rule, links, series))
        for rule, links in _grouped(level.links, lambda link: link.rule)
    ]
    finishing = _member(level.links, F.col(VARIANT_COL))
    df = _with_active(df, contexts)

    for name, col in ((ROW_TS, ts), (ROW_TE, te), (ROW_VALUE, val)):
        df = df.withColumn(name, F.col(col).cast("double"))
    df = (
        _with_neighbours(
            df,
            series,
            (ts, te, val),
            (ROW_PREV_TS, ROW_PREV_TE, ROW_PREV_VALUE, ROW_NEXT_TS, ROW_NEXT_TE, ROW_NEXT_VALUE),
        )
        .withColumn(ROW_FIRST, F.lag(F.lit(True)).over(series).isNull())
        .withColumn(ROW_LAST, F.lead(F.lit(True)).over(series).isNull())
    )
    for rule, ctx in contexts:
        df = _with_rule_columns(df, ctx, rule.finish_columns(ctx))
    keep = ~finishing
    row = None
    for rule, ctx in contexts:
        keep = keep | (ctx.active & F.coalesce(rule.finish_keep(ctx), F.lit(False)))
        row = (
            F.when(ctx.active, rule.finish_row(ctx))
            if row is None
            else row.when(ctx.active, rule.finish_row(ctx))
        )
    df = _guarded_where(df, keep)
    df = df.withColumn(_ELEMENT, row)
    if level.steps:
        df = _finish_steps(df, level.steps)
    element = F.col(_ELEMENT)

    def out(col: str) -> Column:
        field = {ts: "tstart", te: "tend", val: "value"}.get(col)
        if field is None:
            return F.col(col)
        derived = element.getField(field).cast(types[col])
        if field != "value":
            # Times left out of the element keep the row's own.
            derived = F.coalesce(derived, F.col(col))
        return F.when(finishing, derived).otherwise(F.col(col)).alias(col)

    return df.select(*[out(c) for c in columns])


def _finish_steps(df: DataFrame, steps: Mapping[int, tuple[Pushdown, ...]]) -> DataFrame:
    """*df* with the finished row of each row (:data:`_ELEMENT`) through its variant's *steps*.

    Each step sees the row as the steps before it left it.  The hooks are built once per
    template (:func:`~.context._per_variant`); rows a step drops are filtered out.  The
    finishing pass carries no conversion factor: such links never convert (:func:`computes`).
    """
    ctx = StepContext(False)
    kept = []
    for depth in range(max(map(len, steps.values()))):
        links = {vid: chain[depth] for vid, chain in steps.items() if len(chain) > depth}
        element = F.col(_ELEMENT)
        view = _step_view(element, F.col(ROW_TS), F.col(ROW_TE))
        stepping = _member(links, F.col(VARIANT_COL))
        if any(_overrides(link.rule, "step_keep") for link in links.values()):
            holds = _per_variant(
                links,
                lambda link: (
                    _step_keep(link, view, ctx)
                    if _overrides(link.rule, "step_keep")
                    else F.lit(True)
                ),
            )
            # As a column: the steps above it see the element this step makes.
            name = f"_pd_step_kept{depth}"
            df = df.withColumn(name, ~stepping | F.coalesce(holds, F.lit(False)))
            kept.append(F.col(name))
        if any(_overrides(link.rule, "step_row") for link in links.values()):
            stepped = _per_variant(
                links,
                lambda link: (
                    _step_row(link, element, view, ctx)
                    if _overrides(link.rule, "step_row")
                    else element
                ),
            )
            df = df.withColumn(_ELEMENT, F.when(stepping, stepped).otherwise(element))
    return _guarded_where(df, reduce(lambda a, b: a & b, kept)) if kept else df


def _guarded_where(df: DataFrame, keep: Column) -> DataFrame:
    """The rows of *df* where *keep* holds, the condition behind a guard (like :func:`_keep`).

    The filter must not inline the rule columns it reads.
    """
    return df.withColumn(_KEPT, F.when(F.spark_partition_id() >= 0, keep)).where(F.col(_KEPT))


# --- helpers shared by both branches ------------------------------------------------


def _with_times(df: DataFrame, order: Sequence[str]) -> DataFrame:
    """*df* with the ``tstart`` / ``tend`` columns of *order* as double, as rules see them."""
    return df.withColumn(TS, F.col(order[0]).cast("double")).withColumn(
        TE, F.col(order[1]).cast("double")
    )


def _with_neighbours(
    df: DataFrame, window: WindowSpec, columns: Sequence[str], names: Sequence[str]
) -> DataFrame:
    """*df* with the previous and next row's *columns* over *window*, as double.

    *names* are the output columns: the previous row's *columns*, then the next row's.
    """
    shifted = [(F.lag, c) for c in columns] + [(F.lead, c) for c in columns]
    for name, (shift, col) in zip(names, shifted, strict=True):
        df = df.withColumn(name, shift(col).over(window).cast("double"))
    return df


def _rule_pass(df: DataFrame, contexts, extra: Column) -> tuple[DataFrame, list]:
    """The rules' ``row_columns``, ``keep`` and ``kept_columns`` on *df*.

    *extra* marks rows kept regardless.  Returns the kept rows and the rules' kept-stage
    contexts, for :func:`_emit`.
    """
    df = _with_active(df, contexts)
    for rule, ctx in contexts:
        df = _with_rule_columns(df, ctx, rule.row_columns(ctx))
    df = _keep(df, contexts, extra=extra)
    kept = [(rule, ctx.kept_stage()) for rule, ctx in contexts]
    for rule, ctx in kept:
        df = _with_rule_columns(df, ctx, rule.kept_columns(ctx))
    return df, kept


def _with_active(df: DataFrame, contexts) -> DataFrame:
    """*df* with each context's :attr:`~.context.SeriesContext.active` column, computed once.

    Every hook column of a rule is guarded by it; as a column, the guard is one load each.
    """
    for rule, ctx in contexts:
        df = df.withColumn(active_name(rule, isinstance(ctx, RowsContext)), ctx.active_value)
    return df


def _with_rule_columns(df: DataFrame, ctx: SeriesContext, columns: Mapping[str, Column]):
    """Add a rule's columns, defined for the rule's samples only."""
    for name, column in columns.items():
        df = df.withColumn(ctx.name(check_name("column", name)), F.when(ctx.active, column))
    return df


def _keep_col(rule: PushdownRule) -> str:
    return f"_pd_keep__{rule.name}"


def _keep(df: DataFrame, contexts, extra: Column) -> DataFrame:
    """Drop the samples no rule keeps (*extra* marks samples kept regardless).

    The filter reads a flag column behind an always-true non-deterministic guard.
    Spark pushes filters through deterministic projections by substituting their
    column definitions, without a cost check; rule columns that refer to each other
    several times would then multiply into one huge condition.  The guard stops the
    pushdown, so the rule columns are computed once, in their own projections.
    """
    keep = extra
    for rule, ctx in contexts:
        df = df.withColumn(
            _keep_col(rule), F.coalesce(F.when(ctx.active, rule.keep(ctx)), F.lit(False))
        )
        keep = keep | F.col(_keep_col(rule))
    # spark_partition_id() is never negative; Spark folds comparisons on rand() away.
    guarded = F.when(F.spark_partition_id() >= 0, keep)
    return df.withColumn(_KEPT, guarded).where(F.col(_KEPT)).drop(_KEPT)


def _emit(
    df: DataFrame,
    contexts,
    schema: T.StructType,
    order: Sequence[str],
    raw: Column | None,
    presence: Column | None = None,
    groups: Sequence[ProducerGroup] = (),
    has_factor: bool = False,
    carried: Sequence[str] = (),
) -> DataFrame:
    """Explode the rules' emitted rows into rows with the columns and types of *schema*.

    *raw* marks rows passed through unchanged; *presence* the rows that also ship
    their channel's :data:`PRESENCE_VARIANT` row (a copy of the sample).  With
    *groups*, :data:`VARIANT_COL` holds a row's producer group, and what its producer
    emits becomes the rows of the group's variants (:func:`_group_rows`);
    *has_factor* tells whether the rows carry :data:`FACTOR_COL`.  The *carried*
    columns follow the columns of *schema*, unchanged.
    """
    elements = None
    for rule, ctx in contexts:
        emitted = F.when(F.col(_keep_col(rule)), rule.emit(ctx))
        elements = (
            F.when(ctx.active, emitted) if elements is None else elements.when(ctx.active, emitted)
        )
    # Elements carry the variant they ship as where it is not the row's own.
    tagged = presence is not None or _shared(groups) or bool(_stepping(groups))
    df, elements = _group_rows(df, elements, groups, tagged, has_factor)
    original = F.lit(False) if raw is None else raw
    if raw is not None:
        # One placeholder element keeps each raw row.
        elements = F.when(raw, F.array(_element(tagged))).otherwise(elements)
    if presence is not None:
        # The presence element copies the sample.
        elements = F.when(
            presence, F.concat(elements, F.array(_element(tagged, PRESENCE_VARIANT)))
        ).otherwise(elements)
        original = original | F.coalesce(
            F.col(_ELEMENT).getField(_TAG) == PRESENCE_VARIANT, F.lit(False)
        )
    element = F.col(_ELEMENT)
    fields = dict(zip(order, ("tstart", "tend", "value"), strict=True))

    def out(col: str) -> Column:
        if col not in df.columns:
            # Columns beyond the channel-data shape (e.g. POI string values) are not
            # carried through the series scan; derived rows have none.
            return F.lit(None).cast(schema[col].dataType).alias(col)
        if col == VARIANT_COL and tagged:
            return F.coalesce(element.getField(_TAG), F.col(col)).alias(col)
        if col not in fields:
            return F.col(col)
        derived = element.getField(fields[col]).cast(schema[col].dataType)
        # Times left out of an element keep the sample's own.
        keep = (
            original
            if fields[col] == "value"
            else original | element.getField(fields[col]).isNull()
        )
        return F.when(keep, F.col(col)).otherwise(derived).alias(col)

    return df.withColumn(_ELEMENT, F.explode(elements)).select(
        *[out(c) for c in schema.fieldNames()], *carried
    )


def _element(tagged: bool, variant: int | None = None) -> Column:
    """A placeholder element standing for the sample itself, tagged with *variant* if *tagged*."""
    element = SeriesContext.element()
    return _tagged(element, variant) if tagged else element


def _tagged(element: Column, variant: int | Column | None) -> Column:
    """*element* with the variant it ships as (``None``: the row's own :data:`VARIANT_COL`)."""
    return F.struct(
        *[element.getField(f).alias(f) for f in ("tstart", "tend", "value")],
        F.lit(variant).cast(T.IntegerType()).alias(_TAG),
    )


def _tag(rows: Column, variant: int | Column | None) -> Column:
    """The array *rows* (null: no rows) with every element tagged with *variant*."""
    return F.transform(
        F.coalesce(rows, F.array().cast(T.ArrayType(_ELEMENT_TYPE))),
        lambda e: _tagged(e, variant),
    )


def _group_rows(
    df: DataFrame,
    emitted: Column | None,
    groups: Sequence[ProducerGroup],
    tagged: bool,
    has_factor: bool,
) -> tuple[DataFrame, Column | None]:
    """The rows each sample ships for the variants of its producer group.

    *emitted* is what the sample's producer emits.  Without chained or shared variants these
    are the rows (tagged as the row's own if *tagged*); otherwise each sample builds the rows
    of the variants of its group that its channel ships (:func:`_template_rows`), so that
    neither the code nor the work per sample grows with the variants of other channels.

    Returns *df*, with the columns the rows refer to, and the rows.
    """
    if not _stepping(groups):
        if emitted is None or not tagged:
            return df, emitted
        return df, _tag(emitted, None)
    # Emitted once, as a column: each variant's steps read it.
    df = df.withColumn(_EMITTED, emitted)
    return df, _template_rows(F.col(_EMITTED), groups, has_factor)


def _stepping(groups: Sequence[ProducerGroup]) -> list[ProducerGroup]:
    """The *groups* whose rows are not only what their producer emits."""
    return [
        group
        for group in groups
        if len(group.variants) > 1 or any(len(p.pass_chain) > 1 for p in group.variants.values())
    ]


def _template_rows(rows: Column, groups: Sequence[ProducerGroup], has_factor: bool) -> Column:
    """The tagged rows a sample ships for the variants of its group that its channel ships.

    *rows* is what the sample's producer emits.  Each such variant gets them through the
    steps of its chain above the producer, up to its pass head (:func:`_step`), built once per
    chain template with the variant's data parameters looked up by its id
    (:func:`~.context._templated`).
    """
    chains = {vid: p.pass_chain for group in groups for vid, p in group.variants.items()}
    by_template: dict[tuple, list[int]] = {}
    for vid, chain in sorted(chains.items()):
        # The last link's template covers the chain; a producer alone has no steps.
        by_template.setdefault(chain[-1].template if len(chain) > 1 else (), []).append(vid)
    templates = list(by_template.values())
    index_of = {vid: i for i, vids in enumerate(templates) for vid in vids}

    def variant_rows(vid: Column) -> Column:
        index = _lookup(index_of, vid) if len(templates) > 1 else None
        result = None
        for i, vids in enumerate(templates):
            stepped = rows
            for depth in range(1, len(chains[vids[0]])):
                link = _templated({v: chains[v][depth] for v in vids}, vids, vid)
                stepped = _step(link, stepped, has_factor)
            tagged = _tag(stepped, vid)
            if index is None:
                return tagged
            branch = index == F.lit(i)
            result = F.when(branch, tagged) if result is None else result.when(branch, tagged)
        return result

    if not _shared(groups):
        # A group of one variant has its variant's id.
        return variant_rows(F.col(VARIANT_COL))
    group_of = _group_of(groups)
    ids = F.filter(F.col(VARIANTS_COL), lambda vid: _lookup(group_of, vid) == F.col(VARIANT_COL))
    return F.flatten(F.transform(ids, variant_rows))


def _breaks(run: _Run, prev: Sample, cur: Sample) -> Column:
    """1 where *cur* starts a new run after *prev* (a null break counts as one)."""
    return F.coalesce(run.breaks(prev, cur), F.lit(True)).cast("long")


def _flag(name: str) -> Column:
    return F.coalesce(F.col(name), F.lit(False))


def _found(end: Column) -> Column:
    """*end* in a struct that is not null even when *end* is."""
    return F.struct(end.alias("end"))


def _block_end_at(last_sample: Column, single: Column) -> Column:
    """``nanmax`` of a block's ``tend`` values, from its last sample.

    Within a block every ``tend`` equals the next sample's ``tstart``, so the
    maximum is the last ``tend`` or, for blocks of several samples, the last
    ``tstart`` if larger (NaN ``tend`` ignored).
    """
    tend = nan_to_null(last_sample.getField("tend"))
    return F.when(single, tend).otherwise(F.greatest(last_sample.getField("tstart"), tend))
