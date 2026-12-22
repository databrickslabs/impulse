"""The sync pass: the sync trees of a plan (:mod:`.sync`) computed on the channel data.

Per solve, for the channels feeding the trees (:data:`~.sync.FEEDS_COL`):

1. **Chunks.** Per (container, group), the group's time range is cut into equal slices sized by
   its rows, a sample counted once per leaf it feeds; the samples shuffle once by
   (container, group, chunk).
2. **Leaves.** Each sample becomes one row per leaf its channel feeds.  A comparison leaf
   selects samples and computes their merged intervals as runs: a selected sample continues the
   previous one's run if that one is selected too and it starts at or before its end; the run's
   start is carried forward and its end backward.
3. **One summary aggregate** per (container, group, chunk, channel, leaf) carries what crosses
   chunk edges: run starts and ends, each leaf's last element.
4. **Sweep.** The rows starting an element (every sample, the first sample of a run) are copied
   into the trees and roles they feed and swept per (container, group, chunk, tree) in time
   order, later roles first at equal starts.  A row emits a segment if it starts it and its
   tree's fold holds; the fold steps (one per sync node, nested ones first, with the scalar maps
   between them) are evaluated in higher-order functions, so the generated code stays small.
   A union (``|``) emits both inputs' elements instead; the finishing pass merges them.
5. **Shipping.** The links above a tree run as row-local steps on the emitted rows, built once
   per template; a pass head with a ``CHUNK`` phase (a comparison's pieces) then runs its hooks
   on each slice's rows.  Rows ship on the channel of the first input present in the container;
   each channel feeding a tree ships a presence row.

Comparisons follow numpy (NaN compares false, Spark would order it above numbers), ``min`` and
``max`` follow Python's builtins (the first operand wins on NaN), and null times read as NaN, as
in the UDF.

Known limitations outside the input contract, where trees of two leaves stay exact: with
zero-duration samples inside a series, a tree of three or more leaves can miss the closed last
point of its result, which pandas keeps; with NaN ends inside a series, the segments of a node
nested on the right can overlap, and pandas pairs the left input with each of them, the fold with
the one held last.
"""

from __future__ import annotations

import math

import pyspark.sql.functions as F
import pyspark.sql.types as T
from pyspark.sql import Column, DataFrame, Window

from .context import (
    CHUNK,
    ELEMENT_TYPE,
    TE,
    TS,
    Sample,
    StepContext,
    _lookup,
    _per_variant,
    _templated,
    converted,
    nan_to_null,
)
from .contract import Phase
from .pipeline import _opaque_join, _stepped_rows, chunk_stage
from .pushdown import FACTOR_COL, PRESENCE_VARIANT, VARIANT_COL, Pushdown
from .rules.condition import ConditionPushdownRule
from .rules.map import MapPushdownRule
from .sync import (
    FEEDS_COL,
    SyncLayout,
    Tree,
    build_tree,
    feed_field,
    leaf_links,
    steps_above,
    tree_roles,
)

#: The in-chunk run columns of :meth:`SyncPass._runs`, as constants when no leaf runs.
_NO_RUNS = {
    "_ps_p_in": "struct<ts:double,te:double>",
    "_ps_first_sel": "boolean",
    "_ps_joined_in": "boolean",
    "_ps_rs_in": "boolean",
    "_ps_rs_ts_in": "double",
    "_ps_next_joined_in": "boolean",
    "_ps_sel_after_in": "int",
    "_ps_last_sel": "boolean",
    "_ps_ends_in": "boolean",
    "_ps_re_in": "struct<v:double>",
    "_ps_rs_after_in": "int",
}

_G, _CH, _LEAF, _NODE, _ROLE = "_ps_group", "_ps_chunk", "_ps_leaf", "_ps_node", "_ps_role"
_TS, _TE, _V, _SEL, _RUNS = "_ps_ts", "_ps_te", "_ps_v", "_ps_sel", "_ps_runs"
_E, _OUT, _FEED = "_ps_e", "_ps_out", "_ps_feed"
#: The row facts of the summary, as the leaf rows read them.
_ROW_FACTS = {
    "_ps_joined_first": "_ps_joined_first",
    "_ps_carry_rs_ts": "_ps_carry_rs_ts",
    "_ps_ends_last": "_ps_ends_last",
    "_ps_later_first_end": "_ps_later_first_end",
    "_ps_special_here": "_ps_special_here",
    "_ps_ls_ts": "_ps_ls.ts",
    "_ps_ls_te": "_ps_ls.te",
    "_ps_fs_ts": "_ps_fs.ts",
    "_ps_rs_later": "_ps_rs_later",
    "_ps_chunks_later": "_ps_chunks_later",
    "_ps_lrow_ts": "_ps_lrow.ts",
}
_NO_ELEMENTS = T.ArrayType(ELEMENT_TYPE)


def _ok(*cols: Column) -> Column:
    """Whether no column of *cols* is NaN."""
    out = ~F.isnan(cols[0])
    for col in cols[1:]:
        out = out & ~F.isnan(col)
    return out


def _lt(a: Column, b: Column) -> Column:
    """``a < b`` as numpy compares: false with NaN; never null."""
    return F.coalesce((a < b) & _ok(a, b), F.lit(False))


def _le(a: Column, b: Column) -> Column:
    """``a <= b`` as numpy compares: false with NaN; never null."""
    return F.coalesce((a <= b) & _ok(a, b), F.lit(False))


def _eq(a: Column, b: Column) -> Column:
    """``a == b`` as numpy compares: false with NaN; never null."""
    return F.coalesce((a == b) & _ok(a, b), F.lit(False))


def _guard(column: Column) -> Column:
    """*column* behind an always-true non-deterministic guard, so Spark does not inline it."""
    return F.when(F.spark_partition_id() >= 0, column)


def _isolated(column: Column) -> Column:
    """*column* evaluated in a higher-order function, which Spark interprets.

    Whole-stage codegen does not split the projections of the sweep into methods, so its
    generated code would grow with the fold; interpreted, the fold is one call.
    """
    return F.element_at(F.transform(F.array(F.lit(0)), lambda _: column), 1)


class SyncPass:
    """Computes the sync trees of a plan on the channel data.

    Parameters
    ----------
    layout : SyncLayout
        The plan's sync trees.
    config : SolverConfig
        Provides the internal column names.
    chunk_rows : int
        Average number of leaf rows per chunk of a group.
    """

    def __init__(self, layout: SyncLayout, config, chunk_rows: int):
        if chunk_rows < 1:
            raise ValueError(f"chunk_rows must be >= 1, got {chunk_rows}")
        self.layout = layout
        self.config = config
        self.chunk_rows = chunk_rows
        self.key = [config.container_id_col, config.channel_id_col]

    def run(self, rows: DataFrame, feeds: DataFrame, schema: T.StructType) -> DataFrame:
        """The rows of the plan's sync variants and presence rows, with *schema*'s columns.

        *rows* holds the channel data; *feeds* ``(container_id, channel_id, FEEDS_COL)`` and
        optionally :data:`FACTOR_COL`, one row per matched channel.
        """
        cid, _ = self.key
        feeds = feeds.where(F.size(FEEDS_COL) > 0)
        has_factor = FACTOR_COL in feeds.columns
        df = self._chunked(rows, feeds)
        df = df.join(F.broadcast(feeds), on=self.key)
        df = self._runs(self._leaves(df, has_factor))
        # One struct for both consumers, behind the guard: with the column pruning of each
        # consumer, Spark would compute the summary aggregate twice.
        facts = self._summary(df).select(
            *self._leaf_key,
            _guard(
                F.struct(
                    *[F.col(c).alias(name) for name, c in _ROW_FACTS.items()], "_ps_chunk_elem"
                )
            ).alias("_ps_facts"),
        )
        df = _opaque_join(df, facts, self._leaf_key)
        df = df.select("*", *[F.col(f"_ps_facts.{name}").alias(name) for name in _ROW_FACTS])
        df = self._elements(df.drop("_ps_facts"))
        df = _opaque_join(df, self._carries(facts, feeds), [cid, _G, _CH, _NODE])
        out = self._ship(self._sweep(df), feeds, schema)
        return out.unionByName(self._presence(feeds, schema))

    @property
    def _leaf_key(self) -> list[str]:
        cid, chid = self.key
        return [cid, _G, _CH, chid, _LEAF]

    # --- 1: chunks and the shuffle ----------------------------------------------------------

    def _chunked(self, rows: DataFrame, feeds: DataFrame) -> DataFrame:
        cid, chid = self.key
        ts, te, value = self.config.tstart_col, self.config.tend_col, self.config.value_col
        matched = rows.join(F.broadcast(feeds), on=self.key)
        groups = F.array_distinct(F.transform(F.col(FEEDS_COL), lambda f: feed_field(f, "group")))
        matched = matched.withColumn(_G, F.explode(groups))
        ts_d, te_d = F.col(ts).cast("double"), F.col(te).cast("double")
        # A sample counts once per leaf it feeds in the group.
        leaves = F.array_distinct(
            F.transform(
                F.filter(F.col(FEEDS_COL), lambda f: feed_field(f, "group") == F.col(_G)),
                lambda f: feed_field(f, "leaf"),
            )
        )
        bounds = matched.groupBy(cid, _G).agg(
            F.min(nan_to_null(ts_d)).alias("_ps_first"),
            F.greatest(F.max(nan_to_null(te_d)), F.max(nan_to_null(ts_d))).alias("_ps_end"),
            F.sum(F.size(leaves)).alias("_ps_rows"),
        )
        first, end = F.col("_ps_first"), F.col("_ps_end")
        n_chunks = F.greatest(F.ceil(F.col("_ps_rows") / F.lit(self.chunk_rows)), F.lit(1))
        position = F.least(F.floor((ts_d - first) / (end - first) * n_chunks), n_chunks - 1)
        chunk = F.coalesce(
            # Null and NaN times sort last, as in the UDF: the group's last chunk.
            F.when(ts_d.isNull() | F.isnan(ts_d), n_chunks - 1).when(end > first, position),
            F.lit(0).cast("long"),
        )
        return (
            matched.join(F.broadcast(bounds), on=[cid, _G])
            .select(cid, chid, ts, te, value, _G, chunk.cast("long").alias(_CH))
            .repartition(cid, _G, _CH)
        )

    # --- 2: leaves --------------------------------------------------------------------------

    def _leaves(self, df: DataFrame, has_factor: bool) -> DataFrame:
        value = self.config.value_col
        nan = F.lit(math.nan)
        mine = F.filter(F.col(FEEDS_COL), lambda f: feed_field(f, "group") == F.col(_G))
        df = (
            df.withColumn(_TS, F.coalesce(F.col(self.config.tstart_col).cast("double"), nan))
            .withColumn(_TE, F.coalesce(F.col(self.config.tend_col).cast("double"), nan))
            .withColumn(
                _LEAF,
                F.explode(F.array_distinct(F.transform(mine, lambda f: feed_field(f, "leaf")))),
            )
        )

        def evaluate(leaf: Pushdown) -> Column:
            v = F.col(value).cast("double")
            selected = F.lit(True)
            done = False
            for link in leaf_links(leaf):
                ctx = StepContext(has_factor and link.converts)
                done = done or link.converts
                row = Sample(F.col(_TS), F.col(_TE), v)
                if isinstance(link.rule, MapPushdownRule):
                    v = link.rule.step_row(link, row, ctx)["value"]
                elif isinstance(link.rule, ConditionPushdownRule):
                    selected = selected & link.rule.step_keep(link, row, ctx)
            if not done and has_factor and leaf.selector.uses_alias:
                # A raw input of an aliased selector: its values converted, as the UDF loads them.
                v = converted(v, F.col(FACTOR_COL).cast("double"), F.lit(True))
            return F.struct(v.alias("v"), F.coalesce(selected, F.lit(False)).alias("s"))

        evaluated = _per_variant(self.layout.leaves, evaluate, key=F.col(_LEAF))
        runs = F.coalesce(_lookup(self.layout.runs, F.col(_LEAF)), F.lit(False))
        return (
            df.withColumn("_ps_eval", _guard(evaluated))
            .withColumn(_V, F.col("_ps_eval.v"))
            .withColumn(_RUNS, runs)
            .withColumn(_SEL, F.col(_RUNS) & F.col("_ps_eval.s"))
            .drop("_ps_eval")
        )

    def _runs(self, df: DataFrame) -> DataFrame:
        """*df* with the in-chunk run facts of the selected samples of comparison leaves.

        Without comparison leaves no sample is selected: the facts are constants, no windows.
        """
        if not self.layout.any_runs:
            no_sel = {"boolean": F.lit(False)}
            return df.select(
                "*",
                *[no_sel.get(t, F.lit(None)).cast(t).alias(n) for n, t in _NO_RUNS.items()],
            )
        keys = self._leaf_key
        fwd = Window.partitionBy(*keys).orderBy(_TS, _TE)
        rev = Window.partitionBy(*keys).orderBy(F.col(_TS).desc(), F.col(_TE).desc())
        upto_prev = fwd.rowsBetween(Window.unboundedPreceding, -1)
        upto_cur = fwd.rowsBetween(Window.unboundedPreceding, Window.currentRow)
        after = rev.rowsBetween(Window.unboundedPreceding, -1)
        from_cur = rev.rowsBetween(Window.unboundedPreceding, Window.currentRow)
        sel, ts, te, c = F.col(_SEL), F.col(_TS), F.col(_TE), F.col
        tse = F.struct(ts.alias("ts"), te.alias("te"))
        df = (
            # The previous selected sample of the chunk, and whether the sample joins its run.
            df.withColumn("_ps_p_in", F.last(F.when(sel, tse), True).over(upto_prev))
            .withColumn("_ps_first_sel", sel & c("_ps_p_in").isNull())
            .withColumn("_ps_joined_in", sel & ~c("_ps_first_sel") & _le(ts, c("_ps_p_in.te")))
            .withColumn("_ps_rs_in", sel & ~c("_ps_first_sel") & ~c("_ps_joined_in"))
            .withColumn("_ps_rs_ts_in", F.last(F.when(c("_ps_rs_in"), ts), True).over(upto_cur))
        )
        return (
            # Whether the next selected sample of the chunk joins the run, and the run's end.
            df.withColumn(
                "_ps_next_joined_in", F.last(F.when(sel, c("_ps_joined_in")), True).over(after)
            )
            .withColumn("_ps_sel_after_in", F.max(sel.cast("int")).over(after))
            .withColumn(
                "_ps_last_sel", sel & F.coalesce(c("_ps_sel_after_in"), F.lit(0)).eqNullSafe(0)
            )
            .withColumn(
                "_ps_ends_in",
                sel & ~c("_ps_last_sel") & ~F.coalesce(c("_ps_next_joined_in"), F.lit(False)),
            )
            .withColumn(
                "_ps_re_in",
                F.last(F.when(c("_ps_ends_in"), F.struct(te.alias("v"))), True).over(from_cur),
            )
            .withColumn("_ps_rs_after_in", F.max(c("_ps_rs_in").cast("int")).over(after))
        )

    # --- 3: the summary -----------------------------------------------------------------------

    def _summary(self, df: DataFrame) -> DataFrame:
        """One row per (container, group, chunk, channel, leaf), resolved across chunks."""
        cid, chid = self.key
        sel, ts, te, c = F.col(_SEL), F.col(_TS), F.col(_TE), F.col
        tse = F.struct(ts.alias("ts"), te.alias("te"))
        when_sel = F.when(sel, ts)
        chunks = df.groupBy(*self._leaf_key).agg(
            F.max(F.col(_RUNS)).alias("_ps_runs"),
            F.max(sel.cast("int")).alias("_ps_any_sel"),
            F.min_by(tse, when_sel).alias("_ps_fs"),
            F.max_by(tse, when_sel).alias("_ps_ls"),
            F.max_by(F.col("_ps_p_in.te"), when_sel).alias("_ps_ls_prev_te_in"),
            F.max(F.when(F.col("_ps_rs_in"), ts)).alias("_ps_last_rs_ts_in"),
            F.max(F.col("_ps_rs_in").cast("int")).alias("_ps_has_rs_in"),
            F.min_by(te, F.when(F.col("_ps_ends_in"), ts)).alias("_ps_first_end_te_in"),
            F.max_by(F.struct(ts.alias("ts"), te.alias("te"), F.col(_V).alias("value")), ts).alias(
                "_ps_lrow"
            ),
        )
        w = Window.partitionBy(cid, _G, chid, _LEAF).orderBy(_CH)
        before = w.rowsBetween(Window.unboundedPreceding, -1)
        later = w.rowsBetween(1, Window.unboundedFollowing)
        s = chunks.withColumn("_ps_any_sel", F.coalesce(c("_ps_any_sel"), F.lit(0)) == 1)
        s = (
            s.withColumn(
                "_ps_carry_ls", F.last(F.when(c("_ps_any_sel"), c("_ps_ls")), True).over(before)
            )
            .withColumn("_ps_sel_later", F.max(c("_ps_any_sel").cast("int")).over(later))
            .withColumn("_ps_chunks_later", F.count(F.lit(1)).over(later))
        )
        last_sel_chunk = c("_ps_any_sel") & F.coalesce(c("_ps_sel_later"), F.lit(0)).eqNullSafe(0)
        ls_prev_te = F.coalesce(c("_ps_ls_prev_te_in"), c("_ps_carry_ls.te"))
        # merge_overlaps keeps a zero-duration last selected sample that touches the previous
        # one apart; it never changes the run's end.
        s = s.withColumn(
            "_ps_special_here",
            last_sel_chunk
            & _eq(c("_ps_ls.ts"), c("_ps_ls.te"))
            & ls_prev_te.isNotNull()
            & _eq(ls_prev_te, c("_ps_ls.te"))
            & (c("_ps_ls_prev_te_in").isNotNull() | c("_ps_carry_ls").isNotNull()),
        )
        single = c("_ps_any_sel") & _eq(c("_ps_fs.ts"), c("_ps_ls.ts"))
        s = s.withColumn(
            "_ps_joined_first",
            c("_ps_any_sel")
            & c("_ps_carry_ls").isNotNull()
            & _le(c("_ps_fs.ts"), c("_ps_carry_ls.te"))
            & ~(c("_ps_special_here") & single),
        )
        s = s.withColumn(
            "_ps_chunk_last_rs_ts",
            F.when(c("_ps_special_here"), c("_ps_ls.ts")).otherwise(
                F.coalesce(
                    c("_ps_last_rs_ts_in"),
                    F.when(c("_ps_any_sel") & ~c("_ps_joined_first"), c("_ps_fs.ts")),
                )
            ),
        )
        s = s.withColumn(
            "_ps_has_rs",
            (F.coalesce(c("_ps_has_rs_in"), F.lit(0)) == 1)
            | (c("_ps_any_sel") & ~c("_ps_joined_first"))
            | c("_ps_special_here"),
        )
        s = (
            s.withColumn("_ps_carry_rs_ts", F.last("_ps_chunk_last_rs_ts", True).over(before))
            .withColumn("_ps_rs_later", F.max(c("_ps_has_rs").cast("int")).over(later))
            .withColumn(
                "_ps_next_first_joined",
                F.first(F.when(c("_ps_any_sel"), c("_ps_joined_first")), True).over(later),
            )
        )
        s = s.withColumn("_ps_ends_last", ~F.coalesce(c("_ps_next_first_joined"), F.lit(False)))
        first_end = F.when(
            c("_ps_any_sel"),
            F.coalesce(c("_ps_first_end_te_in"), F.when(c("_ps_ends_last"), c("_ps_ls.te"))),
        )
        s = s.withColumn(
            "_ps_first_end_s",
            F.when(
                first_end.isNotNull() | (c("_ps_any_sel") & c("_ps_ends_last")),
                F.struct(first_end.alias("v")),
            ),
        )
        s = s.withColumn("_ps_later_first_end", F.first("_ps_first_end_s", True).over(later))
        # The chunk's last element: the run of its last selected sample, or its last sample.
        ls_rs_ts = F.when(c("_ps_special_here"), c("_ps_ls.ts")).otherwise(
            F.coalesce(c("_ps_chunk_last_rs_ts"), c("_ps_carry_rs_ts"))
        )
        ls_re = F.when(c("_ps_ends_last"), c("_ps_ls.te")).otherwise(c("_ps_later_first_end.v"))
        ls_last = ~F.coalesce(c("_ps_rs_later"), F.lit(0)).eqNullSafe(1)
        run_elem = F.when(
            c("_ps_any_sel"),
            F.struct(
                ls_rs_ts.alias("ts"),
                ls_re.alias("te"),
                F.lit(None).cast("double").alias("value"),
                ls_last.alias("last"),
            ),
        )
        sample_elem = F.struct(
            c("_ps_lrow.ts").alias("ts"),
            c("_ps_lrow.te").alias("te"),
            c("_ps_lrow.value").alias("value"),
            (c("_ps_chunks_later") == 0).alias("last"),
        )
        return s.withColumn(
            "_ps_chunk_elem", F.when(c("_ps_runs"), run_elem).otherwise(sample_elem)
        )

    # --- 4: elements and the sweep ------------------------------------------------------------

    def _elements(self, df: DataFrame) -> DataFrame:
        """Each leaf row's element, copied into the trees and roles it feeds; only rows that
        start an element go on."""
        sel, ts, c = F.col(_SEL), F.col(_TS), F.col
        special_row = c("_ps_special_here") & c("_ps_last_sel")
        joined = (
            F.when(c("_ps_first_sel"), c("_ps_joined_first")).otherwise(c("_ps_joined_in"))
            & ~special_row
        )
        run_start = sel & ~F.coalesce(joined, F.lit(False))
        rs_ts = F.when(special_row, ts).otherwise(
            F.coalesce(
                c("_ps_rs_ts_in"),
                F.when(~c("_ps_joined_first"), c("_ps_fs_ts")),
                c("_ps_carry_rs_ts"),
            )
        )
        run_te = (
            F.when(c("_ps_re_in").isNotNull(), c("_ps_re_in.v"))
            .when(c("_ps_ends_last"), c("_ps_ls_te"))
            .otherwise(c("_ps_later_first_end.v"))
        )
        last_run = (
            F.coalesce(c("_ps_rs_after_in"), F.lit(0)).eqNullSafe(0)
            & ~F.coalesce(c("_ps_rs_later"), F.lit(0)).eqNullSafe(1)
            & ~(c("_ps_special_here") & ~c("_ps_last_sel"))
        )
        last_run = F.when(special_row, F.lit(True)).otherwise(last_run)
        run_elem = F.struct(
            rs_ts.alias("ts"),
            F.when(special_row, ts).otherwise(run_te).alias("te"),
            F.lit(None).cast("double").alias("value"),
            last_run.alias("last"),
        )
        # The Intervals constructor drops empty intervals, the last one only if negative.
        rts, rte = run_elem["ts"], run_elem["te"]
        kept = F.when(last_run, ~(rts > rte) | ~_ok(rts, rte)).otherwise(
            ~(rts >= rte) | ~_ok(rts, rte)
        )
        sample_elem = F.struct(
            ts.alias("ts"),
            F.col(_TE).alias("te"),
            F.col(_V).alias("value"),
            # The series' last sample: the last chunk's last (no duplicate times by contract).
            (_eq(ts, c("_ps_lrow_ts")) & (c("_ps_chunks_later") == 0)).alias("last"),
        )
        runs = F.col(_RUNS)
        starts = F.when(runs, run_start & F.coalesce(kept, F.lit(True))).otherwise(F.lit(True))
        df = df.withColumn(_E, _guard(F.when(runs, run_elem).otherwise(sample_elem)))
        df = df.withColumn("_ps_starts", _guard(starts)).where(F.col("_ps_starts"))
        mine = F.filter(
            F.col(FEEDS_COL),
            lambda f: (feed_field(f, "group") == F.col(_G))
            & (feed_field(f, "leaf") == F.col(_LEAF)),
        )
        cid, chid = self.key
        return df.select(cid, chid, _G, _CH, _E, F.explode(mine).alias(_FEED)).select(
            cid,
            chid,
            _G,
            _CH,
            _E,
            feed_field(F.col(_FEED), "node").alias(_NODE),
            feed_field(F.col(_FEED), "role").alias(_ROLE),
        )

    def _carries(self, facts: DataFrame, feeds: DataFrame) -> DataFrame:
        """Per (container, group, chunk, tree): each role's last element of earlier chunks."""
        cid, chid = self.key
        roles = range(self.layout.max_roles)
        per_role = (
            facts.withColumn("_ps_chunk_elem", F.col("_ps_facts._ps_chunk_elem"))
            .join(F.broadcast(feeds.select(cid, chid, FEEDS_COL)), on=[cid, chid])
            .select(
                cid,
                _G,
                _CH,
                "_ps_chunk_elem",
                F.explode(
                    F.filter(
                        F.col(FEEDS_COL),
                        lambda f: (feed_field(f, "group") == F.col(_G))
                        & (feed_field(f, "leaf") == F.col(_LEAF)),
                    )
                ).alias(_FEED),
            )
        )
        node = feed_field(F.col(_FEED), "node").alias(_NODE)
        pivot = per_role.groupBy(cid, _G, _CH, node).agg(
            *[
                F.max_by(
                    "_ps_chunk_elem", F.when(feed_field(F.col(_FEED), "role") == r, F.lit(1))
                ).alias(f"_ps_inc{r}")
                for r in roles
            ]
        )
        w = Window.partitionBy(cid, _G, _NODE).orderBy(_CH)
        before = w.rowsBetween(Window.unboundedPreceding, -1)
        return pivot.select(
            cid,
            _G,
            _CH,
            _NODE,
            *[F.last(f"_ps_inc{r}", True).over(before).alias(f"_ps_carry{r}") for r in roles],
        )

    def _sweep(self, df: DataFrame) -> DataFrame:
        """*df* with the elements each row emits for its tree (:data:`_OUT`)."""
        cid, _ = self.key
        # Later roles first at equal starts: the fold's tie rule.
        window = Window.partitionBy(cid, _G, _CH, _NODE).orderBy(
            F.col(f"{_E}.ts"), F.col(_ROLE).desc()
        )
        running = window.rowsBetween(Window.unboundedPreceding, Window.currentRow)
        for r in range(self.layout.max_roles):
            held = F.last(F.when(F.col(_ROLE) == r, F.col(_E)), True).over(running)
            df = df.withColumn(f"_ps_h{r}", F.coalesce(held, F.col(f"_ps_carry{r}")))
        own = F.col(_E)
        steps = [0]
        branch = [F.lit(True)]

        def step(column: Column) -> Column:
            # Each fold step a column of its own, interpreted, behind the guard.
            nonlocal df
            name = f"_ps_step{steps[0]}"
            steps[0] += 1
            df = df.withColumn(name, _guard(_isolated(F.when(branch[0], column))))
            return F.col(name)

        def fold(tree: Tree | int, root: bool = False):
            """``(valid, ts, te, value, point)`` of *tree*'s segment held at the row; at the
            *root*, valid only where the node holds."""
            if isinstance(tree, int):
                h = F.col(f"_ps_h{tree}")
                point = F.coalesce(h["last"], F.lit(False)) & _eq(h["ts"], h["te"])
                return h.isNotNull(), h["ts"], h["te"], h["value"], point
            lv, lts, lte, lval, l_last = fold(tree.left)
            rv, rts, rte, rval, r_last = fold(tree.right)
            # The closed last point: a zero-duration last element pairs with one containing it.
            lpt = _eq(lts, lte) & l_last
            rpt = _eq(rts, rte) & r_last

            def contains(t, y_ts, y_te, y_pt):
                return _le(y_ts, t) & (_lt(t, y_te) | (_eq(t, y_te) & y_pt))

            # The later start lies before the earlier element's end (equal starts: the left's).
            plain = F.when(_lt(lts, rts), _lt(rts, lte)).otherwise(_lt(lts, rte))
            point = (lpt & contains(lts, rts, rte, rpt)) | (rpt & contains(rts, lts, lte, lpt))
            rule = tree.pushdown.rule
            valid = lv & rv & (plain | point)
            holds = rule.holds(tree.pushdown, lval, rval) if root else None
            if holds is not None:
                valid = valid & holds
            # max and min of the times as Python's builtins: the first wins on NaN.
            ts = F.when(_lt(lts, rts), rts).otherwise(lts)
            te = F.when(_lt(rte, lte), rte).otherwise(lte)
            value = rule.combine(tree.pushdown, lval, rval)
            value = F.lit(None) if value is None else value
            for link in tree.steps:
                # A scalar map between nested nodes, on the segment's value.
                value = link.rule.step_row(link, Sample(ts, te, value), StepContext(False))
                value = value["value"]
            s = step(
                F.struct(
                    valid.alias("valid"),
                    ts.alias("ts"),
                    te.alias("te"),
                    value.cast("double").alias("value"),
                    (l_last | r_last).alias("pt"),
                )
            )
            return s["valid"], s["ts"], s["te"], s["value"], s["pt"]

        def own_rows(tree: Tree | int) -> Column:
            """:func:`emitted` of *tree* at the rows of its own leaves."""
            if isinstance(tree, int):
                return emitted(tree)
            mine = F.col(_ROLE).isin(*tree_roles(tree))
            return F.when(mine, emitted(tree)).otherwise(_none())

        def emitted(tree: Tree | int) -> Column:
            """The elements a row emits for *tree*: its segment if the row starts it; for a
            node that ships its inputs, theirs."""
            if isinstance(tree, int):
                return F.when(F.col(_ROLE) == tree, F.array(_out(own))).otherwise(_none())
            if tree.pushdown.rule.ships_inputs:
                # Each input emits at its own leaves' rows only: a nested input's segment starts
                # at one of them, and the other input's rows would emit it again.
                return F.concat(*[own_rows(child) for child in (tree.left, tree.right)])
            valid, ts, te, value, _ = fold(tree, root=True)
            segment = F.struct(ts.alias("ts"), te.alias("te"), value.alias("value"))
            return F.when(valid & _eq(ts, own["ts"]), F.array(_out(segment))).otherwise(_none())

        # One branch per template of the trees: the fold does not grow with them.
        bases = {node.id: node.base for node in self.layout.nodes}
        by_template: dict[tuple, list[int]] = {}
        for nid, base in sorted(bases.items()):
            by_template.setdefault(base.template, []).append(nid)
        index = _lookup(
            {nid: i for i, nids in enumerate(by_template.values()) for nid in nids}, F.col(_NODE)
        )
        result = None
        for i, nids in enumerate(by_template.values()):
            base = _templated(bases, nids, F.col(_NODE))
            built = build_tree(base)
            branch[0] = index == F.lit(i)
            out = emitted(0 if built is None else built[0])
            result = F.when(branch[0], out) if result is None else result.when(branch[0], out)
        return df.withColumn(_OUT, result)

    # --- 5: shipping --------------------------------------------------------------------------

    def _ship(self, df: DataFrame, feeds: DataFrame, schema: T.StructType) -> DataFrame:
        cid, chid = self.key
        ts, te, value = self.config.tstart_col, self.config.tend_col, self.config.value_col
        nodes = self.layout.nodes
        # The steps of each variant above its tree, built once per template.
        chains = {
            vid: (node.base, *steps_above(node, pushdown))
            for node in nodes
            for vid, pushdown in node.variants.items()
        }
        variant_rows = _stepped_rows(F.col(_OUT), chains, has_factor=False)
        node_variants = _lookup(
            {node.id: F.array(*[F.lit(v) for v in sorted(node.variants)]) for node in nodes},
            F.col(_NODE),
        )
        df = df.withColumn(TS, F.col(f"{_E}.ts")).withColumn(TE, F.col(f"{_E}.te"))
        rows = F.flatten(F.transform(node_variants, variant_rows))
        df = df.select(cid, _G, _CH, _NODE, F.explode(rows).alias("_ps_row"))
        # The channel of the first input present in the container.
        shipping = (
            feeds.select(cid, chid, F.explode(FEEDS_COL).alias(_FEED))
            .groupBy(cid, feed_field(F.col(_FEED), "node").alias(_NODE))
            .agg(F.min_by(chid, feed_field(F.col(_FEED), "role")).alias(chid))
        )
        df = df.join(F.broadcast(shipping), on=[cid, _NODE])
        types = {f.name: f.dataType for f in schema.fields}

        def time(name: str, col: str) -> Column:
            t = F.col(f"_ps_row.{name}")
            if isinstance(types[col], T.IntegralType):
                t = nan_to_null(t)
            return t.cast(types[col]).alias(col)

        select = {
            cid: F.col(cid),
            chid: F.col(chid),
            ts: time("tstart", ts),
            te: time("tend", te),
            value: F.col("_ps_row.value").cast(types[value]).alias(value),
            VARIANT_COL: F.col("_ps_row.variant").cast("int").alias(VARIANT_COL),
        }
        # A pass head above the tree with a CHUNK phase runs its hooks on the stepped rows of
        # each slice, as in the ordered pass (e.g. a comparison's pieces), before the merge.
        staged = {
            vid: pushdown.pass_head
            for node in nodes
            for vid, pushdown in node.variants.items()
            if pushdown.pass_head.variant_key != node.base.variant_key
            and Phase.CHUNK in pushdown.pass_head.contract.phases
        }
        chunked = [F.col(_G), F.col(_CH).alias(CHUNK)] if staged else []
        df = df.select(
            *[
                select.get(f.name, F.lit(None).cast(f.dataType).alias(f.name))
                for f in schema.fields
            ],
            *chunked,
        )
        if not staged:
            return df
        # Partitioned by the group too: the rows are, so the stage adds a sort, no shuffle.
        key = [cid, _G, chid, VARIANT_COL]
        return chunk_stage(df, staged, key, [ts, te, value], schema, has_factor=False)

    def _presence(self, feeds: DataFrame, schema: T.StructType) -> DataFrame:
        """One presence row per channel feeding a tree, so its container reaches the UDF."""
        cid, chid = self.key

        def column(f: T.StructField) -> Column:
            if f.name in (cid, chid):
                return F.col(f.name)
            fill = F.lit(PRESENCE_VARIANT) if f.name == VARIANT_COL else F.lit(None)
            return fill.cast(f.dataType).alias(f.name)

        return feeds.select(*[column(f) for f in schema.fields])


def _out(element: Column) -> Column:
    """*element* (``ts``, ``te``, ``value``) as an emitted row."""
    return F.struct(
        element["ts"].cast("double").alias("tstart"),
        element["te"].cast("double").alias("tend"),
        element["value"].cast("double").alias("value"),
    )


def _none() -> Column:
    return F.array().cast(_NO_ELEMENTS)
