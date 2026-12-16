"""The sync pass: several inputs swept together on time slices shared by their channels.

A *sync node* (a pushdown of a :class:`~.rules.sync.SyncRule`) combines inputs that may lie on
different channels, e.g. ``eng_spd.where(veh_spd > 0)``.  Its inputs are *leaves*: a channel's
samples (raw or through scalar maps) or a condition's merged intervals.  Nested sync nodes
without a finishing phase (``where``, ``&``, arithmetic) form one *sync tree* with their
parent, swept together and folded in the order the expression nests.

The pass, per solve:

1. **Groups.** The selectors of each sync tree are linked; groups are the connected
   components.  Per container, every channel feeding a tree gets the tree's group.
2. **One shuffle.** The group's time range in the container is cut into equal slices
   (chunks) sized by the group's rows; the samples shuffle once by (container, group, chunk).
3. **Leaves.** Each sample becomes one row per leaf its channel feeds; a condition leaf
   computes its merged intervals as runs of selected samples, chunk by chunk.
4. **One summary aggregate** per (container, group, chunk, channel, leaf) carries what
   crosses chunk edges: run starts and ends, each leaf's last element.
5. **Sweep.** The leaves' elements are copied into the trees they feed and swept per
   (container, group, chunk, tree) in time order; each tree's fold emits a segment at the row
   that starts it.
6. Links above the tree with a ``ROW`` phase run as steps on the emitted rows; finishing
   phases run in :func:`~.pipeline.finish_rows`.

Results ship on the channel of the tree's first leaf (the left operand).
"""

from __future__ import annotations

import math
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field

import pyspark.sql.functions as F
import pyspark.sql.types as T
from pyspark.sql import Column, DataFrame, Window

from .context import (
    ELEMENT_TYPE,
    TE,
    TS,
    StepContext,
    _lookup,
    _per_variant,
    _templated,
    converted,
    nan_to_null,
)
from .contract import Phase, Shape
from .pushdown import FACTOR_COL, PRESENCE_VARIANT, VARIANT_COL, Pushdown

#: Column of the variants frame: what a channel feeds, one struct per (group, node, role, leaf).
FEEDS_COL = "__impulse_sync_feeds"
FEED_TYPE = T.StructType(
    [
        T.StructField("group", T.IntegerType()),
        T.StructField("node", T.IntegerType()),
        T.StructField("role", T.IntegerType()),
        T.StructField("leaf", T.IntegerType()),
        # The rows a leaf reads: 0 the channel's samples, else an internal variant's rows.
        T.StructField("source", T.IntegerType()),
    ]
)
#: An element of a leaf: an interval or sample, its value and whether it is its series' last.
_ELEMENT = T.StructType(
    [
        T.StructField("ts", T.DoubleType()),
        T.StructField("te", T.DoubleType()),
        T.StructField("value", T.DoubleType()),
        T.StructField("last", T.BooleanType()),
    ]
)

_G, _CH, _LEAF, _NODE, _ROLE = "_ps_group", "_ps_chunk", "_ps_leaf", "_ps_node", "_ps_role"
_TS, _TE, _V, _SEL, _RUNS = "_ps_ts", "_ps_te", "_ps_v", "_ps_sel", "_ps_runs"
_E, _OUT, _SRC = "_ps_e", "_ps_out", "_ps_src"

#: The phase sequences of a sync tree and the links above it.
_RUNNABLE = re.compile(r"S(K(R|K)*|R*(L?K(R|K)*)?)")


# --- plan-time structure ---------------------------------------------------------------


@dataclass(frozen=True, eq=False)
class Tree:
    """An inner node of a sync tree: a sync node and its two operands (subtrees or roles)."""

    pushdown: Pushdown
    left: Tree | int
    right: Tree | int


@dataclass(frozen=True, eq=False)
class SyncNode:
    """A sync tree as the pass computes it, once for all variants built on it."""

    id: int
    base: Pushdown
    roles: tuple[Pushdown, ...]
    leaves: tuple[int, ...]
    group: int
    variants: dict[int, Pushdown] = field(default_factory=dict)


def leaf_parts(pushdown: Pushdown) -> tuple[Pushdown | None, tuple[Pushdown, ...]] | None:
    """A leaf's *prefix*, the chain computed by the ordered pass as an internal variant (e.g. a
    resample and the maps above it; ``None`` for the channel's samples), and the links the sync
    pass applies to its rows (maps, a comparison); ``None`` if *pushdown* is no leaf."""
    from .pipeline import computes as pipeline_computes
    from .rules.condition import ConditionPushdownRule
    from .rules.map import MapPushdownRule
    from .rules.sync import RawInputRule

    chain = pushdown.chain
    if chain is None:
        return None
    if len(chain) == 1 and isinstance(chain[0].rule, RawInputRule):
        return None, chain
    if REDUCE_CONDITIONS and isinstance(chain[-1].rule, ConditionPushdownRule):
        # Reduce, then sync: the condition's merged intervals, finished by its own rule, are
        # the leaf's rows.
        if not all(isinstance(link.rule, MapPushdownRule) for link in chain[1:-1]):
            return None
        return (chain[-1], ()) if pipeline_computes(chain) else None
    split = 0
    if Phase.CHANNEL in chain[0].contract.phases and chain[0].contract.emits is Shape.SAMPLES:
        # A stage: the producer's rows (and the maps on them) enter the sync exchange.
        split = 1
        while split < len(chain) and isinstance(chain[split].rule, MapPushdownRule):
            split += 1
        if not pipeline_computes(chain[:split]):
            return None
    rest = chain[split:]
    if rest:
        *maps, last = rest
        if not all(isinstance(link.rule, MapPushdownRule) for link in maps):
            return None
        if not isinstance(last.rule, MapPushdownRule | ConditionPushdownRule):
            return None
    elif split == 0:
        return None
    return (chain[split - 1] if split else None), rest


def _is_leaf(pushdown: Pushdown) -> bool:
    """Whether *pushdown* is an input the pass reads: samples (raw, scalar maps of them, or the
    rows of a producer of the ordered pass) or a comparison of them (merged intervals)."""
    return leaf_parts(pushdown) is not None


def _nested(pushdown: Pushdown) -> bool:
    """Whether *pushdown* joins its parent's sweep: a sync node computed in the pass alone."""
    return pushdown.rule.sync and pushdown.contract.phases == (Phase.SYNC,)


def build_tree(base: Pushdown) -> tuple[Tree, list[Pushdown]] | None:
    """The tree of the sync node *base* and its leaves by role, or ``None`` if the pass can't."""
    roles: list[Pushdown] = []

    def walk(p: Pushdown, root: bool) -> Tree | int | None:
        if root or _nested(p):
            if len(p.sources) != 2:
                return None
            left, right = (walk(s, False) for s in p.sources)
            if left is None or right is None:
                return None
            return Tree(p, left, right)
        if not _is_leaf(p):
            return None
        roles.append(p)
        return len(roles) - 1

    tree = walk(base, True)
    return None if tree is None else (tree, roles)


def computes(pushdown: Pushdown) -> bool:
    """Whether the sync pass and the finishing pass compute *pushdown* (a sync chain)."""
    links = pushdown.links
    if links is None or not links[0].rule.sync or build_tree(links[0]) is None:
        return False
    if not _RUNNABLE.fullmatch("".join(link.contract.letters for link in links)):
        return False
    for below, link in zip(links, links[1:], strict=False):
        if link.contract.reads is not below.contract.emits or link.converts:
            return False
    return all(link.contract.keeps_order for link in links[:-1])


#: Experiment switch: run single-channel leaf chains of a group's channels in the sync pass.
ABSORB = True
#: Experiment switch: only condition leaves run the leaf windows (sample leaves skip the sorts).
SPLIT_LEAF_WINDOWS = False
#: Experiment switch: condition leaves are finished by the condition rule (pieces, merge), and
#: their merged intervals enter the sync exchange as derived rows (else runs in the sync pass).
REDUCE_CONDITIONS = False


def _runs_leaf(pushdown: Pushdown) -> bool:
    """Whether the sync pass computes the leaf's merged intervals as runs of its samples."""
    parts = leaf_parts(pushdown)
    # The comparison runs in the sync pass (not finished by its own rule as a prefix).
    return pushdown.contract.emits is Shape.INTERVALS and parts is not None and bool(parts[1])


def _leaf_of_chain(pushdown: Pushdown) -> Pushdown | None:
    """The leaf a single-channel chain starts with (raw maps, a comparison), if the links above
    it run as steps or finish (no ordered link): what the sync pass can compute of it."""
    chain = pushdown.chain
    if chain is None or chain[0].sources:
        return None
    k = None
    for i in range(len(chain)):
        parts = leaf_parts(chain[i])
        if parts is not None and parts[0] is None:
            k = i
    if k is None:
        return None
    if any(Phase.CHANNEL in link.contract.phases for link in chain[k + 1 :]):
        return None
    return chain[k]


def _steps_above(node: SyncNode, pushdown: Pushdown) -> tuple[Pushdown, ...]:
    """The links of *pushdown* above the node's base that the sync pass runs as steps."""
    links = pushdown.pass_chain
    i = next(
        i
        for i, link in enumerate(links)
        if link is node.base or link.variant_key == node.base.variant_key
    )
    return links[i + 1 :]


def reroot(links: Sequence[Pushdown]) -> Pushdown:
    """The chain *links* with its first link reading samples: a stage's chain of its own."""
    import dataclasses

    link = dataclasses.replace(links[0], sources=())
    for above in links[1:]:
        link = dataclasses.replace(above, sources=(link,))
    return link


def stage_split(pushdown: Pushdown) -> tuple[Pushdown, Pushdown] | None:
    """``(lower, upper)`` if *pushdown* runs a second ordered pass (a stage): its topmost link
    with a ``CHANNEL`` phase that reads another pushdown's rows starts *upper* (re-rooted, see
    :func:`reroot`); *lower* is that pushdown.  ``None`` if there is no such link or the passes
    cannot compute the parts: *lower* must run in the first pass or the sync pass without
    finishing, *upper* in an ordered pass."""
    from .pipeline import computes as pipeline_computes

    links = pushdown.links
    if links is None:
        return None
    starts = [
        i for i, link in enumerate(links) if i > 0 and link.contract.phases[0] is Phase.CHANNEL
    ]
    if not starts:
        return None
    i = starts[-1]
    lower, upper = links[i - 1], reroot(links[i:])
    if lower.finishes or any(link.converts for link in upper.chain):
        return None
    if lower.chain is not None:
        if any(link.contract.phases[0] is Phase.CHANNEL for link in lower.chain[1:]):
            return None
        if not pipeline_computes(lower.chain):
            return None
    elif not computes(lower):
        return None
    return (lower, upper) if pipeline_computes(upper.chain) else None


def sync_variants(pushdowns: Mapping[int, Pushdown]) -> dict[int, Pushdown]:
    """The variants of *pushdowns* that build on a sync node."""
    return {vid: p for vid, p in pushdowns.items() if p.chain is None and p.links is not None}


class SyncLayout:
    """The sync trees of a plan, their leaves, groups and what each selector feeds."""

    def __init__(self, pushdowns: Mapping[int, Pushdown]):
        self.nodes: list[SyncNode] = []
        self.leaves: dict[int, Pushdown] = {}
        self.runs: dict[int, bool] = {}
        leaf_ids: dict[tuple, int] = {}
        node_ids: dict[tuple, SyncNode] = {}
        for vid, pushdown in sorted(sync_variants(pushdowns).items()):
            base = pushdown.sync_base
            node = node_ids.get(base.variant_key)
            if node is None:
                _, roles = build_tree(base)
                leaves = []
                for role in roles:
                    key = role.variant_key
                    if key not in leaf_ids:
                        leaf_ids[key] = len(leaf_ids) + 1
                        self.leaves[leaf_ids[key]] = role
                        self.runs[leaf_ids[key]] = _runs_leaf(role)
                    leaves.append(leaf_ids[key])
                node = SyncNode(len(self.nodes) + 1, base, tuple(roles), tuple(leaves), 0)
                node_ids[base.variant_key] = node
                self.nodes.append(node)
            node.variants[vid] = pushdown
        # Groups: connected components of the selectors of each tree.
        parent: dict[int, int] = {}

        def find(sid: int) -> int:
            while parent.setdefault(sid, sid) != sid:
                parent[sid] = parent[parent[sid]]
                sid = parent[sid]
            return sid

        for node in self.nodes:
            sids = [role.selector.selector_id for role in node.roles]
            for sid in sids[1:]:
                parent[find(sid)] = find(sids[0])
        component: dict[int, int] = {}
        for i, node in enumerate(self.nodes):
            root = find(node.roles[0].selector.selector_id)
            group = component.setdefault(root, len(component) + 1)
            self.nodes[i] = SyncNode(
                node.id, node.base, node.roles, node.leaves, group, node.variants
            )
        # Single-channel leaf chains on a channel of a group run in the sync pass too, as trees
        # of one leaf, so the channel is shuffled once (ABSORB).
        self.absorbed: set[int] = set()
        if ABSORB:
            for vid, pushdown in sorted(pushdowns.items()):
                leaf = _leaf_of_chain(pushdown)
                if leaf is None:
                    continue
                root = find(leaf.selector.selector_id)
                if root not in component:
                    continue
                key = ("leaf", leaf.variant_key, leaf.selector.selector_id)
                node = node_ids.get(key)
                if node is None:
                    lid = leaf_ids.get(leaf.variant_key)
                    if lid is None:
                        lid = leaf_ids[leaf.variant_key] = len(leaf_ids) + 1
                        self.leaves[lid] = leaf
                        self.runs[lid] = _runs_leaf(leaf)
                    node = SyncNode(len(self.nodes) + 1, leaf, (leaf,), (lid,), component[root])
                    node_ids[key] = node
                    self.nodes.append(node)
                node.variants[vid] = pushdown
                self.absorbed.add(vid)
        self.feeds: dict[int, list[tuple[int, int, int, int, int]]] = {}
        #: Internal variants (prefixes of leaves) by variant key, set by the plan (sources()).
        self.prefixes: dict[int, Pushdown] = {}
        self.source_of: dict[int, int] = {}
        for node in self.nodes:
            for role, (leaf, pushdown) in enumerate(zip(node.leaves, node.roles, strict=True)):
                feed = (node.group, node.id, role, leaf, 0)
                self.feeds.setdefault(pushdown.selector.selector_id, []).append(feed)
        self.max_roles = max((len(n.roles) for n in self.nodes), default=0)

    def with_sources(self, variant_ids: Mapping[tuple, int]) -> SyncLayout:
        """Set each leaf's source: the id of its prefix's (internal) variant, by key."""
        for leaf, pushdown in self.leaves.items():
            prefix, _ = leaf_parts(pushdown)
            if prefix is not None:
                vid = variant_ids[prefix.variant_key]
                self.prefixes[vid] = prefix
                self.source_of[leaf] = vid
        self.feeds = {
            sid: [(g, n, r, leaf, self.source_of.get(leaf, 0)) for g, n, r, leaf, _ in feeds]
            for sid, feeds in self.feeds.items()
        }
        return self

    @property
    def is_empty(self) -> bool:
        return not self.nodes

    def channel_feeds(self, selector_ids: Column) -> Column:
        """What a matched channel feeds, given its distinct ``selector_ids`` (as ``long``)."""
        if not self.feeds:
            return F.array().cast(T.ArrayType(FEED_TYPE))

        def feed(f):
            return F.struct(
                *[F.lit(v).cast("int").alias(n) for v, n in zip(f, FEED_TYPE.names, strict=True)]
            )

        mapping = F.create_map(
            *[
                item
                for sid, feeds in sorted(self.feeds.items())
                for item in (F.lit(sid).cast("long"), F.array(*[feed(f) for f in feeds]))
            ]
        )
        none = F.array().cast(T.ArrayType(FEED_TYPE))
        return F.array_distinct(
            F.flatten(
                F.transform(
                    selector_ids, lambda sid: F.coalesce(F.try_element_at(mapping, sid), none)
                )
            )
        )


# --- comparisons as numpy evaluates them ---------------------------------------------


def _ok(*cols: Column) -> Column:
    out = ~F.isnan(cols[0])
    for c in cols[1:]:
        out = out & ~F.isnan(c)
    return out


def _lt(a, b):
    return F.coalesce((a < b) & _ok(a, b), F.lit(False))


def _le(a, b):
    return F.coalesce((a <= b) & _ok(a, b), F.lit(False))


def _eq(a, b):
    return F.coalesce((a == b) & _ok(a, b), F.lit(False))


def _guard(column: Column) -> Column:
    """*column* behind an always-true non-deterministic guard, so Spark cannot inline it."""
    return F.when(F.spark_partition_id() >= 0, column)


#: Experiment switch: evaluate each fold step inside a higher-order function.
ISOLATE_STEPS = True


def _isolated(column: Column) -> Column:
    """*column* evaluated inside a higher-order function: Spark interprets it, so its generated
    code stays one call however large *column* is (whole-stage codegen does not split the
    projections of the sweep into methods: pruning drops columns between them)."""
    if not ISOLATE_STEPS:
        return column
    return F.element_at(F.transform(F.array(F.lit(0)), lambda _: column), 1)


def _opaque_join(df: DataFrame, small: DataFrame, on: Sequence[str]) -> DataFrame:
    from .pipeline import _opaque_join as join

    return join(df, small, on)


# --- the pass ----------------------------------------------------------------------------


class SyncPass:
    """Computes the sync trees of a plan (:class:`SyncLayout`) on the channel data.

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

    def run(
        self,
        rows: DataFrame,
        feeds: DataFrame,
        schema: T.StructType,
        derived: DataFrame | None = None,
    ) -> DataFrame:
        """The rows of the plan's sync variants (and presence rows), with *schema*'s columns.

        *rows* holds the channel data; *feeds* ``(container_id, channel_id, FEEDS_COL)`` and
        optionally :data:`FACTOR_COL`, one row per matched channel.
        """
        cid, chid = self.key
        feeds = feeds.where(F.size(FEEDS_COL) > 0)
        has_factor = FACTOR_COL in feeds.columns
        df = self._chunked(rows, feeds, derived)
        df = df.join(F.broadcast(feeds), on=self.key)
        df = self._leaves(df, has_factor)
        df = self._runs(df)
        summary = self._summary(df)
        # One struct for both consumers: the same subtree, so the summary is computed once.
        # Behind the guard, no consumer's field pruning reaches the aggregate.
        facts = summary.select(
            *self._leaf_key,
            _guard(F.struct(*_row_facts(), "_ps_chunk_elem")).alias("_ps_facts"),
        )
        df = _opaque_join(df, facts, self._leaf_key)
        df = df.select(
            "*", *[F.col(f"_ps_facts.{name}").alias(name) for name in _row_fact_names()]
        ).drop("_ps_facts")
        df = self._elements(df)
        carries = self._carries(facts, feeds)
        df = _opaque_join(df, carries, [cid, _G, _CH, _NODE])
        df = self._sweep(df)
        out = self._ship(df, feeds, schema)
        return out.unionByName(self._presence(feeds, schema))

    @property
    def _leaf_key(self) -> list[str]:
        cid, chid = self.key
        return [cid, _G, _CH, chid, _LEAF]

    # --- 1-2: groups, chunks and the shuffle ------------------------------------------

    def _chunked(
        self, rows: DataFrame, feeds: DataFrame, derived: DataFrame | None = None
    ) -> DataFrame:
        cid, chid = self.key
        ts, te, value = self.config.tstart_col, self.config.tend_col, self.config.value_col
        if derived is None:
            matched = rows.join(F.broadcast(feeds), on=self.key).withColumn(_SRC, F.lit(0))
        else:
            # A stage: the channels' samples and the internal variants' rows, re-sliced in one
            # exchange; raw samples only of channels with a leaf reading them.
            raw = rows.join(F.broadcast(feeds), on=self.key).where(
                F.exists(F.col(FEEDS_COL), lambda f: f["source"] == 0)
            )
            cols = [cid, chid, ts, te, F.col(value).cast("double").alias(value)]
            matched = (
                raw.select(*cols, F.lit(0).alias(_SRC))
                .unionByName(derived.select(*cols, F.col(VARIANT_COL).cast("int").alias(_SRC)))
                .join(F.broadcast(feeds), on=self.key)
            )
        groups = F.array_distinct(F.transform(F.col(FEEDS_COL), lambda f: f["group"]))
        matched = matched.withColumn(_G, F.explode(groups))
        ts_d, te_d = F.col(ts).cast("double"), F.col(te).cast("double")
        weight = F.size(F.filter(F.col(FEEDS_COL), lambda f: f["group"] == F.col(_G)))
        bounds = matched.groupBy(cid, _G).agg(
            F.min(nan_to_null(ts_d)).alias("_ps_first"),
            F.greatest(F.max(nan_to_null(te_d)), F.max(nan_to_null(ts_d))).alias("_ps_end"),
            F.sum(weight).alias("_ps_rows"),
        )
        first, end = F.col("_ps_first"), F.col("_ps_end")
        n_chunks = F.greatest(F.ceil(F.col("_ps_rows") / F.lit(self.chunk_rows)), F.lit(1))
        position = F.least(F.floor((ts_d - first) / (end - first) * n_chunks), n_chunks - 1)
        chunk = F.coalesce(
            F.when(ts_d.isNull() | F.isnan(ts_d), n_chunks - 1).when(end > first, position),
            F.lit(0).cast("long"),
        )
        return (
            matched.join(F.broadcast(bounds), on=[cid, _G])
            .select(cid, chid, ts, te, value, _SRC, _G, chunk.cast("long").alias(_CH))
            .repartition(cid, _G, _CH)
        )

    # --- 3: leaves ----------------------------------------------------------------------

    def _leaves(self, df: DataFrame, has_factor: bool) -> DataFrame:
        ts, te, value = self.config.tstart_col, self.config.tend_col, self.config.value_col
        mine = F.filter(
            F.col(FEEDS_COL), lambda f: (f["group"] == F.col(_G)) & (f["source"] == F.col(_SRC))
        )
        nan = F.lit(math.nan)
        df = (
            df.withColumn(_TS, F.coalesce(F.col(ts).cast("double"), nan))
            .withColumn(_TE, F.coalesce(F.col(te).cast("double"), nan))
            .withColumn(_LEAF, F.explode(F.array_distinct(F.transform(mine, lambda f: f["leaf"]))))
        )
        from .context import Sample
        from .rules.condition import ConditionPushdownRule
        from .rules.map import MapPushdownRule

        def evaluate(leaf: Pushdown) -> Column:
            prefix, links = leaf_parts(leaf)
            v = F.col(value).cast("double")
            selected = F.lit(True)
            # The values are converted once: by the prefix, a link, or here.
            done = prefix is not None and prefix.values_converted
            for link in links:
                ctx = StepContext(has_factor and link.converts)
                done = done or link.converts
                row = Sample(F.col(_TS), F.col(_TE), v)
                if isinstance(link.rule, MapPushdownRule):
                    v = link.rule.step_row(link, row, ctx)["value"]
                elif isinstance(link.rule, ConditionPushdownRule):
                    selected = selected & link.rule.step_keep(link, row, ctx)
            if not done and has_factor and leaf.selector.uses_alias:
                v = converted(v, F.col(FACTOR_COL).cast("double"), F.lit(True))
            return F.struct(v.alias("v"), F.coalesce(selected, F.lit(False)).alias("s"))

        leaves = self.layout.leaves
        evaluated = _per_variant(leaves, evaluate, key=F.col(_LEAF))
        df = df.withColumn("_ps_eval", _guard(evaluated))
        return (
            df.withColumn(_V, F.col("_ps_eval.v"))
            .withColumn(_RUNS, F.coalesce(_lookup(self.layout.runs, F.col(_LEAF)), F.lit(False)))
            .withColumn(_SEL, F.col(_RUNS) & F.col("_ps_eval.s"))
            .drop("_ps_eval")
        )

    def _runs(self, df: DataFrame) -> DataFrame:
        """In-chunk run facts of condition leaves (merged intervals of selected samples)."""
        keys = self._leaf_key
        fwd = Window.partitionBy(*keys).orderBy(_TS, _TE)
        if SPLIT_LEAF_WINDOWS:
            # Only condition leaves need the windows: sample leaves skip their sorts.
            samples = self._no_runs(df.where(~F.col(_RUNS)))
            if not any(self.layout.runs.values()):
                return samples
            return samples.unionByName(self._with_runs(df.where(F.col(_RUNS)), fwd))
        if not any(self.layout.runs.values()):
            return self._no_runs(df).withColumn(
                "_ps_last_row_in", F.lead(F.lit(1)).over(fwd).isNull()
            )
        return self._with_runs(df, fwd)

    def _no_runs(self, df: DataFrame) -> DataFrame:
        """*df* with the run columns of leaves that have no runs (constants)."""
        if True:
            tse = "struct<ts:double,te:double>"
            nulls = {
                "_ps_p_in": tse,
                "_ps_rs_ts_in": "double",
                "_ps_next_joined_in": "boolean",
                "_ps_sel_after_in": "int",
                "_ps_re_in": "struct<v:double>",
                "_ps_rs_after_in": "int",
            }
            df = df.withColumn("_ps_last_row_in", F.lit(None).cast("boolean"))
            for name in (
                "_ps_first_sel",
                "_ps_joined_in",
                "_ps_rs_in",
                "_ps_last_sel",
                "_ps_ends_in",
            ):
                df = df.withColumn(name, F.lit(False))
            for name, t in nulls.items():
                df = df.withColumn(name, F.lit(None).cast(t))
            return df

    def _with_runs(self, df: DataFrame, fwd) -> DataFrame:
        """*df* (condition leaves) with the in-chunk run facts of its selected samples."""
        keys = self._leaf_key
        rev = Window.partitionBy(*keys).orderBy(F.col(_TS).desc(), F.col(_TE).desc())
        upto_prev = fwd.rowsBetween(Window.unboundedPreceding, -1)
        upto_cur = fwd.rowsBetween(Window.unboundedPreceding, Window.currentRow)
        after = rev.rowsBetween(Window.unboundedPreceding, -1)
        from_cur = rev.rowsBetween(Window.unboundedPreceding, Window.currentRow)
        sel, ts, te = F.col(_SEL), F.col(_TS), F.col(_TE)
        tse = F.struct(ts.alias("ts"), te.alias("te"))

        def c(name):
            return F.col(name)

        df = (
            df.withColumn("_ps_last_row_in", F.lead(F.lit(1)).over(fwd).isNull())
            .withColumn("_ps_p_in", F.last(F.when(sel, tse), True).over(upto_prev))
            .withColumn("_ps_first_sel", sel & c("_ps_p_in").isNull())
            .withColumn("_ps_joined_in", sel & ~c("_ps_first_sel") & _le(ts, c("_ps_p_in.te")))
            .withColumn("_ps_rs_in", sel & ~c("_ps_first_sel") & ~c("_ps_joined_in"))
            .withColumn("_ps_rs_ts_in", F.last(F.when(c("_ps_rs_in"), ts), True).over(upto_cur))
        )
        return (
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

    # --- 4: the summary -------------------------------------------------------------------

    def _summary(self, df: DataFrame) -> DataFrame:
        """One row per (container, group, chunk, channel, leaf), resolved across chunks."""
        cid, chid = self.key
        sel, ts, te = F.col(_SEL), F.col(_TS), F.col(_TE)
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

        def c(name):
            return F.col(name)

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

    # --- elements --------------------------------------------------------------------------

    def _elements(self, df: DataFrame) -> DataFrame:
        """Each leaf row's element; only rows that start an element go on."""

        def c(name):
            return F.col(name)

        sel, ts = F.col(_SEL), F.col(_TS)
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
        acts = F.when(runs, run_start & F.coalesce(kept, F.lit(True))).otherwise(F.lit(True))
        df = df.withColumn(_E, _guard(F.when(runs, run_elem).otherwise(sample_elem)))
        df = df.withColumn("_ps_acts", _guard(acts)).where(F.col("_ps_acts"))
        mine = F.filter(
            F.col(FEEDS_COL), lambda f: (f["group"] == F.col(_G)) & (f["leaf"] == F.col(_LEAF))
        )
        cid, chid = self.key
        return df.select(cid, chid, _G, _CH, _E, F.explode(mine).alias("_ps_feed")).select(
            cid,
            chid,
            _G,
            _CH,
            _E,
            # Not nullable: no inferred null filter splits the sweep's projections.
            F.coalesce(F.col("_ps_feed.node"), F.lit(0)).alias(_NODE),
            F.coalesce(F.col("_ps_feed.role"), F.lit(0)).alias(_ROLE),
        )

    # --- 5: the sweep ------------------------------------------------------------------------

    def _carries(self, summary: DataFrame, feeds: DataFrame) -> DataFrame:
        """Per (container, group, chunk, node): each role's last element of earlier chunks."""
        cid, chid = self.key
        roles = range(self.layout.max_roles)
        per_role = (
            summary.withColumn("_ps_chunk_elem", F.col("_ps_facts._ps_chunk_elem"))
            .join(F.broadcast(feeds.select(cid, chid, FEEDS_COL)), on=[cid, chid])
            .select(
                cid,
                _G,
                _CH,
                "_ps_chunk_elem",
                F.explode(
                    F.filter(
                        F.col(FEEDS_COL),
                        lambda f: (f["group"] == F.col(_G)) & (f["leaf"] == F.col(_LEAF)),
                    )
                ).alias("_ps_feed"),
            )
        )
        node = F.coalesce(F.col("_ps_feed.node"), F.lit(0)).alias(_NODE)
        pivot = per_role.groupBy(cid, _G, _CH, node).agg(
            *[
                F.max_by("_ps_chunk_elem", F.when(F.col("_ps_feed.role") == r, F.lit(1))).alias(
                    f"_ps_inc{r}"
                )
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
        cid, _ = self.key
        roles = range(self.layout.max_roles)
        window = Window.partitionBy(cid, _G, _CH, _NODE).orderBy(
            F.col(f"{_E}.ts"), F.col(_ROLE).desc()
        )
        running = window.rowsBetween(Window.unboundedPreceding, Window.currentRow)
        for r in roles:
            held = F.last(F.when(F.col(_ROLE) == r, F.col(_E)), True).over(running)
            df = df.withColumn(f"_ps_h{r}", F.coalesce(held, F.col(f"_ps_carry{r}")))
        nodes = {node.id: node.base for node in self.layout.nodes}
        own = F.col(_E)
        state = {"n": 0, "branch": F.lit(True)}

        def step(column: Column) -> Column:
            nonlocal df
            name = f"_ps_step{state['n']}"
            state["n"] += 1
            df = df.withColumn(name, _guard(_isolated(F.when(state["branch"], column))))
            return F.col(name)

        def evaluate(tree, root: bool):
            if isinstance(tree, int):
                h = F.col(f"_ps_h{tree}")
                point = F.coalesce(h["last"], F.lit(False)) & _eq(h["ts"], h["te"])
                return h.isNotNull(), h["ts"], h["te"], h["value"], point
            lv, lts, lte, lval, lpt_any = evaluate(tree.left, False)
            rv, rts, rte, rval, rpt_any = evaluate(tree.right, False)
            lpt = _eq(lts, lte) & lpt_any
            rpt = _eq(rts, rte) & rpt_any

            def pit_in(t, y_ts, y_te, y_pt):
                return _le(y_ts, t) & (_lt(t, y_te) | (_eq(t, y_te) & y_pt))

            plain = F.when(_lt(lts, rts), _lt(rts, lte)).otherwise(_lt(lts, rte))
            point = (lpt & pit_in(lts, rts, rte, rpt)) | (rpt & pit_in(rts, lts, lte, lpt))
            valid = lv & rv & (plain | point)
            rule = tree.pushdown.rule
            value = rule.combine(tree.pushdown, lval, rval)
            holds = rule.holds(tree.pushdown, lval, rval) if root else None
            if holds is not None:
                valid = valid & holds
            s = step(
                F.struct(
                    valid.alias("valid"),
                    F.when(_lt(lts, rts), rts).otherwise(lts).alias("ts"),
                    F.when(_lt(rte, lte), rte).otherwise(lte).alias("te"),
                    (F.lit(None) if value is None else value).cast("double").alias("value"),
                    (lpt_any | rpt_any).alias("pt"),
                )
            )
            return s["valid"], s["ts"], s["te"], s["value"], s["pt"]

        def emitted(tree) -> Column:
            """The elements a row emits for *tree* as a root: an array (empty: none)."""
            from .rules.sync import IntervalOrPushdownRule

            if isinstance(tree, int):
                return F.when(F.col(_ROLE) == tree, F.array(_out(own))).otherwise(_none())
            if isinstance(tree.pushdown.rule, IntervalOrPushdownRule):
                return F.concat(emitted(tree.left), emitted(tree.right))
            valid, ts, te, value, _ = evaluate(tree, True)
            hit = valid & _eq(ts, own["ts"])
            return F.when(
                hit, F.array(_out(F.struct(ts.alias("ts"), te.alias("te"), value.alias("value"))))
            ).otherwise(_none())

        by_template: dict[tuple, list[int]] = {}
        for nid, base in sorted(nodes.items()):
            by_template.setdefault(base.template, []).append(nid)
        index = _lookup(
            {nid: i for i, ids in enumerate(by_template.values()) for nid in ids}, F.col(_NODE)
        )
        result = None
        for i, nids in enumerate(by_template.values()):
            templated = _templated(nodes, nids, F.col(_NODE))
            built = build_tree(templated) if templated.rule.sync else None
            tree = built[0] if built is not None else 0
            branch = index == F.lit(i)
            state["branch"] = branch
            out = emitted(tree)
            result = F.when(branch, out) if result is None else result.when(branch, out)
        return df.withColumn(_OUT, result)

    # --- 6: links above, the shipped rows ------------------------------------------------------

    def _ship(self, df: DataFrame, feeds: DataFrame, schema: T.StructType) -> DataFrame:
        from .pipeline import _step

        cid, chid = self.key
        ts, te, value = self.config.tstart_col, self.config.tend_col, self.config.value_col
        elements = F.col(_OUT)
        df = df.withColumn(TS, F.col(f"{_E}.ts")).withColumn(TE, F.col(f"{_E}.te"))
        by_node = None
        for node in self.layout.nodes:
            rows = None
            for vid, pushdown in sorted(node.variants.items()):
                stepped = elements
                for link in _steps_above(node, pushdown):
                    stepped = _step(link, stepped, has_factor=False)
                tagged = F.transform(stepped, _tagger(vid))
                rows = tagged if rows is None else F.concat(rows, tagged)
            branch = F.col(_NODE) == F.lit(node.id)
            by_node = F.when(branch, rows) if by_node is None else by_node.when(branch, rows)
        df = df.select(cid, _NODE, F.explode(by_node).alias("_ps_row"))
        # The channel of the first input present in the container (the left operand's, mostly).
        left = (
            feeds.select(cid, chid, F.explode(FEEDS_COL).alias("_ps_feed"))
            .groupBy(cid, F.coalesce(F.col("_ps_feed.node"), F.lit(0)).alias(_NODE))
            .agg(F.min_by(chid, F.col("_ps_feed.role")).alias(chid))
        )
        df = df.join(F.broadcast(left), on=[cid, _NODE])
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
        return df.select(
            *[
                select.get(f.name, F.lit(None).cast(f.dataType).alias(f.name))
                for f in schema.fields
            ]
        )

    def _presence(self, feeds: DataFrame, schema: T.StructType) -> DataFrame:
        """One presence row per channel feeding a sync tree, so its container reaches the UDF."""
        cid, chid = self.key
        present = feeds.select(cid, chid)
        return present.select(
            *[
                (
                    F.col(f.name)
                    if f.name in (cid, chid)
                    else (F.lit(PRESENCE_VARIANT) if f.name == VARIANT_COL else F.lit(None))
                    .cast(f.dataType)
                    .alias(f.name)
                )
                for f in schema.fields
            ]
        )


def _row_fact_names() -> list[str]:
    return [
        "_ps_joined_first",
        "_ps_carry_rs_ts",
        "_ps_ends_last",
        "_ps_later_first_end",
        "_ps_special_here",
        "_ps_ls_ts",
        "_ps_ls_te",
        "_ps_fs_ts",
        "_ps_rs_later",
        "_ps_chunks_later",
        "_ps_lrow_ts",
    ]


def _row_facts() -> list:
    """Row-level facts of the summary joined back to the leaf rows."""
    return [
        "_ps_joined_first",
        "_ps_carry_rs_ts",
        "_ps_ends_last",
        "_ps_later_first_end",
        "_ps_special_here",
        F.col("_ps_ls.ts").alias("_ps_ls_ts"),
        F.col("_ps_ls.te").alias("_ps_ls_te"),
        F.col("_ps_fs.ts").alias("_ps_fs_ts"),
        "_ps_rs_later",
        "_ps_chunks_later",
        F.col("_ps_lrow.ts").alias("_ps_lrow_ts"),
    ]


def _tagger(vid: int):
    """The element of a shipped row of variant *vid* (one-argument lambda for ``transform``)."""

    def tag(e: Column) -> Column:
        return F.struct(
            e["tstart"].alias("tstart"),
            e["tend"].alias("tend"),
            e["value"].alias("value"),
            F.lit(vid).alias("variant"),
        )

    return tag


def _out(element: Column) -> Column:
    return F.struct(
        element["ts"].cast("double").alias("tstart"),
        element["te"].cast("double").alias("tend"),
        element["value"].cast("double").alias("value"),
    )


def _none() -> Column:
    return F.array().cast(T.ArrayType(ELEMENT_TYPE))
