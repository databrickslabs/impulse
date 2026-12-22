"""Sync trees of a plan: what the sync pass (:mod:`.sync_pass`) computes, and on which channels.

A *sync node* (a pushdown of a :class:`~.rules.sync.SyncRule`) combines two inputs that may lie
on different channels, e.g. ``eng_spd.where(veh_spd > 0)``.  Each input is a *leaf*: a channel's
samples, scalar maps of them (:class:`~.rules.map.MapPushdownRule`), or a comparison of them
(:class:`~.rules.condition.ConditionPushdownRule`) as merged intervals; or a *nested* sync node
computed in the pass alone (``where``, ``&``, arithmetic), possibly with scalar maps above it,
e.g. ``(a + b) / 2`` in ``((a + b) / 2) * c``.  A sync node, its nested nodes and its leaves form
a *sync tree*, folded in the order the expression nests; the links above its root
(:attr:`~.pushdown.Pushdown.links`) run as row-local steps in the sync pass and as levels of the
finishing pass, where a root that finishes (``|``, comparisons of two series) runs first.

Per solve, the selectors of each tree are linked; *groups* are the connected components.  Per
container, the channels feeding a group's trees share its time slices and its one shuffle.  A
single-channel chain on a grouped selector whose links start with a leaf and run no ordered
phase is computed by the sync pass too, as a tree of that one leaf, so its channel is shuffled
once (it is *absorbed*).

The pass relies on the input contract: within a channel, samples neither overlap nor share a
``tstart``, and only a channel's last sample may be zero-duration.  Outside it, a tree of three or
more leaves can miss the closed last point of its result on zero-duration samples inside a series,
and a tree nested on the right (``x.where(a & b)``) can pair fewer segments than pandas on NaN ends
inside a series.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field

import pyspark.sql.functions as F
import pyspark.sql.types as T
from pyspark.sql import Column, DataFrame

from .contract import Phase, Shape
from .pushdown import RAW_VARIANT, VARIANTS_COL, Pushdown
from .rules.condition import ConditionPushdownRule
from .rules.map import MapPushdownRule
from .rules.sync import RawInputRule, SyncRule

#: Column of the variants frame: what a channel feeds, one code per (group, node, role, leaf).
FEEDS_COL = "__impulse_sync_feeds"
#: Bits of the fields of a feed code, from the highest: group, node, role, leaf.  A ``bigint``
#: rather than a struct, so the variants frame stays in Photon.
_FEED_BITS = {"group": 16, "node": 20, "role": 4, "leaf": 20}
_FEED_SHIFTS = {"group": 44, "node": 24, "role": 20, "leaf": 0}
#: The most leaves of a tree: its roles fit the role field of a feed code.
MAX_LEAVES = 1 << _FEED_BITS["role"]
_NO_FEEDS = T.ArrayType(T.LongType())


def feed_code(group: int, node: int, role: int, leaf: int) -> int:
    """The feed of a channel into a node's role, as one ``bigint``."""
    code = 0
    for name, value in zip(_FEED_BITS, (group, node, role, leaf), strict=True):
        if not 0 <= value < 1 << _FEED_BITS[name]:
            raise ValueError(f"a sync plan's {name} {value} exceeds {_FEED_BITS[name]} bits")
        code |= value << _FEED_SHIFTS[name]
    return code


def feed_field(code: Column, name: str) -> Column:
    """The field *name* (``group``, ``node``, ``role`` or ``leaf``) of a feed *code*, as ``int``.

    Never null: an inferred null filter on a node or role id would split the sweep.
    """
    mask = (1 << _FEED_BITS[name]) - 1
    field = F.shiftright(code, _FEED_SHIFTS[name]).bitwiseAND(F.lit(mask)).cast("int")
    return F.coalesce(field, F.lit(0))


#: The phase letters of a sync chain: the root, then row-local steps and the finishing pass; a
#: root that finishes runs first in the finishing pass.
_RUNNABLE = re.compile(r"S(K(R|K)*|R*(L?K(R|K)*)?)")


@dataclass(frozen=True, eq=False)
class Tree:
    """A sync node, its two operands (subtrees, or leaves by their role in the tree), and the
    scalar maps the pass applies to the node's values, in order (*steps*)."""

    pushdown: Pushdown
    left: Tree | int
    right: Tree | int
    steps: tuple[Pushdown, ...] = ()


@dataclass(eq=False)
class SyncNode:
    """A tree as the pass computes it, once for all the variants built on it.

    Attributes
    ----------
    id : int
        The node id, from 1.
    base : Pushdown
        The sync node, or the leaf of an absorbed chain.
    roles : tuple of Pushdown
        The leaves by role, in operand order.
    selectors : tuple of int
        The selector id whose channel feeds each role.
    leaves : tuple of int
        The leaf id of each role.
    group : int
        The group of the tree's selectors.
    variants : dict
        The variants built on it, by variant id.
    """

    id: int
    base: Pushdown
    roles: tuple[Pushdown, ...]
    selectors: tuple[int, ...]
    leaves: tuple[int, ...]
    group: int = 0
    variants: dict[int, Pushdown] = field(default_factory=dict)


def leaf_links(pushdown: Pushdown) -> tuple[Pushdown, ...] | None:
    """The links of *pushdown* the pass applies to a channel's samples, or ``None`` if no leaf.

    A leaf is a channel's samples (:class:`~.rules.sync.RawInputRule`), scalar maps of them,
    or maps and then a comparison of them.
    """
    chain = pushdown.chain
    if chain is None:
        return None
    if len(chain) == 1 and isinstance(chain[0].rule, RawInputRule):
        return chain
    *maps, last = chain
    if not all(isinstance(link.rule, MapPushdownRule) for link in maps):
        return None
    if not isinstance(last.rule, MapPushdownRule | ConditionPushdownRule):
        return None
    return chain


def runs_leaf(pushdown: Pushdown) -> bool:
    """Whether the leaf is a comparison: the pass computes its merged intervals as runs."""
    return pushdown.contract.emits is Shape.INTERVALS


def nested_links(pushdown: Pushdown) -> tuple[Pushdown, tuple[Pushdown, ...]] | None:
    """The sync node and the scalar maps above it, if *pushdown* joins its parent's tree.

    That is a sync node computed in the pass alone (a ``SYNC`` phase only), and scalar maps on
    its values that do not convert them.  Its rule must not keep segments by ``holds`` nor ship
    its inputs: the pass does both only at a tree's root.
    """
    links = pushdown.links
    if links is None or pushdown.chain is not None:
        return None
    node, *maps = links
    if not node.rule.sync or node.contract.phases != (Phase.SYNC,):
        return None
    if node.rule.ships_inputs or type(node.rule).holds is not SyncRule.holds:
        return None
    if not all(isinstance(link.rule, MapPushdownRule) and not link.converts for link in maps):
        return None
    return node, tuple(maps)


def build_tree(base: Pushdown) -> tuple[Tree, tuple[Pushdown, ...]] | None:
    """The tree of the sync node *base* and its leaves by role, or ``None`` if the pass can't.

    Each operand is a leaf (:func:`leaf_links`) or a nested sync node (:func:`nested_links`);
    the leaves get their roles depth first, in operand order, at most :data:`MAX_LEAVES`.
    """
    roles: list[Pushdown] = []

    def walk(node: Pushdown, steps: tuple[Pushdown, ...]) -> Tree | None:
        if not node.rule.sync or len(node.sources) != 2:
            return None
        operands = []
        for source in node.sources:
            nested = nested_links(source)
            if nested is not None:
                operand = walk(*nested)
            elif leaf_links(source) is not None:
                roles.append(source)
                operand = len(roles) - 1
            else:
                return None
            if operand is None:
                return None
            operands.append(operand)
        return Tree(node, *operands, steps=steps)

    tree = walk(base, ())
    if tree is None or len(roles) > MAX_LEAVES:
        return None
    return tree, tuple(roles)


def tree_roles(tree: Tree | int) -> list[int]:
    """The roles of *tree*'s leaves, in order."""
    if isinstance(tree, int):
        return [tree]
    return [*tree_roles(tree.left), *tree_roles(tree.right)]


def tree_nodes(tree: Tree | int) -> list[Pushdown]:
    """The sync nodes of *tree* and the maps between them, from the root."""
    if isinstance(tree, int):
        return []
    return [tree.pushdown, *tree.steps, *tree_nodes(tree.left), *tree_nodes(tree.right)]


def computes(pushdown: Pushdown) -> bool:
    """Whether the sync pass and the finishing pass compute the sync chain *pushdown*.

    Its tree has leaves only (:func:`build_tree`); above the node, each link reads what the
    one below it emits, keeps the series order where a later one relies on it, never
    converts, and the phases follow the pass: row-local steps, then the finishing pass.
    """
    links = pushdown.links
    if links is None or not links[0].rule.sync or build_tree(links[0]) is None:
        return False
    if not _RUNNABLE.fullmatch("".join(link.contract.letters for link in links)):
        return False
    for below, link in zip(links, links[1:], strict=False):
        if link.contract.reads is not below.contract.emits or link.converts:
            return False
    return all(link.contract.keeps_order for link in links[:-1])


def _absorbed_leaf(pushdown: Pushdown) -> Pushdown | None:
    """The leaf a single-channel chain starts with, if no link above it has an ordered phase."""
    chain = pushdown.chain
    if chain is None:
        return None
    leaf = None
    for i, link in enumerate(chain):
        if leaf_links(link) is not None:
            leaf = i
    if leaf is None or any(Phase.CHANNEL in link.contract.phases for link in chain[leaf + 1 :]):
        return None
    return chain[leaf]


def steps_above(node: SyncNode, pushdown: Pushdown) -> tuple[Pushdown, ...]:
    """The links of the variant *pushdown* above the node's base that run in the pass."""
    links = pushdown.pass_chain
    key = node.base.variant_key
    start = next(i for i, link in enumerate(links) if link.variant_key == key)
    return links[start + 1 :]


class SyncLayout:
    """The sync trees of a plan's variants, their leaves, groups and what each selector feeds.

    Parameters
    ----------
    pushdowns : Mapping[int, Pushdown]
        The plan's variants by id.
    variants_by_selector : Mapping[int, Sequence[int]]
        By selector id, the variants its channel ships.
    """

    def __init__(
        self,
        pushdowns: Mapping[int, Pushdown],
        variants_by_selector: Mapping[int, Sequence[int]],
    ):
        self.nodes: list[SyncNode] = []
        #: The leaves by leaf id, from 1: one per distinct leaf, whatever its channel.
        self.leaves: dict[int, Pushdown] = {}
        leaf_ids: dict[tuple, int] = {}

        def leaf_id(leaf: Pushdown) -> int:
            if leaf.variant_key not in leaf_ids:
                leaf_ids[leaf.variant_key] = len(leaf_ids) + 1
                self.leaves[leaf_ids[leaf.variant_key]] = leaf
            return leaf_ids[leaf.variant_key]

        def add(key: tuple, base: Pushdown, roles, selectors) -> SyncNode:
            node = SyncNode(
                len(self.nodes) + 1, base, roles, selectors, tuple(map(leaf_id, roles))
            )
            nodes[key] = node
            self.nodes.append(node)
            return node

        nodes: dict[tuple, SyncNode] = {}
        for vid, pushdown in sorted(pushdowns.items()):
            base = pushdown.sync_base if pushdown.chain is None else None
            if base is None:
                continue
            node = nodes.get(base.variant_key)
            if node is None:
                # The node's key holds its inputs' selectors: its roles are theirs.
                _, roles = build_tree(base)
                selectors = tuple(role.selector.selector_id for role in roles)
                node = add(base.variant_key, base, roles, selectors)
            node.variants[vid] = pushdown

        # Groups: the connected components of each tree's selectors.
        parent: dict[int, int] = {}

        def find(sid: int) -> int:
            while parent.setdefault(sid, sid) != sid:
                parent[sid] = parent[parent[sid]]
                sid = parent[sid]
            return sid

        for node in self.nodes:
            first, *others = node.selectors
            for sid in others:
                parent[find(sid)] = find(first)
        groups: dict[int, int] = {}
        for node in self.nodes:
            node.group = groups.setdefault(find(node.selectors[0]), len(groups) + 1)

        # Single-channel chains whose selectors are all grouped: trees of their leaf, one per
        # selector, as each ships on its own channel.
        shipped_by: dict[int, list[int]] = {}
        for sid, vids in sorted(variants_by_selector.items()):
            for vid in vids:
                shipped_by.setdefault(vid, []).append(sid)
        absorbed: set[int] = set()
        for vid, pushdown in sorted(pushdowns.items()):
            leaf = _absorbed_leaf(pushdown)
            sids = shipped_by.get(vid, [])
            if leaf is None or not sids or any(find(sid) not in groups for sid in sids):
                continue
            for sid in sids:
                key = ("leaf", leaf.variant_key, sid)
                node = nodes.get(key) or add(key, leaf, (leaf,), (sid,))
                node.group = groups[find(sid)]
                node.variants[vid] = pushdown
            absorbed.add(vid)
        #: The single-channel variants computed by the sync pass.
        self.absorbed: frozenset[int] = frozenset(absorbed)

        #: By selector id, what its channel feeds: (group, node, role, leaf).
        self.feeds: dict[int, list[tuple[int, int, int, int]]] = {}
        for node in self.nodes:
            for role, (sid, leaf) in enumerate(zip(node.selectors, node.leaves, strict=True)):
                self.feeds.setdefault(sid, []).append((node.group, node.id, role, leaf))
        #: The most roles of a tree.
        self.max_roles = max((len(node.roles) for node in self.nodes), default=0)

    @property
    def is_empty(self) -> bool:
        """Whether the plan has no sync tree."""
        return not self.nodes

    @property
    def runs(self) -> dict[int, bool]:
        """By leaf id, whether the pass computes the leaf's merged intervals as runs."""
        return {lid: runs_leaf(leaf) for lid, leaf in self.leaves.items()}

    @property
    def any_runs(self) -> bool:
        """Whether the pass computes runs for any leaf."""
        return any(self.runs.values())

    def channel_feeds(self, selector_ids: Column) -> Column:
        """What a matched channel feeds, given its distinct ``selector_ids`` (as ``long``).

        A literal map from selector id to feeds: a constant, so the generated code does not grow
        with the selectors.
        """
        if not self.feeds:
            return F.array().cast(_NO_FEEDS)

        def feed(values: tuple[int, int, int, int]) -> Column:
            return F.lit(feed_code(*values)).cast("long")

        mapping = F.create_map(
            *[
                item
                for sid, feeds in sorted(self.feeds.items())
                for item in (F.lit(sid).cast("long"), F.array(*map(feed, feeds)))
            ]
        )
        none = F.array().cast(_NO_FEEDS)
        return F.array_distinct(
            F.flatten(
                F.transform(
                    selector_ids, lambda sid: F.coalesce(F.try_element_at(mapping, sid), none)
                )
            )
        )


def with_raw_fallback(variants: DataFrame, container_col: str) -> DataFrame:
    """*variants* with the sync trees of a container served from raw rows where one channel
    feeding them ships its raw rows (another selector of it is not pushed down).

    The UDF then evaluates the container's trees from the raw rows of all their channels: every
    channel feeding a tree there ships its raw rows only and feeds nothing.  The containers are
    found by an aggregate and broadcast back (a window over the container stays out of Photon).
    """
    feeding = F.size(F.col(FEEDS_COL)) > 0
    raw = F.array_contains(F.col(VARIANTS_COL), F.lit(RAW_VARIANT))
    flag = "_sy_fallback"
    containers = variants.groupBy(container_col).agg(
        F.max((feeding & raw).cast("int")).alias(flag)
    )
    fallback = F.col(flag) == 1
    replaced = {
        VARIANTS_COL: F.when(fallback & feeding, F.array(F.lit(RAW_VARIANT))).otherwise(
            F.col(VARIANTS_COL)
        ),
        FEEDS_COL: F.when(fallback, F.array().cast(_NO_FEEDS)).otherwise(F.col(FEEDS_COL)),
    }
    return variants.join(F.broadcast(containers), on=container_col).select(
        *[
            replaced[name].alias(name) if name in replaced else F.col(name)
            for name in variants.columns
        ]
    )
