---
sidebar_label: sync
title: impulse_query_engine.analyze.query.optimizer.sync
---

Sync trees of a plan: what the sync pass (`.sync_pass`) computes, and on which channels.

A *sync node* (a pushdown of a `SyncRule`) combines two inputs that may lie
on different channels, e.g. ``eng_spd.where(veh_spd > 0)``.  Each input is a *leaf*: a channel's
samples, scalar maps of them (`MapPushdownRule`), or a comparison of them
(`ConditionPushdownRule`) as merged intervals; or a *nested* sync node
computed in the pass alone (``where``, ``&``, arithmetic), possibly with scalar maps above it,
e.g. ``(a + b) / 2`` in ``((a + b) / 2) * c``.  A sync node, its nested nodes and its leaves form
a *sync tree*, folded in the order the expression nests; the links above its root
(`links`) run as row-local steps in the sync pass and as levels of the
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

#### FEEDS\_COL

Column of the variants frame: what a channel feeds, one code per (group, node, role, leaf).

#### MAX\_LEAVES

The most leaves of a tree: its roles fit the role field of a feed code.

#### feed\_code

```python
def feed_code(group: int, node: int, role: int, leaf: int) -> int
```

The feed of a channel into a node's role, as one ``bigint``.

#### feed\_field

```python
def feed_field(code: Column, name: str) -> Column
```

The field *name* (``group``, ``node``, ``role`` or ``leaf``) of a feed *code*, as ``int``.

Never null: an inferred null filter on a node or role id would split the sweep.

## Tree

```python
class Tree()
```

A sync node, its two operands (subtrees, or leaves by their role in the tree), and the
scalar maps the pass applies to the node's values, in order (*steps*).

## SyncNode

```python
class SyncNode()
```

A tree as the pass computes it, once for all the variants built on it.

**Attributes**:

- `id` (`int`): The node id, from 1.
- `base` (`Pushdown`): The sync node, or the leaf of an absorbed chain.
- `roles` (`tuple of Pushdown`): The leaves by role, in operand order.
- `selectors` (`tuple of int`): The selector id whose channel feeds each role.
- `leaves` (`tuple of int`): The leaf id of each role.
- `group` (`int`): The group of the tree's selectors.
- `variants` (`dict`): The variants built on it, by variant id.

#### leaf\_links

```python
def leaf_links(pushdown: Pushdown) -> tuple[Pushdown, ...] | None
```

The links of *pushdown* the pass applies to a channel's samples, or ``None`` if no leaf.

A leaf is a channel's samples (`RawInputRule`), scalar maps of them,
or maps and then a comparison of them.

#### runs\_leaf

```python
def runs_leaf(pushdown: Pushdown) -> bool
```

Whether the leaf is a comparison: the pass computes its merged intervals as runs.

#### nested\_links

```python
def nested_links(
        pushdown: Pushdown) -> tuple[Pushdown, tuple[Pushdown, ...]] | None
```

The sync node and the scalar maps above it, if *pushdown* joins its parent's tree.

That is a sync node computed in the pass alone (a ``SYNC`` phase only), and scalar maps on
its values that do not convert them.  Its rule must not keep segments by ``holds`` nor ship
its inputs: the pass does both only at a tree's root.

#### build\_tree

```python
def build_tree(base: Pushdown) -> tuple[Tree, tuple[Pushdown, ...]] | None
```

The tree of the sync node *base* and its leaves by role, or ``None`` if the pass can't.

Each operand is a leaf (`leaf_links`) or a nested sync node (`nested_links`);
the leaves get their roles depth first, in operand order, at most `MAX_LEAVES`.

#### tree\_roles

```python
def tree_roles(tree: Tree | int) -> list[int]
```

The roles of *tree*'s leaves, in order.

#### tree\_nodes

```python
def tree_nodes(tree: Tree | int) -> list[Pushdown]
```

The sync nodes of *tree* and the maps between them, from the root.

#### computes

```python
def computes(pushdown: Pushdown) -> bool
```

Whether the sync pass and the finishing pass compute the sync chain *pushdown*.

Its tree has leaves only (`build_tree`); above the node, each link reads what the
one below it emits, keeps the series order where a later one relies on it, never
converts, and the phases follow the pass: row-local steps, then the finishing pass.

#### steps\_above

```python
def steps_above(node: SyncNode, pushdown: Pushdown) -> tuple[Pushdown, ...]
```

The links of the variant *pushdown* above the node's base that run in the pass.

## SyncLayout

```python
class SyncLayout()
```

The sync trees of a plan's variants, their leaves, groups and what each selector feeds.

**Arguments**:

- `pushdowns` (`Mapping[int, Pushdown]`): The plan's variants by id.
- `variants_by_selector` (`Mapping[int, Sequence[int]]`): By selector id, the variants its channel ships.

#### is\_empty

```python
def is_empty() -> bool
```

Whether the plan has no sync tree.

#### runs

```python
def runs() -> dict[int, bool]
```

By leaf id, whether the pass computes the leaf's merged intervals as runs.

#### any\_runs

```python
def any_runs() -> bool
```

Whether the pass computes runs for any leaf.

#### channel\_feeds

```python
def channel_feeds(selector_ids: Column) -> Column
```

What a matched channel feeds, given its distinct ``selector_ids`` (as ``long``).

A literal map from selector id to feeds: a constant, so the generated code does not grow
with the selectors.

#### with\_raw\_fallback

```python
def with_raw_fallback(variants: DataFrame, container_col: str) -> DataFrame
```

*variants* with the sync trees of a container served from raw rows where one channel
feeding them ships its raw rows (another selector of it is not pushed down).

The UDF then evaluates the container's trees from the raw rows of all their channels: every
channel feeding a tree there ships its raw rows only and feeds nothing.  The containers are
found by an aggregate and broadcast back (a window over the container stays out of Photon).

