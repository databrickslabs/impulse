---
sidebar_label: plan
title: impulse_query_engine.analyze.query.optimizer.plan
---

The outcome of query optimization: which subtrees Spark computes ahead of the UDF.

## PushedNode

```python
class PushedNode()
```

A pushed-down node as the UDF receives it.

Pickled with the selections, so `node` and `selectors` (the selectors
the rule computes from) are the objects inside them; the UDF finds the node by
identity.  `shape` is what the variant's rows are; its codec decodes them
(`codec_for`).  `converted` tells whether their values are unit
converted already (`values_converted`), so decoding does not
convert them again.  With `any_channel` (a sync tree's inputs), the rows ship on
the channel of the first of `selectors` present in a container, not on each.

## ProducerGroup

```python
class ProducerGroup()
```

The variants computed from one producer, in one pass over a copy of its samples.

Chains with the same producer (the first link, by `Pushdown.variant_key`)
differ only in the row-local steps above it: e.g. ``rpm.resample(1e6)``,
``rpm.resample(1e6) > 4000`` and ``rpm.resample(1e6) <= 900``.

**Attributes**:

- `id` (`int`): Tags the group's copy of the samples during the pass: the smallest of its
  variant ids.
- `producer` (`Pushdown`): The first link of the variants' chains; the pass runs its rule's hooks.
- `variants` (`Mapping[int, Pushdown]`): The chains on the producer, by variant id.

#### rule

```python
def rule() -> PushdownRule
```

The producer's rule.

#### producer\_groups

```python
def producer_groups(pushdowns: Mapping[int, Pushdown]) -> list[ProducerGroup]
```

The variants *pushdowns* grouped by their producer, in variant order.

**Raises**:

- `ValueError`: If two different rules share a name: their producers would be mistaken for
  one, and their pipeline columns would collide.

## PushdownPlan

```python
class PushdownPlan()
```

Pushdowns selected for one solve call; the UDF receives only `pushed_nodes`.

Variant ``0`` is the raw channel data; variants ``1..n`` are derived series,
one per distinct `Pushdown.variant_key`.

**Arguments**:

- `variant_ids` (`Mapping[tuple, int]`): Variant key to variant id.
- `pushdowns_by_variant` (`Mapping[int, Pushdown]`): Variant id to a representative pushdown (rule and parameters).
- `variants_by_selector` (`Mapping[int, tuple of int]`): Selector id to the variant ids derived from it.
- `raw_selector_ids` (`frozenset of int`): Selectors whose raw channel data is still required.
- `pushed_nodes` (`tuple of PushedNode`): Each pushed-down node of the selections once; what the UDF receives.

#### build

```python
def build(nodes: Iterable[tuple[TimeSeriesExpression, Pushdown]],
          selector_ids: Iterable[int]) -> PushdownPlan
```

Assign variant ids to the pushdowns of *nodes*, in discovery order.

**Arguments**:

- `nodes` (`Iterable of (TimeSeriesExpression, Pushdown)`): Accepted ``(node, pushdown)`` pairs; each pushdown's selector is pushed
  down entirely.  A repeated node is recorded once.
- `selector_ids` (`Iterable[int]`): Ids of all selectors in the solve.

**Raises**:

- `ValueError`: If a pushdown is neither a chain nor a sync chain (`Pushdown.links`):
  the pipeline cannot compute it.

#### sync\_layout

```python
def sync_layout() -> SyncLayout
```

The plan's sync trees, and the variants they absorb (`SyncLayout`).

#### is\_empty

```python
def is_empty() -> bool
```

``True`` when nothing is pushed down.

#### pushed\_selector\_ids

```python
def pushed_selector_ids() -> frozenset[int]
```

Selectors whose raw channel data is replaced by derived variants.

#### producer\_groups

```python
def producer_groups() -> list[ProducerGroup]
```

Group the variants by their producer (a chain's first link).

The pipeline runs each producer once, on one copy of a channel's samples,
for all variants of its group (`producer_groups`).  Sync chains and the
variants the sync pass absorbs (`sync_layout`) are in no group.

**Raises**:

- `ValueError`: If two different rules share a name: their pipeline columns would
  collide.

#### variant\_of

```python
def variant_of(node: TimeSeriesExpression) -> tuple[Pushdown, int] | None
```

``(pushdown, variant)`` if the node object *node* is pushed down, else ``None``.

Matched by identity, not structure.

#### native\_targets

```python
def native_targets(
    selections: Iterable[Any]
) -> dict[int, dict[int, list[tuple[int, bool]]]] | None
```

Sources of calculated channels that are pushed down as a whole.

**Arguments**:

- `selections` (`Iterable`): The selections of a ``solve_calculated_channels`` call.

**Returns**:

`dict or None`: ``{variant: {selector_id: [(channel_id, converts), ...]}}``: the
calculated channels (by output ``channel_id``) whose rows are the
given variant's rows of the channel resolved for ``selector_id``;
``converts`` tells whether the rows still need the alias conversion
(an aliased selector whose values Spark has not converted).
``None`` unless every selection is a ``CalculatedChannel`` whose
whole expression is a pushdown whose rows are the channel's rows
(`channel_rows`) without the finishing pass
(`Pushdown.finishes`).

#### native\_selections

```python
def native_selections(
        selections: Iterable[Any]) -> list[tuple[Pushdown, int]] | None
```

The pushdowns computing the selections of a ``solve`` call, if Spark can produce them.

**Arguments**:

- `selections` (`Iterable`): The selections of a ``solve`` call.

**Returns**:

`list or None`: ``(pushdown, variant)`` per selection, in order: each selection is a
pushed-down node as a whole whose shape has a native value
(`native_value`).  ``None`` unless every selection
is such a node.

#### channel\_variants

```python
def channel_variants(selector_ids: Column) -> Column
```

Variant ids a matched channel ships, given its ``selector_ids`` array.

A channel ships only its raw data (``[0]``) unless every one of its
selectors is pushed down; then it ships the derived variants instead.

#### variants\_frame

```python
def variants_frame(channels: DataFrame,
                   container_col: str,
                   channel_col: str,
                   factor: Column | None = None) -> DataFrame
```

The variants frame of `apply_pushdowns`, one row per matched channel.

*channels* has the key columns and the channel's ``selector_ids``.  Each row holds the
variants the channel ships (`channel_variants`), its unit-conversion *factor*
(`FACTOR_COL`) if given and, with sync trees, what it feeds
(`FEEDS_COL`).  Where a selector is not pushed down, a container's sync
trees may be served from raw rows (`with_raw_fallback`).

#### channel\_selector\_ids

```python
def channel_selector_ids(selector_ids: Column | str) -> Column
```

A matched channel's distinct, non-null ``selector_ids``, as ``long``.

Variant tagging (`channel_variants`) and the native calculated-channel
rows both read a channel's selectors through this, so they agree on which
selectors it carries.

#### describe

```python
def describe() -> str
```

One-line summary of the plan for logging.

