---
sidebar_label: sync
title: impulse_query_engine.analyze.query.optimizer.rules.sync
---

Pushdown rules synchronizing two inputs, computed by the sync pass (`..sync`).

## RawInputRule

```python
class RawInputRule(PushdownRule)
```

A channel's samples as an input of a sync node; never matches a node itself.

#### raw\_input

```python
def raw_input(selector: TimeSeriesSelector) -> Pushdown
```

The samples of *selector*'s channel as an input of a sync node.

#### sync\_input

```python
def sync_input(classified: TimeSeriesSelector | Pushdown | None,
               shape: Shape) -> Pushdown | None
```

The input a sync node reads for an operand classified as *classified*, or ``None``.

A continuous channel is read as its samples; a pushdown as its rows if it emits *shape*.

## SyncRule

```python
class SyncRule(PushdownRule)
```

A rule whose pushdowns synchronize two inputs: sync nodes, swept by the sync pass.

The pass pairs the inputs' elements as ``SampleSeries.synchronized`` does and keeps a
segment for each pair; `combine` gives the segment's value.

#### input\_shapes

The shape of each input, in operand order.

#### emits

The shape of the node's rows.

#### combine

```python
def combine(pushdown: Pushdown, left: Column, right: Column) -> Column | None
```

A segment's value from its *left* and *right* inputs' values; ``None``: no value.

## WherePushdownRule

```python
class WherePushdownRule(SyncRule)
```

Pushes ``x.where(c)`` down to Spark, ``c`` a condition on the same or another channel.

``x`` is a continuous physical or aliased selection, or scalar maps of one; ``c`` a
comparison with a scalar (`ConditionPushdownRule`) on such a series.
The result is what pandas computes: the samples of ``x`` clipped to the merged intervals
of ``c``, each with the value of ``x``.  The sync pass computes the merged intervals as
runs of the selected samples, so the result is final in the pass.

It ships at most as many rows as ``x`` has samples plus ``c`` has merged intervals,
and ``c``'s channel ships nothing for it; where ``x`` or ``c`` is needed raw, the
every-use policy refuses it (`QueryOptimizer`).  No row rule
applies: it does not keep the row count.

