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
segment for each pair where `holds`; `combine` gives the segment's value.
A node that is not `finishing` may be an input of another sync node.

#### input\_shapes

The shape of each input, in operand order.

#### emits

The shape of the node's rows.

#### finishing

Whether the node's rows are finished after the container repartition: then it is the
root of its tree.

#### ships\_inputs

Whether the pass ships each input's rows, for the finishing pass to combine, instead of
the synchronized segments.

#### combine

```python
def combine(pushdown: Pushdown, left: Column, right: Column) -> Column | None
```

A segment's value from its *left* and *right* inputs' values; ``None``: no value.

#### holds

```python
def holds(pushdown: Pushdown, left: Column, right: Column) -> Column | None
```

Whether a segment of the root is kept, from its inputs' values; ``None``: always.

## WherePushdownRule

```python
class WherePushdownRule(SyncRule)
```

Pushes ``x.where(c)`` down to Spark, ``c`` intervals on the same or another channel.

``x`` is a continuous physical or aliased selection, scalar maps of one, or a sync node
computed in the pass (e.g. ``a * b``); ``c`` a comparison with a scalar
(`ConditionPushdownRule`) on such a series, or ``&`` of such
intervals.  The result is what pandas computes: the samples of ``x`` clipped to the
merged intervals of ``c``, each with the value of ``x``.  The sync pass computes the
merged intervals of comparisons as runs of the selected samples, so the result is final in
the pass.

It ships at most as many rows as ``x`` has samples plus ``c`` has merged intervals,
and ``c``'s channels ship nothing for it; where an input's channel is needed raw, the
every-use policy refuses it (`QueryOptimizer`).  No row rule
applies: it does not keep the row count.

## IntervalAndPushdownRule

```python
class IntervalAndPushdownRule(SyncRule)
```

Pushes ``a & b`` of two intervals down to Spark, e.g. ``(rpm > 3000) & (spd > 0)``.

Each input is a comparison with a scalar on a continuous physical, aliased or mapped
selection, or ``&`` of such intervals.  The result is what pandas computes: the pairwise
intersections of both inputs' merged intervals, in time order, final in the sync pass.

## IntervalOrPushdownRule

```python
class IntervalOrPushdownRule(SyncRule)
```

Pushes ``a | b`` of two intervals down to Spark, inputs as for ``&``
(`IntervalAndPushdownRule`).

The sync pass ships both inputs' merged intervals; the finishing pass merges them as
pandas does: sorted by start, an interval joins the union's current interval if it starts
at or before the largest earlier end (NaN ends ignored), so nested intervals stay inside
the outer one.  A zero-duration last interval at that largest end stays apart.

## SeriesArithmeticPushdownRule

```python
class SeriesArithmeticPushdownRule(SyncRule)
```

Pushes ``a op b`` (``+``, ``-``, ``*``, ``/``) of two series down to Spark.

Each input is a continuous physical or aliased selection, scalar maps of one, or a sync
node computed in the pass.  The result is what pandas computes: the synchronized
segments, each with ``op`` of both inputs' values (numpy's division, also by zero).

## SeriesComparisonPushdownRule

```python
class SeriesComparisonPushdownRule(SyncRule)
```

Pushes ``a cmp b`` (``>``, ``>=``, ``<``, ``<=``, ``==``, ``!=``) of two series down to
Spark, inputs as for `SeriesArithmeticPushdownRule`.

The result is what pandas computes: the synchronized segments where the comparison holds
as numpy compares (NaN and null satisfy only ``!=``), merged by the finishing pass as
``merge_overlaps`` merges them.

