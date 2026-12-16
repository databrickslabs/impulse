---
sidebar_label: intervals
title: impulse_query_engine.analyze.query.optimizer.rules.intervals
---

Pushdown rules for operations on intervals: ``debounce``, ``merge_intervals`` and ``filter``.

## \_IntervalsRule

```python
class _IntervalsRule(PushdownRule)
```

``intervals.<name>(d)`` on the intervals of another pushdown, e.g. a comparison.

The operation runs on the finished rows of its source, after the container
repartition: the intervals of one series in order, as pandas holds them.  A negative
``d`` is not matched, so pandas raises its error as without pushdown.

#### CONTRACT

The link contract of every pushdown of the rule.

## DebouncePushdownRule

```python
class DebouncePushdownRule(_IntervalsRule)
```

Pushes ``intervals.debounce(d)`` down to Spark.

pandas keeps a block once an interval of it lasts at least ``d`` and extends it with
the intervals that follow less than ``d`` after its end.  On sorted, merged intervals
this is: runs of intervals, each starting less than ``d`` after the previous one's
``tend`` (as for ``merge_intervals``); a run with an interval lasting at least ``d``
becomes ``[tstart of the first such interval, tend of the run's last]``, the others
are dropped.  Comparisons follow numpy: a NaN gap starts a run, a NaN duration is
short.

## MergeIntervalsPushdownRule

```python
class MergeIntervalsPushdownRule(_IntervalsRule)
```

Pushes ``intervals.merge_intervals(d)`` down to Spark.

Runs of intervals, each starting less than ``d`` after the previous one's ``tend``,
become ``[tstart of the run's first, tend of its last]``, as pandas merges them; a
NaN gap starts a run.

## FilterPushdownRule

```python
class FilterPushdownRule(_IntervalsRule)
```

Pushes ``intervals.filter(d)`` down to Spark: the intervals lasting at least ``d``.

A row-local step on the finished intervals; a NaN duration is dropped, as in numpy.

