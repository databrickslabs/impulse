---
sidebar_label: map
title: impulse_query_engine.analyze.query.optimizer.rules.map
---

Pushdown rule computing scalar arithmetic on a series natively in Spark.

## MapPushdownRule

```python
class MapPushdownRule(PushdownRule)
```

Pushes ``series op scalar`` (``+``, ``-``, ``*``, ``/``) down to Spark.

The series is a continuous physical or aliased selection, or a pushdown whose
derived rows are its samples (e.g. ``rpm.resample(1e6) * 60``).  The scalar may come
first for ``+``, ``-`` and ``*`` (``5000 - rpm``); ``/`` needs the series first and a
scalar other than zero.  A ``-0.0`` scalar stays in pandas.  The result is what pandas
computes: the same samples, each value combined with the scalar in float64
arithmetic, in the same order of operands.  Aliased selections compute on
unit-converted values.

The derived rows are the samples with their mapped values.  A map ships as many
rows as it reads; it is pushed down as part of a composition (e.g.
``rpm * 60 > 4000``), or where it ships no rows the UDF gets anyway
(`QueryOptimizer`).

