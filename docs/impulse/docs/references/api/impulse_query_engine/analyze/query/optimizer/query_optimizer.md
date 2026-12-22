---
sidebar_label: query_optimizer
title: impulse_query_engine.analyze.query.optimizer.query_optimizer
---

Rule-based optimizer choosing the subtrees Spark computes ahead of the pandas UDF.

#### default\_rules

```python
def default_rules() -> tuple[PushdownRule, ...]
```

All built-in pushdown rules.

## QueryOptimizer

```python
class QueryOptimizer()
```

Plans which subtrees of a solve's selections are computed natively in Spark.

Nodes are classified bottom-up (`Classifier`), and the
topmost classified nodes whose pushdown the channel data supports are the
candidates; a node that is not supported leaves its operands as candidates.

All selections of a solve share the raw data of their physical channels, so
a subtree is pushed down only when **every** occurrence of its input selectors,
across all selections, sits inside a pushed-down subtree.  Then the raw rows
of those selectors are no longer needed and are replaced by the derived rows.
Selectors used anywhere else keep their raw data, and their subtrees are
evaluated in pandas as before.  A subtree on several selectors that is not pushed
(e.g. ``eng_spd.where(veh_spd > 0)`` next to ``eng_spd.max()``) leaves its operands
as candidates (here ``veh_spd > 0``).

A pushdown that keeps the row count of its source (e.g. ``rpm * 2``,
``rpm.resample(1e6) * 2``) is pushed only where it adds no rows to what its selector
ships to the pandas UDF (`row_source`); otherwise the subtree below it is
pushed instead, down to the raw rows.  A solve that runs without the UDF ships
nothing to it and keeps all its pushdowns.

**Arguments**:

- `rules` (`Sequence[PushdownRule], optional`): Rules to apply, in priority order.  Defaults to `default_rules`.
- `disabled` (`Iterable[str], optional`): Names of rules in *rules* to leave out.  Default: none.

**Raises**:

- `TypeError`: If *disabled* is a single string instead of a collection of names.
- `ValueError`: If rule names are invalid or not unique, or a name in *disabled* is not a rule.

#### check\_disabled

```python
def check_disabled(
        disabled: Iterable[str],
        rules: Sequence[PushdownRule] | None = None) -> frozenset[str]
```

The *disabled* rule names, checked against *rules* (default: `default_rules`).

**Raises**:

- `TypeError`: If *disabled* is a single string instead of a collection of names.
- `ValueError`: If a name in *disabled* is not one of the rules.

#### optimize

```python
def optimize(
        selections: Iterable[Any],
        context: PushdownContext,
        native: Callable[[PushdownPlan], bool] | None = None) -> PushdownPlan
```

Build the pushdown plan for the *selections* of one solve call.

**Arguments**:

- `selections` (`Iterable`): The query's selections.
- `context` (`PushdownContext`): Plan-time facts about the channel data.
- `native` (`Callable, optional`): Whether a plan solves the call without the pandas UDF; such a plan keeps
  all its pushdowns.  ``None``: the UDF always runs.

**Returns**:

`PushdownPlan`: The plan; empty when nothing can be pushed down.

**Raises**:

- `ValueError`: If a per-sample producer finishes or may emit nothing (`runs`).

