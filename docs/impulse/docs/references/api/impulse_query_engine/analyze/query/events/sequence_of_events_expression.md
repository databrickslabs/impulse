---
sidebar_label: sequence_of_events_expression
title: impulse_query_engine.analyze.query.events.sequence_of_events_expression
---

## SequenceOfEventsExpression

```python
class SequenceOfEventsExpression(TimeSeriesExpression)
```

Determines sequences of events from an ordered list of Intervals-producing expressions.

Visual timeline (overlapping consecutive events):

    time --->
    event_1: | ------------------- |
    event_2:             | ------------- |
    sequence:| ------------------------- |

Rule:
- When the next interval starts before the current one ends
  (next.start <= current.end), they are considered part of the same
  sequence, and the sequence spans from the first event start to the
  next event end.

#### \_\_init\_\_

```python
def __init__(expressions: list[TimeSeriesExpression],
             max_overlap: float = None)
```

Initialize a SequenceOfEventsExpression.

**Arguments**:

- `expressions` (`list of TimeSeriesExpression`): Ordered list of expressions. Each must return Intervals from build().
- `max_overlap` (`float, optional`): Maximum allowed overlap time between consecutive events.
  If not None, intervals whose overlap exceeds this value are skipped.
  Expressed in the same time units as the underlying data
  (e.g. milliseconds-since-epoch timestamps), not seconds or
  any other derived unit.

#### \_\_str\_\_

```python
def __str__() -> str
```

Return a string representation of the SequenceOfEventsExpression.

**Returns**:

`str`: String representation of the object.

#### dtype

```python
def dtype()
```

Return the Spark data type of the result.

**Returns**:

`pyspark.sql.types.ArrayType`: Same dtype as Intervals: ArrayType(ArrayType(DoubleType())).

#### get\_required\_tag\_exprs

```python
def get_required_tag_exprs() -> set[TagExpression]
```

Return the union of required tag expressions from all child expressions.

**Returns**:

`set of TagExpression`

#### required\_tags

```python
def required_tags() -> set[str]
```

Return the union of required tags from all child expressions.

**Returns**:

`set of str`

#### get\_selector\_expr

```python
def get_selector_expr()
```

Return the combined selector expression (OR of all children).

**Returns**:

`selector expression or None`

#### build

```python
def build(cache: SeriesCache) -> Intervals
```

Build the sequence-of-events result.

For each consecutive pair of Intervals I_i and I_{i+1}, an interval
(s_{i+1}, e_{i+1}) from I_{i+1} is considered in sequence with a chain
ending at e_prev iff s_{i+1} <= e_prev.

**Arguments**:

- `cache` (`SeriesCache`): Cache providing time series data.

**Returns**:

`Intervals`: Each returned interval spans one complete sequence from its start
to the end of the last matching event.

