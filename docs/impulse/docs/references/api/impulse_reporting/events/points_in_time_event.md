---
sidebar_label: points_in_time_event
title: impulse_reporting.events.points_in_time_event
---

## PointsInTimeEvent

```python
class PointsInTimeEvent(Event)
```

Class representing an event whose expression evaluates to a ``PointsInTime``.

Each point in time becomes one zero-duration event instance (``start_ts == end_ts``) written to
the ``event_instance_fact`` table. This is the point-wise counterpart of ``BasicEvent`` (which
expects an ``Intervals`` expression); a typical expression is ``channel.rising_edges()``.

#### \_\_init\_\_

```python
def __init__(name: str,
             expr: TimeSeriesExpression,
             desc: str = None,
             required_channels: list[str] = None,
             attributes: Mapping[str, str] = None)
```

Initialize a PointsInTimeEvent object.

**Arguments**:

- `name` (`str`): Name of the event.
- `expr` (`TimeSeriesExpression`): Time series expression for the event. Must evaluate to a ``PointsInTime``
  (e.g. ``channel.rising_edges()``).
- `desc` (`str, optional`): Description of the event.
- `required_channels` (`list of str, optional`): List of required channels for the event.
- `attributes` (`Mapping[str, str], optional`): Key-value metadata for the event (e.g. limit_type, limit_direction).

**Raises**:

- `ValueError`: If ``expr`` does not evaluate to a ``PointsInTime``.

#### get\_id

```python
def get_id() -> int
```

Returns a unique identifier for the event.

**Returns**:

`int`: Unique positive 32-bit integer identifier for the event.

#### get\_expression

```python
def get_expression() -> TimeSeriesExpression | None
```

Get the time series expression associated with the event.

**Returns**:

`TimeSeriesExpression or None`: The time series expression for the event.

#### get\_event\_type\_str

```python
def get_event_type_str() -> str
```

Get the event type string for PointsInTimeEvent.

**Returns**:

`str`: Event type string.

#### determine\_definition\_hash

```python
def determine_definition_hash() -> int
```

Calculate definition hash for the point-in-time event.

Only includes the expression (computation logic), which is the
only attribute that affects the event results.

Excludes: name, description, required_channels, report_id

**Returns**:

`int`: Hash value representing the computation definition.

#### as\_dict

```python
def as_dict() -> dict
```

Get a dictionary representation of the event.

**Returns**:

`dict`: Dictionary containing event metadata.

#### as\_spark\_row

```python
def as_spark_row() -> Row
```

Get a Spark Row representation of the event.

**Returns**:

`Row`: Spark Row containing event metadata.

#### determine\_events

```python
def determine_events(cls,
                     spark: SparkSession,
                     events: list[PointsInTimeEvent],
                     *,
                     solved_df: "DataFrame" = None,
                     query: QueryBuilder = None,
                     solver: QuerySolver = None,
                     pre_filtered_containers_df=None)
```

Extract the event fact table for the given list of PointsInTimeEvent objects.

Each point in time becomes one zero-duration instance (``start_ts == end_ts``). The
expression result is a flat array of timestamps (``PointsInTime``), so it is exploded into
one row per timestamp; the ``start_ts < end_ts`` filter used by interval events is
deliberately omitted (it would drop every point).

**Arguments**:

- `spark` (`SparkSession`): Spark session for data processing.
- `events` (`list of PointsInTimeEvent`): List of PointsInTimeEvent objects to process.
- `solved_df` (`DataFrame, optional`): Pre-solved wide DataFrame from centralized batch solve. Required.
- `query` (`QueryBuilder, optional`): Query builder (unused, kept for interface compatibility).
- `solver` (`QuerySolver, optional`): Query solver (unused, kept for interface compatibility).
- `pre_filtered_containers_df` (`DataFrame, optional`): Pre-filtered containers for incremental processing.

**Returns**:

`DataFrame`: Spark DataFrame containing event instance facts.

#### determine\_metadata\_df

```python
def determine_metadata_df(cls, spark: SparkSession,
                          events: list[PointsInTimeEvent])
```

Create a Spark DataFrame containing event metadata.

**Arguments**:

- `spark` (`SparkSession`): Spark session for data processing.
- `events` (`list of PointsInTimeEvent`): List of PointsInTimeEvent objects.

**Returns**:

`DataFrame`: Spark DataFrame containing event metadata.

