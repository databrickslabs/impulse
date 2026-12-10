---
sidebar_label: point_value_aggregator
title: impulse_reporting.aggregations.point_value_aggregator
---

PointValueAggregator reporting class: sample channels at PointsInTimeEvent instants.

## PointValueAggregator

```python
class PointValueAggregator(Aggregation)
```

Reporting aggregation that samples channels at a set of points in time.

Each input expression (a ``SampleSeries``) is sampled at every instant of the
``event`` (any event whose expression evaluates to ``PointsInTime``, such as a
``PointsInTimeEvent``). One fact row is produced per (channel, instant) with the
sampled value, written to the shared ``stats_aggregator_fact`` table. The
``aggregation_label`` is always ``"value"`` and each row's ``event_instance_id``
matches the corresponding zero-duration instance materialized by the event.

#### \_\_init\_\_

```python
def __init__(name: str,
             input_expressions: list[TimeSeriesExpression],
             channel_names: list[str],
             event: Event,
             desc: str = None,
             agg_type: str = "point_value_aggregator",
             values_unit: str = None)
```

Initialize a PointValueAggregator object.

**Arguments**:

- `name` (`str`): Name of the aggregation.
- `input_expressions` (`list of TimeSeriesExpression`): Channel expressions to sample. Each must evaluate to a ``SampleSeries``.
- `channel_names` (`list of str`): Display names for the signals. Must be the same length as input_expressions.
- `event` (`Event`): Event whose instants define where the channels are sampled. Required; its
  expression must evaluate to ``PointsInTime`` (e.g. a ``PointsInTimeEvent``).
- `desc` (`str, optional`): Description of the aggregation.
- `agg_type` (`str, optional`): Type of aggregation, defaults to "point_value_aggregator".
- `values_unit` (`str, optional`): Unit of the sampled values.

#### get\_id

```python
def get_id() -> int
```

Get a unique identifier for the aggregation.

**Returns**:

`int`: Unique identifier for the aggregation.

#### get\_event

```python
def get_event() -> Event
```

Get the event associated with the aggregation.

**Returns**:

`Event`: The event associated with the aggregation.

#### get\_expression

```python
def get_expression() -> TimeSeriesExpression
```

Get the time series expression for the aggregation.

**Returns**:

`TimeSeriesExpression`: The time series expression for the aggregation.

#### get\_expression\_str

```python
def get_expression_str() -> str
```

Get a string representation of the time series expression.

**Returns**:

`str`: String representation of the time series expression.

#### as\_dict

```python
def as_dict() -> dict
```

Get a dictionary representation of the aggregation.

**Returns**:

`dict`: Dictionary containing aggregation metadata. Reuses the stats-aggregator
dimension schema; ``statistics`` holds the single pseudo-statistic
``"value"`` and ``agg_type`` distinguishes these rows.

#### as\_spark\_row

```python
def as_spark_row() -> Row
```

Get a Spark Row representation of the aggregation.

**Returns**:

`Row`: Spark Row containing aggregation metadata.

#### determine\_aggregations

```python
def determine_aggregations(cls,
                           spark: SparkSession,
                           aggregations: list[PointValueAggregator],
                           *,
                           solved_df: DataFrame = None,
                           query: QueryBuilder = None,
                           solver: QuerySolver = None,
                           pre_filtered_containers_df: DataFrame = None)
```

Determine and process aggregations for a list of PointValueAggregator visuals.

**Arguments**:

- `spark` (`pyspark.sql.SparkSession`): Spark session to use for computation.
- `aggregations` (`list of PointValueAggregator`): List of PointValueAggregator visual aggregations.
- `solved_df` (`DataFrame, optional`): Pre-solved wide DataFrame from centralized batch solve. Required.
- `query` (`QueryBuilder, optional`): Query builder (unused, kept for interface compatibility).
- `solver` (`QuerySolver, optional`): Solver (unused, kept for interface compatibility).
- `pre_filtered_containers_df` (`DataFrame, optional`): Pre-filtered containers (unused, kept for interface compatibility).

**Returns**:

`pyspark.sql.DataFrame`: DataFrame of fact rows matching ``STATS_AGGREGATOR_FACT_SCHEMA``.

#### determine\_metadata\_df

```python
def determine_metadata_df(
        cls, spark: SparkSession,
        aggregations: list[PointValueAggregator]) -> DataFrame
```

Create a metadata DataFrame for the provided PointValueAggregator aggregations.

**Arguments**:

- `spark` (`pyspark.sql.SparkSession`): Spark session to use for DataFrame creation.
- `aggregations` (`list of PointValueAggregator`): List of PointValueAggregator aggregations.

**Returns**:

`pyspark.sql.DataFrame`: DataFrame containing metadata for the aggregations.

#### determine\_definition\_hash

```python
def determine_definition_hash() -> int
```

Calculate the definition hash for the aggregation.

Only includes computation-affecting attributes: input expressions, the event
expression, and channel_names (the fact table's ``channel_name`` merge key, so
a rename forces a recompute). Excludes name, description, units, page_number,
report_id.

**Returns**:

`int`: Hash value representing the computation definition.

