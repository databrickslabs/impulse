---
sidebar_label: stats_aggregator
title: impulse_reporting.aggregations.stats_aggregator
---

StatsAggregator reporting class for computing statistics within event intervals.

## StatsAggregator

```python
class StatsAggregator(Aggregation)
```

Class representing a statistics aggregation in a report.

This aggregation computes various statistics (min, max, mean, median, etc.)
on time series data within defined event intervals.

#### \_\_init\_\_

```python
def __init__(name: str,
             input_expressions: list[TimeSeriesExpression],
             channel_names: list[str],
             statistics: list[str],
             event: Event | None = None,
             desc: str = None,
             agg_type: str = "stats_aggregator",
             values_unit: str = None,
             cross_channel_custom_statistics: list[CrossChannelStatistic]
             | None = None,
             per_channel_custom_statistics: list[PerChannelStatistic]
             | None = None)
```

Initialize a StatsAggregator object.

**Arguments**:

- `name` (`str`): Name of the statistics aggregation.
- `input_expressions` (`list of TimeSeriesExpression`): List of time series expressions to compute statistics on.
- `channel_names` (`list of str`): Names of the signals associated with input expressions. Must be the same length as input_expressions.
- `statistics` (`list of str`): List of statistic types to compute (e.g., ['min', 'max', 'mean', 'median']).
- `event` (`Event, optional`): Event defining intervals for statistics computation. If None, statistics
  are computed over the entire time series.
- `desc` (`str, optional`): Description of the aggregation.
- `agg_type` (`str, optional`): Type of aggregation, defaults to "stats_aggregator".
- `values_unit` (`str, optional`): Unit of the statistic values.
- `cross_channel_custom_statistics` (`list of CrossChannelStatistic, optional`): Custom statistics computed once per event interval across each
  descriptor's declared input channels (referencing ``channel_names``;
  all channels when none are declared). Fact rows carry the
  descriptor's ``channel_name`` (applied to all its output labels),
  defaulting to each output's ``aggregation_label``. See
  ``impulse_query_engine`` ``StatsAggregator`` for the callable contract.
- `per_channel_custom_statistics` (`list of PerChannelStatistic, optional`): Custom statistics computed once per input channel and event interval,
  exactly like a built-in statistic. Fact rows carry the real channel
  names. Descriptor ``params`` are passed to the callable as keyword
  arguments.

#### get\_id

```python
def get_id() -> int
```

Get a unique identifier for the statistics aggregation.

**Returns**:

`int`: Unique identifier for the statistics aggregation.

#### get\_event

```python
def get_event() -> Event
```

Get the event associated with the aggregation.

**Returns**:

`Event`: The event associated with the aggregation, or None if not set.

#### get\_expression

```python
def get_expression() -> TimeSeriesExpression
```

Get the time series expression for the statistics aggregation.

**Returns**:

`TimeSeriesExpression`: The time series expression for the statistics aggregation.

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

Get a dictionary representation of the statistics aggregation.

**Returns**:

`dict`: Dictionary containing aggregation metadata.

#### as\_spark\_row

```python
def as_spark_row() -> Row
```

Get a Spark Row representation of the statistics aggregation.

**Returns**:

`Row`: Spark Row containing aggregation metadata.

#### determine\_aggregations

```python
def determine_aggregations(cls,
                           spark: SparkSession,
                           aggregations: list[StatsAggregator],
                           *,
                           solved_df: DataFrame = None,
                           query: QueryBuilder = None,
                           solver: QuerySolver = None,
                           pre_filtered_containers_df: DataFrame = None)
```

Determine and process aggregations for a list of StatsAggregator visuals.

**Arguments**:

- `spark` (`pyspark.sql.SparkSession`): Spark session to use for computation.
- `aggregations` (`list of StatsAggregator`): List of StatsAggregator visual aggregations.
- `solved_df` (`DataFrame, optional`): Pre-solved wide DataFrame from centralized batch solve. Required.
- `query` (`QueryBuilder, optional`): Query builder (unused, kept for interface compatibility).
- `solver` (`QuerySolver, optional`): Solver (unused, kept for interface compatibility).
- `pre_filtered_containers_df` (`DataFrame, optional`): Pre-filtered containers (unused, kept for interface compatibility).

**Returns**:

`pyspark.sql.DataFrame`: DataFrame containing the processed stats aggregations.

#### determine\_metadata\_df

```python
def determine_metadata_df(
        cls, spark: SparkSession,
        stats_aggregators: list[StatsAggregator]) -> DataFrame
```

Create a metadata DataFrame for the provided StatsAggregator aggregations.

**Arguments**:

- `spark` (`pyspark.sql.SparkSession`): Spark session to use for DataFrame creation.
- `stats_aggregators` (`list of StatsAggregator`): List of StatsAggregator aggregations.

**Returns**:

`pyspark.sql.DataFrame`: DataFrame containing metadata for the stats aggregations.

#### determine\_definition\_hash

```python
def determine_definition_hash() -> int
```

Calculate definition hash for stats aggregator.

Only includes computation-affecting attributes:
- input_expressions
- statistics to be calculated
- event expression if there is any
- channel_names, and each cross-channel descriptor's channel_name. These
  are the fact table's ``channel_name`` merge key, so a rename must force
  a recompute (a changed definition recomputes and prunes all containers);
  otherwise, in incremental mode, already-processed containers would keep
  rows under the old name.
- custom statistics (labels, kind, declared input indices, params, and
  function bytecode, so implementation or input-wiring changes invalidate
  cached results; only appended when custom statistics are configured)

Excludes: name, desc, units, page_number, report_id.

The hash covers the declared definition, not the expression the query
engine builds from it, so execution changes with identical results keep it.

**Returns**:

`int`: Hash value representing the computation definition.

