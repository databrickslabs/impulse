---
sidebar_label: query_solver
title: impulse_query_engine.analyze.query.solvers.query_solver
---

## QuerySolver

```python
class QuerySolver(ABC)
```

Abstract base class for query solvers.

Defines a 6-stage filter pipeline that all solvers must implement:
filter_container_tags -> filter_container_metrics -> filter_channel_tags ->
filter_channel_metrics -> filter_candidates -> solve.

``filter_container_metrics`` must return a DataFrame that includes **all
columns** needed for container dimensions and event bounds (e.g.
``container_id``, ``start_ts``/``stop_ts`` or ``start_dt``/``stop_dt``),
not only ``container_id``.

#### scoped\_container\_metrics

```python
def scoped_container_metrics(spark,
                             query,
                             pre_filtered_containers_df=None) -> DataFrame
```

Read ``container_metrics`` scoped to the solver config.

Source is *pre_filtered_containers_df* when provided (the incremental
container subset), otherwise the full ``container_metrics`` table.
Applies the per-table ``column_name_mapping``, the top-level
``project_id`` filter, and the per-table ``container_metrics.filters``.
Query-level ``MetricExpression`` filters are **not** applied here —
callers add those on top when needed.

**Arguments**:

- `spark` (`pyspark.sql.SparkSession`): Active Spark session used to read the table.
- `query` (`QueryBuilder`): Query object (database + config).
- `pre_filtered_containers_df` (`pyspark.sql.DataFrame, optional`): Incremental subset to read instead of the full table.

**Returns**:

`pyspark.sql.DataFrame`: The scoped, column-mapped ``container_metrics`` frame.

#### channel\_id\_type

```python
def channel_id_type(spark, query) -> T.DataType
```

Return the type of the silver ``channels.channel_id`` column after column mapping.

Calculated channels write their ids in this type: the output ``channel_id`` column
of :meth:`solve_calculated_channels` is cast to it, and the reporting layer stores
its ids in it. Only the table schema is read, so no Spark job runs.

**Arguments**:

- `spark` (`SparkSession`): Spark session used to read the channels table.
- `query` (`QueryBuilder`): Query whose measurement DB provides the channels table.

**Raises**:

- `ValueError`: If the column is not an integer, long or string column, the types calculated
channels support.

**Returns**:

`pyspark.sql.types.DataType`: Type of the column-mapped ``channel_id`` column.

#### filter\_container\_tags

```python
def filter_container_tags(spark, query) -> DataFrame
```

Abstract method to filter containers by tags.

**Arguments**:

- `spark` (`SparkSession`): Spark session used for query execution.
- `query` (`QueryBuilder`): Query object containing filters and db info.

**Returns**:

`pyspark.sql.DataFrame`: DataFrame filtered by container tags.

**Raises**:

- `NotImplementedError`: If not implemented by subclass.

#### filter\_container\_metrics

```python
def filter_container_metrics(spark,
                             query,
                             container_df,
                             pre_filtered_containers_df=None) -> DataFrame
```

Abstract method to filter containers by metrics.

**Arguments**:

- `spark` (`SparkSession`): Spark session used for query execution.
- `query` (`QueryBuilder`): Query object containing filters and db info.
- `container_df` (`pyspark.sql.DataFrame`): DataFrame from filter_container_tags stage.
- `pre_filtered_containers_df` (`pyspark.sql.DataFrame, optional`): Pre-filtered containers for incremental processing.
  When provided, restricts processing to only these containers.

**Returns**:

`pyspark.sql.DataFrame`: DataFrame containing filtered container metrics.

**Raises**:

- `NotImplementedError`: If not implemented by subclass.

#### filter\_channel\_tags

```python
def filter_channel_tags(spark, db: MeasurementDB, container_df,
                        selectors) -> DataFrame
```

Stage 3: Filter channels by measurements and tags.

**Arguments**:

- `spark` (`SparkSession`): Spark session used for query execution.
- `db` (`MeasurementDB`): Measurement database for table access.
- `container_df` (`pyspark.sql.DataFrame`): DataFrame containing container information.
- `selectors` (`list[TimeSeriesSelector]`): Non-aliased (direct) selectors extracted from the query.

**Returns**:

`pyspark.sql.DataFrame`: DataFrame containing filtered channel tags.

**Raises**:

- `NotImplementedError`: If not implemented by subclass.

#### filter\_channel\_metrics

```python
def filter_channel_metrics(spark, db: MeasurementDB, channel_df,
                           selectors) -> DataFrame
```

Stage 4: Filter channels by metrics.

**Arguments**:

- `spark` (`SparkSession`): Spark session used for query execution.
- `db` (`MeasurementDB`): Measurement database for table access.
- `channel_df` (`pyspark.sql.DataFrame`): DataFrame containing channel information.
- `selectors` (`list[TimeSeriesSelector]`): Non-aliased (direct) selectors extracted from the query.

**Returns**:

`pyspark.sql.DataFrame`: DataFrame with ``(container_id, channel_id, selector_ids)``
where ``selector_ids`` is an array column.

**Raises**:

- `NotImplementedError`: If not implemented by subclass.

#### filter\_aliased\_channel\_metrics

```python
def filter_aliased_channel_metrics(spark, db: MeasurementDB, container_df,
                                   selectors) -> DataFrame
```

Resolve aliased channel selections via the channel_mapping table.

**Arguments**:

- `spark` (`SparkSession`): Spark session used for query execution.
- `db` (`MeasurementDB`): Measurement database for table access.
- `container_df` (`pyspark.sql.DataFrame`): DataFrame containing filtered container IDs.
- `selectors` (`list[TimeSeriesSelector]`): Aliased selectors extracted from the query.

**Returns**:

`pyspark.sql.DataFrame`: DataFrame with
``(container_id, channel_id, <metrics-side join keys>,
channel_alias, alias_priority, selector_ids)`` where
``selector_ids`` is an array column.  Implementations that
support unit conversion additionally include ``source_unit``
and ``target_unit`` columns.

#### resolve\_channel\_selections

```python
def resolve_channel_selections(spark, channel_metrics_df,
                               aliased_channel_metrics_df) -> DataFrame
```

Union direct and aliased channel metrics, combining selector_ids.

Only called when aliased selectors are present.  The default
implementation raises ``NotImplementedError``; solvers that support
aliasing (e.g. ``DefaultSolver``) must override this.

**Arguments**:

- `spark` (`SparkSession`): Spark session used for query execution.
- `channel_metrics_df` (`pyspark.sql.DataFrame`): Direct channel metrics with ``selector_ids`` array column.
- `aliased_channel_metrics_df` (`pyspark.sql.DataFrame`): Aliased channel metrics with ``selector_ids`` array column.

**Returns**:

`pyspark.sql.DataFrame`: Merged DataFrame with ``(container_id, channel_id, selector_ids)``.

#### attach\_container\_metadata

```python
def attach_container_metadata(query,
                              channels_df,
                              pre_filtered_containers_df=None) -> DataFrame
```

Attach requested container-level tags/metrics onto the channel-match frame.

No-op by default; solvers that inject container metadata (e.g.
``DefaultSolver``) override this to left-join the columns.  When
*pre_filtered_containers_df* is given, the metadata read is scoped to
those containers.

**Arguments**:

- `query` (`QueryBuilder`): Query object (selections + db info).
- `channels_df` (`pyspark.sql.DataFrame`): Channel-match frame from the filter pipeline.
- `pre_filtered_containers_df` (`pyspark.sql.DataFrame, optional`): Incremental container subset to scope the metadata read to.

**Returns**:

`pyspark.sql.DataFrame`: *channels_df*, unchanged by default.

#### filter\_candidates

```python
def filter_candidates(query, channel_df) -> DataFrame
```

Stage 5: Select best channel candidate.

**Arguments**:

- `query` (`QueryBuilder`): Query object containing filters and db info.
- `channel_df` (`pyspark.sql.DataFrame`): DataFrame containing channel information.

**Returns**:

`pyspark.sql.DataFrame`: DataFrame containing selected channel candidates.

#### solve

```python
def solve(query, channels_df, selections, dtypes)
```

Stage 6: Solve query.

**Arguments**:

- `query` (`QueryBuilder`): Query object containing database and filter information.
- `channels_df` (`pyspark.sql.DataFrame`): DataFrame containing channel information.
- `selections` (`list`): List of selection expressions to apply.
- `dtypes` (`list`): List of data types for each selection.

**Returns**:

`pyspark.sql.DataFrame`: DataFrame containing results for each container.

#### solve\_calculated\_channels

```python
def solve_calculated_channels(query, channels_df, selections) -> DataFrame
```

Solve calculated channels into a narrow, silver-shaped DataFrame.

Optional stage, parallel to `solve` but emitting many rows per
container (the exploded ``SampleSeries`` of each ``CalculatedChannel``)
instead of one wide row.  Solvers that support calculated channels
(e.g. ``DefaultSolver``) override this; the base implementation raises.

**Arguments**:

- `query` (`QueryBuilder`): Query object containing database and filter information.
- `channels_df` (`pyspark.sql.DataFrame`): Channel-match DataFrame from the filter pipeline.
- `selections` (`list`): List of ``CalculatedChannel`` selections to evaluate.

**Returns**:

`pyspark.sql.DataFrame`: Narrow ``[container_id, channel_id, tstart, tend, value,
identity]`` DataFrame (``identity`` is a ``MapType(string, string)``).

