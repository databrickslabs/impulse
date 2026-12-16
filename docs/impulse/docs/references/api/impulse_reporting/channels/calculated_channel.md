---
sidebar_label: calculated_channel
title: impulse_reporting.channels.calculated_channel
---

## CalculatedChannel

```python
class CalculatedChannel()
```

A reporting-layer calculated (derived) channel.

Orchestration counterpart to a query-engine ``CalculatedChannel``: it wraps a
`TimeSeriesExpression` built from the operator DSL (e.g.
``q.channel(channel_name="raw_speed") * 3.6``) plus an ``identity`` dict, and
is driven by `Report` to compute the channel across containers, persist
the narrow result to a gold fact table, and update it incrementally.

Structurally parallels `BasicEvent` (holds an aliased expression,
name-derived id, SHA-256 definition hash). Like the other entity types, its
narrow solve is batched from `Report` (see
``Report._solve_calculated_channels_batched``): the channels are packed into
batches of at most ``max_channels_per_batch`` distinct input channels (a channel
whose own inputs exceed the cap gets a batch of its own); each batch is solved
via ``QueryBuilder.solve_calculated_channels``
and persisted as a temp table, then the batches are unioned into a narrow
``solved_df``. `determine_calculated_channels` shapes that already-solved
df, mirroring ``determine_aggregations`` / ``determine_events``.

**Arguments**:

- `name` (`str`): Name of the calculated channel (used as the entity id seed's fallback and
  stored on the dimension row).
- `expr` (`TimeSeriesExpression`): The wrapped expression; must evaluate to a ``SampleSeries``.
- `identity` (`Mapping[str, str]`): Channel identity.  Any non-empty set of keys; seeds the deterministic
  ``channel_id`` and is stored once on ``calculated_channel_dimension`` as a
  ``MapType(string, string)`` column (joined to the fact via ``channel_id``,
  not repeated on fact rows).
- `desc` (`str, optional`): Human-readable description (stored on the dimension row, excluded from the
  definition hash).
- `attributes` (`Mapping[str, str], optional`): Key-value metadata stored on the dimension row.

#### canonical\_identity

```python
def canonical_identity() -> str
```

Public, order-independent identity key.

Two channels with the same ``identity`` (regardless of key insertion
order) share this value and therefore the same ``channel_id``.  Used by
`Report` to reject duplicate channel identities.  Delegates to the
wrapped query-engine channel so both layers encode identity identically.

#### get\_name

```python
def get_name() -> str
```

Return the channel name.

#### set\_report\_id

```python
def set_report_id(report_id: int)
```

Set the owning report id.

#### set\_channel\_id\_type

```python
def set_channel_id_type(dtype: T.DataType) -> None
```

Set the type of the silver ``channel_id`` column that `get_id` follows.

Called by `Report.add_calculated_channel` with the type read (and
validated) by ``QuerySolver.channel_id_type``. The solver casts the solved
``channel_id`` column to the same type, so `get_id` matches the fact rows,
and the gold tables are looked up and written with ids of this type.

**Arguments**:

- `dtype` (`pyspark.sql.types.DataType`): Type of the silver ``channel_id`` column: ``IntegerType``, ``LongType`` or
  ``StringType``.

#### channel\_id\_type

```python
def channel_id_type() -> T.DataType
```

Type of the silver ``channel_id`` column that `get_id` follows.

#### get\_id

```python
def get_id() -> int | str
```

Return the deterministic entity id (also the fact/dimension ``channel_id``).

The id takes the silver ``channel_id`` type once the channel is added to a
report (`Report.add_calculated_channel`): the integer
``CalculatedChannel.channel_id`` of the wrapped query-engine channel, or the same
number as a ``str`` for string silver channel ids. Before that, it is the
integer.

#### get\_expression

```python
def get_expression() -> TimeSeriesExpression
```

Return the wrapped query-engine ``CalculatedChannel`` expression.

#### get\_expression\_str

```python
def get_expression_str() -> str
```

String form of the wrapped expression (identity + expr, no name/desc).

#### get\_channel\_type\_str

```python
def get_channel_type_str() -> str
```

Channel type string, matching the ``ChannelType`` enum member name.

#### determine\_definition\_hash

```python
def determine_definition_hash() -> int
```

Hash of the computation-affecting definition (expression + identity).

#### as\_dict

```python
def as_dict() -> dict
```

Dictionary representation of the dimension metadata.

``identity`` is a plain dict, persisted on the dimension as a
``MapType(string, string)`` column (no fixed per-key columns).

#### as\_spark\_row

```python
def as_spark_row() -> Row
```

Spark Row representation of the dimension metadata.

#### determine\_calculated\_channels

```python
def determine_calculated_channels(
    cls,
    spark: SparkSession,
    channels: list[CalculatedChannel],
    *,
    solved_df: DataFrame = None,
    solver_config: SolverConfig = SolverConfig()
) -> DataFrame | None
```

Shape the already-solved narrow rows into this type's fact rows.

Mirrors ``determine_aggregations`` / ``determine_events``: the batched
narrow solve happens in the ``Report`` (see
``Report._solve_calculated_channels_batched``), and this only *shapes* the
resulting ``solved_df``: it selects the rows for these channels (by
``channel_id``) and projects to `CALCULATED_CHANNEL_FACT_SCHEMA`.
Each channel's ``channel_id`` was fixed to its entity id at construction,
so the filter needs no join.

**Arguments**:

- `spark` (`SparkSession`): Active Spark session (unused; kept for dispatcher symmetry).
- `channels` (`list of CalculatedChannel`): The channels whose rows to select from ``solved_df``.
- `solved_df` (`DataFrame, optional`): Narrow batched solve output (``container_id, channel_id, tstart, tend,
  value, identity``). ``None`` (no channels solved) returns ``None``.
- `solver_config` (`SolverConfig, optional`): Solver config providing the internal ``channel_id`` column name. Defaults to
  ``SolverConfig()``.

**Returns**:

`DataFrame or None`: Narrow fact DataFrame, or ``None`` when there are no channels or no
solved rows.

#### determine\_metadata\_df

```python
def determine_metadata_df(cls, spark: SparkSession,
                          channels: list[CalculatedChannel])
```

Create the dimension DataFrame for the given channels.

``identity`` is a self-describing ``MapType(string, string)`` column,
which ``createDataFrame`` builds directly from the plain dict returned by
`as_dict`. ``channel_id`` is typed like the silver ``channel_id``
(all channels of a report share it, see `set_channel_id_type`).

#### determine\_channel\_metrics

```python
def determine_channel_metrics(
        cls,
        spark: SparkSession,
        channels: list[CalculatedChannel],
        fact_df: DataFrame | None,
        *,
        solver_config: SolverConfig = SolverConfig(),
        attribute_columns: list[str] | None = None,
        kpis: list[str] | None = None) -> DataFrame | None
```

Derive a silver-shaped ``channel_metrics`` DataFrame from the fact rows.

The calculated-channel fact table already matches the silver ``channels``
table; this builds its companion ``channel_metrics`` so the pair can serve
as an Impulse silver source.  Metrics are aggregated **directly from the
narrow fact rows** (``container_id, channel_id, tstart, tend, value``),
grouped by ``(container_id, channel_id)``.

The output schema is **dynamic**: fixed columns ``container_id,
channel_id, value_type`` plus one column per configured KPI (see ``kpis``),
one per identity key (the union across all ``channels``), and one per
configured attribute key.  Identity/attribute values are pulled from
each channel's in-memory ``identity`` / ``attributes`` dicts (null where a
channel omits a key).  On an identity/attribute key collision, identity wins
and the attribute is skipped.

**Arguments**:

- `spark` (`SparkSession`): Session used to build the per-channel metadata frame.
- `channels` (`list of CalculatedChannel`): The channels whose fact rows are in ``fact_df``; supply identity and
  attributes.
- `fact_df` (`DataFrame or None`): Narrow fact DataFrame (output of `determine_calculated_channels`).
  ``None`` returns ``None``.
- `solver_config` (`SolverConfig, optional`): Solver config providing the internal column names of the fact rows. Defaults
  to ``SolverConfig()``.
- `attribute_columns` (`list of str, optional`): Attribute keys to surface as columns.  Default/empty → no attribute
  columns.  A key no channel defines yields an all-null column.
- `kpis` (`list of str, optional`): KPI names to compute (see ``calculated_channel_kpis.KPI_BUILDERS``); the
  output carries one column per name, in order.  ``None`` → the default
  KPIs (``duration, min, max, mean``).

**Returns**:

`DataFrame or None`: The dynamic-schema metrics DataFrame, or ``None`` when ``fact_df`` is
``None``.

