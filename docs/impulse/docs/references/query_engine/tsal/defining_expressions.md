---
sidebar_position: 1
title: Defining Expressions
---

# Defining Expressions

TSAL expressions are built in Python by selecting channels and combining them with operators and
signal methods. Every expression is a `TimeSeriesExpression` and stays **lazy** until the query is
[evaluated](evaluation.md).

## Channel selection

Physical channels are selected by their metadata tags through the `QueryBuilder.channel()` method. Every keyword
argument becomes a tag filter; all filters must match for a channel to be selected.

```python
db = my_report.get_db()

eng_rpm = db.query.channel(channel_name='Engine RPM', brand='Seat', model='Leon')
veh_spd = db.query.channel(channel_name='Vehicle Speed Sensor')
```

The returned object is a `TimeSeriesSelector`, which is a `TimeSeriesExpression`. It can be used directly in arithmetic,
comparisons, or signal methods.

:::note Where selection tags must live
Each tag passed to `channel(...)` must be resolvable by the solver — either as a **column on
`channel_metrics`** (the wide model) or, when a `channel_tags` table is provisioned, as a
**`(key, value)` row in `channel_tags`**. Which mode applies depends on whether a `channel_tags`
table is configured — see [Query Solvers](../query_solvers.md#how-defaultsolver-adapts).
:::

:::note When a selection matches several channels
A selection resolves to at most one channel per container. If several channels of a container
match its tags (e.g. the same `channel_name` under two `data_key`s), the one with the lowest
`channel_id` is used (string ids compare as text, so `"10"` comes before `"9"`); add tags such as
`data_key` to select a specific channel. Channels without a `channel_id` are never selected. Each
selection resolves on its own, so two selections that match the same channel both read it.
:::

### Points-in-Time (POI) channels

Not every channel can be interpreted as a continuous signal within its `[tstart, tend)` intervals.
Some record values meaningful only **at an
instant** — an ECU Diagnostic Trouble Code (DTC), a discrete event code — with no validity in
between. Which selector you reach for follows the **nature of the data**, not the query you want to
write:

:::tip `channel()` vs `poi_channel()`
- **`channel()` → [`SampleSeries`](core_data_model.md#sampleseries)** — a continuous signal captured
  by sampling, **valid within its `[tstart, tend)` intervals**: a value is measured at each `tstart`
  and no other value is measured until `tend`; values between samples (within valid intervals) can be
  reconstructed by interpolation (e.g. zero-order hold). It can be resampled. Examples: engine RPM,
  vehicle speed, coolant temperature.
- **`poi_channel()` → [`PointsInTimeSeries`](core_data_model.md#pointsintimeseries)** — discrete
  events whose value exists *only at* its own instant and says nothing about the time in between (DTC
  / fault codes, event logs, a count stamped at a moment). No interpolation between points, no
  durations, unweighted aggregations.

**Litmus test:** *was the underlying signal/channel derived by sampling a continuous time signal?* If yes,
it's a sample series → `channel()`. If it is a momentary event, it's a POI channel → `poi_channel()`.
:::

`poi_channel()` resolves channels exactly like `channel()` (same tag filters), but builds a
`PointsInTimeSeries` from the
[`poi_channels`](../../../data_model/silver_layer_schema.md#poi_channels-optional) table rather than a
`SampleSeries` from `channels`.

```python
# numeric POI channel (default dtype='double')
dtc_count = db.query.poi_channel(channel_name='DTC_count')

# string POI channel — e.g. fault codes like "P0301"
dtc = db.query.poi_channel(channel_name='DTC', dtype='string')
faults = dtc == 'P0301'                 # PointsInTime: the instants the code was P0301
rpm_at_faults = eng_rpm.where(faults)   # freeze-frame: RPM at each fault instant
```

`dtype` accepts the `SeriesValueType.DOUBLE` / `SeriesValueType.STRING` enum or the plain string
`'double'` / `'string'` (default `'double'`). A **string** POI channel supports only equality
(`==` / `!=`) and sampling (`.where(...)`) — arithmetic, ordering, and numeric reductions raise, as
they are not implemented for string values.

### Logical aliases via channel mapping

For workflows where a stable logical name should resolve to one of many physical channels through a separately
maintained mapping table, use `channel_with_alias()` instead. This requires
a `channel_mapping_table` to be configured in `source` (see [Configuration](../../../config/configuration)).

```python
rpm = db.query.channel_with_alias(channel_name='Engine RPM')
```

Each keyword argument becomes a tag filter on the `channel_mapping` table; the solver joins the matched logical entries
to the physical channels at read time. Use this when the consuming code should not need to know which physical signal
backs a given logical name.

:::note
The tag used for the lookup (e.g. `channel_name`) must also exist as a **column on `channel_metrics`**:
the solver resolves each logical name by joining `channel_mapping` to `channel_metrics` on the
channel-identifying columns (by default `channel_name` and `data_key`). See
[Query Solvers](../query_solvers.md) for details.
:::

If several mapping entries of an alias resolve in a container, the one with the lowest `priority`
wins; without priorities, or on ties, the lowest `channel_id` is used. The same holds for an aliased
selection that matches several aliases: it resolves to one channel per container.

When the `channel_mapping` table carries `source_unit` and `target_unit` columns and the report config sets
`source.unit_conversion_table`, values returned from `channel_with_alias()` are automatically converted from source
to target unit before any expression is evaluated. Constants and parameters in expressions over an aliased selector
must therefore be expressed in the target unit. Direct selectors via `channel(...)` on the same physical channel are
unaffected — conversion is a property of the alias, not of the channel.

---

## Operators

### Arithmetic operators

Arithmetic operators work between two expressions or between an expression and a scalar. They produce a new
`TimeSeriesExpression`.

| Operator | Example  | Description    |
|----------|----------|----------------|
| `+`      | `a + b`  | Addition       |
| `-`      | `a - b`  | Subtraction    |
| `*`      | `a * b`  | Multiplication |
| `/`      | `a / b`  | Division       |
| `%`      | `a % 10` | Modulo         |

```python
avg_temp = (amb_air_temp + intake_air_temp) / 2
```

When two `SampleSeries` are combined, the framework automatically synchronizes them to overlapping time intervals before
applying the operation.

### Comparison operators

Comparison operators produce `Intervals` — a set of time windows where the condition holds true. This makes them the
primary building block for event definitions.

| Operator | Example          | Description           |
|----------|------------------|-----------------------|
| `>`      | `signal > 5000`  | Greater than          |
| `>=`     | `signal >= 5000` | Greater than or equal |
| `<`      | `signal < 1000`  | Less than             |
| `<=`     | `signal <= 1000` | Less than or equal    |
| `==`     | `signal == 0`    | Equal                 |
| `!=`     | `signal != 0`    | Not equal             |

```python
high_rpm = eng_rpm > 5000  # Intervals where RPM exceeds 5000
```

### Logical operators

Logical operators combine `Intervals` (boolean results) into compound conditions.

| Operator | Example                    | Description        |
|----------|----------------------------|--------------------|
| `&`      | `(a > 2000) & (a < 5000)`  | Intersection (AND) |
| `\|`     | `(a < 1000) \| (a > 7000)` | Union (OR)         |

```python
rpm_band = (eng_rpm > 2000) & (eng_rpm < 5000)
```

Parentheses are required around each comparison because of Python operator precedence.

---

## Signal methods

Methods available on any `TimeSeriesExpression`. They are forwarded to the underlying `SampleSeries` (or other result
type) at execution time.

### Resampling and integration

| Method                   | Signature            | Description                                                                                                                                |
|--------------------------|----------------------|--------------------------------------------------------------------------------------------------------------------------------------------|
| `.resample(sample_rate)` | `sample_rate: float` | Resample the signal to a uniform sample rate. The rate is specified in the same time unit as the underlying data (typically microseconds). |
| `.cumtrapz()`            | —                    | Cumulative trapezoidal integration over the signal.                                                                                        |
| `.trapz()`               | —                    | Total trapezoidal integration (returns a scalar).                                                                                          |

```python
distance_km = veh_spd.resample(1e6).cumtrapz() / 3600 / 1e6
```

When downsampling large channels, `.resample(...)` on a physical channel can be computed in Spark
before the data reaches the pandas evaluation — see
[Spark pushdown](../query_solvers.md#spark-pushdown-opt-in).

### Filtering

| Method              | Signature                         | Description                                                                                                                                                                                                                                                              |
|---------------------|-----------------------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `.where(condition)` | `condition: TimeSeriesExpression` | Filter the signal by another expression. An `Intervals` condition restricts the signal to those windows and returns a `SampleSeries`. A `PointsInTime` condition (e.g. `rising_edges()`) samples the signal's value at those instants and returns a `PointsInTimeSeries`. |

```python
# Intervals condition -> SampleSeries restricted to the windows
rpm_in_band = eng_rpm.where((eng_rpm > 2000) & (eng_rpm < 5000))

# PointsInTime condition -> PointsInTimeSeries sampled at those instants
# (instants outside every sample interval are dropped)
rpm_at_starts = eng_rpm.where(veh_spd.rising_edges())
```

See [Core Data Model](core_data_model.md) for the difference between `SampleSeries` and
`PointsInTimeSeries`.

### Aggregation (scalar results)

These methods reduce a signal to a single scalar value.

| Method    | Description                           |
|-----------|---------------------------------------|
| `.sum()`  | Duration-weighted sum of all values.  |
| `.min()`  | Minimum value in the series.          |
| `.max()`  | Maximum value in the series.          |
| `.mean()` | Duration-weighted mean of all values. |

### Edge detection

| Method                               | Description                                                                                   | Returns        |
|--------------------------------------|-----------------------------------------------------------------------------------------------|----------------|
| `.rising_edges()`                    | Points in time where the value increases from the previous sample.                            | `PointsInTime` |
| `.falling_edges()`                   | Points in time where the value decreases from the previous sample.                            | `PointsInTime` |
| `.intervals_between_falling_edges()` | Intervals delimited by consecutive falling edges. Useful for distance or cycle-based binning. | `Intervals`    |

```python
distance_bins = (distance_km % 10).intervals_between_falling_edges()
```

### Histogram methods

| Method                                 | Signature                                                                    | Description                                                                                            |
|----------------------------------------|------------------------------------------------------------------------------|--------------------------------------------------------------------------------------------------------|
| `.histogram(bins)`                     | `bins: list[float]`                                                          | Compute a 1D histogram with the given bin edges. Returns histogram counts weighted by sample duration. |
| `.histogram2d(y_expr, x_bins, y_bins)` | `y_expr: TimeSeriesExpression`, `x_bins: list[float]`, `y_bins: list[float]` | Compute a 2D histogram against another signal.                                                         |

These are lower-level methods on the expression itself. For report-level aggregations, use the `Histogram` and
`Histogram2D` classes from `impulse_reporting.aggregations`.

### Signal manipulation

| Method                 | Signature             | Description                                                                                                                    |
|------------------------|-----------------------|--------------------------------------------------------------------------------------------------------------------------------|
| `.sparse()`            | —                     | Merge consecutive samples with the same value into a single interval. Reduces data volume.                                     |
| `.synchronized(other)` | `other: SampleSeries` | Align two signals to shared overlapping time intervals. Called automatically when combining signals with arithmetic operators. (`PointsInTimeSeries` offers `synchronized` / `synchronized_all` too — see [Core Data Model](core_data_model.md).) |
| `.alias(name)`         | `name: str`           | Assign a display name to the expression. Used as the column name in result DataFrames.                                         |

### Rolling window operations

| Method                          | Signature            | Description                                                                     |
|---------------------------------|----------------------|---------------------------------------------------------------------------------|
| `.rolling_average(window_size)` | `window_size: float` | Compute a rolling average over a sliding window.                                |
| `.rolling_stats(window_size)`   | `window_size: float` | Compute rolling min, max, and average. Returns a tuple of three `SampleSeries`. |

### User-defined functions

| Method                           | Signature        | Description                                             |
|----------------------------------|------------------|---------------------------------------------------------|
| `.apply(func, ...)`              | `func: callable` | Apply a custom function to the resolved `SampleSeries`. |
| `TimeSeriesExpression.udf(func)` | `func: callable` | Wrap a function as a reusable TSAL expression.          |

```python
@TimeSeriesExpression.udf
def custom_transform(series):
    return SampleSeries(series.tstarts, series.tends, series.values ** 2)

squared_rpm = custom_transform(eng_rpm)
```

#### Reading container-level metadata inside a UDF

A UDF can declare **container-level tags and metrics** it needs, and the engine injects
their per-container values into the function at evaluation time. Declare them on `.apply(...)`
or on the `@udf(...)` decorator; the function then receives `container_tags` and/or
`container_metrics` as keyword arguments — dicts keyed by the names you declared (a value is
`None` when the container has no entry for that key):

```python
# Decorator form — a reusable, self-describing expression:
@TimeSeriesExpression.udf(container_metrics=["nominal_power"], container_tags=["vehicle_type"])
def derate(series, container_metrics, container_tags):
    factor = 0.8 if container_tags["vehicle_type"] == "heavy" else 1.0
    return series / container_metrics["nominal_power"] * factor

derated = derate(power)

# Inline form — same declaration on .apply(...):
derated = power.apply(derate_fn, container_metrics=["nominal_power"])
```

Where the values come from:

- **`container_metrics=[...]`** are read as **columns on the `container_metrics` table**. Requesting
  a column that does not exist raises a `ValueError`.
- **`container_tags=[...]`** are read from the EAV **`container_tags` table** and require a
  `container_tags_table` to be configured; requesting them on the wide-only model raises a
  `ValueError`.

The values are constant per container. The engine derives the union of everything the selected
expressions ask for, reads only those columns from the silver layer, and joins them onto the
per-container evaluation — see [Query Solvers](../query_solvers.md#container-level-metadata-in-expressions).

:::note Works through aggregations, events, and calculated channels
Container-metadata declared on a UDF still reaches it when the UDF is **wrapped** inside a
histogram, a
[`SequenceOfEventsExpression`](../../api/impulse_query_engine/analyze/query/events/sequence_of_events_expression.md), or a
[`CalculatedChannel`](../../report/channel.md): the requirement propagates up the expression
tree exactly like a required tag, so the wrapping expression does not need to redeclare anything.
:::

:::caution Be null-safe during planning
UDFs run once at **planning time**, before any solve-time data exists, via a build call against
an empty time series cache, so the engine can infer the result type (see
[Evaluation](evaluation.md#planning-type-inference-before-solve)). On that call the declared
`container_tags` / `container_metrics` keys are present but **every value is `None`**, and the
`series` arguments are **empty**. This is distinct from a solve-time value being `None` because a
specific container has no entry for that key (above): during planning *all* declared values are
`None` regardless of the data. Guard metadata lookups accordingly (treat `None` as a default), and
still return a valid object of the declared type. For example, an empty `SampleSeries`-returning
UDF should return a valid, empty `SampleSeries`.
:::

#### Rules for correct results

When a UDF receives one or more `SampleSeries`, follow these rules:

- **Handle empty inputs.** On the planning call above, every series argument is empty. Indexing
  (`series.values[0]`, `series.tstarts[-1]`) raises on empty input. Guard with
  `if len(series) == 0:` and return an empty result of the UDF's return type: `SampleSeries.empty()`
  for a series, `np.nan` for a number. The built-in reducers (`sum()`, `min()`, `max()`, `mean()`)
  already return NaN for an empty series.
- **Return the same type on every path.** The type returned on the planning call determines the
  Spark column type of the result. A UDF whose return type depends on the data (for example, a
  `SampleSeries` on one branch and a float on another) produces values that do not fit that column.
- **Respect gaps.** A series may contain gaps. Two consecutive samples are contiguous only if
  `tstarts[i + 1] == tends[i]` holds exactly. Compute neighbour-based logic (differences, gradients,
  cumulative sums) per contiguous segment using `series.continuous_interval_indices`, a list of
  inclusive `(start, end)` index pairs. The built-in `diff()`, `cumtrapz()` and `resample()` work this
  way.
- **Synchronize before combining the raw arrays of several series.** Different channels have
  different timestamps, so element-wise numpy operations on `a.values` and `b.values` pair unrelated
  samples (or raise on a shape mismatch). TSAL operators (`a + b`, `a > b`) synchronize
  automatically. Inside a UDF, call `a.synchronized(b)` or `a.synchronized_all([b, c])`: they return
  the series (the calling series first) on shared intervals covering only their overlap, so the
  result may be shorter than the inputs, or empty.

```python
import numpy as np

@TimeSeriesExpression.udf
def magnitude(x, y):
    xs, ys = x.synchronized(y)
    return SampleSeries(xs.tstarts, xs.tends, np.hypot(xs.values, ys.values))

speed = magnitude(vel_x, vel_y)
```

---

## Virtual signals

Virtual signals are TSAL expressions that derive new channels from physical ones. They are not stored in the Silver
layer but computed on-the-fly by the solver.

:::note Persisting a virtual signal
A virtual signal is ephemeral — it exists only for the query that defines it. To *materialize* a derived
signal into a queryable gold table (with incremental updates), wrap the same expression in a
[`CalculatedChannel`](../../report/channel.md) and register it on a report.
:::

### Derived signals

Combine physical channels with arithmetic:

```python
avg_temp = (amb_air_temp + intake_air_temp) / 2
power = voltage * current
delta_temp = intake_air_temp - amb_air_temp
```

### Integration-based signals

Compute cumulative quantities from rate signals:

```python
distance_km = veh_spd.resample(1e6).cumtrapz() / 3600 / 1e6
```

### Modulo-based binning

Create distance or cycle-based bins using modulo and edge detection:

```python
every_10km = (distance_km % 10).intervals_between_falling_edges()
```

This produces `Intervals` where each interval spans exactly 10 km of travel. These can be used as events for
aggregation.
