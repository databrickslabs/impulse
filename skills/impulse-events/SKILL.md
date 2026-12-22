---
name: impulse-events
description: >
  Define event windows in Impulse — the time spans that scope aggregations. Use when the user wants to
  "define an event", segment recordings into intervals (e.g. "engine RPM between 2000 and 5000"),
  aggregate over the whole recording, split a recording into fixed time windows (one-minute, hourly,
  daily segments), capture state transitions/sequences, or mark instants like rising edges. Covers
  BasicEvent, ContainerEvent, SequenceOfEvents, PointsInTimeEvent, and TimeWindowEvent — which TSAL
  result type each requires, their constructor parameters, and the event fact/dimension output.
---

# Impulse — events

An event defines time windows within a recording that scope downstream aggregations (see
`impulse-aggregations`). Events are built from TSAL expressions (see `impulse-tsal`). When an event
expression contains a UDF that declares `container_tags` / `container_metrics`, those values are
injected as usual — the requirement propagates through the event.

**Every event used by an aggregation must be registered with the report before computing.** Event
names must be unique within a report (ignoring case), and the aggregation must be scoped to that
registered object (not a re-created event with the same name):

```python
report.add_event(my_event)
```

Choose the type by what you need:

| Type                | TSAL input required            | Instances per container      | Duration                     |
|---------------------|--------------------------------|------------------------------|------------------------------|
| `BasicEvent`        | one, must yield `Intervals`    | one per matching interval    | interval (`start < end`)     |
| `ContainerEvent`    | none                           | exactly one                  | full recording               |
| `SequenceOfEvents`  | ordered list, each `Intervals` | one per joined sequence      | interval (`start < end`)     |
| `PointsInTimeEvent` | one, must yield `PointsInTime` | one per instant              | zero (`start == end`)        |
| `TimeWindowEvent`   | none (needs a `window_length`) | one per fixed window         | fixed window (last clamped)  |

The TSAL result type is validated at construction — passing the wrong type raises `ValueError`.

## BasicEvent

Each contiguous interval where a boolean TSAL expression is `True` becomes one event instance.

```python
from impulse_reporting.events.basic_event import BasicEvent

eng_rpm = report.get_db().query.channel(channel_name="Engine RPM")

rpm_band = BasicEvent(
    name="eng_rpm_band",
    expr=(eng_rpm > 2000) & (eng_rpm < 5000),
    desc="Engine RPM between 2000 and 5000",
    required_channels=["Engine RPM"],
)
report.add_event(rpm_band)
```

| Parameter           | Type                   | Required | Description                                                        |
|---------------------|------------------------|----------|--------------------------------------------------------------------|
| `name`              | `str`                  | Yes      | Unique event name; identifier in fact/dimension tables.            |
| `expr`              | `TimeSeriesExpression` | Yes      | Boolean condition. **Must evaluate to `Intervals`.**               |
| `desc`              | `str`                  | No       | Description stored in `event_dimension`.                           |
| `required_channels` | `list[str]`            | No       | Informational; stored in `event_dimension`.                        |
| `attributes`        | `Mapping[str, str]`    | No       | Free-form metadata; values coerced to strings.                     |

With Spark pushdown on (`query_engine.enable_pushdown`, see `impulse-config`), a comparison of a
channel with a number, e.g. `eng_rpm > 2000`, also of a resampled or mapped channel, e.g.
`eng_rpm.resample(1e6) > 2000` or `(eng_rpm * 60 / 1000) > 120`, is computed in Spark, and so are
`debounce`, `merge_intervals` and `filter` of it, e.g. `(eng_rpm > 2000).debounce(5e5).merge_intervals(2e6)`,
also of a gated channel, e.g. `eng_rpm.where(veh_spd > 0) > 2000`, of two series, e.g.
`voltage * current > 2e4` or `t_in > t_out`, and `&` and `|` of comparisons, e.g.
`(eng_rpm > 2000) & (veh_spd < 5)`.
When every event and aggregation of a solve batch is such a comparison (limit or outlier
detection), the batch runs without the pandas UDF. In `(eng_rpm > 2000) & (eng_rpm < 5000)` the two comparisons run in Spark and
the `&` in pandas. Results are the same either way.

## ContainerEvent

Spans the full duration of each recording — start/end come from `container_metrics`
(`start_ts`/`stop_ts`), no expression needed. Use it for whole-recording aggregations.

```python
from impulse_reporting.events.container_event import ContainerEvent

container_event = ContainerEvent(name="container_event", desc="Full measurement recording")
report.add_event(container_event)
```

Parameters: `name` (required), `desc`, `attributes`.

## SequenceOfEvents

Joins an ordered list of `Intervals` expressions into single sequence intervals: when the next
expression's interval overlaps the current one, the sequence spans from the first interval's start to
the next interval's end. Use it for state transitions (e.g. stationary → moving).

```python
from impulse_reporting.events.sequence_of_events import SequenceOfEvents

veh_spd = report.get_db().query.channel(channel_name="Vehicle Speed Sensor")

idle_to_drive = SequenceOfEvents(
    name="idle_to_drive",
    expressions=[veh_spd == 0, veh_spd > 0],
    desc="Stationary followed by motion",
    required_channels=["Vehicle Speed Sensor"],
)
report.add_event(idle_to_drive)
```

| Parameter           | Type                          | Required | Description                                                                     |
|---------------------|-------------------------------|----------|---------------------------------------------------------------------------------|
| `name`              | `str`                         | Yes      | Unique event name.                                                              |
| `expressions`       | `list[TimeSeriesExpression]`  | Yes      | Ordered list; **each must evaluate to `Intervals`.**                            |
| `desc`              | `str`                         | No       | Description.                                                                    |
| `required_channels` | `list[str]`                   | No       | Informational.                                                                  |
| `max_overlap`       | `float`                       | No       | Skip sequences whose overlap exceeds this (same time unit as the timestamps).   |
| `attributes`        | `Mapping[str, str]`           | No       | Free-form metadata.                                                             |

## PointsInTimeEvent

Each instant of a `PointsInTime` expression (typically `rising_edges()` / `falling_edges()`) becomes
one **zero-duration** event instance (`start_ts == end_ts`). Pair it with `PointValueAggregator` to
sample channel values at those instants (see `impulse-aggregations`).

```python
from impulse_reporting.events.points_in_time_event import PointsInTimeEvent

eng_rpm = report.get_db().query.channel(channel_name="Engine RPM")

rpm_rising = PointsInTimeEvent(
    name="rpm_rising_edges",
    expr=eng_rpm.rising_edges(),          # must evaluate to PointsInTime
    desc="Instants where engine RPM rises",
)
report.add_event(rpm_rising)
```

Parameters: `name` (required), `expr` (required, must yield `PointsInTime`), `desc`, `required_channels`,
`attributes`.

## TimeWindowEvent

Splits each recording into consecutive fixed-duration windows — one instance per slice — from the
container's `start_ts`/`stop_ts` in `container_metrics` (no expression). The final window is clamped to
the recording end. Use it for repeated segments (one-minute, ten-minute, hourly, daily) that scope
aggregations per window.

```python
from impulse_reporting.events.time_window_event import TimeWindowEvent

ten_minute = TimeWindowEvent(
    name="ten_minute_windows",
    window_length=600_000,      # same time unit as the timestamps (e.g. ms-since-epoch)
    desc="Ten-minute segments",
)
report.add_event(ten_minute)
```

| Parameter           | Type                | Required | Description                                                                     |
|---------------------|---------------------|----------|---------------------------------------------------------------------------------|
| `name`              | `str`               | Yes      | Unique event name.                                                              |
| `window_length`     | `float`             | Yes      | Fixed window length, **in the same time unit as the timestamps**. Must be finite and > 0. |
| `desc`              | `str`               | No       | Description.                                                                    |
| `required_channels` | `list[str]`         | No       | Informational.                                                                  |
| `attributes`        | `Mapping[str, str]` | No       | Free-form metadata; `window_length` is added automatically.                     |
| `max_windows_per_container` | `int`       | No       | Windows-per-container limit (default 1,000,000); exceeding it fails the report, usually a `window_length` unit mismatch. |

Windows are computed from `container_metrics` for every container matching the report's filters, with
or without channel data or a scoped aggregation. Pair it with an aggregation scoped to the event (e.g.
`StatsAggregator(..., event=...)`) to compute one statistic per window; those rows carry the same
`event_instance_id` values as the windows (both sides use the same window function).
Because the windows come from `container_metrics`, those boundaries must share the channel samples'
time base for the per-window values to be meaningful. If `container_metrics.start_ts`/`stop_ts` are
`TIMESTAMP` columns, set `query_engine.solver_config.channel_time_unit` to the unit of the channel
timestamps (`tstart`/`tend`, or `timestamp` for RAW), and `channel_time_origin="container_start"` if
they are relative to the container start (windows then run from `0`). Numeric `container_metrics`
boundaries in another unit than the channels (e.g. epoch ms vs. µs samples) need
`container_time_unit` as well. Only the windows use these settings; `container_metrics.start_ts` /
`stop_ts` keep their original values for `ContainerEvent` and UDFs.
Containers with null, NaN or infinite boundaries get no windows.

## Output schema

All event types share two gold tables.

**event_dimension** (one row per event) — key columns: `event_id`, `report_id`,
`event_type` (`"BASIC_EVENT"`, `"CONTAINER_EVENT"`, `"SEQUENCE_OF_EVENTS"`, `"POINTS_IN_TIME_EVENT"`,
`"TIME_WINDOW_EVENT"`),
`event_name`, `event_description`, `required_channels`, `event_expression` (TSAL string, `"NA"` for
`ContainerEvent`), `definition_hash`, `attributes`.

**event_instance_fact** (one row per instance per container) — `container_id`, `event_instance_id`,
`event_id`, `start_ts`, `end_ts`. Interval events satisfy `start_ts < end_ts`; `PointsInTimeEvent`
instances are zero-duration (`start_ts == end_ts`). Point instances share this table with interval
events — distinguish them by joining `event_dimension` on `event_id` and filtering
`event_type == "POINTS_IN_TIME_EVENT"`.
