---
sidebar_label: time_window_expression
title: impulse_query_engine.analyze.query.events.time_window_expression
---

#### tile\_windows

```python
def tile_windows(
    start,
    stop,
    window_length: float,
    max_windows: int = MAX_WINDOWS_PER_CONTAINER
) -> tuple[np.ndarray, np.ndarray]
```

Tile ``[start, stop]`` into consecutive windows of length *window_length*.

The one window implementation behind ``TimeWindowEvent``: the solve calls it through
:meth:`TimeWindowExpression.build` (scoped aggregations), the event fact through
``TimeWindowEvent.determine_events``.  ``event_instance_id`` hashes each window's boundaries, so
both sides must produce identical windows, which a single function guarantees as long as
both pass in the same values.  Both read the same Spark-computed bounds
(``solvers.utils.window_bounds.with_window_bounds``), but receive them as Python or numpy
integers or floats (pandas turns long columns with nulls into ``float64``), or as
``None`` / ``NaN``.  The bounds are therefore converted to ``float`` first: integer ->
double rounds to the nearest double on either path, so the arithmetic below runs on
identical doubles.

Window ``i`` spans ``[start + i * W, min(start + (i + 1) * W, stop)]``, so the last one
is clamped to *stop*; windows with ``start_i >= end_i`` (possible only through rounding)
are dropped.

**Arguments**:

- `start, stop` (`float, int, None`): Container bounds in the channel time frame.
- `window_length` (`float`): Fixed window length, in the same unit as the bounds. Strictly positive.
- `max_windows` (`int`): Maximum number of windows (default :data:`MAX_WINDOWS_PER_CONTAINER`).

**Raises**:

- `ValueError`: If the span would produce more than *max_windows* windows.

**Returns**:

`tuple of numpy.ndarray`: ``(starts, ends)`` as float64 arrays; empty when a bound is null, NaN or infinite,
or the span is not strictly positive.

## TimeWindowExpression

```python
class TimeWindowExpression(TimeSeriesExpression)
```

Produce consecutive fixed-duration windows spanning a measurement container.

The windows are derived purely from the container's ``start_ts`` / ``stop_ts`` metadata
(no channel data), so the expression declares no selectors and instead requests the
container bounds in the channel time frame via :meth:`required_container_metrics`
(computed by ``solvers.utils.window_bounds.with_window_bounds``).  Windows tile those
bounds with a fixed length ``window_length`` (expressed in the same time unit as the
channel timestamps); the final window is clamped to the stop bound when the last full
window would overrun it.

Visual timeline (window_length = W)::

    time --->
    container: | ------------------------------- |
    windows:   | --W-- | --W-- | --W-- | -rest- |

This is the query-engine counterpart of the reporting ``TimeWindowEvent``.  It evaluates
to :class:`Intervals`, so it can scope a ``StatsAggregator`` (one statistic per window).
The windows come from :func:`tile_windows`, which the reporting event fact also uses (in
``TimeWindowEvent.determine_events``), so both produce the same windows in the same order.

**Arguments**:

- `channel_time_unit` (`str or None`): ``solver_config.channel_time_unit``, set by the reporting ``TimeWindowEvent``.
- `channel_time_origin` (`str`): ``solver_config.channel_time_origin`` (default ``"epoch"``), set the same way.
- `container_time_unit` (`str or None`): ``solver_config.container_time_unit``, set the same way.
- `Both are descriptive only` (`:meth:`build` does not convert (the solver computes the`): None
- `bounds).  They are part of the string form, so the definition hashes of the event and of`: None
- `every aggregation scoped to it change with the channel time frame.`: None

#### \_\_init\_\_

```python
def __init__(window_length: float,
             max_windows: int = MAX_WINDOWS_PER_CONTAINER)
```

Initialize a TimeWindowExpression.

**Arguments**:

- `window_length` (`float`): Fixed window length, in the same time unit as the underlying timestamps
(e.g. milliseconds-since-epoch). Must be strictly positive and finite.
- `max_windows` (`int`): Maximum number of windows per container (default
:data:`MAX_WINDOWS_PER_CONTAINER`); :meth:`build` raises beyond it. Not part
of the string form, since it only decides between an error and a result.

**Raises**:

- `ValueError`: If ``window_length`` is not strictly positive and finite, or ``max_windows``
is not a positive integer.

#### \_\_str\_\_

```python
def __str__() -> str
```

Return a string representation of the TimeWindowExpression.

The ``window_length`` and the channel time frame are included so they flow into the
definition hashes of the event and of the aggregations scoped to it.  Unset units
and the default ``"epoch"`` origin are omitted, keeping the default string
unchanged.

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

Return required tag expressions (none: windows use container metrics only).

**Returns**:

`set of TagExpression`: 

#### required\_tags

```python
def required_tags() -> set[str]
```

Return required tags (none).

**Returns**:

`set of str`: 

#### required\_container\_tags

```python
def required_container_tags() -> set[str]
```

Return required container tags (none).

**Returns**:

`set of str`: 

#### required\_container\_metrics

```python
def required_container_metrics() -> set[str]
```

Return the container-metric columns needed to bound the windows.

**Returns**:

`set of str`: The container start/stop in the channel time frame, which the solver derives
from ``start_ts`` / ``stop_ts`` (``solvers.utils.window_bounds.with_window_bounds``).

#### get\_selectors

```python
def get_selectors() -> list[TimeSeriesSelector]
```

Return channel selectors (none: windows depend on no channel data).

**Returns**:

`list of TimeSeriesSelector`: 

#### get\_selector\_expr

```python
def get_selector_expr()
```

Return the combined selector expression (none).

**Returns**:

`None`: 

#### build

```python
def build(cache: SeriesCache) -> Intervals
```

Build the fixed-duration windows spanning the container.

**Arguments**:

- `cache` (`SeriesCache`): Cache exposing the requested container metrics via ``container_metrics``.

**Raises**:

- `ValueError`: If the container would produce more than ``max_windows`` windows.

**Returns**:

`Intervals`: Consecutive fixed-length windows over the container bounds, with the final
window clamped to the stop bound. Empty when the bounds are absent (e.g. the
empty cache used for type validation), NaN or infinite, or non-positive in span.

