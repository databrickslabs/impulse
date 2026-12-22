---
sidebar_position: 4
title: Pushdown Rules
---

# Pushdown Rules

With [Spark pushdown](query_solvers.md#spark-pushdown-opt-in) enabled, each rule computes one kind
of subtree natively in Spark, with the same result as the pandas evaluation. A subtree is pushed
down only if every use of its channels in the solve is ([When a channel is pushed
down](query_solvers.md#spark-pushdown-opt-in)); otherwise it runs in pandas as before.

| Rule | Subtree | Result | Solve without the UDF |
|------|---------|--------|-----------------------|
| [`resample`](#resample) | `channel.resample(sample_rate)` | `SampleSeries` | As a calculated channel |
| [`condition`](#condition) | `channel > k`, also `>=`, `<`, `<=`, `==`, `!=` | `Intervals` | Yes |
| [`map`](#map) | `channel * k`, also `+`, `-`, `/` | `SampleSeries` | As a calculated channel |
| [`debounce`](#debounce-merge_intervals-filter) | `(channel > k).debounce(d)` | `Intervals` | Yes |
| [`merge_intervals`](#debounce-merge_intervals-filter) | `(channel > k).merge_intervals(d)` | `Intervals` | Yes |
| [`filter`](#debounce-merge_intervals-filter) | `(channel > k).filter(d)` | `Intervals` | Yes |
| [`where`](#where) | `x.where(other > k)`, also `x.where(x > k)` | `SampleSeries` | As a calculated channel; comparisons of it: yes |
| [`interval_and`](#interval_and-interval_or) | `(a > k) & (b > m)` | `Intervals` | Yes |
| [`interval_or`](#interval_and-interval_or) | `(a > k) \| (b > m)` | `Intervals` | Yes |
| [`series_arithmetic`](#series_arithmetic-series_comparison) | `a * b`, also `+`, `-`, `/` | `SampleSeries` | As a calculated channel; comparisons of it: yes |
| [`series_comparison`](#series_arithmetic-series_comparison) | `a > b`, also `>=`, `<`, `<=`, `==`, `!=` | `Intervals` | Yes |

All apply to continuous `channel()` and `channel_with_alias()` selections, and their subtree can
sit anywhere in an expression, e.g. `veh_spd.resample(1e6).cumtrapz()` or
`(rpm > 4000).expand(1e6)`. Rules also compose on one channel
([Compositions](#compositions)), e.g. `rpm.resample(1e6) > 4000` or `(rpm * 60 / 1000) > 5`.

A map is pushed down only where it adds no rows to what a selection ships to the pandas UDF,
see [map](#map).

## resample

- **Matches** `channel.resample(sample_rate)` with a positive, finite rate (default `1`).
- **Computes** the resampled series per continuous block, like `SampleSeries.resample`.
- **Limits:**
  - If the timestamps are integers (e.g. `long` epoch microseconds), the rate must be a whole
    number too, e.g. `resample(1e6)`; otherwise, e.g. `resample(2.5)`, the resample runs in
    pandas.
  - The rule is meant for downsampling: a rate finer than the channel's sample spacing produces
    **more** rows than the raw channel.
- **API:** [`ResamplePushdownRule`](../api/impulse_query_engine/analyze/query/optimizer/rules/resample.md)

## condition

- **Matches** a comparison of a channel with a number, on either side (`500 < rpm`). The number is
  a regular Python or numpy integer or float, e.g. `4000` or `80.5`; other number types, e.g.
  `Fraction`, are compared in pandas.
- **Computes** the intervals where the comparison holds, merged like
  `Intervals(..., merge_overlaps=True)`.
  - Comparisons follow numpy: NaN and null values satisfy only `!=`.
  - Aliased selections compare the unit-converted values.
- **Also matches** a comparison of a pushed-down series, e.g. `rpm.resample(1e6) > 4000`
  ([Compositions](#compositions)).
- **Without the UDF:** solves whose selections are all comparisons
  ([Solves without the pandas UDF](query_solvers.md#solves-without-the-pandas-udf)).
- **API:** [`ConditionPushdownRule`](../api/impulse_query_engine/analyze/query/optimizer/rules/condition.md)

## map

- **Matches** a channel combined with a number: `+`, `-` and `*` with the number on either side
  (`5000 - rpm`), and `/` with the channel first and a number other than zero (`rpm / 1000`). The
  number is a regular Python or numpy integer or float; `-0.0` and other number types, e.g.
  `Fraction`, are computed in pandas, and so are `k / channel` and `%`.
- **Computes** the same samples with each value combined with the number, in float64 arithmetic
  like pandas.
  - Aliased selections compute on the unit-converted values, so `alias + 10` adds 10 in the
    target unit.
  - Values are computed as double, also on integer value columns: `rpm * 0.5` is not truncated.
- **Also matches** a map of a pushed-down series, e.g. `rpm.resample(1e6) * 60`, and maps of maps,
  e.g. `(rpm * 60) / 1000` ([Compositions](#compositions)).
- **When it is pushed down:** a map ships as many rows as it reads. In a solve that runs the
  pandas UDF, it is pushed down only where it adds no rows to what its selection ships:
  - a map next to another pushed-down subtree of its channel, e.g. `rpm * 2` and `rpm > 4000`,
    keeps the channel's raw rows, and both run in pandas;
  - a map of a pushed-down series that is shipped anyway, e.g. `rpm.resample(1e6) * 2` next to
    `rpm.resample(1e6)`, runs in pandas on the shipped series.

  A map under a comparison, e.g. `(rpm * 2) > 4000`, ships only the comparison's intervals, and a
  batch of calculated channels solved without the UDF keeps all its maps. The rule counts per
  selection: a direct and an aliased selection that resolve to the same channel, e.g.
  `channel(channel_name="eng_rpm") * 2` next to `channel_with_alias(channel_alias="engine_speed") * 3`,
  are planned apart and can ship the channel's rows twice.
- **API:** [`MapPushdownRule`](../api/impulse_query_engine/analyze/query/optimizer/rules/map.md)

## debounce, merge_intervals, filter

- **Match** `debounce(d)`, `merge_intervals(d)` and `filter(d)` on the intervals of a
  pushed-down comparison, e.g. `(rpm > 4000).debounce(5e5)`, and on each other's result, e.g.
  `(rpm > 4000).debounce(5e5).merge_intervals(2e6)`. `d` is a regular Python or numpy integer or
  float; a negative `d` runs in pandas, which raises as without pushdown.
- **Compute** the intervals of the pandas evaluation:
  - `merge_intervals(d)`: each run of intervals that start less than `d` after the previous
    interval's end becomes one interval;
  - `debounce(d)`: of the same runs, those with an interval lasting at least `d` become one
    interval from the start of that interval to the end of the run; the others are dropped;
  - `filter(d)`: the intervals lasting at least `d`.

  Comparisons follow numpy: a NaN gap or duration is never less than `d` nor at least `d`.
- **Without the UDF:** solves whose selections are all comparisons, also debounced, merged or
  filtered ([Solves without the pandas UDF](query_solvers.md#solves-without-the-pandas-udf)).
- **API:** [`DebouncePushdownRule`, `MergeIntervalsPushdownRule`,
  `FilterPushdownRule`](../api/impulse_query_engine/analyze/query/optimizer/rules/intervals.md)

## where

- **Matches** `x.where(c)` where `x` is a channel or a map of one (`rpm * 60`), and `c` a
  comparison of a channel or of a map of one with a number (`veh_spd > 0`), on another channel or
  on the same one: `eng_spd.where(veh_spd > 0)`, `veh_spd.where(veh_spd < 100)`. `x` may also be
  the result of `series_arithmetic` or another `where`, also through maps, and `c` an `&` of
  comparisons: `(current * voltage / 1000).where((current < -5) & (veh_spd > 1))`
  ([Synchronized trees](#synchronized-trees)).
- **Computes** the samples of `x` clipped to the merged intervals of `c`, each with its value of
  `x`, like `SampleSeries.where`: the channels are synchronized in Spark (zero-order hold, ties and
  the closed last point as pandas resolves them). Aliased selections use the unit-converted
  values.
- **Also matches** comparisons, maps, `debounce`, `merge_intervals` and `filter` on its result,
  e.g. `(eng_spd.where(veh_spd > 0) > 3000).debounce(5e5)` ([Compositions](#compositions)).
- **How it runs:** the channels a solve's synchronized subtrees combine form a sync group per
  measurement: one more read of their data and one shuffle of their samples, by time slices of the
  group, however many subtrees read them. Comparisons and maps on a channel of a group run in the
  same pass, so the channel is shuffled once. Only the result rows reach the pandas UDF; the
  condition's channel ships none.
- **Runs in pandas:** a `where` on intervals that only finish after all of a measurement's rows
  are seen, e.g. `x.where((c > k).debounce(d))`, `x.where(a | b)` or `x.where(a > b)` (the
  intervals are pushed down); resampled operands, e.g. `x.resample(1e6).where(c > k)`; and a
  resample above it.
- **Input contract:** within a channel, samples neither overlap nor share a `tstart`, and only a
  channel's last sample may last zero time or have no end (`tend` NaN or null). Silver tables
  built by the engine meet it. To check a
  table (internal column names):

  ```sql
  SELECT count_if(tstart = tend AND next_ts IS NOT NULL) AS zero_duration_not_last,
         count_if(next_ts = tstart) AS duplicate_timestamps,
         count_if((tend IS NULL OR isnan(tend)) AND next_ts IS NOT NULL) AS missing_end_not_last
  FROM (
    SELECT tstart, tend,
           lead(tstart) OVER (PARTITION BY container_id, channel_id ORDER BY tstart) AS next_ts
    FROM <catalog>.<schema>.channels
  )
  ```

  Outside the contract, operations of two inputs still equal pandas, while
  [synchronized trees](#synchronized-trees) of three or more inputs can differ:
  - with zero-duration samples inside a series, a tree such as `x.where((a > 1) & (b > 2))` or
    `a + b + c` can miss a zero-duration interval or sample at the very end of its result, which
    pandas keeps as the closed last point;
  - with NaN or null ends inside a series, a tree nested on the right, such as
    `x.where((a > 1) & (b > 2))` or `a + (b * c)`, can return fewer segments than pandas, which
    pairs the left input with overlapping segments of the inner operation.
- **Without the UDF:** solves whose selections are all comparisons of it, also debounced, merged or
  filtered ([Solves without the pandas UDF](query_solvers.md#solves-without-the-pandas-udf)), and
  batches of calculated channels that are all pushed down, e.g. `eng_spd.where(veh_spd > 0)`.
- **Aggregations with an event** (`StatsAggregator`, histograms) hold each input as
  `input.where(event)`, so with an event such as `veh_spd > 0` their inputs are filtered in Spark,
  and only the filtered rows and the event's intervals reach the pandas UDF.
- **API:** [`WherePushdownRule`](../api/impulse_query_engine/analyze/query/optimizer/rules/sync.md),
  [`sync`](../api/impulse_query_engine/analyze/query/optimizer/sync.md)

## interval_and, interval_or

- **Match** `a & b` and `a | b` where `a` and `b` are comparisons of a channel or of a map of one
  with a number, on any channels: `(idle_req == 1) & (pedal == 0)`. `&` also matches `&` of such
  results, e.g. `((a > 1) & (b > 2)) & (c > 3)`, and `|` matches `|` of `&` results.
- **Compute** the intervals of the pandas evaluation:
  - `a & b`: the pairwise intersections of both inputs' merged intervals, in time order;
  - `a | b`: both inputs' merged intervals, merged where one starts at or before the largest end
    so far (NaN ends ignored), so an interval of one input inside one of the other stays inside
    it. A zero-duration last interval at that largest end stays apart.
- **How they run:** in the sync pass, like [where](#where). `&` is final there; `|` ships both
  inputs' merged intervals, which are merged after a measurement's rows are all seen.
- **Also match** `debounce`, `merge_intervals` and `filter` on their result, e.g.
  `((a > 1) | (b > 2)).debounce(5e5)`; `where` and `&` on an `&` result.
- **Runs in pandas:** `&`, `|` and `where` on a `|` result, e.g. `(a | b) & c` or
  `(a | b) | c` (the inner `|` is pushed down), and `&` on intervals that only finish after all rows are seen, e.g.
  `(a > 1).debounce(d) & (b > 2)` or `(x.where(c > 0) > 1) & (b > 2)`.
- **Without the UDF:** solves whose selections are all such intervals or comparisons
  ([Solves without the pandas UDF](query_solvers.md#solves-without-the-pandas-udf)).
- **API:** [`IntervalAndPushdownRule`, `IntervalOrPushdownRule`](../api/impulse_query_engine/analyze/query/optimizer/rules/sync.md)

## series_arithmetic, series_comparison

- **Match** `a op b` with `+`, `-`, `*`, `/` and `a cmp b` with `>`, `>=`, `<`, `<=`, `==`, `!=`
  of two series: channels, maps of them, or the results of `where` and `series_arithmetic`, also
  through maps: `speed * torque`, `t_in > t_out`, `a + (b * c)`, `((a + b) / 2) * c`.
- **Compute** the pandas evaluation on the synchronized samples (zero-order hold, as
  `SampleSeries.synchronized`):
  - `a op b`: each segment's values combined in float64 arithmetic like numpy, also division by
    zero (`inf`, `-inf` or NaN, with the sign of `-0.0`);
  - `a cmp b`: the segments where the comparison holds, merged like
    `Intervals(..., merge_overlaps=True)`. Comparisons follow numpy: NaN and null values satisfy
    only `!=`.

  Aliased selections use the unit-converted values.
- **How they run:** in the sync pass, like [where](#where). `a op b` is final there;
  `a cmp b` ships the segments where it holds, which are merged after a measurement's rows are all
  seen.
- **Also match** comparisons, maps and interval operations on the result, e.g.
  `current * voltage > 20000` ([Compositions](#compositions)).
- **Runs in pandas:** `&` and `where` on `a cmp b`, e.g. `(a > b) & (c > 1)` (the comparison is
  pushed down); resampled operands, e.g. `a.resample(1e6) * b`; `%`, `**` and `k / channel`.
- **Without the UDF:** solves whose selections are all comparisons of them, also debounced,
  merged or filtered, and batches of calculated channels that are all pushed down, e.g.
  `rpm * torque / 9549`.
- **API:** [`SeriesArithmeticPushdownRule`,
  `SeriesComparisonPushdownRule`](../api/impulse_query_engine/analyze/query/optimizer/rules/sync.md)

## Synchronized trees

`where`, `&` and `series_arithmetic` nest: in `x.where((a > 1) & (b > 2))` or
`(a + b).where(c > 0)`, the whole expression is one tree of the sync pass, swept once and folded
in the order the expression nests, so the result equals pandas evaluating the inner operation
first. Maps between them belong to the tree, e.g. `/ 1000` in
`(voltage * current / 1000).where(c > 0)`. `|` and comparisons of two series only end a tree,
since they finish after all rows are seen. The tree's channels share one group, however many
there are. Results ship on the channel of its first input present in a measurement.

## Compositions

A rule can compute on the result of another pushed-down subtree: in `rpm.resample(1e6) > 4000`,
the comparison runs on the resampled rows, in the same Spark pass as the resample. The whole
expression is pushed down, with the result of the pandas evaluation, and without additional reads
or shuffles of the channel data. `where`, `&`, `|` and operations of two series combine subtrees,
possibly on several channels, in the sync pass ([Synchronized trees](#synchronized-trees)).

| Composition | Example | Solve without the UDF |
|-------------|---------|-----------------------|
| Comparison of a resampled channel | `rpm.resample(1e6) > 4000` | Yes |
| Comparison of a mapped channel | `(rpm * 60 / 1000) > 5`, also of a resample | Yes |
| Map of a resampled channel | `rpm.resample(1e6) * 60` | As a calculated channel |
| Maps of maps | `veh_spd * 3.6 - 10` | As a calculated channel |
| Interval operations on a comparison | `(rpm > 4000).debounce(5e5).merge_intervals(2e6)`, also of a resample or a map | Yes |
| `where` of mapped channels | `(rpm * 60).where((veh_spd * 3.6) > 10)` | As a calculated channel |
| Comparisons and interval operations on a `where` | `(eng_spd.where(veh_spd > 0) > 3000).debounce(5e5)` | Yes |
| Maps of a `where` | `eng_spd.where(veh_spd > 0) * 60` | As a calculated channel |
| `where` and `&` of `&` | `x.where((a > 1) & (b > 2))`, `((a > 1) & (b > 2)) & (c > 3)` | As a calculated channel; `&`: yes |
| Nested arithmetic, also through maps | `a + (b * c)`, `((a + b) / 2) * c` | As a calculated channel |
| `where` of arithmetic | `(current * voltage / 1000).where(veh_spd > 1)` | As a calculated channel |
| Comparisons of arithmetic | `current * voltage > 20000` | Yes |
| Interval operations on `\|` and on comparisons of two series | `((a > 1) \| (b > 2)).debounce(5e5)`, `(a > b).filter(1e6)` | Yes |

Compositions on the same pushed-down subtree share its computation: with
`rpm.resample(1e6) > 4000` and `rpm.resample(1e6) <= 900` in one solve, the resample is computed
once.

The limits of every rule in the composition apply, e.g. a whole-number rate on integer
timestamps. If one of them does not hold, the composition falls back to its pushed-down parts,
e.g. the resample alone.

## Turning rules off

To turn off single rules and keep pushdown on for the others, list their names:

```yaml
query_engine:
  enable_pushdown: true
  disabled_pushdown_rules: ["condition"]
```

```python
solver = DefaultSolver(spark, enable_pushdown=True, disabled_pushdown_rules=["condition"])
```

The subtrees of a disabled rule are evaluated in pandas, and results are unchanged. Rules that
compute on a disabled rule's result stop too: with `condition` disabled, `debounce`,
`merge_intervals` and `filter` of comparisons, `where`, `&` and `|` of them also run in pandas;
with `resample` disabled, `rpm.resample(1e6) > 4000` does; and with `series_arithmetic` disabled,
`current * voltage > 20000` does. Unknown names fail validation, and the error lists the
available rules. The list is empty by default, so all rules are on, including new ones. The log
line `Spark pushdown plan` names the rules each solve used.

## Rule contract

For contributors adding a rule. The built-in rules are in `optimizer/rules/`, one module per rule,
with their tests in `tests/.../optimizer/rules/`. Every pushed-down subtree declares a contract,
and the contracts alone decide whether rules compose:

| Declared | Values |
|----------|--------|
| Phases, in order | Row-local (one row at a time), ordered per channel (the series in order), chunk-local (the rows of one chunk in order), synchronized (several inputs swept together in time order, in the sync pass), ordered per container (all rows of a series of one container in order), aggregate (one value per container, not run yet) |
| Shape of the rows read and emitted | Samples, intervals, points, scalar |
| Row order | Whether its rows keep the series order |
| Presence | Whether a series with samples may emit no rows |
| Row count | Whether it emits exactly one row per row it reads (a map) |
| Unit conversion | Whether it computes on unit-converted values; Spark converts once, at the first rule that does, and decoding does not convert again |

A composition is pushed down when each rule reads the shape the rule below it emits, the rules
below a chunk-local phase or below a further rule ordered per container keep the series order,
and Spark runs their phases in this order: a
first rule reading the channel (row-local or ordered per channel), row-local rules on its rows,
then at most one chunk-local phase and one phase ordered per container. Rules on the finished
rows may follow: row-local ones, and further phases ordered per container, each a window over
the rows the one below ships, with no additional sort or shuffle. Values reach the pandas UDF as
double.

How a result leaves Spark depends only on the shape a rule emits, so a rule does not implement
decoding:

| Shape | Result | Without the UDF |
|-------|--------|-----------------|
| Samples | `SampleSeries` | Rows of a calculated channel, unless a rule of the composition is ordered per container |
| Intervals | `Intervals` | Value of a `solve()` selection |

Points and scalars have no rule yet.

A rule also names its **data parameters** (`PushdownRule.data_params`): parameters its hooks only
use as Spark values, e.g. a comparison's threshold. Each hook is built once per combination of the
other parameters, with the data parameters looked up per row, so the generated code and the work
per row do not grow with the channels of a solve. Keep a rule's expressions compact: on classic
compute, a generated method over 8000 bytes is not JIT-compiled and its Spark stage runs
interpreted (`test_generated_methods_stay_below_the_jit_limit` checks the built-in rules).

**API:** [`LinkContract`](../api/impulse_query_engine/analyze/query/optimizer/contract.md),
[`codecs`](../api/impulse_query_engine/analyze/query/optimizer/codecs.md),
[`PushdownRule`](../api/impulse_query_engine/analyze/query/optimizer/pushdown.md)

## Planned rules

- **Compositions across channels** on resampled operands, e.g. `eng_rpm * eng_torque.resample(5)`,
  and `where` and `&` on intervals that finish after all rows are seen, e.g.
  `x.where((c > k).debounce(d))`.
- **Interval operations**: `~`, `expand`, `shrink`.
- **Per-series aggregates**: statistics and histograms in Spark.
