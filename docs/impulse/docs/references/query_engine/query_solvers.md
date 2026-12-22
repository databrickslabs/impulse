---
sidebar_position: 2
title: Query Solvers
---

# Query Solvers

The query engine resolves channel selections and evaluates events and
aggregations against silver-layer data. It does this through a *solver*:
the component that knows how your silver tables are physically laid out
and how to read them. Impulse ships a single solver — `DefaultSolver` —
that adapts to the silver tables you have.

## One solver, three required tables

`DefaultSolver` runs on **just three silver tables**:

- `container_metrics` — one row per container (recording).
- `channel_metrics` — one row per `(container_id, channel_id)` channel.
- `channels` — the time-series sample data (RLE or raw).

**Everything else is optional.** In particular, the **tag tables
(`container_tags`, `channel_tags`) are not required** — supply them only
when you want EAV-style tag filtering/selection. The `channel_mapping`
and `unit_conversion` tables are likewise optional add-ons that unlock
channel aliasing and unit conversion when present.

## How `DefaultSolver` adapts

The solver chooses its behaviour per query from the tables you configure:

- **Channel selection.** With a `channel_tags` table configured, channels
  are selected from its narrow EAV `(key, value)` rows (pivoted on the
  fly). Without one, channels are selected directly from columns on
  `channel_metrics` — so an attribute such as `channel_name` lives as a
  column on `channel_metrics`. The presence of
  `source.channel_tags_table` selects the mode.
- **Container filtering.** With a `container_tags` table configured,
  containers are filtered from its narrow EAV rows. Without one, container
  attributes are read as columns on `container_metrics` (the wide-only
  model).
- **Channel aliasing.** When a `channel_mapping` table is configured,
  logical channel names (`channel_with_alias(...)`) resolve to physical
  channels, with optional per-alias **unit conversion** when a
  `unit_conversion` table is also configured.

Tag tables, when present, are always read in the narrow EAV layout
`(key, value)` and pivoted on the fly.

## Channel aliasing requires channel-identifying columns on `channel_metrics`

When you use aliasing (`channel_with_alias(...)` backed by a
`channel_mapping` table), `DefaultSolver` resolves each logical alias to a
physical channel by **joining `channel_mapping` to `channel_metrics`**. That
join needs columns on `channel_metrics` that identify a channel within a
container — by default **`channel_name` and `data_key`** (the
`channel_metrics` side of the alias-resolution join keys).

So when aliasing is in use, `channel_metrics` **must carry those
identifying columns**. This holds *regardless* of whether a `channel_tags`
table is configured: even if direct channel selection runs against the EAV
`channel_tags` table, alias resolution always joins `channel_mapping`
against `channel_metrics`.

You can change which columns are used via `channel_mapping.join_keys` (for
example, a single-column join when `data_key` is not part of the channel
identity in your layout) — see
[Alias-resolution join keys](../../config/configuration.md#alias-resolution-join-keys-optional).

## Container-level metadata in expressions

Expressions can pull **container-level metadata** into their evaluation. When a selected
expression — or a UDF wrapped inside an aggregation, event, or calculated channel — declares
container tags or metrics via `container_tags=` / `container_metrics=` (see
[Defining Expressions](tsal/defining_expressions.md#reading-container-level-metadata-inside-a-udf)),
`DefaultSolver` gathers the union across all selections, reads just those values from the silver
layer — **metrics** from `container_metrics` columns, **tags** from the EAV `container_tags` table
(pivoted) — and broadcast-joins them onto each container's evaluation frame so the UDF receives them.
The values are constant per container, and the same wiring applies to
[`solve_calculated_channels`](#calculated-channels).

Requesting a nonexistent `container_metrics` column, or any `container_tags` without a
`container_tags_table` configured, raises a `ValueError`.

:::note Planning call
During the planning build that precedes solve-time (an empty run the engine uses to infer result
types; see [Evaluation](tsal/evaluation.md#planning-type-inference-before-solve)), these declared
keys are present but their values are `None`. UDFs that read container metadata must be null-safe
for that call.
:::

## Table requirements

| Silver table        | Required?  | Notes                                                                                  |
|---------------------|------------|----------------------------------------------------------------------------------------|
| `container_metrics` | **yes**    | One row per container.                                                                  |
| `channel_metrics`   | **yes**    | One row per channel. Carries channel-selection columns in the wide model, and the channel-identifying columns (`channel_name`, `data_key`) required for aliasing. |
| `channels`          | **yes**    | Time-series sample data (RLE or raw).                                                  |
| `container_tags`    | optional   | Narrow EAV. Omit for the wide-only container model.                                    |
| `channel_tags`      | optional   | Narrow EAV. Omit when channel-selection attributes live on `channel_metrics`.          |
| `channel_mapping`   | optional   | Channel aliases. Requires channel-identifying columns on `channel_metrics` (see above).|
| `unit_conversion`   | optional   | Per-alias unit conversion (used together with `channel_mapping`).                      |

See the [Silver Layer Schema](../../data_model/silver_layer_schema.md) for
the columns each table is expected to carry.

## Configuring the solver

Solver tuning lives under the `query_engine` section of your report config:

- [`query_engine.solver`](../../config/configuration.md#query_engine-optional)
  — the solver to use. Defaults to `"DefaultSolver"`. The values
  `"DeltaSolver"` and `"KeyValueStoreSolver"` are **deprecated aliases**
  retained for backward compatibility; both resolve to `DefaultSolver`.
- [`query_engine.data_type` and `raw_encoder`](../../config/configuration.md#query_engine-optional)
  — declare whether `channels` holds pre-encoded `[tstart, tend)` intervals
  (`"RLE"`, the default) or raw point samples (`"RAW"`). For raw data,
  `raw_encoder` selects how samples are converted to intervals at query
  time: `"RLE"` (default) run-length encodes equal-valued runs into single
  intervals; `"INTERVAL"` only derives `tend` and drops exact duplicates.
  In both modes `tend` is derived from the **next sample's timestamp**
  (the last sample falls back to its own timestamp) — see
  [How Impulse interprets intervals](../../data_model/silver_layer_schema.md#raw-format)
  for validity semantics and the definition of a duplicate point.
- [Solver column mappings and filters](../../config/configuration.md#solver-column-mappings-and-filters)
  — adapt the solver to a silver layer whose physical column names
  diverge from Impulse's internal names, scope reads by `project_id`, or
  apply per-table equality filters.
- [`query_engine.enable_pushdown`](../../config/configuration.md#query_engine-optional)
  — compute supported expressions natively in Spark before the pandas UDF
  (see [Spark pushdown](#spark-pushdown-opt-in)). Off by default.

If `query_engine` is omitted from your config entirely, the engine runs
with `DefaultSolver` and `data_type = "RLE"`.

## Calculated channels

The standard `solve()` produces a **wide** result — one row per container, one column per selection.
`DefaultSolver.solve_calculated_channels` is a parallel entry point that produces a **narrow**,
silver-shaped result instead: it explodes each selection's `SampleSeries` into one row per sample
interval, emitting `container_id, channel_id, tstart, tend, value` plus a single self-describing
`identity` `map` column.

Every selection must be a [`CalculatedChannel`](../report/channel.md) (identity keys are arbitrary and
need not match across selections), and each wrapped expression must evaluate to a `SampleSeries`. The stage reuses the same
metadata filter pipeline as `solve()` to resolve the input channels, then runs a grouped-map UDF per
container. Only `DefaultSolver` implements it — the base `QuerySolver` raises `NotImplementedError`.
The output `channel_id` column takes the type of the silver `channel_id` column, so the output fits the same data
model as the silver channels table. This also covers silver layers that identify channels by a string, such as the
signal name. `CalculatedChannel.channel_id` stays the deterministic integer id; in the output it is an integer for
integer and long `channel_id` columns, and the same number as a string (e.g. `"374975778"`) for string columns.
Other `channel_id` types are not implemented yet and raise a `ValueError` before any Spark job runs.

```python
from impulse_query_engine.analyze.query.channels.calculated_channel import CalculatedChannel
from impulse_query_engine.analyze.query.solvers.default_solver import DefaultSolver

cc = CalculatedChannel(
  db.query.channel(channel_name="Vehicle Speed Sensor") * 3.6,
  {"channel_name": "speed_kmh", "data_key": "CALC"},
)
df = db.query.select(cc).solve_calculated_channels(spark, solver=DefaultSolver(spark))
# df: [container_id, channel_id, tstart, tend, value, identity]
```

The reporting layer builds on this stage to persist derived channels to the gold layer — see
[Channels](../report/channel.md).

## Spark pushdown (opt-in)

Every selection of a solve is evaluated in one pandas UDF per container, and by default the raw
rows of every channel the selections reference are shipped into it. With pushdown enabled, a
rule-based optimizer finds expression subtrees that Spark can compute natively, computes them
**before** the UDF, and ships their (smaller) result instead of the raw rows.

[Pushdown Rules](pushdown_rules.md) lists the subtrees Spark computes today (`resample`,
comparisons and arithmetic with a number, `debounce`, `merge_intervals` and `filter` of
comparisons, `where` on a comparison of the same or another channel, `&` and `|` of comparisons,
and arithmetic and comparisons of two series), their limits and the planned rules. The subtree can sit anywhere in
an expression, inside a `CalculatedChannel`, an aggregation, or an event condition; only the
pushed-down part runs in Spark.

```python
solver = DefaultSolver(spark, enable_pushdown=True)
```

In a report config, set `query_engine.enable_pushdown` to `true`.

:::note When a channel is pushed down
All selections of a solve share the raw data of their channels, so a channel is pushed down only
if **every** use of it in the solve is a pushed-down subtree. If the same channel is also used in
any other way, e.g. `rpm.resample(1e6)` next to `rpm.max()`, its raw rows are still needed: they are
shipped as before and the resample runs in pandas. A subtree on two channels needs this for both,
e.g. `rpm.where(veh_spd > 0)` next to `rpm.max()` runs in pandas, on the pushed-down
`veh_spd > 0`. A map is also pushed down only where it adds
no rows to what a selection ships to the pandas UDF, e.g. not for `rpm * 2` next to `rpm > 4000`
(see [map](pushdown_rules.md#map)). Results are the same either way.
:::

### Solves without the pandas UDF

When every selection of a `solve()` call (in a report: of a solve batch) is a pushed-down
expression as a whole **and** Spark can produce its result, the result is computed entirely in
Spark and no pandas UDF runs. Spark produces the results of comparisons (lists of intervals),
also of resampled, mapped and gated (`where`) channels and of arithmetic of two series, `&` and
`|` of them, and also debounced, merged or filtered; this is the case for lightweight outlier
detection and limit detection, e.g.

```python
rpm = q.channel(channel_name="eng_rpm")
speed = q.channel(channel_name="veh_spd")
q.select(
    (rpm > 5000).alias("rpm_high"),
    (rpm < 300).alias("rpm_low"),
    (rpm.resample(1e6) > 4000).alias("rpm_high_1s"),
    ((rpm * 60 / 1000) > 300).alias("rpm_high_k"),
    (rpm > 5000).debounce(5e5).merge_intervals(2e6).alias("rpm_limit"),
    (rpm.where(speed > 1) > 4000).alias("rpm_high_moving"),
    ((rpm > 4000) & (speed < 5)).alias("rpm_high_standstill"),
    (rpm * speed > 2e5).alias("load_high"),
).solve(spark, solver=solver)
```

or a report whose events are all such comparisons. A selection that is a series, e.g. a bare
`rpm.resample(1e6)`, is pushed down too, but `solve()` returns series as serialized
`SampleSeries` objects, which only the UDF produces; use a calculated channel (below) to get
resampled rows without the UDF.

If any selection of the call needs the UDF, e.g. `(rpm > 5000).expand(1e6)`, `speed.max()` or
`rpm.resample(1e6)`, all of them are evaluated in the UDF as usual; their pushed-down parts still
run in Spark. Either way the result is identical, including one row per container whose channels
have data, with an empty list of intervals where a comparison never holds.

### Calculated channels without the pandas UDF

When every calculated channel of a `solve_calculated_channels` call (in a report: of a solve
batch) is a pushed-down expression as a whole, e.g.
`CalculatedChannel(veh_spd.resample(1e6), {...})` or `CalculatedChannel(veh_spd * 3.6, {...})`,
its rows are produced entirely in Spark and no pandas UDF runs. If any calculated channel of the
call needs the pandas evaluation, e.g. `veh_spd.resample(1e6).cumtrapz()`, all of them are
evaluated in the UDF as usual; their pushed-down parts still run in Spark. Either way the rows are
identical.

## API reference

Auto-generated symbol-level docs:

- [`DefaultSolver`](../api/impulse_query_engine/analyze/query/solvers/default_solver.md)
- [`QuerySolver`](../api/impulse_query_engine/analyze/query/solvers/query_solver.md)
  — abstract base class defining the six-stage solver pipeline.
- [`SolverConfig`](../api/impulse_query_engine/analyze/query/solvers/solver_config.md)
  — per-table column mappings, filters, and project scoping.
- [`QueryOptimizer`](../api/impulse_query_engine/analyze/query/optimizer/query_optimizer.md)
  and [`PushdownRule`](../api/impulse_query_engine/analyze/query/optimizer/pushdown.md)
  — the Spark pushdown optimizer and the interface for its rules;
  [`LinkContract`](../api/impulse_query_engine/analyze/query/optimizer/contract.md) and
  [`codecs`](../api/impulse_query_engine/analyze/query/optimizer/codecs.md): what a rule
  declares about a pushed-down subtree, and how results leave Spark per shape of their rows;
  [`pipeline`](../api/impulse_query_engine/analyze/query/optimizer/pipeline.md) and
  [`SeriesContext`](../api/impulse_query_engine/analyze/query/optimizer/context.md) — how rules
  run in Spark and what they can use;
  [`ConditionPushdownRule`](../api/impulse_query_engine/analyze/query/optimizer/rules/condition.md)
  — comparisons with a number;
  [`WherePushdownRule`](../api/impulse_query_engine/analyze/query/optimizer/rules/sync.md) and
  [`sync`](../api/impulse_query_engine/analyze/query/optimizer/sync.md) — `where`, `&`, `|` and
  operations of two series on the same or other channels, synchronized in Spark.
- [`MapPushdownRule`](../api/impulse_query_engine/analyze/query/optimizer/rules/map.md): arithmetic
  with a number.
