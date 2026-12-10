---
sidebar_label: pushdown
title: impulse_query_engine.analyze.query.optimizer.pushdown
---

Building blocks of Spark pushdown rules.

#### VARIANT\_COL

Column tagging each channel-data row with the series variant it belongs to.

#### VARIANTS\_COL

Column listing the variant ids a matched channel ships, one row per channel.

#### RAW\_VARIANT

Variant id of the unmodified (raw) channel data.

#### PRESENCE\_VARIANT

Variant id of the presence rows: one row per channel shipping a variant of a rule
that may emit nothing (`PushdownRule.may_emit_nothing`), so that its container
still reaches the UDF.  No node reads these rows.

#### FACTOR\_COL

Optional column of the variants frame: the channel's unit-conversion factor.

#### TIME\_TYPES

Spark types of time columns the rules compute on: integral times convert to double
exactly as numpy converts them.

#### VALUE\_TYPES

Spark types of value columns the rules compute on, as double like ``SampleSeries``.

#### real\_scalar

```python
def real_scalar(value: Any) -> float | None
```

*value* as the float numpy computes with, or ``None`` unless Spark can use it as is.

Accepts integers and floats (Python or numpy, up to double precision); booleans are not
numbers here.

#### check\_name

```python
def check_name(kind: str, name: str) -> str
```

Return *name* if it is a valid rule, rule column or run name, else raise.

Names are lowercase letters, digits and single underscores, starting with a
letter.  Pipeline columns join them with ``__``, which a name never contains,
so names of different rules cannot collide.

## PushdownContext

```python
class PushdownContext()
```

Plan-time facts about the channel data a pushdown would run on.

**Arguments**:

- `tstart_type, tend_type` (`pyspark.sql.types.DataType`): Spark types of the channel-data ``tstart`` / ``tend`` columns.
- `value_type` (`pyspark.sql.types.DataType, optional`): Spark type of the channel-data value column; defaults to double.

#### from\_schema

```python
def from_schema(schema: T.StructType, config: SolverConfig) -> PushdownContext
```

Build the context from the column-mapped channel-data schema.

#### numeric\_times

```python
def numeric_times() -> bool
```

Whether both time columns have a type of `TIME_TYPES`.

## Pushdown

```python
class Pushdown()
```

A subtree that a `PushdownRule` computes natively in Spark.

Expression nodes overload ``==``, so pushdowns compare by identity; use
`variant_key` to identify equivalent pushdowns.

A pushdown reads the samples of its channel, possibly absorbing pushed
operands into that pass, or computes on the results of other pushdowns, its
sources (`sources`).  The pipeline computes chains (`chain`): a
producer reading the samples, and above it links with a row-local step
(`PushdownRule.step_keep`, `PushdownRule.step_row`).

**Arguments**:

- `rule` (`PushdownRule`): The rule that matched the subtree.
- `selector` (`TimeSeriesSelector`): The physical channel selector the subtree reads.
- `params` (`tuple of (str, Any)`): Canonical, hashable operation parameters (e.g. ``(("sample_rate", 1e6),)``).
- `consumed` (`tuple of TimeSeriesSelector`): Every selector occurrence inside the subtree (its ``get_selectors()``).
- `sources` (`tuple of Pushdown`): The pushdowns whose results this one computes on; empty when it reads the
  channel's samples.  *selector* is the channel whose rows ship the result.

#### variant\_key

```python
def variant_key() -> tuple
```

Identity of the derived series, independent of the input channel.

#### describe

```python
def describe() -> str
```

Human-readable ``rule(param=value, ...)`` label.

#### chain

```python
def chain() -> tuple[Pushdown, ...] | None
```

The links from the producer up to this pushdown, or ``None`` unless a chain.

A chain's links have at most one source each; its first link, the
producer, has none and reads the channel's samples.

#### Operand

Classification of an operand of the node a rule matches: the selector of a
channel, the `Pushdown` computing the operand, or ``None`` when the
operand is evaluated in pandas or is not an expression.

## SeriesInput

```python
class SeriesInput()
```

How a rule reads a series operand: the channel itself, or a pushdown's rows.

**Attributes**:

- `selector` (`TimeSeriesSelector`): The channel whose rows the rule's result ships on.
- `consumed` (`tuple of TimeSeriesSelector`): The selector occurrences the operand covers, for the rule's ``consumed``.
- `sources` (`tuple of Pushdown`): The pushdown the rule computes on (a chain's source), or empty for the channel.

#### series\_input

```python
def series_input(
        classified: TimeSeriesSelector | Pushdown | None
) -> SeriesInput | None
```

The series an operand classified as *classified* gives a rule, or ``None``.

A channel is read as its samples; a pushdown whose derived rows are its result's
samples (`PushdownRule.emits_result_rows`) is read as the source of a chain.
Other operands are not series a rule can compute on in Spark.

## PushdownRule

```python
class PushdownRule(abc.ABC)
```

Recognizes a subtree and computes it in Spark ahead of the pandas UDF.

Planning and decoding run in Python: `match` recognizes a node on the
driver from its operands' classification; `decode` builds, in the UDF,
the object the subtree evaluates to from its variant's derived rows.  The
result must equal evaluating the subtree in pandas on the same channel data.
Only built-in rules can be decoded in the UDF (`builtin_rules`).

The Spark side is a set of hooks returning columns, evaluated by the shared
pushdown pipeline (`.pipeline`) for the samples of the rule's variants,
one series (channel and variant) at a time, with a `SeriesContext`:

1. `row_columns` per sample;
2. `keep` selects the samples that go on;
3. `kept_columns` per kept sample;
4. `emit` the derived rows of a kept sample.

A rule that sets `finishes` also gets a second pass over its derived
rows, all of a series in order, once they are grouped by container
(`finish_rows`, with a `RowsContext`):

5. `finish_columns` per derived row;
6. `finish_keep` selects the rows that are shipped;
7. `finish_row` the shipped row.

A rule with a row-local step (`has_step`: `step_keep` and
`step_row`, each seeing one row) can also compute on the derived rows of
another pushdown (its source), in the source's pass: e.g. a comparison of a
resampled channel.  A finishing rule whose ordered hooks only see the chunk
(`chunk_local`) then also runs them on the stepped rows, chunk by chunk,
so that fewer rows reach its finishing pass.

Rules never handle DataFrames, so every rule shares the pipeline's reads and
shuffles.  Derived rows have the channel-data shape
``(container_id, channel_id, variant, tstart, tend, value)``.

#### name

Unique rule name, part of every `Pushdown.variant_key`; lowercase
letters, digits and single underscores (see `check_name`).

#### ordered

Whether the rule needs its series in order (neighbours, runs, series
facts).  Per-sample rules set ``False`` and skip the series scan.

#### may\_emit\_nothing

Whether a series may emit no derived rows although it has samples (e.g. a
comparison that never holds).  The pipeline then ships a presence row per
channel (`PRESENCE_VARIANT`), so the container still reaches the UDF.
Only ordered rules may set it (checked by `QueryOptimizer`).

#### finishes

Whether the rule has the finishing pass (`finish_columns`,
`finish_keep`, `finish_row`).  Only ordered rules can finish (checked
by `QueryOptimizer`).

#### chunk\_local

Whether the rule's ordered hooks only see the sample's chunk: the in-chunk
window, `first_in_chunk`, and the neighbours of
samples inside their chunk.  As the last link of a chain, the rule then also
runs them chunk by chunk on the rows its step leaves, which must be
rows its finishing pass completes to the same result: they ship fewer rows.
The result must not depend on where chunk edges fall, and the source must
emit its rows in series order (resample does): each chunk then holds
consecutive rows.  Only finishing rules can set it (checked by
the `QueryOptimizer`).

#### match

```python
def match(node: TimeSeriesExpression, operand: Operand) -> Pushdown | None
```

Return the pushdown for *node*, or ``None`` if the rule does not apply.

Nodes are classified bottom-up: *operand* returns the classification of
any operand of *node*.  A pushdown reading the channel's samples sets no
``sources``; when it absorbs a pushed operand into that pass, its
``consumed`` includes the operand's and `supports` covers both.  A
pushdown computing on a pushed operand's result lists it in ``sources``;
the pipeline computes it when the rule has a step (`has_step`; a
chain, see the pushdown's `Pushdown.chain`).  Every link's `supports`
must hold.

Purely syntactic and driver-only: checks of the channel data belong in
`supports`.

#### supports

```python
def supports(pushdown: Pushdown, context: PushdownContext) -> bool
```

Whether *pushdown* can run on channel data described by *context*.

#### result\_type

```python
def result_type(pushdown: Pushdown) -> type
```

Core-model class `decode` returns for *pushdown*.

#### needs\_factor

```python
def needs_factor(pushdown: Pushdown) -> bool
```

Whether *pushdown* computes on unit-converted values in Spark.

The pipeline then provides the channel's conversion factor, and
`SeriesContext.converted_value` applies it like the UDF's cache does.
Rules returning ``False`` see raw values; their `decode` converts.

#### runs

```python
def runs() -> Mapping[str, RunBreak]
```

Run definitions beyond the built-in continuous blocks, by name.

Each maps ``(prev, cur)`` samples to whether ``cur`` starts a new run;
`SeriesContext.run` then describes the sample's run.  Names follow
`check_name` and only need to be unique within the rule.

#### row\_columns

```python
def row_columns(ctx: SeriesContext) -> Mapping[str, Column]
```

Columns computed for every sample, in order; refer to them via ``ctx.col``.

Column names follow `check_name` and only need to be unique within
the rule.

#### keep

```python
def keep(ctx: SeriesContext) -> Column
```

Whether a sample can emit rows; the others are dropped early.

#### kept\_columns

```python
def kept_columns(ctx: SeriesContext) -> Mapping[str, Column]
```

Columns computed for the kept samples, in order (``ctx.block_end`` available).

#### finish\_columns

```python
def finish_columns(ctx: RowsContext) -> Mapping[str, Column]
```

Columns computed for every derived row in the finishing pass, in order.

#### finish\_keep

```python
def finish_keep(ctx: RowsContext) -> Column
```

Whether a derived row is shipped after the finishing pass.

#### finish\_row

```python
def finish_row(ctx: RowsContext) -> Column
```

The shipped row: one `ELEMENT_TYPE` struct.

Times left out keep the row's own ``tstart`` / ``tend``; the value is the
element's.

#### has\_step

```python
def has_step(pushdown: Pushdown) -> bool
```

Whether *pushdown* can run as a row-local step on its source's rows.

The step is `step_keep`, then `step_row` on the rows it keeps.
It is unary and row-local: it sees one derived row of one series at a time,
never other rows or channels.  The pipeline applies the steps of a chain
(`Pushdown.chain`) to the rows its producer emits, in the same pass; a
finishing link (the outermost only) then finishes the stepped rows.

#### emits\_in\_order

```python
def emits_in_order(pushdown: Pushdown) -> bool
```

Whether *pushdown*'s rows keep the series order, chunk by chunk.

As a producer: the rows its samples emit follow each other in series order,
and the rows of a chunk precede those of the next.  As a step: it keeps the
order of the rows it is given.  A chunk-local last link
(`chunk_local`) needs every link below it to keep the order, as it
joins the rows of each chunk.  Default ``False``.

#### step\_keep

```python
def step_keep(pushdown: Pushdown, row: Sample, ctx: StepContext) -> Column
```

Whether the step of *pushdown* keeps a derived *row* of its source.

**Arguments**:

- `pushdown` (`Pushdown`): A pushdown for which `has_step` holds.
- `row` (`Sample`): The row's times and value as double.  The value is as the producer emits
  it, before the alias conversion, which `StepContext.converted`
  applies.
- `ctx` (`StepContext`): The conversion factor of the row's channel.

#### step\_row

```python
def step_row(pushdown: Pushdown, row: Sample, ctx: StepContext) -> Column
```

The row the step of *pushdown* makes of a kept *row* of its source.

Parameters are those of `step_keep`.

**Returns**:

`Column`: One `ELEMENT_TYPE` struct built with
`StepContext.element`.  Times left out keep the row's own; the value
is the element's.

#### emit

```python
def emit(ctx: SeriesContext) -> Column
```

The derived rows of a kept sample.

**Returns**:

`Column`: An array of `ELEMENT_TYPE` structs built with
`SeriesContext.element`; empty or null emits nothing.  Times
left out keep the sample's own ``tstart`` / ``tend``.

#### decode

```python
def decode(pushed: PushedNode, cache: TimeSeriesCache) -> Any
```

Build a pushed-down node's result in the UDF from its variant's derived rows.

``selector.build(cache, variant=pushed.variant)`` loads them like raw rows.  Only
called when each selector's channel has derived rows in the container; otherwise
the node is evaluated normally.

#### emits\_result\_rows

```python
def emits_result_rows(pushdown: Pushdown) -> bool
```

Whether *pushdown*'s derived rows are its result's samples as they are.

``True`` only if `decode` returns them unchanged as a `SampleSeries`
(apart from the alias conversion factor).  Calculated channels that are such a
pushdown as a whole are then emitted from Spark, without `decode`.

#### has\_native\_value

```python
def has_native_value(pushdown: Pushdown) -> bool
```

Whether `native_value` can produce *pushdown*'s ``solve()`` result in Spark.

A solve whose every selection is such a pushdown as a whole runs without
the pandas UDF.

#### native\_value

```python
def native_value(pushdown: Pushdown, rows: Column) -> Column
```

*pushdown*'s ``solve()`` result for one container, built in Spark.

**Arguments**:

- `pushdown` (`Pushdown`): A pushdown for which `has_native_value` holds.
- `rows` (`Column`): The series' shipped rows: an array of `ELEMENT_TYPE`
  structs in series order; empty when the container has none.

**Returns**:

`Column`: The value the UDF would emit for the selection, NaN encoded as the UDF's
Arrow output encodes it.

