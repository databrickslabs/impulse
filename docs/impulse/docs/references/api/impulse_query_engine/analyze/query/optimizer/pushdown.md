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

Variant id of the presence rows: one row per channel shipping a variant that may emit
nothing (`may_emit_nothing`), so that its container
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

#### series\_and\_scalar

```python
def series_and_scalar(
    node: TimeSeriesExpression, op_names: Mapping[Callable, str]
) -> tuple[TimeSeriesExpression, str, float, bool] | None
```

``(series, op, scalar, scalar_first)`` if *node* applies an operation of *op_names*
(operator function to name) to one series and a real scalar (`real_scalar`).

NaN scalars are one NaN object, so equal operations have equal variant keys.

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

#### numeric

```python
def numeric() -> bool
```

Whether the times and the value have types rules compute on (`VALUE_TYPES`).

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
producer reading the samples, and above it links computing on its rows.  Each link
declares its phases and shapes (`contract`).

**Arguments**:

- `rule` (`PushdownRule`): The rule that matched the subtree.
- `selector` (`TimeSeriesSelector`): The physical channel selector the subtree reads.
- `params` (`tuple of (str, Any)`): Canonical, hashable operation parameters (e.g. ``(("sample_rate", 1e6),)``).
- `consumed` (`tuple of TimeSeriesSelector`): Every selector occurrence inside the subtree (its ``get_selectors()``).
- `sources` (`tuple of Pushdown`): The pushdowns whose results this one computes on; empty when it reads the
  channel's samples.  *selector* is the channel whose rows ship the result.

#### contract

```python
def contract() -> LinkContract
```

What the pushdown declares as a link (`PushdownRule.contract`).

#### sync\_base

```python
def sync_base() -> Pushdown | None
```

The sync node its links build on, or ``None``: the first link, down single sources,
whose rule synchronizes several inputs (`PushdownRule.sync`).

#### links

```python
def links() -> tuple[Pushdown, ...] | None
```

`chain`, or the sync node (`sync_base`) and the links above it.

#### finishes

```python
def finishes() -> bool
```

Whether the pushdown's rows need the finishing pass: a link has a ``CONTAINER`` phase.

#### pass\_chain

```python
def pass_chain() -> tuple[Pushdown, ...] | None
```

The links of `links` a pass computes, or ``None`` unless a chain or sync chain.

Up to the first link with a ``CONTAINER`` phase, the `pass_head`; all links
when none has one.  The links above it (`tail`) compute on its finished rows.

#### pass\_head

```python
def pass_head() -> Pushdown | None
```

The last link the pass computes: its rows are what the pass ships for the variant.

#### tail

```python
def tail() -> tuple[Pushdown, ...]
```

The links above the `pass_head`, computed in the finishing pass.

#### on\_converted\_values

```python
def on_converted_values() -> bool
```

Whether it computes on converted values: its contract says so, its selector is aliased.

A sync node never does: its inputs carry converted values.

#### values\_converted

```python
def values_converted() -> bool
```

Whether its rows carry unit-converted values: it or a link below it converts.

A sync node's always do: the sync pass converts the values of aliased inputs.

#### converts

```python
def converts() -> bool
```

Whether this link applies the conversion factor: no link below it converts.

#### row\_source

```python
def row_source() -> Pushdown | None
```

The link whose rows it ships, the topmost one not keeping the row count; ``None``
when every link keeps it: as many rows as the raw channel.

#### variant\_key

```python
def variant_key() -> tuple
```

Identity of the derived series, independent of the input channel.

A link that converts its values is a series of its own: its key says so.  A sync
node's key holds its inputs' selector ids: its rows depend on several channels.

#### template

```python
def template() -> tuple
```

What the hooks build their expressions from: the key without the data parameters.

Pushdowns with the same template differ only in their data parameters
(`PushdownRule.data_params`), theirs or their sources', so one expression
serves them all.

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

A channel is read as its samples; a pushdown emitting samples
(`emits`) is read as the source of a chain.  Other
operands are not series a rule can compute on in Spark.

#### intervals\_input

```python
def intervals_input(
        classified: TimeSeriesSelector | Pushdown | None
) -> SeriesInput | None
```

The intervals an operand classified as *classified* gives a rule, or ``None``.

A pushdown emitting intervals (e.g. a comparison) is read as the source of a chain;
other operands are not intervals a rule can compute on in Spark.

## PushdownRule

```python
class PushdownRule(abc.ABC)
```

Recognizes a subtree and computes it in Spark ahead of the pandas UDF.

`match` recognizes a node on the driver from its operands' classification.
The result must equal evaluating the subtree in pandas on the same channel data.

Each pushdown declares its contract (`contract`): the phases it runs in, the
shapes of the rows it reads and emits, and whether it keeps their order.  The
shared pushdown pipeline (`.pipeline`) runs one hook family of the rule per
phase (`Phase`); every hook returns columns:

* ``CHANNEL``, and ``ROW`` of a chain's first link: the sample hooks, for the
  samples of one series (channel and producer) at a time, with a
  `SeriesContext`: `row_columns` per sample, `keep` selects the
  samples that go on, `kept_columns` per kept sample, `emit` the derived
  rows of a kept sample.  ``CHANNEL`` sees the series in order, ``ROW`` one sample.
* ``ROW`` on a source: the step, `step_keep` and `step_row`, each seeing
  one derived row of the source, in the source's pass (e.g. a comparison of a
  resampled channel), or, above a link with a ``CONTAINER`` phase, one finished row
  of it in the finishing pass (e.g. ``(rpm > 4000).filter(1e6)``).
* ``CHUNK``: the sample hooks once more, on the stepped rows of each chunk in series
  order; they may only see the sample's chunk (the in-chunk window,
  `first_in_chunk`, the neighbours inside the
  chunk), and the result must not depend on where chunk edges fall.  The rows they
  leave must be rows the ``CONTAINER`` phase completes to the same result.
* ``CONTAINER``: the finishing hooks, over all derived rows of a series in order,
  once they are grouped by container (`finish_rows`, with a
  `RowsContext`): `finish_columns` per derived row, `finish_keep`
  selects the rows that are shipped, `finish_row` the shipped row.  Links
  above the first such link of a chain see its finished rows, one ``CONTAINER``
  phase after the other (e.g. ``(rpm > 4000).debounce(1e6).merge_intervals(2e6)``).

How the result leaves Spark depends only on the shape the pushdown emits
(`.codecs`), so any rule's result can be decoded in the UDF.

Rules never handle DataFrames, so every rule shares the pipeline's reads and
shuffles.  Derived rows have the channel-data shape
``(container_id, channel_id, variant, tstart, tend, value)``.

#### name

Unique rule name, part of every `Pushdown.variant_key`; lowercase
letters, digits and single underscores (see `check_name`).

#### sync

Whether its pushdowns synchronize several inputs, computed by the sync pass (`.sync`).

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
the pipeline computes it when it runs the phases of the chain's links
(`Pushdown.chain`, `contract`).  Every link's `supports`
must hold.

Purely syntactic and driver-only: checks of the channel data belong in
`supports`.

#### contract

```python
def contract(pushdown: Pushdown) -> LinkContract
```

The phases *pushdown* runs in, the shapes it reads and emits, and its row order.

#### supports

```python
def supports(pushdown: Pushdown, context: PushdownContext) -> bool
```

Whether *pushdown* can run on channel data described by *context*.

#### data\_params

```python
def data_params(pushdown: Pushdown) -> frozenset[str]
```

Parameters of *pushdown* that its hooks may receive as columns of the row's value.

The pipeline builds each hook once per template (`Pushdown.template`) instead of
once per variant, so the generated code does not grow with the solve.  Where the
variants of a template differ in these parameters, the hooks see them in
``pushdown.params``, or a source's ``params``, as columns that look the value up by
the row's variant.  Hooks must use them as Spark values (``F.lit`` takes a column
too), never as Python values.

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

#### step\_keep

```python
def step_keep(pushdown: Pushdown, row: Sample, ctx: StepContext) -> Column
```

Whether the step of *pushdown* keeps a derived *row* of its source.

**Arguments**:

- `pushdown` (`Pushdown`): A pushdown with a ``ROW`` phase on a source.
- `row` (`Sample`): The row's times and value as double.  The value is as the source emits
  it; `StepContext.converted` converts it where this link converts
  (`Pushdown.converts`).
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

