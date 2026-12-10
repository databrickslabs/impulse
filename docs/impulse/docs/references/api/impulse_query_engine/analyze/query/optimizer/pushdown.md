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

nothing (:attr:`~.contract.LinkContract.may_emit_nothing`), so that its container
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
- `value_type` (`pyspark.sql.types.DataType`): Spark type of the channel-data value column; defaults to double.

#### from\_schema

```python
def from_schema(schema: T.StructType, config: SolverConfig) -> PushdownContext
```

Build the context from the column-mapped channel-data schema.


#### numeric\_times

```python
def numeric_times() -> bool
```

Whether both time columns have a type of :data:`TIME_TYPES`.


## Pushdown

```python
class Pushdown()
```

A subtree that a :class:`PushdownRule` computes natively in Spark.

Expression nodes overload ``==``, so pushdowns compare by identity; use
:attr:`variant_key` to identify equivalent pushdowns.

A pushdown reads the samples of its channel, possibly absorbing pushed
operands into that pass, or computes on the results of other pushdowns, its
sources (:attr:`sources`).  The pipeline computes chains (:attr:`chain`): a
producer reading the samples, and above it links computing on its rows.  Each link
declares its phases and shapes (:attr:`contract`).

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

What the pushdown declares as a link (:meth:`PushdownRule.contract`).


#### finishes

```python
def finishes() -> bool
```

Whether the pushdown's rows need the finishing pass (a ``CONTAINER`` phase).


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

channel, the :class:`Pushdown` computing the operand, or ``None`` when the
operand is evaluated in pandas or is not an expression.


## SeriesInput

```python
class SeriesInput()
```

How a rule reads a series operand: the channel itself, or a pushdown's rows.

**Arguments**:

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
(:attr:`~.contract.LinkContract.emits`) is read as the source of a chain.  Other
operands are not series a rule can compute on in Spark.


## PushdownRule

```python
class PushdownRule(abc.ABC)
```

Recognizes a subtree and computes it in Spark ahead of the pandas UDF.


#### name

Unique rule name, part of every :attr:`Pushdown.variant_key`; lowercase

letters, digits and single underscores (see :func:`check_name`).


#### match

```python
def match(node: TimeSeriesExpression, operand: Operand) -> Pushdown | None
```

Return the pushdown for *node*, or ``None`` if the rule does not apply.

Nodes are classified bottom-up: *operand* returns the classification of
any operand of *node*.  A pushdown reading the channel's samples sets no
``sources``; when it absorbs a pushed operand into that pass, its
``consumed`` includes the operand's and :meth:`supports` covers both.  A
pushdown computing on a pushed operand's result lists it in ``sources``;
the pipeline computes it when it runs the phases of the chain's links
(:attr:`Pushdown.chain`, :meth:`contract`).  Every link's :meth:`supports`
must hold.

Purely syntactic and driver-only: checks of the channel data belong in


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


#### needs\_factor

```python
def needs_factor(pushdown: Pushdown) -> bool
```

Whether *pushdown* computes on unit-converted values in Spark.

The pipeline then provides the channel's conversion factor, and


#### runs

```python
def runs() -> Mapping[str, RunBreak]
```

Run definitions beyond the built-in continuous blocks, by name.

Each maps ``(prev, cur)`` samples to whether ``cur`` starts a new run;


#### row\_columns

```python
def row_columns(ctx: SeriesContext) -> Mapping[str, Column]
```

Columns computed for every sample, in order; refer to them via ``ctx.col``.

Column names follow :func:`check_name` and only need to be unique within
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

The shipped row: one :data:`~.context.ELEMENT_TYPE` struct.

Times left out keep the row's own ``tstart`` / ``tend``; the value is the
element's.


#### step\_keep

```python
def step_keep(pushdown: Pushdown, row: Sample, ctx: StepContext) -> Column
```

Whether the step of *pushdown* keeps a derived *row* of its source.

**Arguments**:

- `pushdown` (`Pushdown`): A pushdown with a ``ROW`` phase on a source.
- `row` (`Sample`): The row's times and value as double.  The value is as the producer emits
it, before the alias conversion, which :meth:`StepContext.converted`
applies.
- `ctx` (`StepContext`): The conversion factor of the row's channel.

#### step\_row

```python
def step_row(pushdown: Pushdown, row: Sample, ctx: StepContext) -> Column
```

The row the step of *pushdown* makes of a kept *row* of its source.

Parameters are those of :meth:`step_keep`.

**Returns**:

`Column`: One :data:`~.context.ELEMENT_TYPE` struct built with
:meth:`StepContext.element`.  Times left out keep the row's own; the value
is the element's.

#### emit

```python
def emit(ctx: SeriesContext) -> Column
```

The derived rows of a kept sample.

**Returns**:

`Column`: An array of :data:`~.context.ELEMENT_TYPE` structs built with
:meth:`SeriesContext.element`; empty or null emits nothing.  Times
left out keep the sample's own ``tstart`` / ``tend``.

