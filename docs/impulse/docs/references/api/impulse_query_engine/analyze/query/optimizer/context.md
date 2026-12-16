---
sidebar_label: context
title: impulse_query_engine.analyze.query.optimizer.context
---

What a pushdown rule sees of the samples it computes on.

A rule never handles DataFrames.  The pipeline (`.pipeline`) evaluates the
rule's hooks with a `SeriesContext`, whose properties are Spark columns
describing the current sample of one of the rule's series: its times and value,
its neighbours, the run (e.g. continuous block) it belongs to, and facts about
the whole series.  Columns returned by a hook become part of the shared pass
over the channel data.

#### ELEMENT\_TYPE

Element type of the arrays returned by `PushdownRule.emit`.

#### BLOCK

Name of the built-in run of continuous samples.

#### nan\_to\_null

```python
def nan_to_null(col: Column) -> Column
```

*col* with NaN as null, as ``numpy.nanmin`` / ``nanmax`` skip it and Arrow encodes it.

#### converted

```python
def converted(value: Column, factor: Column, applies: Column) -> Column
```

*value* times the unit-conversion *factor* where *applies*, as the UDF's cache converts.

Like ``TimeSeriesCache.to_sample_series``: a null or NaN factor leaves the value as it is.

#### element

```python
def element(tstart: Column | None = None,
            tend: Column | None = None,
            value: Column | None = None) -> Column
```

One emitted row; ``tstart`` / ``tend`` left out keep the row's own times.

#### active\_name

```python
def active_name(rule: PushdownRule, finishing: bool = False) -> str
```

Pipeline column holding whether a row belongs to one of *rule*'s variants.

The pipeline computes it once per pass (`SeriesContext.active_value`), so the
many hook columns guarded by it stay small.

#### run\_col

```python
def run_col(run: str, name: str) -> str
```

Name of the pipeline column *name* of the run *run*.

## Sample

```python
class Sample()
```

One sample as columns: ``tstart`` and ``tend`` as double, and its value as double.

#### RunBreak

A run definition: whether the sample *cur* starts a new run after *prev*.  It
is called with ``prev`` columns that are null before the series' first
sample; a null result counts as a break.

## Run

```python
class Run()
```

Where the current sample sits in its run, a maximal stretch without a break.

**Attributes**:

- `starts` (`Column`): The sample starts its run.
- `id` (`Column`): Number of the run within the series, from 1.
- `start` (`Column`): ``tstart`` of the run's first sample.
- `next_starts` (`Column`): The next sample starts a new run; null for the series' last sample.
- `is_last` (`Column`): The run is the last of its series.

#### block\_break

```python
def block_break(prev: Sample, cur: Sample) -> Column
```

Continuous blocks: a sample continues its block when it starts where the previous ended.

## SeriesContext

```python
class SeriesContext()
```

Columns a rule's hooks build on, for the current sample of one of its series.

Every series is one channel's samples of one variant, ordered by
``(tstart, tend, value)``; all variants of a channel have the same samples.
Rules running in series order (``ordered``) see neighbours, runs and series
facts; per-sample rules see only the sample.  Chunk by chunk (``chunk_local``),
the "samples" are the rows another pushdown emitted for the variant, and only
the chunk's own rows are visible.

**Arguments**:

- `rule` (`PushdownRule`): The rule the hooks belong to.
- `variants` (`Mapping[int, Pushdown]`): The rule's variants in this solve.
- `key` (`Sequence[str]`): Columns identifying a series.
- `order` (`Sequence[str]`): The channel-data ``tstart``, ``tend`` and value columns: the series order.
- `ordered` (`bool`): Whether the pipeline runs the rule in series order.
- `runs` (`Mapping[str, str]`): The rule's run names to pipeline run names.
- `kept` (`bool`): Whether the hook runs on the kept samples (``kept_columns``, ``emit``).
- `has_factor` (`bool`): Whether the rows carry the channel's conversion factor (`FACTOR_COL`).
- `chunk_local` (`bool`): Whether the hooks run chunk by chunk on another pushdown's rows (the
  ``CHUNK`` phase, `Phase`): the in-chunk services
  only, with `prev` and `next` null at the chunk's edges.

#### kept\_stage

```python
def kept_stage() -> SeriesContext
```

This context, for the hooks that run on the kept samples.

#### active

```python
def active() -> Column
```

The sample belongs to one of the rule's variants.

A column the pipeline computes once per pass from `active_value`.

#### active\_value

```python
def active_value() -> Column
```

What `active` holds: the row's variant is one of the rule's.

#### name

```python
def name(column: str) -> str
```

Pipeline name of the rule's column *column*.

#### col

```python
def col(column: str) -> Column
```

The rule's column *column*, defined by an earlier hook entry.

#### param

```python
def param(name: str) -> Column
```

The pushdown parameter *name* of the sample's variant.

#### per\_variant

```python
def per_variant(column: Callable[[Pushdown], Column]) -> Column
```

``column(pushdown)`` for the sample's variant: a CASE over the rule's templates.

*column* is called once per template, with the data parameters that differ among
its variants, theirs or their sources', as columns
(`data_params`).

#### tstart

```python
def tstart() -> Column
```

The sample's ``tstart`` as double.

#### tend

```python
def tend() -> Column
```

The sample's ``tend`` as double.

#### value

```python
def value() -> Column
```

The sample's value as double.

#### converted\_value

```python
def converted_value() -> Column
```

The sample's value as the UDF's cache loads it for the variant's selector.

Multiplied by the channel's conversion factor for variants whose pushdown
converts (`converts`), unless the factor is null or
NaN; otherwise `value`.

#### sample

```python
def sample() -> Sample
```

The current sample.

#### prev

```python
def prev() -> Sample
```

The previous sample of the series; null columns for its first sample.

Chunk by chunk (``chunk_local``), the previous sample of the chunk.

#### next

```python
def next() -> Sample
```

The next sample of the series; null columns for its last sample.

Chunk by chunk (``chunk_local``), the next sample of the chunk.

#### n

```python
def n() -> Column
```

Number of samples in the series.

#### last

```python
def last() -> Sample
```

The series' last sample.

#### first\_in\_chunk

```python
def first_in_chunk() -> Column
```

The sample is the first of its chunk.

#### in\_chunk

```python
def in_chunk() -> WindowSpec
```

Window over the sample's chunk in series order, for local neighbour access.

Chunks are consecutive slices of a channel, the same for all its series.  In
the ordered pass, use `prev`, `next` and runs for anything that
must see across chunk boundaries; chunk by chunk (``chunk_local``), nothing
crosses them: ``prev`` and ``next`` are null at the chunk's edges and runs are
not available.

#### block

```python
def block() -> Run
```

The continuous block the sample belongs to (gaps end blocks).

#### run

```python
def run(name: str) -> Run
```

The sample's run of the rule's run definition *name* (see `PushdownRule.runs`).

#### block\_end

```python
def block_end() -> Column
```

``nanmax`` of the ``tend`` values of the sample's block (kept samples only).

## StepContext

```python
class StepContext()
```

What a rule's row-local step sees besides its row.

The step is `step_keep` and
`step_row`.

**Arguments**:

- `converts` (`bool`): Whether the step's link converts (`converts`) and the
  rows carry the channel's conversion factor (`FACTOR_COL`).

#### converted

```python
def converted(value: Column) -> Column
```

*value* (a derived row's) as the UDF's cache converts the channel's values.

Multiplied by the channel's conversion factor where the step's link converts,
unless the factor is null or NaN; otherwise *value* unchanged.

## RowsContext

```python
class RowsContext()
```

Columns a rule's finishing hooks build on, for one derived row of one of its series.

The finishing pass (`finish_rows`) sees all derived rows of a
series (one channel's rows of one variant in a container), ordered like the
UDF's cache orders them: by ``tstart``, then ``tend``, NaN and null last.  Above
its first level, the rows are those the level below shipped, in the same order.

**Arguments**:

- `rule` (`PushdownRule`): The rule the hooks belong to.
- `variants` (`Mapping[int, Pushdown]`): The links the rule computes at this level of the finishing pass, by variant id.
- `series` (`WindowSpec`): Window over the row's series in order.

#### active

```python
def active() -> Column
```

The row belongs to one of the rule's variants.

A column the finishing pass computes once from `active_value`.

#### active\_value

```python
def active_value() -> Column
```

What `active` holds: the row's variant is one of the rule's.

#### name

```python
def name(column: str) -> str
```

Pipeline name of the rule's finishing column *column*.

#### col

```python
def col(column: str) -> Column
```

The rule's finishing column *column*, defined by an earlier hook entry.

#### param

```python
def param(name: str) -> Column
```

The pushdown parameter *name* of the row's variant.

#### per\_variant

```python
def per_variant(column: Callable[[Pushdown], Column]) -> Column
```

``column(pushdown)`` for the row's variant: a CASE over the rule's templates.

*column* is called once per template, with the data parameters that differ among
its variants, theirs or their sources', as columns
(`data_params`).

#### tstart

```python
def tstart() -> Column
```

The row's ``tstart`` as double.

#### tend

```python
def tend() -> Column
```

The row's ``tend`` as double.

#### value

```python
def value() -> Column
```

The row's value as double.

#### prev

```python
def prev() -> Sample
```

The previous row of the series; null columns for its first row.

#### next

```python
def next() -> Sample
```

The next row of the series; null columns for its last row.

#### is\_first

```python
def is_first() -> Column
```

The row is the first of its series.

#### is\_last

```python
def is_last() -> Column
```

The row is the last of its series.

#### running

```python
def running() -> WindowSpec
```

Window from the series' first row up to the current row.

#### series

```python
def series() -> WindowSpec
```

Window over the row's series in order, for ``lag`` / ``lead``.

