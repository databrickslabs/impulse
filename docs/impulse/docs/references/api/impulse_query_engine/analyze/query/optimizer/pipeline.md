---
sidebar_label: pipeline
title: impulse_query_engine.analyze.query.optimizer.pipeline
---

Spark execution of a pushdown plan: one shared pass for all rules.

`apply_pushdowns` turns the channel data of a solve into the rows the
solver ships: raw rows where still needed, plus every rule's derived rows, each
tagged with its variant.  Rules contribute columns only (see
`PushdownRule`), so the number of reads of the channel data
does not grow with the number of rules:

* **Ordered rules** (`SeriesPipeline`) read the channel data once in full
  and once narrowly (channel boundaries, aggregated before their shuffle).  Each
  sample is shuffled once, by channel and chunk, however many variants its
  channel ships, and processed per chunk in parallel.
* **Raw rows and per-sample rules** share one more read, only when present.
* **Sync trees** (`.sync`), e.g. ``eng_spd.where(veh_spd > 0)``, run in a pass of
  their own (`.sync_pass`), only when present: the channels feeding them are read
  in full and narrowly, and their samples shuffled once by (container, group, chunk).

The ordered pass, per channel (its samples ordered by ``(tstart, tend, value)``):

1. Channel boundaries give each sample its chunk: equal time slices holding
   about ``chunk_rows`` / k samples on average for a channel with k producers.
2. A window per chunk derives each sample's neighbours and run breaks.
3. One summary row per chunk, scanned in chunk order, carries what crosses chunk
   boundaries: neighbours at chunk edges, run numbers and starts, the channel's
   sample count and last sample, and block ends.
4. The samples fan out into one row per producer (`ProducerGroup`):
   a series, one channel's samples for one producer.  Variants with the same
   producer (e.g. two comparisons of one resample) share the copy.  Stages 1 to 3
   are the same for every producer of a channel, so they run once; a chunk again
   holds about ``chunk_rows`` rows.
5. Rules add per-sample columns (``row_columns``) and select samples (``keep``).
6. Kept samples get their block end; rules add ``kept_columns``.
7. Rules ``emit`` the derived rows; the row-local steps of chained variants
   (`chain`) filter and map them, row by row.  Each
   variant of the producer that the sample's channel ships gets its rows, tagged
   with its variant id.
8. A chain's last link with a ``CHUNK`` phase (`Phase`) runs its
   hooks once more, on the stepped rows of each chunk (one more sort, no shuffle).

The pass computes a chain up to its first link with a ``CONTAINER`` phase
(`pass_chain`); that link and the links above it run in the
finishing pass (`finish_rows`), after the container repartition.

Windows never span more than a chunk of samples (or the chunk summaries of a
channel), so the memory per task is bounded by the chunk size.  The window of
step 8 spans the rows a chunk's samples emit for one variant, so its bound grows
with what the producer emits per sample (e.g. an upsampling resample).

Keeping one full read for the chunk pass and its summaries relies on both
seeing the same plan below the shuffle:

* The same projected rows: the raw sample columns and a chunk id that cannot be
  null.  Windows over the samples read raw columns only; a derived window input
  is computed before the shuffle, and each consumer would keep only the inputs
  it uses.
* The same runtime filters: the full read is joined with *variants* like the
  narrow read, so both copies are pruned alike, and the summaries are joined on
  keys the planner cannot trace to the scan, so no filter on the chunk pass is
  built from its own summaries.
* The value as the last sort key, and summaries that depend on the chunk window.

#### CHUNK\_ROWS

Default ``chunk_rows``: average rows per chunk of a channel, a sample counted once per producer.

#### apply\_pushdowns

```python
def apply_pushdowns(rows: DataFrame,
                    variants: DataFrame,
                    plan: PushdownPlan,
                    config,
                    include_raw: bool = True,
                    chunk_rows: int = CHUNK_ROWS) -> DataFrame
```

The rows a solve ships: raw rows (when *include_raw*) and all derived rows.

**Arguments**:

- `rows` (`pyspark.sql.DataFrame`): Channel data ``(container_id, channel_id, tstart, tend, value)``, one row
  per sample.
- `variants` (`pyspark.sql.DataFrame`): ``(container_id, channel_id, VARIANTS_COL)``: the variant ids each matched
  channel ships, one row per channel, as `PushdownPlan.variants_frame` builds it.
  Channels without a row are dropped.  An optional `FACTOR_COL` holds the
  channel's unit-conversion factor, for links that convert
  (`converts`).  If the plan has sync trees
  (`PushdownPlan.sync_layout`), `FEEDS_COL` holds what each
  channel feeds (`channel_feeds`).
- `plan` (`PushdownPlan`): The solve's pushdown plan.
- `config` (`SolverConfig`): Provides the internal column names.
- `include_raw` (`bool`): Whether to keep the raw rows (variant 0).
- `chunk_rows` (`int`): Average number of rows per chunk of a channel in the ordered pass, counting a
  sample once per producer (`ProducerGroup`), and of a group in the
  sync pass, counting a sample once per leaf it feeds.

**Returns**:

`pyspark.sql.DataFrame`: Rows with the columns of *rows* plus `VARIANT_COL`, typed like *rows*
except a numeric value column (`VALUE_TYPES`), which is double:
derived values are computed as double, like ``SampleSeries`` values.  Every
channel shipping a variant that may emit nothing
(`may_emit_nothing`) also ships one row of
`PRESENCE_VARIANT`.  Variants with a ``CONTAINER`` phase still need
`finish_rows`.

**Raises**:

- `ValueError`: If the pipeline cannot compute a variant's chain (`computes`,
  `computes`), or the plan has sync trees and *variants* no
  `FEEDS_COL`.

#### runs

```python
def runs(links: Sequence[LinkContract]) -> bool
```

Whether the pipeline runs the phases of a chain's *links*, producer first, in this order.

**Raises**:

- `ValueError`: If a per-sample producer finishes or may emit nothing: presence rows and the
  finishing pass need an ordered producer.

#### computes

```python
def computes(chain: Sequence[Pushdown]) -> bool
```

Whether the pipeline computes *chain*, producer first, by its links' contracts.

Each link reads the shape the one below it emits, the links below a ``CHUNK`` phase
or below a further finishing link keep the series order
(`order_kept`), the pipeline runs the links' phases in this order
(`runs`, which raises for a per-sample producer that finishes or may emit
nothing), and no link of the finishing pass converts: its rows carry no conversion
factor.

## SeriesPipeline

```python
class SeriesPipeline()
```

The ordered pass shared by all rules that need their series in order.

Chunking and everything that crosses chunk edges runs once per channel; its
samples fan out into one series per producer only for the rules' hooks.  The
shuffle therefore carries each sample once, while a task after it processes
about k rows per shuffled sample of a channel with k producers (chunks are k
times smaller to keep the rows per chunk at *chunk_rows*).  Variants with the
same producer share its series; each gets its rows when they are emitted.

Rule runs are computed for every channel of the pass; a rule only reads its
own runs, on its own series.

**Arguments**:

- `groups` (`Sequence of ProducerGroup`): The producers of the pass with their variants in this solve
  (`producer_groups`).
- `config` (`SolverConfig`): Provides the internal column names.
- `chunk_rows` (`int`): Average number of rows per chunk of a channel, counting a sample once per producer.

#### run

```python
def run(rows: DataFrame, variants: DataFrame) -> DataFrame
```

Replace the samples of the groups' variants with their derived rows.

*rows* holds the channel data, one row per sample; *variants* the variant
ids of each channel (see `apply_pushdowns`).  Only channels shipping a
variant of the groups are processed.

#### chunk\_stage

```python
def chunk_stage(df: DataFrame, staged: Mapping[int, Pushdown],
                key: Sequence[str], order: Sequence[str], schema: T.StructType,
                has_factor: bool) -> DataFrame
```

The rows of the *staged* variants after their last link's hooks, run chunk by chunk.

*staged* maps variant ids to that link.  *df* holds the emitted rows with their chunk
(`CHUNK`); rows of other variants and presence rows pass unchanged.
The hooks see the rows of a series' chunk (*key* and the chunk) in series order
(*order*), as they see samples (the ``CHUNK`` phase).  With *key* and the chunk a
superset of the rows' partitioning, it adds a sort, no shuffle.  Returns the columns
of *schema*.

## FinishLevel

```python
class FinishLevel()
```

One level of the finishing pass.

**Attributes**:

- `links` (`Mapping[int, Pushdown]`): By variant id, the link whose ``CONTAINER`` hooks run at this level.
- `steps` (`Mapping[int, tuple of Pushdown]`): By variant id, the links whose row-local steps then run on the finished rows, in
  order.

#### finish\_levels

```python
def finish_levels(plan: PushdownPlan) -> list[FinishLevel]
```

The levels of the plan's finishing pass, from the first.

A variant that finishes runs the ``CONTAINER`` hooks of its pass head
(`pass_head`) at the first level.  Above it, a link's
``ROW`` phase is a step on the finished rows of the current level and its
``CONTAINER`` phase runs at the next level.

#### series\_order

```python
def series_order(config) -> list[Column]
```

Sort keys of a channel's rows as the UDF's cache orders them.

By ``tstart``, then ``tend``, NaN and null last and equal to each other, as
``numpy.lexsort`` orders float64 arrays.

#### finish\_rows

```python
def finish_rows(df: DataFrame, plan: PushdownPlan, config) -> DataFrame
```

Apply the finishing pass of the plan's rules to the shipped rows *df*.

Each finishing rule sees all derived rows of each of its series (one channel's
rows of one variant in a container) in order (`series_order`), through a
`RowsContext`, and decides which rows are shipped and what
they hold.  Rows of other variants pass unchanged; all columns of *df* are kept.

The pass runs in levels (`finish_levels`): links above a chain's first link
with a ``CONTAINER`` phase see the rows the level below shipped, and row-local steps
run on a level's finished rows.

The window is partitioned by container, channel and variant: called on rows
already partitioned by container, it adds one sort, no shuffle, and leaves the
rows sorted by container, channel and variant.  Every level reuses its sort keys:
a link with a finishing link above it keeps the series order
(`order_kept`), so the keys order the rows of every level.

**Arguments**:

- `df` (`pyspark.sql.DataFrame`): Shipped rows with `VARIANT_COL` (see `apply_pushdowns`), possibly
  with further columns.
- `plan` (`PushdownPlan`): The solve's pushdown plan.
- `config` (`SolverConfig`): Provides the internal column names.

**Returns**:

`pyspark.sql.DataFrame`: *df* with the finishing rules' rows replaced by their finished rows.

