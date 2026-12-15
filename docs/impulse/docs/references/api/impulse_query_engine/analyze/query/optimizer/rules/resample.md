---
sidebar_label: resample
title: impulse_query_engine.analyze.query.optimizer.rules.resample
---

Pushdown rule computing ``SampleSeries.resample`` natively in Spark.

## ResamplePushdownRule

```python
class ResamplePushdownRule(PushdownRule)
```

Pushes ``channel.resample(sample_rate)`` on a physical channel down to Spark.

Reproduces `SampleSeries.resample`: per continuous block of samples, a
regular grid starting at the block's first ``tstart`` (built like
``numpy.arange``), each grid point holding the value of the last sample that
starts at or before it.  Meant for downsampling: a rate finer than the native
sample spacing yields more rows than the raw channel.

Each sample is assigned the bucket ``c`` of the first grid point at or after its
``tstart``.  The last sample of a bucket holds the value of grid points
``c, c + 1, …`` up to the next sample's bucket, so only those samples are kept
and every row carries just the grid points it covers.  Values are looked up
within a block; this matches the pandas evaluation unless intervals overlap.

Grid points are computed as ``t_min + k * delta`` in IEEE double arithmetic.
numpy builds that fuse this into a multiply-add can differ by one ulp for
fractional grids (e.g. seconds-as-double with a rate of ``0.1``); integral
grids are exact.

The derived rows are the resampled samples.  A bare resample selection has no
native ``solve()`` value: ``solve()`` returns a series as a serialized
``SampleSeries``, which only the UDF produces.  Calculated channels that are a
resample are emitted from Spark.

## \_Grid

```python
class _Grid()
```

The numpy.arange grid of the sample's block.

``numpy.arange(t_min, t_max + rate, rate)`` has length
``ceil(((t_max + rate) - t_min) / rate)`` and is filled as ``t_min``,
``t_min + rate``, then ``t_min + k * ((t_min + rate) - t_min)``.  The rate, the
second point and the step are rule columns (`columns`), computed once per
sample: inlined into every grid point, they would make the generated code too large
to be JIT-compiled.

#### columns

```python
def columns(ctx: SeriesContext) -> dict[str, Column]
```

The rule columns of the grid: the rate, the second grid point and the step.

#### first\_index

```python
def first_index(name: str, x: Column, strict: Column,
                active: Column) -> dict[str, Column]
```

Columns ending in *name*: the smallest ``k >= 0`` with ``point(k) >= x`` (``> x`` if *strict*).

Estimated from ``(x - t_min) / delta`` and corrected by one step against the
exact grid points; a result that still is not exact raises instead of
misplacing a sample.  Only evaluated where *active*.

