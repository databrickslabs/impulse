# pylint: disable=missing-function-docstring
"""The pushdown pipeline's services match a straightforward per-series reference.

Probe rules emit one service column per sample; the series are cut into chunks of
a few samples, so every service has to carry information across chunk boundaries.
"""

import contextlib
import functools
import io
import operator
import re

import numpy as np
import numpy.testing as nptest
import pyspark.sql.functions as F
import pyspark.sql.types as T
import pytest

from impulse_query_engine.analyze.metadata.tag_expression import TagSelector
from impulse_query_engine.analyze.metadata.time_series_expression import TimeSeriesSelector
from impulse_query_engine.analyze.query.optimizer import (
    CHUNK_ROWS,
    FACTOR_COL,
    PRESENCE_VARIANT,
    VARIANT_COL,
    VARIANTS_COL,
    Classifier,
    ConditionPushdownRule,
    MapPushdownRule,
    Pushdown,
    ResamplePushdownRule,
    SeriesPipeline,
    apply_pushdowns,
    default_rules,
    finish_rows,
    producer_groups,
)
from impulse_query_engine.model.series.sample_series import SampleSeries
from tests.conftest import spark
from tests.impulse_query_engine.unit.analyze.query.optimizer.sync_parity import ship
from tests.impulse_query_engine.unit.analyze.query.optimizer.pipeline_helpers import (
    CONFIG,
    DiffRule,
    OffsetRule,
    ProbeRule,
    channel_rows,
    plan_for,
    random_series,
    run,
    top_level_items,
)

_X = TimeSeriesSelector(TagSelector("channel_name") == "x")


def _same_value(prev, cur) -> bool:
    # Spark compares NaN as equal to NaN.
    return prev == cur or (np.isnan(prev) and np.isnan(cur))


def _value_change(prev, cur):
    return prev.value.isNull() | (prev.value != cur.value)


def _runs(breaks: list[bool], tstarts: list) -> dict[str, list]:
    ids = np.cumsum(breaks).tolist()
    starts, start = [], None
    for brk, ts in zip(breaks, tstarts, strict=True):
        start = ts if brk else start
        starts.append(start)
    return {
        "starts": [float(b) for b in breaks],
        "id": ids,
        "start": starts,
        "next_starts": [float(b) for b in breaks[1:]] + [None],
        "is_last": [float(i == ids[-1]) for i in ids],
    }


def _reference(tstarts, tends, values) -> dict[str, list]:
    """Every probed service for one series, computed sample by sample."""
    n = len(tstarts)
    block_breaks = [i == 0 or tstarts[i] - tends[i - 1] != 0 for i in range(n)]
    level_breaks = [i == 0 or not _same_value(values[i - 1], values[i]) for i in range(n)]
    block = _runs(block_breaks, tstarts)
    block_end = []
    for i in range(n):
        members = [tends[j] for j in range(n) if block["id"][j] == block["id"][i]]
        finite = [t for t in members if not np.isnan(t)]
        block_end.append(max(finite) if finite else None)
    return {
        "prev_tstart": [None, *tstarts[:-1]],
        "prev_tend": [None, *tends[:-1]],
        "prev_value": [None, *values[:-1]],
        "next_tstart": [*tstarts[1:], None],
        "next_value": [*values[1:], None],
        "n": [n] * n,
        "last_tstart": [tstarts[-1]] * n,
        "last_tend": [tends[-1]] * n,
        **{f"block_{name}": column for name, column in block.items()},
        "block_end": block_end,
        **{f"level_{name}": column for name, column in _runs(level_breaks, tstarts).items()},
    }


_PROBES = {
    "prev_tstart": lambda ctx: ctx.prev.tstart,
    "prev_tend": lambda ctx: ctx.prev.tend,
    "prev_value": lambda ctx: ctx.prev.value,
    "next_tstart": lambda ctx: ctx.next.tstart,
    "next_value": lambda ctx: ctx.next.value,
    "n": lambda ctx: ctx.n,
    "last_tstart": lambda ctx: ctx.last.tstart,
    "last_tend": lambda ctx: ctx.last.tend,
    "block_starts": lambda ctx: ctx.block.starts,
    "block_id": lambda ctx: ctx.block.id,
    "block_start": lambda ctx: ctx.block.start,
    "block_next_starts": lambda ctx: ctx.block.next_starts,
    "block_is_last": lambda ctx: ctx.block.is_last,
    "block_end": lambda ctx: ctx.block_end,
    "level_starts": lambda ctx: ctx.run("level").starts,
    "level_id": lambda ctx: ctx.run("level").id,
    "level_start": lambda ctx: ctx.run("level").start,
    "level_next_starts": lambda ctx: ctx.run("level").next_starts,
    "level_is_last": lambda ctx: ctx.run("level").is_last,
}


def _probe_pushdowns() -> dict[int, Pushdown]:
    probes = {}
    for vid, (name, probe) in enumerate(_PROBES.items(), start=1):
        runs = {"level": _value_change} if name.startswith("level_") else None
        probes[vid] = ProbeRule(f"probe_{name}", probe, runs).pushdown(_X)
    return probes


def _as_float(column: list) -> np.ndarray:
    return np.array([np.nan if v is None else float(v) for v in column])


@pytest.mark.parametrize(
    ("time_type", "nan_tend"), [(T.LongType(), False), (T.DoubleType(), True)]
)
@pytest.mark.parametrize("chunk_size", [1, 2, 3, 7, None])
def test_services_across_chunk_boundaries(spark, chunk_size, time_type, nan_tend):
    rng = np.random.default_rng(17)
    pushdowns = _probe_pushdowns()
    series, expected = {}, {}
    for cid, n in enumerate([1, 2, 5, 40, 90]):
        samples = random_series(rng, n, nan_tend=nan_tend)
        reference = _reference(*samples)
        for vid, pushdown in pushdowns.items():
            series[(cid, 1, vid)] = samples
            expected[(cid, 1, vid)] = (
                samples,
                reference[pushdown.rule.name.removeprefix("probe_")],
            )
    actual = run(spark, series, pushdowns, time_type=time_type, chunk_size=chunk_size)
    assert actual.keys() == expected.keys()
    for key, ((tstarts, tends, _), column) in expected.items():
        name = pushdowns[key[2]].rule.name
        nptest.assert_array_equal(actual[key].tstarts, tstarts, err_msg=name)
        nptest.assert_array_equal(actual[key].tends, tends, err_msg=name)
        nptest.assert_array_equal(actual[key].values, _as_float(column), err_msg=name)


def test_diff_matches_sample_series(spark):
    rng = np.random.default_rng(23)
    series, expected = {}, {}
    for cid, n in enumerate([1, 2, 30, 70]):
        samples = random_series(rng, n)
        series[(cid, 1, 1)] = samples
        expected[(cid, 1, 1)] = SampleSeries(*samples).diff()
    pushdowns = {1: Classifier([DiffRule()])(_X.diff())}
    for chunk_size in (1, 3, None):
        actual = run(spark, series, pushdowns, chunk_size=chunk_size)
        for key, exp in expected.items():
            nptest.assert_array_equal(actual[key].tstarts, exp.tstarts)
            nptest.assert_array_equal(actual[key].tends, exp.tends)
            nptest.assert_array_equal(actual[key].values, exp.values)


_OFFSET = OffsetRule()


def _offset(value: float) -> Pushdown:
    return Pushdown(rule=_OFFSET, selector=_X, params=(("offset", value),), consumed=(_X,))


def test_per_sample_rules_share_the_row_branch_with_raw_rows(spark):
    samples = ([0, 1, 5], [1, 2, 6], [1.0, 2.0, 4.0])
    series = {(1, 1, 0): samples, (1, 1, 1): samples, (1, 1, 2): samples, (2, 1, 3): samples}
    pushdowns = {1: _offset(10.0), 2: _offset(0.5), 3: Classifier([DiffRule()])(_X.diff())}
    actual = run(spark, series, pushdowns, chunk_size=2)
    nptest.assert_array_equal(actual[(1, 1, 0)].values, [1.0, 2.0, 4.0])
    nptest.assert_array_equal(actual[(1, 1, 1)].values, [11.0, 12.0, 14.0])
    nptest.assert_array_equal(actual[(1, 1, 2)].values, [1.5, 2.5, 4.5])
    nptest.assert_array_equal(actual[(2, 1, 3)].values, [0.0, 1.0, 0.0])
    nptest.assert_array_equal(actual[(1, 1, 1)].tstarts, [0, 1, 5])


def test_per_sample_rules_skip_the_series_scan(spark):
    df, variants = channel_rows(spark, {(1, 1, 1): ([0, 1], [1, 2], [1.0, 2.0])})
    result = apply_pushdowns(df, variants, plan_for({1: _offset(1.0)}), CONFIG, include_raw=False)
    plan = result._jdf.queryExecution().optimizedPlan().toString()
    assert "_pd_chunk" not in plan
    assert "Window" not in plan
    assert "Aggregate" not in plan


def test_raw_rows_only_when_asked(spark):
    samples = ([0, 1], [1, 2], [1.0, 2.0])
    series = {(1, 1, 0): samples, (1, 1, 1): samples}
    pushdowns = {1: Classifier([DiffRule()])(_X.diff())}
    assert set(run(spark, series, pushdowns)) == {(1, 1, 0), (1, 1, 1)}
    assert set(run(spark, series, pushdowns, include_raw=False)) == {(1, 1, 1)}


def test_ordered_services_are_refused_to_per_sample_rules(spark):
    class _Neighbourly(OffsetRule):
        name = "neighbourly"

        def emit(self, ctx):
            return F.array(ctx.element(value=ctx.prev.value))

    df, variants = channel_rows(spark, {(1, 1, 1): ([0], [1], [1.0])})
    pushdown = Pushdown(rule=_Neighbourly(), selector=_X, params=(), consumed=(_X,))
    with pytest.raises(TypeError, match="needs an ordered rule"):
        apply_pushdowns(df, variants, plan_for({1: pushdown}), CONFIG)


def test_block_end_is_only_available_to_kept_samples(spark):
    rule = ProbeRule("early_block_end", lambda ctx: ctx.value)
    rule.row_columns = lambda ctx: {"end": ctx.block_end}
    df, variants = channel_rows(spark, {(1, 1, 1): ([0], [1], [1.0])})
    with pytest.raises(TypeError, match="kept samples"):
        apply_pushdowns(df, variants, plan_for({1: rule.pushdown(_X)}), CONFIG)


def test_one_shuffle_of_the_samples(spark):
    rng = np.random.default_rng(3)
    series = {(cid, 1, 1): random_series(rng, 30) for cid in range(3)}
    df, variants = channel_rows(spark, series)
    plan = plan_for({1: Classifier([DiffRule()])(_X.diff())})
    result = apply_pushdowns(df, variants, plan, CONFIG, include_raw=False)
    result.collect()
    final = _final_plan(result)
    exchanges = _shuffles(final)
    key = "container_id, channel_id"
    samples = [e for e in exchanges if "_pd_chunk" in e]
    assert len(samples) == 1 and samples[0].startswith(f"hashpartitioning({key}, _pd_chunk")
    # The others are the per-channel boundaries and chunk summaries.
    assert all(e.startswith(f"hashpartitioning({key}") for e in exchanges)
    # One full read, shared by the chunk pass and its summaries, and the boundaries.
    assert len(_channel_data_scans(final)) == 2


def test_chunks_scale_with_the_variants_of_a_channel(spark):
    # Both variants of channel (1, 1) fan out per chunk, so it gets twice as many chunks
    # to keep the rows per chunk; each of its samples enters the chunk shuffle once.
    samples = (list(range(12)), list(range(1, 13)), [1.0] * 12)
    df, variants = channel_rows(
        spark, {(1, 1, 1): samples, (1, 1, 2): samples, (2, 1, 1): samples}
    )
    diff, probe = DiffRule(), ProbeRule("probe_value", lambda ctx: ctx.value)
    groups = producer_groups({1: Classifier([diff])(_X.diff()), 2: probe.pushdown(_X)})
    chunks = SeriesPipeline(groups, CONFIG, chunk_rows=4)._chunked(df, variants)
    per_channel = chunks.groupBy("container_id", "channel_id").agg(
        F.countDistinct("_pd_chunk").alias("chunks"), F.count(F.lit(1)).alias("samples")
    )
    counts = {(r[0], r[1]): (r["chunks"], r["samples"]) for r in per_channel.collect()}
    assert counts == {(1, 1): (6, 12), (2, 1): (3, 12)}


def _limits_on_resamples():
    """Variants 1 to 3 on one resample (itself, an upper and a lower limit), 4 on another."""
    classify = Classifier([ResamplePushdownRule(), ConditionPushdownRule()])
    return {
        1: classify(_X.resample(2)),
        2: classify(_X.resample(2) > 1),
        3: classify(_X.resample(2) <= 1),
        4: classify(_X.resample(3) > 1),
    }


def test_chunks_scale_with_the_producers_of_a_channel(spark):
    # The variants on one resample share one copy of the samples, so channel (1, 1) is
    # chunked like a channel with one variant; channel (2, 1) has two producers.
    samples = (list(range(12)), list(range(1, 13)), [1.0] * 12)
    shipping = {(1, 1): (1, 2, 3), (2, 1): (1, 4), (3, 1): (2,)}
    df, variants = channel_rows(
        spark, {(*channel, vid): samples for channel, vids in shipping.items() for vid in vids}
    )
    groups = producer_groups(_limits_on_resamples())
    assert [(g.id, sorted(g.variants)) for g in groups] == [(1, [1, 2, 3]), (4, [4])]
    chunks = SeriesPipeline(groups, CONFIG, chunk_rows=4)._chunked(df, variants)
    per_channel = chunks.groupBy("container_id", "channel_id").agg(
        F.countDistinct("_pd_chunk").alias("chunks"), F.count(F.lit(1)).alias("samples")
    )
    counts = {(r[0], r[1]): (r["chunks"], r["samples"]) for r in per_channel.collect()}
    assert counts == {(1, 1): (3, 12), (2, 1): (6, 12), (3, 1): (3, 12)}


@pytest.mark.parametrize("chunk_rows", [None, 1, 5])
def test_variants_of_a_shared_producer_ship_what_they_ship_alone(spark, chunk_rows):
    # Each channel ships exactly its variants, with the rows the variant has when it is
    # the only one of the solve, and one presence row if it ships a comparison.
    rng = np.random.default_rng(23)
    shipping = {(1, 1): (1, 2, 3), (2, 1): (1, 4), (3, 1): (2,), (4, 1): (2, 4), (5, 1): (1,)}
    samples = {channel: random_series(rng, 40) for channel in shipping}
    pushdowns = _limits_on_resamples()

    def shipped(series, plan):
        df, variants = channel_rows(spark, series)
        rows = apply_pushdowns(
            df, variants, plan, CONFIG, include_raw=False, chunk_rows=chunk_rows or CHUNK_ROWS
        )
        out = {}
        for r in finish_rows(rows, plan, CONFIG).collect():
            key = (r["container_id"], r["channel_id"], r[VARIANT_COL])
            # As text: NaN values compare equal.
            out.setdefault(key, []).append(str((r["tstart"], r["tend"], r["value"])))
        return {key: sorted(rows) for key, rows in out.items()}

    together = shipped(
        {(*ch, vid): samples[ch] for ch, vids in shipping.items() for vid in vids},
        plan_for(pushdowns),
    )
    presence = {key[:2]: rows for key, rows in together.items() if key[2] == PRESENCE_VARIANT}
    # One presence row per channel shipping a comparison, on one producer or on two.
    assert {ch: len(rows) for ch, rows in presence.items()} == {
        (1, 1): 1,
        (2, 1): 1,
        (3, 1): 1,
        (4, 1): 1,
    }
    expected = {}
    for ch, vids in shipping.items():
        for vid in vids:
            alone = shipped({(*ch, vid): samples[ch]}, plan_for({vid: pushdowns[vid]}))
            expected.update({k: v for k, v in alone.items() if k[2] != PRESENCE_VARIANT})
    actual = {key: rows for key, rows in together.items() if key[2] != PRESENCE_VARIANT}
    assert expected and actual == expected


def _normalized_plan(df) -> str:
    """*df*'s optimized plan with ids, lambda variables and literal lists masked."""
    text = df._jdf.queryExecution().optimizedPlan().toString()
    for pattern, repl in (
        (r"#\d+L?", "#"),
        (r"\b(\w+?)_\d+#", r"\1#"),
        # Spark prints a short IN list as such and a long one as INSET.
        (r"IN \(([-\d,]+)\)", r"INSET \1"),
        (r"INSET [-\w., ]+", "INSET"),
        (r"\[(?:null|true|false|-?[\d.E]+)(?:,(?:null|true|false|-?[\d.E]+))*\]", "[]"),
    ):
        text = re.sub(pattern, repl, text)
    # Literal lists of lists, at any depth, e.g. the feeds and variant ids of the sync trees.
    while (masked := re.sub(r"\[\[\](?:,\[\])*\]", "[]", text)) != text:
        text = masked
    return text


#: The series a limit compares, by shape; ``maps`` are two maps per channel, no limits,
#: ``debounced`` limits debounced, merged and filtered, with thresholds per channel.
_SHAPES = {
    "channel": lambda x: x,
    "resampled": lambda x: x.resample(2),
    "mapped": lambda x: x * 1.8 + 32,
    "mapped_resampled": lambda x: x.resample(2) * 1.8 + 32,
    "maps": None,
    "debounced": None,
    "gated": None,
    "gated_mixed": None,
    "combined": None,
}
#: Sync shapes: limits of each channel gated by one channel ``g``, in one group; ``gated_mixed``
#: with gates of other thresholds, same-channel gates of maps, a debounce above and absorbed
#: limits of ``g``; ``combined`` with ``&``, ``|``, products and comparisons with ``g``.
_SYNC_SHAPES = {"gated", "gated_mixed", "combined"}
#: Sync trees of one shape whose leaves grow with the channels: a sum and an ``&`` of all
#: channels (folds of that many inputs), and trees gated by ``&`` of two channels.
_WIDE_SHAPES = {"sum", "and_chain", "shared_and"}


def _gated(spark, channels: int, shape: str):
    """The finished rows of the gated limits of *shape* on *channels* channels."""
    g = TimeSeriesSelector(TagSelector("channel_name") == "g")
    exprs = []
    for ch in range(channels):
        x = TimeSeriesSelector(TagSelector("channel_name") == f"x{ch}")
        if shape == "gated":
            exprs += [x.where(g > 1.0) > 1.0 + ch, x.where(g > 1.0) <= -1.0 - ch]
        elif shape == "combined":
            exprs += [(x > 1.0 + ch) & (g > 1.0), (x > ch) | (g > 2.0), x * g > ch, x > g]
        else:
            exprs += [
                (x.where(g > 0.5 + ch) > 1.0 + ch).debounce(0.5 + ch),
                (x * 2).where(x > ch) <= -1.0 - ch,
                g > 5.0 + ch,
            ]
    samples = ([0.0, 1.0, 2.0], [1.0, 2.0, 3.0], [0.0, 1.0, 2.0])
    data = {(1, name): samples for name in ["g", *[f"x{ch}" for ch in range(channels)]]}
    return ship(spark, data, exprs, T.DoubleType(), chunk_rows=5).finished


def _wide(spark, channels: int, shape: str):
    """The finished rows of the sync trees of *shape* (:data:`_WIDE_SHAPES`) on *channels*."""
    xs = [TimeSeriesSelector(TagSelector("channel_name") == f"x{ch}") for ch in range(channels)]
    if shape == "sum":
        total = functools.reduce(operator.add, xs)
        exprs = [total > 1.0, total * 0.5]
    elif shape == "and_chain":
        both = functools.reduce(operator.and_, [x > ch for ch, x in enumerate(xs)])
        exprs = [both, xs[0].where(both)]
    else:
        g, h = (TimeSeriesSelector(TagSelector("channel_name") == n) for n in ("g", "h"))
        exprs = [x.where((g > 1.0) & (h > 2.0)) > ch for ch, x in enumerate(xs)]
    samples = ([0.0, 1.0, 2.0], [1.0, 2.0, 3.0], [0.0, 1.0, 2.0])
    data = {(1, name): samples for name in ["g", "h", *[f"x{ch}" for ch in range(channels)]]}
    return ship(spark, data, exprs, T.DoubleType(), chunk_rows=5).finished


def _limits(spark, channels: int, shape: str):
    """The shipped rows of a high and a low limit per channel, on a series of *shape*."""
    if shape in _SYNC_SHAPES:
        return _gated(spark, channels, shape)
    if shape in _WIDE_SHAPES:
        return _wide(spark, channels, shape)
    classify = Classifier(default_rules())
    pushdowns, series = {}, {}
    for ch in range(channels):
        x = TimeSeriesSelector(TagSelector("channel_name") == f"x{ch}")
        if shape == "maps":
            exprs = (x * (1.5 + ch), (x - 1.0 - ch) / 3)
        elif shape == "debounced":
            exprs = (
                (x > 1.0 + ch).debounce(0.5 + ch).merge_intervals(2.0 + ch),
                (x <= -1.0 - ch).filter(1.0 + ch),
            )
        else:
            s = _SHAPES[shape](x)
            exprs = (s > 1.0 + ch, s <= -1.0 - ch)
        for k, expr in enumerate(exprs):
            pushdowns[2 * ch + k + 1] = classify(expr)
            series[(1, ch, 2 * ch + k + 1)] = ([0, 1, 2], [1, 2, 3], [0.0, 1.0, 2.0])
    df, variants = channel_rows(spark, series)
    plan = plan_for(pushdowns)
    return finish_rows(
        apply_pushdowns(df, variants, plan, CONFIG, include_raw=False), plan, CONFIG
    )


@pytest.mark.parametrize("shape", list(_SHAPES))
def test_expressions_do_not_grow_with_the_channels(spark, shape):
    # The pass builds its expressions per template and looks parameters up by id: only
    # literal lists grow with the channels, so the generated code does not.
    small, large = (_normalized_plan(_limits(spark, n, shape)) for n in (2, 24))
    assert small == large


#: Bytecode size of the largest method HotSpot JIT-compiles (``-XX:HugeMethodLimit``); a
#: whole-stage codegen method beyond it runs interpreted, the whole stage with it.
_JIT_LIMIT = 8000


@pytest.mark.parametrize(
    "shape, channels",
    [
        *[(shape, channels) for shape in _SHAPES for channels in (2, 24)],
        # The feeds of 200 gated selectors: a literal map.
        ("gated", 200),
        # Folds of 2 and 7 inputs, and 20 trees sharing an & of conditions.
        ("sum", 2),
        ("sum", 7),
        ("and_chain", 7),
        ("shared_and", 20),
    ],
)
def test_generated_methods_stay_below_the_jit_limit(spark, shape, channels):
    # Every stage of the pass compiles to methods the JVM JIT-compiles, for any number of
    # channels.  Sizes are read from the plan without adaptive execution, whose plan only
    # shows its stages once it has run.
    df = _limits(spark, channels, shape)
    adaptive = spark.conf.get("spark.sql.adaptive.enabled")
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    out = io.StringIO()
    try:
        with contextlib.redirect_stdout(out):
            df.explain("codegen")
    finally:
        spark.conf.set("spark.sql.adaptive.enabled", adaptive)
    sizes = [int(size) for size in re.findall(r"maxMethodCodeSize:(\d+)", out.getvalue())]
    assert sizes and max(sizes) < _JIT_LIMIT, sorted(sizes, reverse=True)[:5]


def test_samples_are_shuffled_once_per_channel(spark):
    samples = random_series(np.random.default_rng(11), 40)
    # Channel (1, 1) ships two ordered variants, channel (2, 1) its raw rows.
    series = {(1, 1, 1): samples, (1, 1, 2): samples, (2, 1, 0): samples}
    df, variants = channel_rows(spark, series)
    probe = ProbeRule("probe_value", lambda ctx: ctx.value)
    plan = plan_for({1: Classifier([DiffRule()])(_X.diff()), 2: probe.pushdown(_X)})
    result = apply_pushdowns(df, variants, plan, CONFIG)
    result.collect()
    final = _final_plan(result)
    # The variants fan out after the chunk shuffle, which no further shuffle follows.
    assert all(VARIANT_COL not in e for e in _shuffles(final))
    lines = final.splitlines()
    shuffle = next(
        i for i, line in enumerate(lines) if re.search(r"- Exchange \w+\(.*_pd_chunk", line)
    )
    assert not any("Generate" in line for line in _subtree(lines, shuffle))
    # One broadcast of the variants for the boundaries and the fan-out, one of their keys
    # for the full read, one for the raw rows.
    assert len([s for s in _scans(final) if VARIANTS_COL in s]) == 3


def test_samples_and_summaries_see_the_same_chunk_shuffle(spark):
    # The samples and their chunk summaries both read the chunk shuffle, which they share
    # only if their plans below it are equal.  Window inputs are computed before the
    # shuffle and pruned per consumer, so the shuffle carries the raw columns only; the
    # summaries are joined on guarded keys, so no runtime filter built from them can
    # reach the samples' scan.
    samples = random_series(np.random.default_rng(5), 30)
    df, variants = channel_rows(spark, {(1, 1, 1): samples})
    plan = plan_for({1: Classifier([DiffRule()])(_X.diff())})
    result = apply_pushdowns(df, variants, plan, CONFIG, include_raw=False)
    result.collect()
    lines = _final_plan(result).splitlines()
    shuffle = next(
        i for i, line in enumerate(lines) if re.search(r"- Exchange \w+\(.*_pd_chunk", line)
    )
    projection = re.search(r"Project \[(.*)\]$", lines[shuffle + 1]).group(1)
    columns = [re.sub(r"#\d+L?", "", c.split(" AS ")[-1]) for c in top_level_items(projection)]
    assert columns == ["container_id", "channel_id", "tstart", "tend", "value", "_pd_chunk"]
    optimized = re.sub(r"#\d+L?", "", result._jdf.queryExecution().optimizedPlan().toString())
    for key in ("container_id", "channel_id", "_pd_chunk"):
        guarded = f"CASE WHEN (SPARK_PARTITION_ID() >= 0) THEN {key} END AS _pd_join_{key}"
        assert guarded in optimized


def test_raw_rows_are_joined_for_raw_channels_only(spark):
    # The row branch broadcasts only the channels shipping raw rows, so the pushed
    # channel's samples are dropped at the join instead of being exploded and filtered.
    samples = random_series(np.random.default_rng(13), 20)
    series = {(1, 1, 1): samples, (1, 1, 2): samples, (2, 1, 0): samples}
    df, variants = channel_rows(spark, series)
    plan = plan_for({1: Classifier([DiffRule()])(_X.diff()), 2: _offset(1.0)})
    result = apply_pushdowns(df, variants, plan, CONFIG)
    optimized = re.sub(r"#\d+L?", "", result._jdf.queryExecution().optimizedPlan().toString())
    # Raw rows (0) and the per-sample variant (2): a lookup over ids 0 to 2.
    shipping = (
        r"size\(filter\(__impulse_variants, lambdafunction\(coalesce\(\[true,null,true\]"
        r"\[lambda \w+\], false\).*\) > 0"
    )
    assert re.search(shipping, optimized)


def _final_plan(df) -> str:
    """The final physical plan of *df*, which must have been collected."""
    return df._jdf.queryExecution().executedPlan().toString().split("== Initial Plan ==")[0]


def _shuffles(final: str) -> list[str]:
    """Partitionings of the shuffles (not broadcasts), each listed once even when reused."""
    return [re.sub(r"#\d+L?", "", e) for e in re.findall(r"(?<=- )Exchange (\w+\([^)]*\))", final)]


def _scans(final: str) -> list[str]:
    """Output columns of each in-memory scan in the plan."""
    return re.findall(r"Scan ExistingRDD\[([^\]]*)\]", final)


def _channel_data_scans(final: str) -> list[str]:
    """Scans of the channel data, not of the variants of each channel."""
    return [s for s in _scans(final) if VARIANTS_COL not in s]


def _subtree(lines: list[str], i: int) -> list[str]:
    """The plan lines below the node on line *i*."""

    def depth(line: str) -> int:
        return len(line) - len(line.lstrip(" :+-"))

    below = []
    for line in lines[i + 1 :]:
        if depth(line) <= depth(lines[i]):
            break
        below.append(line)
    return below


def _values_by_tend(df) -> dict:
    return {row["tend"]: row["value"] for row in df.collect()}


@pytest.mark.parametrize("chunk_size", [1, 2, None])
def test_null_and_nan_tstarts_keep_their_place_in_the_series(spark, chunk_size):
    # Spark orders a null tstart first and a NaN tstart last; their chunks must too.
    nan = float("nan")
    samples = ([None, 0.0, 1.0, 2.0, 3.0, 4.0, nan], [0.5, 1, 2, 3, 4, 5, 5.5], [1.0] * 7)
    df, variants = channel_rows(
        spark, {(1, 1, 1): samples, (1, 1, 2): samples}, time_type=T.DoubleType()
    )
    prev = ProbeRule("prev_start", lambda ctx: ctx.prev.tstart).pushdown(_X)
    nxt = ProbeRule("next_start", lambda ctx: ctx.next.tstart).pushdown(_X)
    result = apply_pushdowns(
        df,
        variants,
        plan_for({1: prev, 2: nxt}),
        CONFIG,
        include_raw=False,
        chunk_rows=chunk_size or CHUNK_ROWS,
    )
    by_variant = {v: _values_by_tend(result.where(F.col(VARIANT_COL) == v)) for v in (1, 2)}
    expected_prev = {0.5: None, 1.0: None, 2.0: 0.0, 3.0: 1.0, 4.0: 2.0, 5.0: 3.0, 5.5: 4.0}
    expected_next = {0.5: 0.0, 1.0: 1.0, 2.0: 2.0, 3.0: 3.0, 4.0: 4.0, 5.0: nan, 5.5: None}
    for actual, expected in ((by_variant[1], expected_prev), (by_variant[2], expected_next)):
        assert actual.keys() == expected.keys()
        nptest.assert_array_equal(_as_float(actual.values()), _as_float(expected.values()))


def test_series_without_a_finite_tend_is_still_chunked(spark):
    nan = float("nan")
    samples = ([0.0, 1.0, 2.0, 3.0, 4.0, 5.0], [nan] * 6, [1.0] * 6)
    df, variants = channel_rows(spark, {(1, 1, 1): samples}, time_type=T.DoubleType())
    rule = DiffRule()
    groups = producer_groups({1: Classifier([rule])(_X.diff())})
    pipeline = SeriesPipeline(groups, CONFIG, chunk_rows=2)
    chunks = pipeline._chunked(df, variants)
    assert chunks.select("_pd_chunk").distinct().count() == 3


def test_rule_names_cannot_collide_with_pipeline_columns(spark):
    # The rule column "ts" of a rule named "prev" once overwrote the pipeline's prev tstart.
    rule = ProbeRule("prev", lambda ctx: ctx.prev.tstart)
    rule.row_columns = lambda ctx: {"ts": ctx.value * 100}
    samples = ([0, 1, 2], [1, 2, 3], [1.0, 2.0, 3.0])
    actual = run(spark, {(1, 1, 1): samples}, {1: rule.pushdown(_X)}, chunk_size=1)
    nptest.assert_array_equal(actual[(1, 1, 1)].values, [np.nan, 0.0, 1.0])


@pytest.mark.parametrize("hook", ["row_columns", "runs"])
def test_invalid_rule_column_and_run_names_are_rejected(spark, hook):
    rule = ProbeRule("bad_names", lambda ctx: ctx.value)
    if hook == "row_columns":
        rule.row_columns = lambda ctx: {"Bad__name": ctx.value}
    else:
        rule._runs = {"Bad__name": _value_change}
    df, variants = channel_rows(spark, {(1, 1, 1): ([0], [1], [1.0])})
    with pytest.raises(ValueError, match="name 'Bad__name'"):
        apply_pushdowns(df, variants, plan_for({1: rule.pushdown(_X)}), CONFIG)


def _condition_and_resample(spark, factor=None, aliased=False):
    rng = np.random.default_rng(5)
    samples = random_series(rng, 30)
    # Channel (1, 1) ships a condition and a resample, channel (2, 1) the condition only.
    series = {(1, 1, 1): samples, (1, 1, 2): samples, (2, 1, 1): samples}
    df, variants = channel_rows(spark, series)
    if factor is not None:
        # Derived from a column, so the optimizer cannot fold it into the comparison.
        variants = variants.withColumn(FACTOR_COL, F.col("channel_id").cast("double") * factor)
    x = TimeSeriesSelector(TagSelector("channel_name") == "x", uses_alias=aliased)
    condition = Classifier([ConditionPushdownRule()])(x > 2)
    resample = Classifier([ResamplePushdownRule()])(_X.resample(3))
    return df, variants, plan_for({1: condition, 2: resample})


def test_condition_and_resample_share_the_one_sample_shuffle(spark):
    df, variants, plan = _condition_and_resample(spark)
    result = apply_pushdowns(df, variants, plan, CONFIG, include_raw=False, chunk_rows=7)
    result.collect()
    final = _final_plan(result)
    samples = [e for e in _shuffles(final) if "_pd_chunk" in e]
    assert len(samples) == 1
    assert len(_channel_data_scans(final)) == 2


def test_presence_rows_only_for_rules_that_may_emit_nothing(spark):
    df, variants, plan = _condition_and_resample(spark)
    result = apply_pushdowns(df, variants, plan, CONFIG, include_raw=False, chunk_rows=7)
    presence = result.where(F.col(VARIANT_COL) == PRESENCE_VARIANT)
    # One per channel shipping the condition.
    assert sorted((r[0], r[1]) for r in presence.collect()) == [(1, 1), (2, 1)]

    resample_only = plan_for({2: plan.pushdowns_by_variant[2]})
    result = apply_pushdowns(df, variants, resample_only, CONFIG, include_raw=False)
    assert result.where(F.col(VARIANT_COL) == PRESENCE_VARIANT).count() == 0


@pytest.mark.parametrize("aliased", [False, True])
def test_factor_is_joined_only_for_aliased_conditions(spark, aliased):
    df, variants, plan = _condition_and_resample(spark, factor=2.0, aliased=aliased)
    result = apply_pushdowns(df, variants, plan, CONFIG, include_raw=False, chunk_rows=7)
    optimized = result._jdf.queryExecution().optimizedPlan().toString()
    assert ("__impulse_factor" in optimized) is aliased
