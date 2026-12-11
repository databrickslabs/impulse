# pylint: disable=missing-function-docstring
"""Parity of the Spark map pushdown (``series op scalar``) with the pandas evaluation."""

import fractions
import math

import numpy as np
import numpy.testing as nptest
import pyspark.sql.functions as F
import pyspark.sql.types as T
import pytest

from impulse_query_engine.analyze.metadata.tag_expression import TagSelector
from impulse_query_engine.analyze.metadata.time_series_expression import (
    SeriesType,
    TimeSeriesSelector,
)
from impulse_query_engine.analyze.query.optimizer import (
    CHUNK_ROWS,
    FACTOR_COL,
    VARIANT_COL,
    VARIANTS_COL,
    Classifier,
    MapPushdownRule,
    PushdownContext,
    QueryOptimizer,
    apply_pushdowns,
    finish_rows,
)
from impulse_query_engine.analyze.query.solvers.default_solver import TimeSeriesCache
from impulse_query_engine.model.series.intervals import Intervals
from impulse_query_engine.model.series.sample_series import SampleSeries
from tests.conftest import spark
from tests.impulse_query_engine.unit.analyze.query.optimizer.pipeline_helpers import (
    CONFIG,
    channel_rows,
    random_series,
)
from tests.impulse_query_engine.unit.analyze.query.optimizer.rules.condition_test import (
    _X,
    _channel,
)

_CH, _OTHER_CH = 7, 8
_NO_FACTOR = object()

# Values around IEEE edge cases: signed zeros, infinities, NaN, null, a subnormal.
_VALUES = [1.0, -2.5, 0.0, -0.0, math.inf, -math.inf, math.nan, None, 5e-324, 1e308, 3.0]
_SERIES = {1: (list(range(11)), list(range(1, 12)), _VALUES), 2: ([5], [5], [7.0])}

_MAPS = {
    "add": lambda x: x + 1.5,
    "add_scalar_first": lambda x: 1.5 + x,
    "sub": lambda x: x - 1.5,
    "sub_scalar_first": lambda x: 1.5 - x,
    "mul": lambda x: x * 2.5,
    "mul_scalar_first": lambda x: 2.5 * x,
    "div": lambda x: x / 4,
    "add_zero": lambda x: x + 0.0,
    "zero_minus": lambda x: 0.0 - x,
    "int_zero_minus": lambda x: 0 - x,
    "mul_zero": lambda x: x * 0.0,
    "mul_minus_one": lambda x: x * -1,
    "add_inf": lambda x: x + math.inf,
    "mul_nan": lambda x: x * math.nan,
    "div_inf": lambda x: x / math.inf,
    "div_minus_inf": lambda x: x / -math.inf,
    "mul_subnormal": lambda x: x * 5e-324,
    "div_subnormal": lambda x: x / 5e-324,
    "add_above_2_pow_53": lambda x: x + (2**53 + 1),
    "mul_2_pow_63": lambda x: x * 2**63,
    "div_2_pow_100": lambda x: x / 2**100,
    "mul_float32": lambda x: x * np.float32(0.1),
    "div_float16": lambda x: x / np.float16(0.3),
    "add_int64": lambda x: x + np.int64(2**62 + 1),
    "sub_uint64": lambda x: x - np.uint64(2**64 - 1),
}


def _frame(spark, series_by_cid, time_type=T.LongType(), value_type=T.DoubleType(), ch=_CH):
    """Channel data of channel *ch* (:func:`channel_rows`)."""
    series = {(cid, ch, 1): samples for cid, samples in series_by_cid.items()}
    return channel_rows(spark, series, time_type, value_type)[0]


def _evaluate(spark, exprs, df, factor=_NO_FACTOR, chunk_rows=None, keep_all=False):
    """``(plan, [(expected, decoded), ...])`` per expression of one solve on *df*.

    Pandas: the UDF's cache on the raw rows.  Spark: the pipeline and its finishing pass,
    then the UDF's cache on the shipped rows.  With *keep_all*, the plan keeps every
    pushdown, as a solve without the UDF does.
    """
    exprs = [e.alias(f"m{i}") for i, e in enumerate(exprs)]
    types = {f.name: f.dataType for f in df.schema.fields}
    context = PushdownContext(types["tstart"], types["tend"], value_type=types["value"])
    native = (lambda _: True) if keep_all else None
    plan = QueryOptimizer().optimize(exprs, context, native=native)
    assert all(plan.variant_of(e) for e in exprs), plan.describe()
    (sid,) = {s.selector_id for e in exprs for s in e.get_selectors()}
    variants = (
        df.select("container_id", "channel_id")
        .distinct()
        .withColumn(VARIANTS_COL, F.array(*[F.lit(v) for v in sorted(plan.pushdowns_by_variant)]))
    )
    if factor is not _NO_FACTOR:
        variants = variants.withColumn(FACTOR_COL, F.lit(factor).cast("double"))
    shipped = apply_pushdowns(
        df, variants, plan, CONFIG, include_raw=False, chunk_rows=chunk_rows or CHUNK_ROWS
    )
    assert shipped.schema["value"].dataType == T.DoubleType()
    finished = finish_rows(shipped.repartition(3, "container_id"), plan, CONFIG)

    def by_container(frame):
        frame = frame.withColumn("selector_ids", F.array(F.lit(sid).cast("long")))
        if factor is not _NO_FACTOR:
            frame = frame.withColumn("conversion_factor", F.lit(factor).cast("double"))
        pdf = frame.toPandas()
        return {int(cid): group.copy() for cid, group in pdf.groupby("container_id")}

    raw, derived = by_container(df), by_container(finished)
    results = []
    for expr in exprs:
        expected = {
            cid: expr.build(TimeSeriesCache(pdf, CONFIG.col_map)) for cid, pdf in raw.items()
        }
        decoded = {
            cid: expr.build(TimeSeriesCache(pdf, CONFIG.col_map, pushed=plan.pushed_nodes))
            for cid, pdf in derived.items()
        }
        results.append((expected, decoded))
    return plan, results


def _assert_same(actual, expected, label=""):
    """Bit for bit: times, values with their NaN positions and the signs of zeros."""
    assert type(actual) is type(expected), label
    if isinstance(expected, Intervals):
        nptest.assert_array_equal(actual.tstarts, expected.tstarts, err_msg=label)
        nptest.assert_array_equal(actual.tends, expected.tends, err_msg=label)
        return
    assert isinstance(expected, SampleSeries)
    # The UDF's cache orders samples by tstart only; ties arrive in any order.
    a, e = (np.lexsort((s.tends, s.tstarts)) for s in (actual, expected))
    nptest.assert_array_equal(actual.tstarts[a], expected.tstarts[e], err_msg=label)
    nptest.assert_array_equal(actual.tends[a], expected.tends[e], err_msg=label)
    values, expected_values = actual.values[a], expected.values[e]
    nptest.assert_array_equal(values, expected_values, err_msg=label)
    numbers = ~np.isnan(expected_values)
    nptest.assert_array_equal(
        np.signbit(values[numbers]), np.signbit(expected_values[numbers]), err_msg=label
    )


def _assert_parity(spark, exprs, df, **kwargs):
    plan, results = _evaluate(spark, exprs, df, **kwargs)
    for expr, (expected, decoded) in zip(exprs, results, strict=True):
        assert expected.keys() == decoded.keys(), str(expr)
        for cid, series in expected.items():
            _assert_same(decoded[cid], series, f"{expr} {cid}")
    return plan, results


# --- the rule on a channel -----------------------------------------------------------


@pytest.mark.parametrize("name", list(_MAPS))
def test_ops_sides_and_scalars(spark, name):
    plan, _ = _assert_parity(spark, [_MAPS[name](_X)], _frame(spark, _SERIES))
    assert plan.describe().startswith("variants [1=map("), plan.describe()


@pytest.mark.parametrize(
    "build",
    [
        lambda x: 1 / x,
        lambda x: x / 0,
        lambda x: x / 0.0,
        lambda x: x / -0.0,
        lambda x: x + -0.0,
        lambda x: x * -0.0,
        lambda x: x % 2,
        lambda x: x * True,
        lambda x: x * np.bool_(True),
        lambda x: x * fractions.Fraction(1, 3),
        lambda x: x * np.longdouble(2),
        lambda x: x * 10**400,
        lambda x: x * "2",
        lambda x: x * x,
    ],
)
def test_not_matched(build):
    assert Classifier([MapPushdownRule()])(build(_X)) is None


def test_points_in_time_selection_is_not_matched():
    poi = TimeSeriesSelector(
        TagSelector("channel_name") == "dtc", series_type=SeriesType.POINTS_IN_TIME
    )
    assert Classifier([MapPushdownRule()])(poi * 2) is None


@pytest.mark.parametrize("value_type", [T.StringType(), T.DecimalType(10, 2), T.BooleanType()])
def test_non_numeric_values_are_vetoed(value_type):
    context = PushdownContext(T.LongType(), T.LongType(), value_type=value_type)
    assert QueryOptimizer().optimize([(_X * 2).alias("m")], context).is_empty


def test_equal_maps_share_a_variant():
    rule = MapPushdownRule()
    keys = {
        Classifier([rule])(build(_X)).variant_key
        for build in (
            lambda x: x * 2,
            lambda x: 2 * x,
            lambda x: x * 2.0,
            lambda x: x * np.int8(2),
        )
    }
    assert len(keys) == 1
    # Subtraction and division do not commute; NaN scalars are one NaN.
    assert Classifier([rule])(_X - 2).variant_key != Classifier([rule])(2 - _X).variant_key
    assert (
        Classifier([rule])(_X * math.nan).variant_key
        == Classifier([rule])(_X * np.nan).variant_key
    )


@pytest.mark.parametrize(
    ("value_type", "values"),
    [
        (T.IntegerType(), [3, -7, 0, 2_000_000_001, None]),
        (T.LongType(), [2**53 + 1, -(2**62) - 3, 0, 2**63 - 1, None]),
        (T.ShortType(), [3, -7, 0, 32_000, None]),
        (T.FloatType(), [0.1, -2.5, -0.0, math.inf, math.nan]),
    ],
)
def test_value_column_types_compute_as_double(spark, value_type, values):
    series = {1: (list(range(5)), list(range(1, 6)), values)}
    df = _frame(spark, series, value_type=value_type)
    # Not truncated to the column's type, and no cast overflow.
    _, ((_, decoded),) = _assert_parity(spark, [_X * 0.5 + 0.25], df)
    if value_type == T.IntegerType():
        assert decoded[1].values[0] == 1.75


@pytest.mark.parametrize("chunk_rows", [None, 2])
def test_ns_epoch_times(spark, chunk_rows):
    base = 1_700_000_000_123_456_789  # above 2**53
    tstarts = [base + i * 1_000_001 for i in range(8)]
    tends = [t + 1_000_001 for t in tstarts]
    df = _frame(spark, {1: (tstarts, tends, [5, 5, 0, 5, 5, 5, 0, 1])})
    plan, ((_, decoded),) = _assert_parity(spark, [(_X * 3.6) > 10], df, chunk_rows=chunk_rows)
    assert decoded[1].tstarts[0] == float(base)
    _, ((_, mapped),) = _assert_parity(spark, [_X * 3.6], df)
    # Times ship as the table's longs, untouched.
    assert mapped[1].tstarts.tolist() == [float(t) for t in tstarts]


def test_seconds_as_double_times(spark):
    rng = np.random.default_rng(5)
    tstarts, tends, values = random_series(rng, 40)
    seconds = ([t * 0.1 for t in tstarts], [t * 0.1 for t in tends], values)
    df = _frame(spark, {1: seconds}, time_type=T.DoubleType())
    _assert_parity(spark, [_X * 3.6 - 1], df)


@pytest.mark.parametrize("time_type", [T.LongType(), T.DoubleType()])
def test_random_series(spark, time_type):
    rng = np.random.default_rng(41)
    df = _frame(spark, {cid: random_series(rng, 60) for cid in range(5)}, time_type)
    for build in (lambda x: x * 1.1, lambda x: 7 - x, lambda x: x / 3, lambda x: x + 0.1):
        _assert_parity(spark, [build(_X)], df)


# --- unit conversion ---------------------------------------------------------------


@pytest.mark.parametrize("factor", [3.6, math.nan, None])
@pytest.mark.parametrize(
    "build",
    [
        lambda x: x * 2,
        # Does not commute with the factor: converted exactly once, before the map.
        lambda x: x + 10,
        lambda x: (x + 10) * 2,
        lambda x: x.resample(2) * 2,
        lambda x: (x + 10) > 12,
        lambda x: (x.resample(2) + 10) > 12,
    ],
)
def test_aliased_selections_convert_once(spark, factor, build):
    series = {1: ([0, 1, 2, 3, 5], [1, 2, 3, 4, 6], [1.0, 2.0, 0.5, 3.0, 4.0])}
    _assert_parity(spark, [build(_channel(uses_alias=True))], _frame(spark, series), factor=factor)


def test_aliased_and_direct_maps_of_one_channel(spark):
    series = {1: ([0, 1, 2, 3], [1, 2, 3, 4], [1.0, 2.0, 0.5, 3.0])}
    exprs = [_channel(uses_alias=True) + 10, _X + 10]
    plan, results = _assert_parity(spark, exprs, _frame(spark, series), factor=3.6, keep_all=True)
    assert len(plan.variant_ids) == 2
    (_, aliased), (_, direct) = results
    # Converted once, before the map: not after it, not twice.
    assert aliased[1].values.tolist() == pytest.approx([13.6, 17.2, 11.8, 20.8])
    assert direct[1].values.tolist() == [11.0, 12.0, 10.5, 13.0]


# --- compositions --------------------------------------------------------------------

_COMPOSITIONS = {
    "map_on_map": lambda x: (x * 2) + 1,
    "map_on_resample": lambda x: x.resample(2) * 3,
    "comparison_on_map": lambda x: (x * 2) > 3,
    "comparison_on_map_on_map": lambda x: ((x * 2) - 1) >= 3,
    "comparison_on_map_on_resample": lambda x: (x.resample(2) * 2) > 3,
    "scalar_first_comparison_on_map": lambda x: 3 < (10 - x),
}


@pytest.mark.parametrize("chunk_rows", [None, 1, 3])
@pytest.mark.parametrize("name", list(_COMPOSITIONS))
def test_compositions(spark, name, chunk_rows):
    rng = np.random.default_rng(43)
    df = _frame(spark, {cid: random_series(rng, 40) for cid in range(4)})
    plan, _ = _assert_parity(spark, [_COMPOSITIONS[name](_X)], df, chunk_rows=chunk_rows)
    (pushdown,) = plan.pushdowns_by_variant.values()
    assert "map" in [link.rule.name for link in pushdown.chain]


@pytest.mark.parametrize("chunk_rows", [None, 2])
def test_comparisons_share_their_map(spark, chunk_rows):
    rng = np.random.default_rng(47)
    df = _frame(spark, {cid: random_series(rng, 30) for cid in range(3)})
    exprs = [(_X * 2) > 3, (_X * 2) <= 1, _X > 1]
    plan, _ = _assert_parity(spark, exprs, df, chunk_rows=chunk_rows)
    groups = plan.producer_groups()
    assert sorted(len(g.variants) for g in groups) == [1, 2]


def test_shared_map_producer_in_the_row_branch(spark):
    # Kept together only in a solve without the UDF: two chains on one map producer.
    rng = np.random.default_rng(53)
    df = _frame(spark, {cid: random_series(rng, 30) for cid in range(3)})
    plan, _ = _assert_parity(spark, [_X * 2, (_X * 2) + 1], df, keep_all=True)
    (group,) = plan.producer_groups()
    assert len(group.variants) == 2


def test_raw_rows_of_other_channels_ship_as_double(spark):
    series = {1: ([0, 1], [1, 2], [3, 4])}
    mapped = _frame(spark, series, value_type=T.IntegerType())
    raw = _frame(spark, series, value_type=T.IntegerType(), ch=_OTHER_CH)
    plan = QueryOptimizer().optimize(
        [(_X * 0.5).alias("m")], PushdownContext(T.LongType(), T.LongType(), T.IntegerType())
    )
    (variant,) = plan.pushdowns_by_variant
    variants = spark.createDataFrame(
        [(1, _CH, [variant]), (1, _OTHER_CH, [0])],
        f"container_id long, channel_id long, {VARIANTS_COL} array<int>",
    )
    shipped = apply_pushdowns(mapped.unionByName(raw), variants, plan, CONFIG)
    assert shipped.schema["value"].dataType == T.DoubleType()
    rows = sorted((r["channel_id"], r[VARIANT_COL], r["value"]) for r in shipped.collect())
    assert rows == [
        (_CH, variant, 1.5),
        (_CH, variant, 2.0),
        (_OTHER_CH, 0, 3.0),
        (_OTHER_CH, 0, 4.0),
    ]
