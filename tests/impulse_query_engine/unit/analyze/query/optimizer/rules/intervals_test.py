# pylint: disable=missing-function-docstring
"""Parity of the Spark interval rules (``debounce``, ``merge_intervals``, ``filter``) with pandas.

The rules run on the finished intervals of a comparison, in the finishing pass: the
comparison's merge at the first level, each interval rule above it at the next one or, for
``filter``, as a step on the finished rows.
"""

import math
import re

import numpy as np
import numpy.testing as nptest
import pyspark.sql.functions as F
import pyspark.sql.types as T
import pytest
from pyspark.sql import Window

from impulse_query_engine.analyze.query.optimizer import (
    VARIANT_COL,
    VARIANTS_COL,
    Classifier,
    ConditionPushdownRule,
    DebouncePushdownRule,
    FilterPushdownRule,
    LinkContract,
    MergeIntervalsPushdownRule,
    Phase,
    PushdownContext,
    QueryOptimizer,
    Shape,
    apply_pushdowns,
    default_rules,
    finish_rows,
)
from impulse_query_engine.model.series.intervals import Intervals
from tests.conftest import spark
from tests.impulse_query_engine.unit.analyze.query.optimizer.pipeline_helpers import (
    CONFIG,
    channel_rows,
    random_series,
)
from tests.impulse_query_engine.unit.analyze.query.optimizer.rules.condition_test import (
    _CASES as _SAMPLE_CASES,
)
from tests.impulse_query_engine.unit.analyze.query.optimizer.rules.condition_test import (
    _CH,
    _TIME_CASES,
    _X,
    _channel,
    _evaluate_all,
    _udf_encoded,
)
from tests.impulse_query_engine.unit.analyze.query.optimizer.rules.resample_test import (
    _as_seconds,
)

_OPS = {
    "debounce": lambda intervals, d: intervals.debounce(d),
    "merge_intervals": lambda intervals, d: intervals.merge_intervals(d),
    "filter": lambda intervals, d: intervals.filter(d),
}
# Thresholds around the cases' unit gaps and durations, and the edges numpy compares.
_D = [0, 0.5, 1, 2, 3, 4.5, math.nan, math.inf, -0.0, 5e-324, 1e300]
_COMPARISONS = (lambda x: x > 1.5, lambda x: x <= 1)


def _pattern(text: str) -> tuple[list, list, list]:
    """Samples of one time unit each: ``-`` above the comparisons' threshold, ``_`` below, a
    space no sample (a gap)."""
    tstarts, tends, values = [], [], []
    for t, c in enumerate(text):
        if c != " ":
            tstarts.append(t)
            tends.append(t + 1)
            values.append(3.0 if c == "-" else 0.0)
    return tstarts, tends, values


# Intervals with every combination of short and long durations and gaps; the first is the
# example of `Intervals.debounce`.
_PATTERNS = {
    "debounce_example": "________--__--__---------------____-____----__----__--__---",
    "alternating": "-_-_-_-_-_",
    "short_then_long": "-_-__-----_-___-_",
    "gaps": "- -  -   -    -     ---",
    "long": "------",
    "nothing": "____",
}
_CASES = {
    **{name: _pattern(text) for name, text in _PATTERNS.items()},
    # The condition's cases (points, NaN values, overlaps, negative durations).
    **_SAMPLE_CASES,
}


def _assert_same(outcomes, label=""):
    """Each outcome equals pandas, decoded in the UDF and as the native solve() value."""
    for i, outcome in enumerate(outcomes):
        assert outcome.expected.keys() == outcome.decoded.keys(), label
        assert outcome.native.keys() == outcome.expected.keys(), (label, "not native")
        for cid, expected in outcome.expected.items():
            assert isinstance(expected, Intervals)
            actual = outcome.decoded[cid]
            nptest.assert_array_equal(
                actual.tstarts, expected.tstarts, err_msg=f"{label} {i} {cid}"
            )
            nptest.assert_array_equal(actual.tends, expected.tends, err_msg=f"{label} {i} {cid}")
            assert outcome.native[cid] == _udf_encoded(expected), (label, i, cid)


def _exprs(op, comparisons=_COMPARISONS, ds=_D):
    return [_OPS[op](comparison(_X), d) for comparison in comparisons for d in ds]


@pytest.mark.parametrize("op", list(_OPS))
@pytest.mark.parametrize("chunk_rows", [None, 1, 2])
def test_cases(spark, op, chunk_rows):
    series = dict(enumerate(_CASES.values()))
    outcomes = _evaluate_all(spark, _exprs(op), series, chunk_rows=chunk_rows)
    assert f"{op}(d=" in outcomes[0].plan.describe()
    _assert_same(outcomes, op)


@pytest.mark.parametrize("op", list(_OPS))
@pytest.mark.parametrize("chunk_rows", [None, 1])
def test_null_and_nan_times(spark, op, chunk_rows):
    series = dict(enumerate(_TIME_CASES.values()))
    exprs = _exprs(op, ds=[0, 1, 2, math.nan])
    _assert_same(_evaluate_all(spark, exprs, series, T.DoubleType(), chunk_rows), op)


@pytest.mark.parametrize("op", list(_OPS))
@pytest.mark.parametrize("chunk_rows", [None, 1, 3])
@pytest.mark.parametrize("time_type", [T.LongType(), T.DoubleType()])
def test_random_series(spark, op, chunk_rows, time_type):
    rng = np.random.default_rng(53)
    series = {cid: random_series(rng, 80) for cid in range(6)}
    comparisons = (lambda x: x > 1, lambda x: x != 3)
    exprs = _exprs(op, comparisons, ds=[0, 1, 2.5, 7])
    _assert_same(_evaluate_all(spark, exprs, series, time_type, chunk_rows), op)


@pytest.mark.parametrize("op", list(_OPS))
def test_random_series_with_nan_tends(spark, op):
    rng = np.random.default_rng(59)
    series = {cid: random_series(rng, 80, nan_tend=True) for cid in range(6)}
    exprs = _exprs(op, (lambda x: x > 1,), ds=[0, 1, 2.5, 7])
    _assert_same(_evaluate_all(spark, exprs, series, T.DoubleType(), chunk_rows=3), op)


@pytest.mark.parametrize("op", list(_OPS))
def test_ns_epoch_times(spark, op):
    base = 1_700_000_000_123_456_789  # above 2**53
    tstarts, tends, values = _pattern(_PATTERNS["debounce_example"])
    step = 1_000_001
    series = {1: ([base + t * step for t in tstarts], [base + t * step for t in tends], values)}
    exprs = _exprs(op, ds=[0, step, 2.5 * step, 3 * step])
    _assert_same(_evaluate_all(spark, exprs, series, chunk_rows=7), op)


@pytest.mark.parametrize("op", list(_OPS))
def test_seconds_as_double(spark, op):
    # One time unit is 0.0371 s; gaps of one unit compare with d as their doubles do.
    series = {1: _as_seconds(_pattern(_PATTERNS["debounce_example"]))}
    exprs = _exprs(op, ds=[0, 0.0371, 2.5 * 0.0371, 3 * 0.0371])
    _assert_same(_evaluate_all(spark, exprs, series, T.DoubleType(), chunk_rows=5), op)


@pytest.mark.parametrize("op", list(_OPS))
def test_on_an_aliased_comparison(spark, op):
    # The comparison converts; the interval rules only see times.
    aliased = _channel(uses_alias=True)
    series = {1: _pattern(_PATTERNS["short_then_long"])}
    exprs = [_OPS[op](aliased > 5, d) for d in (0, 1, 2)]
    outcomes = _evaluate_all(spark, exprs, series, factor=3.6)
    _assert_same(outcomes, op)
    assert outcomes[0].native[1], "the converted values exceed 5"


_CHAINS = {
    "debounce_then_merge": lambda x: (x > 1.5).debounce(2).merge_intervals(3),
    "merge_then_filter": lambda x: (x > 1.5).merge_intervals(1).filter(2),
    "filter_then_debounce": lambda x: (x > 1.5).filter(1).debounce(2),
    "debounce_twice": lambda x: (x > 1.5).debounce(1).debounce(3),
    "merge_twice": lambda x: (x > 1.5).merge_intervals(1).merge_intervals(5),
    "filter_twice": lambda x: (x > 1.5).filter(1).filter(3),
    "on_a_resample": lambda x: (x.resample(2) > 1.5).debounce(3),
    "on_a_map": lambda x: ((x * 2 + 1) > 4).merge_intervals(2).filter(3),
    "comparison_alone": lambda x: x > 1.5,
    "one_level": lambda x: (x > 1.5).debounce(2),
}


@pytest.mark.parametrize("chunk_rows", [None, 1, 3])
def test_chains(spark, chunk_rows):
    # Every chain in one solve: different rules, levels and depths side by side.
    series = dict(enumerate(_CASES[name] for name in _PATTERNS))
    exprs = [chain(_X) for chain in _CHAINS.values()]
    outcomes = _evaluate_all(spark, exprs, series, chunk_rows=chunk_rows)
    _assert_same(outcomes, str(chunk_rows))
    names = {
        tuple(link.rule.name for link in p.chain)
        for p in outcomes[0].plan.pushdowns_by_variant.values()
    }
    assert ("condition", "debounce", "merge_intervals") in names
    assert ("resample", "condition", "debounce") in names
    assert ("map", "map", "condition", "merge_intervals", "filter") in names


def test_each_chain_alone(spark):
    series = dict(enumerate(_CASES[name] for name in _PATTERNS))
    for name, chain in _CHAINS.items():
        _assert_same(_evaluate_all(spark, [chain(_X)], series, chunk_rows=2), name)


def test_filter_runs_on_the_merged_intervals(spark):
    # Ten samples above the threshold: one interval of 10; with one sample per chunk,
    # every piece the pass ships lasts 1.
    series = {1: _pattern("-" * 10)}
    (outcome,) = _evaluate_all(spark, [(_X > 1.5).filter(5)], series, chunk_rows=1)
    _assert_same([outcome])
    assert outcome.native[1] == [[0.0, 10.0]]
    assert outcome.pieces > 1


def test_container_where_every_interval_is_dropped_is_present(spark):
    series = {1: _pattern("-_-_-"), 2: _pattern("-----")}
    for op in _OPS:
        (outcome,) = _evaluate_all(spark, [_OPS[op](_X > 1.5, 3)], series)
        _assert_same([outcome], op)
        if op != "merge_intervals":
            assert outcome.native[1] == []


def test_presence_comes_from_every_link(spark):
    # A comparison declared never empty: the debounce above it may still drop every interval,
    # and its container must still reach the result.
    class _NeverEmpty(ConditionPushdownRule):
        def contract(self, pushdown):
            phases = (Phase.ROW, Phase.CHUNK) if pushdown.sources else (Phase.CHANNEL,)
            return LinkContract(
                (*phases, Phase.CONTAINER), emits=Shape.INTERVALS, keeps_order=True
            )

    rules = [_NeverEmpty(), DebouncePushdownRule()]
    series = {1: _pattern("-_-_-"), 2: _pattern("-----")}
    (outcome,) = _evaluate_all(spark, [(_X > 1.5).debounce(3)], series, rules=rules)
    _assert_same([outcome])
    assert outcome.native == {1: [], 2: [[0.0, 5.0]]}


def test_variants_share_one_template(spark):
    # Many thresholds of one rule build one expression; the values are looked up per row.
    series = {1: _pattern(_PATTERNS["debounce_example"])}
    exprs = [(_X > 1.5).debounce(d).merge_intervals(d / 2) for d in np.linspace(0, 6, 13)]
    outcomes = _evaluate_all(spark, exprs, series)
    _assert_same(outcomes)
    pushdowns = outcomes[0].plan.pushdowns_by_variant.values()
    assert len({p.template for p in pushdowns}) == 1
    assert len(pushdowns) == 13


class TestMatch:
    _CLASSIFY = Classifier(default_rules())
    _LIMIT = _X > 1

    @pytest.mark.parametrize(
        ("expr", "rule"),
        [
            (_LIMIT.debounce(2), DebouncePushdownRule),
            (_LIMIT.debounce(d=2), DebouncePushdownRule),
            (_LIMIT.merge_intervals(np.float32(0.5)), MergeIntervalsPushdownRule),
            (_LIMIT.filter(np.int64(3)), FilterPushdownRule),
            (_LIMIT.filter(0), FilterPushdownRule),
            (_LIMIT.debounce(-0.0), DebouncePushdownRule),
            (_LIMIT.debounce(math.inf), DebouncePushdownRule),
        ],
    )
    def test_matched(self, expr, rule):
        pushdown = self._CLASSIFY(expr)
        assert isinstance(pushdown.rule, rule)
        assert pushdown.contract.reads is Shape.INTERVALS
        assert pushdown.contract.emits is Shape.INTERVALS
        assert pushdown.rule.data_params(pushdown) == frozenset({"d"})

    @pytest.mark.parametrize(
        "expr",
        [
            # pandas raises for a negative d.
            _LIMIT.debounce(-1),
            _LIMIT.merge_intervals(-0.5),
            _LIMIT.filter(-math.inf),
            _LIMIT.debounce(True),
            _LIMIT.debounce(_X),
            _LIMIT.debounce(),
            _LIMIT.debounce(2, 3),
            _LIMIT.debounce(width=2),
            # Not on intervals of a pushdown.
            _X.filter(2),
            (_X > 1).expand(1).debounce(1),
            _X.resample(2).filter(1),
        ],
    )
    def test_not_matched(self, expr):
        assert self._CLASSIFY(expr) is None

    def test_matched_on_an_and_of_comparisons(self):
        # & of comparisons is a pushdown of intervals (the sync pass): the debounce builds on it.
        pushdown = self._CLASSIFY(((_X > 1) & (_X < 3)).debounce(1))
        assert pushdown.rule.name == "debounce"
        assert [s.rule.name for s in pushdown.sources] == ["interval_and"]

    def test_nan_thresholds_are_one_variant(self):
        a = self._CLASSIFY(self._LIMIT.debounce(math.nan))
        b = self._CLASSIFY(self._LIMIT.debounce(float("nan")))
        assert a.variant_key == b.variant_key

    def test_negative_threshold_leaves_the_comparison_pushed(self):
        # pandas then raises in the UDF, as without pushdown.
        expr = (_X > 1).debounce(-1).alias("e")
        plan = QueryOptimizer().optimize([expr], PushdownContext(T.LongType(), T.LongType()))
        assert plan.describe().startswith("variants [1=condition("), plan.describe()
        assert plan.native_selections([expr]) is None
        with pytest.raises(ValueError, match="non-negative"):
            Intervals([0], [1]).debounce(-1)


def _finished(spark, exprs, row_number=False):
    """The finished rows of *exprs* on one channel, as the solver repartitions and finishes
    them; with *row_number* also the UDF route's row number per channel."""
    plan = QueryOptimizer().optimize(
        [e.alias(f"s{i}") for i, e in enumerate(exprs)],
        PushdownContext(T.LongType(), T.LongType()),
    )
    df, variants = channel_rows(spark, {(1, _CH, 1): _pattern("--_--__---")})
    variants = variants.withColumn(
        VARIANTS_COL, F.array(*[F.lit(v) for v in sorted(plan.pushdowns_by_variant)])
    )
    shipped = apply_pushdowns(df, variants, plan, CONFIG, include_raw=False)
    rows = finish_rows(shipped.repartition(2, "container_id"), plan, CONFIG)
    if row_number:
        by_channel = Window.partitionBy("container_id", "channel_id").orderBy(VARIANT_COL)
        rows = rows.withColumn("_rn", F.row_number().over(by_channel))
    return rows


def _executed_plan(df) -> str:
    df.collect()
    return df._jdf.queryExecution().executedPlan().toString()


def _count(pattern: str, plan: str) -> int:
    return len(re.findall(pattern, plan))


def test_levels_add_no_sort_and_no_shuffle(spark):
    # Each level is another window over the rows the level below kept, in the same order.
    one = _executed_plan(_finished(spark, [_X > 1.5]))
    three = _executed_plan(_finished(spark, [(_X > 1.5).debounce(2).merge_intervals(1).filter(1)]))
    assert _count(r"\bSort \[", three) == _count(r"\bSort \[", one)
    assert _count(r"\bExchange ", three) == _count(r"\bExchange ", one)
    assert _count(r"\bWindow \[", three) > _count(r"\bWindow \[", one)
    # The UDF route's row number reuses the sort.
    numbered = _executed_plan(
        _finished(spark, [(_X > 1.5).debounce(2).merge_intervals(1)], row_number=True)
    )
    assert _count(r"\bSort \[", numbered) == _count(r"\bSort \[", one)


def test_levels_use_linear_frames_and_small_filters(spark):
    rows = _finished(spark, [(_X > 1.5).debounce(2).merge_intervals(1).filter(1), _X <= 1])
    plan = _executed_plan(rows)
    assert "specifiedwindowframe(RowFrame, currentrow$(), unboundedfollowing$())" not in plan
    optimized = rows._jdf.queryExecution().optimizedPlan().toString()
    conditions = re.findall(r"Filter (.*)", optimized)
    assert conditions and max(len(c) for c in conditions) < 1_000
