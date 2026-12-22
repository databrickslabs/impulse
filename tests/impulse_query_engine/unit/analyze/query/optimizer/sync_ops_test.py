# pylint: disable=missing-function-docstring
"""``&``, ``|``, arithmetic and comparisons of two series, and nested sync trees: planning, the
sync pass's semantics on pinned data, and solves."""

import functools
import math
import operator
from types import SimpleNamespace

import numpy as np
import pyspark.sql.functions as F
import pyspark.sql.types as T
import pytest
from pyspark.sql import SparkSession

from impulse_query_engine.analyze.query.channels.calculated_channel import CalculatedChannel
from impulse_query_engine.analyze.query.optimizer import (
    PRESENCE_VARIANT,
    RAW_VARIANT,
    VARIANT_COL,
    ConditionPushdownRule,
    IntervalAndPushdownRule,
    QueryOptimizer,
    WherePushdownRule,
)
from impulse_query_engine.analyze.query.optimizer.rules.sync import _ieee_div
from impulse_query_engine.analyze.query.optimizer.sync import (
    MAX_LEAVES,
    Tree,
    build_tree,
    computes,
    feed_code,
)
from impulse_query_engine.analyze.query.optimizer.sync_pass import SyncPass
from impulse_query_engine.analyze.query.solvers.solver_config import SolverConfig
from tests.conftest import spark
from tests.impulse_query_engine.unit.analyze.query.optimizer import sync_parity
from tests.impulse_query_engine.unit.analyze.query.optimizer.sync_test import (
    _DOUBLE,
    SYNC_SHUFFLE,
    V,
    W,
    X,
    Y,
    _ch,
    _plan,
    sample_shuffles,
    shuffle_partitions,
)
from tests.impulse_query_engine.unit.analyze.query.solvers.default_solver_condition_pushdown_test import (  # noqa: E501
    _assert_udf_free,
    _rows_both,
)
from tests.impulse_query_engine.unit.analyze.query.solvers.default_solver_native_calculated_channels_test import (  # noqa: E501
    _solve_both as _channels_both,
)
from tests.impulse_query_engine.unit.analyze.query.solvers.default_solver_native_calculated_channels_test import (  # noqa: E501
    udf_calls,
)
from tests.impulse_query_engine.unit.analyze.query.solvers.default_solver_pushdown_test import (
    _assert_same,
    _kvs_config,
    _solve_both,
    channel_data_scans,
    container_shuffles_of_channel_data,
    shuffles,
    udf_rows,
)


def _described(plan) -> list[str]:
    return [p.describe() for p in plan.pushdowns_by_variant.values()]


class _HoldingAnd(IntervalAndPushdownRule):
    """An ``&`` that keeps segments by ``holds``, which the pass applies at a tree's root only."""

    name = "holding_and"

    def holds(self, pushdown, left, right):
        return F.lit(True)


class TestPlanning:
    @pytest.mark.parametrize(
        "expr, letters",
        [
            ((X > 1) & (V > 2), "S"),
            ((X > 1) | (V > 2), "SK"),
            (((X > 1) | (V > 2)).debounce(2.0), "SK K"),
            (X + V, "S"),
            (X * V / 1000, "S R"),
            ((X + V) > 8, "S RLK"),
            (X > V, "SK"),
            ((X > V).filter(1.0), "SK R"),
        ],
    )
    def test_phase_letters(self, expr, letters):
        plan = _plan(expr)
        pushdown, _ = plan.variant_of(expr)
        assert " ".join(link.contract.letters for link in pushdown.links) == letters
        assert computes(pushdown) and not plan.raw_selector_ids

    @pytest.mark.parametrize(
        "expr, selectors",
        [
            (X.where((V > 1) & (Y > 2)), (X, V, Y)),
            (X + (V * Y), (X, V, Y)),
            (((X > 1) & (V > 2)) & (Y > 3), (X, V, Y)),
            (X.where(V > 1).where(Y > 2), (X, V, Y)),
            ((X + V).where(Y > 1) - W, (X, V, Y, W)),
        ],
    )
    def test_nested_nodes_join_one_tree(self, expr, selectors):
        plan = _plan(expr)
        assert len(plan.pushdowns_by_variant) == 1
        (node,) = plan.sync_layout.nodes
        assert node.selectors == tuple(s.selector_id for s in selectors)

    def test_a_window_gate_on_one_channel_feeds_two_leaves(self):
        # x.where((v > 0) & (v < 300)): each sample of v feeds both comparisons, as two leaves.
        plan = _plan(X.where((V > 0) & (V < 300)))
        (node,) = plan.sync_layout.nodes
        assert node.selectors == (X.selector_id, V.selector_id, V.selector_id)
        feeds = plan.sync_layout.feeds[V.selector_id]
        assert [role for _, _, role, _ in feeds] == [1, 2]
        assert len({leaf for *_, leaf in feeds}) == 2

    def test_maps_between_nested_nodes_are_steps_of_the_tree(self):
        expr = ((X + V) / 2) * Y
        pushdown, _ = _plan(expr).variant_of(expr)
        tree, roles = build_tree(pushdown.sync_base)
        assert [r.selector.selector_id for r in roles] == [s.selector_id for s in (X, V, Y)]
        assert isinstance(tree.left, Tree) and tree.right == 2
        assert [link.rule.name for link in tree.left.steps] == ["map"]

    def test_results_decode_from_every_leaf_channel(self):
        # The rows ship on the first leaf's channel present in a container, here maybe v's.
        expr = ((X > 1) & (V > 2)) | (Y > 3)
        (node,) = _plan(expr).pushed_nodes
        assert node.any_channel
        assert [s.selector_id for s in node.selectors] == [s.selector_id for s in (X, V, Y)]

    @pytest.mark.parametrize(
        "expr, pushed",
        [
            # A union finishes after the container repartition: no input of another node.
            (X.where((V > 1) | (Y > 2)), ["interval_or"]),
            (((X > 1) | (V > 2)) & (Y > 3), ["interval_or", "condition(op=gt, threshold=3.0"]),
            (((X > 1) | (V > 2)) | (Y > 3), ["interval_or", "condition(op=gt, threshold=3.0"]),
            # Nor is a comparison of two series.
            ((X > V) & (Y > 1), ["series_comparison", "condition(op=gt, threshold=1.0"]),
            # Inputs that finish after the repartition.
            ((X.where(V > 1) > 3) & (Y > 2), ["condition(op=gt, threshold=3.0", "condition"]),
            ((X + V).where((Y > 1).debounce(2.0)), ["series_arithmetic", "debounce"]),
            # Resampled operands (stages).
            (X.resample(2.0) + V, ["resample"]),
        ],
    )
    def test_what_is_not_pushed_as_a_whole(self, expr, pushed):
        plan = _plan(expr)
        assert plan.variant_of(expr) is None
        described = _described(plan)
        assert len(described) == len(pushed), described
        assert all(any(d.startswith(p) for d in described) for p in pushed), described

    def test_trees_of_more_than_16_leaves_stay_in_pandas(self):
        # A feed code holds a leaf's role in 4 bits: of a sum of 17 channels, the sum of the
        # first 16 is pushed and the last + runs in pandas.
        xs = [_ch(f"c{i}") for i in range(MAX_LEAVES + 1)]
        sixteen = functools.reduce(operator.add, xs[:MAX_LEAVES])
        seventeen = sixteen + xs[MAX_LEAVES]
        plan = _plan(seventeen)
        assert plan.variant_of(seventeen) is None
        assert plan.variant_of(sixteen) is not None
        assert plan.raw_selector_ids == {xs[MAX_LEAVES].selector_id}
        # Every feed fits its code.
        assert all(feed_code(*f) >= 0 for fs in plan.sync_layout.feeds.values() for f in fs)

    def test_only_a_root_keeps_segments_by_holds(self):
        # A node with holds does not nest: the where stays in pandas, the & is its own tree.
        rules = [ConditionPushdownRule(), WherePushdownRule(), _HoldingAnd()]
        expr = X.where((V > 1) & (Y > 2))
        plan = QueryOptimizer(rules).optimize([expr], _DOUBLE)
        assert plan.variant_of(expr) is None
        assert [d.split("(")[0] for d in _described(plan)] == ["holding_and"]

    def test_scalars_stay_maps(self):
        plan = _plan(X + 2, 2 * X, X / 4)
        assert all(d.startswith("map(") for d in _described(plan))
        assert plan.sync_layout.is_empty

    def test_limits_combined_with_one_state_form_one_group(self):
        plan = _plan((X > 1) & (V > 10), (Y > 2) & (V > 10), (W < 3) & (V > 10))
        layout = plan.sync_layout
        assert len(layout.nodes) == 3 and {node.group for node in layout.nodes} == {1}
        # v feeds a role of each tree, through one leaf.
        assert len({leaf for *_, leaf in layout.feeds[V.selector_id]}) == 1

    @pytest.mark.parametrize(
        "disabled, expr, pushed",
        [
            (["condition"], (X > 1) & (V > 2), []),
            (["condition"], (X > 1) | (V > 2), []),
            (["interval_and"], X.where((V > 1) & (Y > 2)), ["condition", "condition"]),
            (["interval_or"], (X > 1) | (V > 2), ["condition", "condition"]),
            (["series_arithmetic"], (X + V) > 8, []),
            (["series_comparison"], (X > V).debounce(1.0), []),
            (["map"], ((X + V) / 2) * Y, ["series_arithmetic(op=add)"]),
            (["where"], (X + V).where(Y > 1), ["series_arithmetic", "condition"]),
        ],
    )
    def test_disabled_rules(self, disabled, expr, pushed):
        # A rule that computes on a disabled rule's result stops too; the others still push.
        plan = QueryOptimizer(disabled=disabled).optimize([expr], _DOUBLE)
        described = _described(plan)
        assert len(described) == len(pushed), described
        assert all(any(d.startswith(p) for d in described) for p in pushed), described


def _finished(spark, data: dict, expr, chunk_rows: int) -> list[tuple]:
    """The finished rows of *expr*'s variant: ``(tstart, tend)`` in series order."""
    shipped = sync_parity.ship(spark, data, [expr], T.DoubleType(), chunk_rows)
    _, vid = shipped.plan.variant_of(expr)
    rows = shipped.finished.where(F.col(VARIANT_COL) == vid).collect()
    return sorted((r["tstart"], r["tend"]) for r in rows)


def _intervals(*pairs) -> tuple[list, list, list]:
    """Samples of value 1 over *pairs*: a channel whose ``> 0`` gives these intervals."""
    return [float(s) for s, _ in pairs], [float(e) for _, e in pairs], [1.0] * len(pairs)


class TestSemantics:
    a, b = sync_parity.sel("a"), sync_parity.sel("b")

    @pytest.mark.parametrize("chunk_rows", [1, 1000])
    @pytest.mark.parametrize(
        "a, b, expected",
        [
            # A trailing point below the largest earlier end joins the union (decision 3).
            (((8, 10), (10, 10)), ((0, 12),), [(0.0, 12.0)]),
            # Nested across the operands: the outer interval holds.
            (((0, 10),), ((2, 3),), [(0.0, 10.0)]),
            (((0, 5),), ((0, 2), (6, 7)), [(0.0, 5.0), (6.0, 7.0)]),
            # A zero-duration interval inside the union is dropped, as the constructor does.
            (((5, 5),), ((10, 12),), [(10.0, 12.0)]),
            # A trailing point at the largest earlier end stays apart.
            (((0, 4), (4, 4)), ((1, 4),), [(0.0, 4.0), (4.0, 4.0)]),
        ],
    )
    def test_union(self, spark: SparkSession, a, b, expected, chunk_rows):
        data = {(1, "a"): _intervals(*a), (1, "b"): _intervals(*b)}
        for expr in ((self.a > 0) | (self.b > 0), (self.b > 0) | (self.a > 0)):
            reference = sync_parity.compare(spark, data, [expr], T.DoubleType(), chunk_rows)
            assert reference.mismatches == []
            assert _finished(spark, data, expr, chunk_rows) == expected

    def test_folds_of_three_or_more_inputs_miss_an_inner_closed_last_point(self, spark):
        # Decision 4, outside the input contract: b has a zero-duration sample inside it.
        # pandas keeps the sum's closed last point at 16; the fold of four inputs misses it,
        # while operations of two inputs on the same data stay exact.
        data = {
            (1, "a"): ([14.0], [17.0], [1.0]),
            (1, "b"): ([16.0, 22.0], [16.0, 23.0], [7.0, 2.0]),
            (1, "c"): ([16.0], [16.0], [4.0]),
            (1, "d"): ([16.0], [17.0], [7.0]),
        }
        a, b, c, d = (sync_parity.sel(n) for n in "abcd")
        four = sync_parity.compare(spark, data, [((a + b) + c) + d], T.DoubleType(), 1000)
        assert four.mismatches == [(0, 1, [(16.0, 16.0, 19.0)], [])]
        pairs = [a + b, c + d, b * d, (b > 0) & (c > 0)]
        assert sync_parity.compare(spark, data, pairs, T.DoubleType(), 1000).mismatches == []

    def test_right_nested_trees_differ_on_nan_ends_inside_a_series(self, spark):
        # Outside the input contract: c has a NaN end inside it, so b * c has overlapping
        # segments, [2, 4) and [3, 4).  pandas pairs a with both; the fold holds the later one.
        # Nested on the left, and with two inputs, the same data stays exact.
        data = {
            (1, "a"): ([3.0], [math.nan], [6.0]),
            (1, "b"): ([1.0], [4.0], [2.0]),
            (1, "c"): ([2.0, 3.0], [math.nan, 5.0], [3.0, 3.0]),
        }
        a, b, c = (sync_parity.sel(n) for n in "abc")
        right = sync_parity.compare(spark, data, [a + (b * c)], T.DoubleType(), 1000)
        ((i, cid, expected, got),) = right.mismatches
        assert (i, cid) == (0, 1)
        assert [(s, v) for s, e, v in expected] == [(3.0, 12.0), (3.0, 12.0)]
        assert [(s, v) for s, e, v in got] == [(3.0, 12.0)]
        assert all(math.isnan(e) for _, e, _ in expected + got)
        exact = [(b * c) + a, b * c, a + b, a + c]
        assert sync_parity.compare(spark, data, exact, T.DoubleType(), 1000).mismatches == []

    def test_a_union_ships_a_nested_input_once(self, spark: SparkSession):
        # (a > 0) | ((b > 0) & (c > 0)) with all runs starting at 5: the & emits at its own
        # leaves' rows only, not again at the row of a's run.
        data = {(1, "a"): _intervals((5, 6)), (1, "b"): _intervals((5, 10))}
        data[(1, "c")] = _intervals((5, 8))
        expr = (self.a > 0) | ((self.b > 0) & (sync_parity.sel("c") > 0))
        shipped = sync_parity.ship(spark, data, [expr], T.DoubleType(), 1000)
        _, vid = shipped.plan.variant_of(expr)
        rows = shipped.shipped.where(F.col(VARIANT_COL) == vid).collect()
        assert sorted((r["tstart"], r["tend"]) for r in rows) == [(5.0, 6.0), (5.0, 8.0)]
        assert _finished(spark, data, expr, 1000) == [(5.0, 8.0)]

    def test_run_columns_without_comparison_leaves_match_the_run_windows(
        self, spark: SparkSession
    ):
        # Without comparison leaves, the pass adds the run columns as constants: the same names
        # and types as the run windows, which the summary and the elements read.
        df = spark.createDataFrame(
            [(1, 1, 0, 1, 1, 0.0, 1.0, True)],
            "container_id long, _ps_group int, _ps_chunk long, channel_id long, _ps_leaf int,"
            " _ps_ts double, _ps_te double, _ps_sel boolean",
        )

        def added(any_runs: bool) -> dict:
            sync_pass = SyncPass(SimpleNamespace(any_runs=any_runs), SolverConfig(), 10)
            out = sync_pass._runs(df)
            return {f.name: f.dataType for f in out.schema.fields if f.name not in df.columns}

        assert added(False) == added(True)
        assert len(added(True)) > 0

    def test_division_follows_numpy(self, spark: SparkSession):
        values = [0.0, -0.0, 1.0, -2.5, math.inf, -math.inf, math.nan, None]
        pairs = [(a, b) for a in values for b in values]
        df = spark.createDataFrame(pairs, "a double, b double")
        got = [r["q"] for r in df.select(_ieee_div(F.col("a"), F.col("b")).alias("q")).collect()]
        numeric = np.array([[np.nan if v is None else v for v in p] for p in pairs])
        with np.errstate(divide="ignore", invalid="ignore"):
            expected = np.divide(numeric[:, 0], numeric[:, 1])
        got = np.array([np.nan if q is None else q for q in got])
        assert np.array_equal(got, expected, equal_nan=True)
        # The sign of zeros and infinities too (a NaN's sign depends on the platform).
        numbers = ~np.isnan(expected)
        assert np.array_equal(np.signbit(got[numbers]), np.signbit(expected[numbers]))


class TestSolve:
    def test_combined_and_power_limits_run_without_the_udf(
        self, spark: SparkSession, key_value_store_db, udf_rows, shuffle_partitions
    ):
        def selections(q):
            rpm = q.channel(channel_name="Engine RPM")
            spd = q.channel(channel_name="Vehicle Speed Sensor")
            return [
                ((spd > 10) & (rpm > 900)).alias("combined"),
                ((spd > 30) | (rpm > 1200)).alias("either"),
                (spd * rpm > 15000).alias("power"),
                ((rpm / 100) > spd).alias("compared"),
                (spd.where((spd > 5) & (rpm < 1000)) > 8).alias("gated"),
            ]

        off, on, df_on = _rows_both(spark, key_value_store_db, selections, config=_kvs_config())
        assert on == off
        columns = ("combined", "either", "power", "compared", "gated")
        assert all(any(len(r[c]) > 0 for r in on) for c in columns)
        assert len(udf_rows) == 1
        _assert_udf_free(df_on)
        assert channel_data_scans(df_on) == [
            "container_id,channel_id,tstart,tend",
            "container_id,channel_id,tstart,tend,value",
        ]
        # Both channels form one group: one shuffle of their samples.
        samples = sample_shuffles(df_on)
        assert len(samples) == 1 and SYNC_SHUFFLE.fullmatch(samples[0]), shuffles(df_on)

    def test_arithmetic_results_as_native_calculated_channels(
        self, spark: SparkSession, key_value_store_db, udf_calls, shuffle_partitions
    ):
        def channels(q):
            rpm = q.channel(channel_name="Engine RPM")
            spd = q.channel(channel_name="Vehicle Speed Sensor")
            return [
                CalculatedChannel(spd * rpm / 1000, {"channel_name": "power"}),
                CalculatedChannel(((spd + rpm) / 2).where(rpm > 900), {"channel_name": "mean"}),
                CalculatedChannel(rpm / spd, {"channel_name": "ratio"}),
            ]

        rows, native = _channels_both(
            spark, key_value_store_db, channels, udf_calls, config=_kvs_config()
        )
        assert udf_calls == [1, 0]
        assert rows["channel_id"].nunique() == 3 and rows["value"].gt(0).any()
        # Speeds of 0: numpy's infinities and NaN.
        assert np.isinf(rows["value"]).any()
        assert container_shuffles_of_channel_data(native) == 0

    def test_shipped_rows_are_bounded_by_the_result(
        self, spark: SparkSession, key_value_store_db, udf_rows
    ):
        # Next to a raw selection, the UDF gets the sum's rows and one presence row per channel
        # feeding it: no raw row of either input, none twice (decision 2).
        def selections(q):
            rpm = q.channel(channel_name="Engine RPM")
            spd = q.channel(channel_name="Vehicle Speed Sensor")
            amb = q.channel(channel_name="Ambient Air Temperature")
            return [(spd + rpm).alias("sum"), amb.max().alias("amb_max")]

        off, on = _solve_both(spark, key_value_store_db, selections, config=_kvs_config())
        _assert_same(on, off)
        rows_on = udf_rows[1]
        spd, rpm = 7, 5
        segments = sum(len(s) for s in on["sum"])
        assert rows_on[(spd, 1)] == segments > 0
        assert rows_on[(spd, PRESENCE_VARIANT)] == rows_on[(rpm, PRESENCE_VARIANT)] == len(on)
        assert {v for (ch, v) in rows_on if ch in (spd, rpm)} == {1, PRESENCE_VARIANT}
        assert RAW_VARIANT not in {v for (ch, v) in rows_on if ch in (spd, rpm)}
