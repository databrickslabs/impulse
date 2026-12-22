# pylint: disable=missing-function-docstring
"""``where`` on another channel and on the same one: planning, the sync pass and solves."""

import math
import re

import pyspark.sql.functions as F
import pyspark.sql.types as T
import pytest
from pyspark.sql import SparkSession

from impulse_query_engine.analyze.metadata.tag_expression import TagSelector
from impulse_query_engine.analyze.metadata.time_series_expression import (
    SeriesType,
    TimeSeriesSelector,
)
from impulse_query_engine.analyze.query.aggregations.stats_aggregator import StatsAggregator
from impulse_query_engine.analyze.query.channels.calculated_channel import CalculatedChannel
from impulse_query_engine.analyze.query.optimizer import (
    PRESENCE_VARIANT,
    RAW_VARIANT,
    VARIANT_COL,
    PushdownContext,
    QueryOptimizer,
)
from impulse_query_engine.analyze.query.optimizer.sync import computes
from tests.conftest import spark
from tests.impulse_query_engine.unit.analyze.query.optimizer import sync_parity
from tests.impulse_query_engine.unit.analyze.query.solvers.default_solver_condition_pushdown_test import (  # noqa: E501
    _assert_udf_free,
    _rows_both,
)
from tests.impulse_query_engine.unit.analyze.query.solvers.default_solver_native_calculated_channels_test import (  # noqa: E501
    _kvs_db_with_channel_id,
)
from tests.impulse_query_engine.unit.analyze.query.solvers.default_solver_native_calculated_channels_test import (  # noqa: E501
    _solve_both as _channels_both,
)
from tests.impulse_query_engine.unit.analyze.query.solvers.default_solver_native_calculated_channels_test import (  # noqa: E501
    udf_calls,
)
from tests.impulse_query_engine.unit.analyze.query.solvers.default_solver_pushdown_test import (
    SAMPLE_SHUFFLE,
    _assert_same,
    _kvs_config,
    _solve_both,
    _unit_conversion_config,
    channel_data_scans,
    container_shuffles_of_channel_data,
    shuffles,
    udf_rows,
)

_DOUBLE = PushdownContext(T.DoubleType(), T.DoubleType())
#: The one shuffle of a sync group's samples: by container, group and chunk.
SYNC_SHUFFLE = re.compile(r"hashpartitioning\(container_id, _ps_group, _ps_chunk, \d+\)")


def sample_shuffles(df) -> list[str]:
    """The shuffles of samples in the executed *df*: the sync pass's and the ordered pass's."""
    return [e for e in shuffles(df) if SYNC_SHUFFLE.fullmatch(e) or e.startswith(SAMPLE_SHUFFLE)]


_WHERE = "where() on (raw_input(alias=False), condition(op=gt, threshold=1.0, alias=False))"


@pytest.fixture
def shuffle_partitions(spark):
    """Several shuffle partitions: with one, Spark plans the sync pass's repartition by
    (container, group, chunk) as a single-partition exchange, without its keys."""
    previous = spark.conf.get("spark.sql.shuffle.partitions")
    spark.conf.set("spark.sql.shuffle.partitions", "4")
    yield
    spark.conf.set("spark.sql.shuffle.partitions", previous)


def _ch(name: str) -> TimeSeriesSelector:
    return TimeSeriesSelector(TagSelector("channel_name") == name)


X, V, Y, W = _ch("x"), _ch("v"), _ch("y"), _ch("w")


def _plan(*selections):
    return QueryOptimizer().optimize(selections, _DOUBLE)


class TestPlanning:
    def test_where_on_another_channel_is_one_variant(self):
        plan = _plan(X.where(V > 1))
        assert plan.describe().startswith(f"variants [1={_WHERE}]")
        assert plan.pushed_selector_ids == {X.selector_id, V.selector_id}
        assert not plan.raw_selector_ids
        # The condition's channel ships nothing of its own; the result ships on x's or v's.
        assert plan.variants_by_selector == {X.selector_id: (1,), V.selector_id: ()}
        (node,) = plan.pushed_nodes
        assert node.any_channel and [s.selector_id for s in node.selectors] == [
            X.selector_id,
            V.selector_id,
        ]

    def test_same_channel_where(self):
        plan = _plan(V.where(V < 100))
        assert plan.pushed_selector_ids == {V.selector_id}
        (node,) = plan.sync_layout.nodes
        assert node.selectors == (V.selector_id, V.selector_id)
        # One channel feeds both roles, as two leaves.
        assert plan.sync_layout.feeds == {V.selector_id: [(1, 1, 0, 1), (1, 1, 1, 2)]}

    @pytest.mark.parametrize(
        "expr, letters",
        [
            (X.where(V > 1) > 3, "S RLK"),
            ((X.where(V > 1) > 3).debounce(2.0).merge_intervals(1.0), "S RLK K K"),
            ((X.where(V > 1) >= 3).filter(2.0), "S RLK R"),
            (X.where(V > 1) * 2 + 1, "S R R"),
            ((X * 2).where((V * 3) > 1), "S"),
        ],
    )
    def test_links_above_and_mapped_leaves(self, expr, letters):
        plan = _plan(expr)
        (pushdown,) = plan.pushdowns_by_variant.values()
        assert " ".join(link.contract.letters for link in pushdown.links) == letters
        assert computes(pushdown) and not plan.raw_selector_ids

    @pytest.mark.parametrize(
        "expr, pushed",
        [
            # Right-hand sides that finish after the container repartition.
            (X.where((V > 1).debounce(2.0)), ["debounce(d=2.0) on condition"]),
            (X.where((V > 1).filter(2.0)), ["filter(d=2.0) on condition"]),
            # A nested where: the inner one is pushed, the outer in pandas.
            (X.where(V > 1).where(Y > 2), ["condition(op=gt, threshold=2.0", "where()"]),
            # An ordered link above: the where is pushed, the resample in pandas.
            (X.where(V > 1).resample(2.0), ["where()"]),
            # Resampled operands.
            (X.resample(2.0).where(V > 1), ["resample", "condition(op=gt, threshold=1.0"]),
            (X.where(V.resample(2.0) > 1), ["condition(op=gt, threshold=1.0, alias=False) on"]),
            # Intervals or points on the left: no where of samples.
            ((X > 2).where(V > 1), ["condition(op=gt, threshold=2.0", "condition(op=gt"]),
        ],
    )
    def test_what_is_not_pushed_as_a_whole(self, expr, pushed):
        plan = _plan(expr)
        assert plan.variant_of(expr) is None
        described = [p.describe() for p in plan.pushdowns_by_variant.values()]
        assert len(described) == len(pushed)
        assert all(any(d.startswith(p) for d in described) for p in pushed)

    def test_where_of_a_points_in_time_channel_stays_in_pandas(self):
        # Its samples are points, not a continuous series: only the condition is pushed down.
        dtc = TimeSeriesSelector(
            TagSelector("channel_name") == "dtc", series_type=SeriesType.POINTS_IN_TIME
        )
        expr = dtc.where(V > 1)
        plan = _plan(expr)
        assert plan.variant_of(expr) is None and plan.sync_layout.is_empty
        assert plan.describe().startswith("variants [1=condition(op=gt, threshold=1.0")
        assert plan.raw_selector_ids == {dtc.selector_id}

    def test_trees_on_other_channels_are_variants_of_one_template(self):
        plan = _plan(X.where(V > 1), Y.where(V > 1), X.where(V > 2))
        pushdowns = list(plan.pushdowns_by_variant.values())
        assert len(pushdowns) == 3
        assert len({p.template for p in pushdowns}) == 1
        # One group: the trees share v.
        assert {node.group for node in plan.sync_layout.nodes} == {1}

    def test_separate_trees_form_separate_groups(self):
        plan = _plan(X.where(V > 1), Y.where(W > 1))
        assert [node.group for node in plan.sync_layout.nodes] == [1, 2]

    def test_operands_stay_candidates_when_a_channel_is_used_raw(self):
        # x is needed raw: the where stays in pandas, its condition is still pushed.
        plan = _plan(X.where(V > 1), X.max())
        assert plan.describe().startswith("variants [1=condition(op=gt, threshold=1.0")
        assert plan.raw_selector_ids == {X.selector_id}
        assert plan.sync_layout.is_empty

    def test_a_refused_where_keeps_the_other_wheres_of_its_condition_channel(self):
        # Refusing x's where leaves v's uses to its condition and y's where: both pushed.
        gated = Y.where(V < 3)
        plan = _plan(X.where(V > 4), X.max(), gated)
        assert plan.variant_of(gated) is not None
        assert plan.raw_selector_ids == {X.selector_id}
        assert len(plan.pushdowns_by_variant) == 2

    def test_condition_channel_used_raw_pushes_nothing_of_it(self):
        plan = _plan(X.where(V > 1), V.max())
        assert plan.is_empty

    def test_map_above_a_shipped_where_is_left_to_pandas(self):
        # Both would ship the where's rows: the map is computed in pandas on them.
        gated = X.where(V > 1)
        plan = _plan(gated, gated * 2)
        assert plan.describe().startswith(f"variants [1={_WHERE}]")
        assert len(plan.pushdowns_by_variant) == 1

    def test_single_channel_chains_of_a_grouped_channel_are_absorbed(self):
        plan = _plan(X.where(V > 1), V > 4, (V < 2).filter(1.0), V.resample(2.0))
        layout = plan.sync_layout
        assert sorted(layout.absorbed) == [2, 3]
        assert [node.base.rule.name for node in layout.nodes] == [
            "where",
            "condition",
            "condition",
        ]
        # The resample stays in the ordered pass.
        assert [g.producer.rule.name for g in plan.producer_groups()] == ["resample"]

    @pytest.mark.parametrize(
        "disabled, pushed",
        [(["condition"], []), (["where"], ["condition(op=gt, threshold=1.0"])],
    )
    def test_disabled_rules(self, disabled, pushed):
        # With the condition rule off the where stops too; with the where rule off the
        # condition is still pushed.
        plan = QueryOptimizer(disabled=disabled).optimize([X.where(V > 1) > 3], _DOUBLE)
        described = [p.describe() for p in plan.pushdowns_by_variant.values()]
        assert len(described) == len(pushed)
        assert all(d.startswith(p) for d, p in zip(described, pushed, strict=True))

    def test_stats_aggregator_event_filters_are_pushed_wheres(self):
        stats = StatsAggregator(
            input_expressions=[X, V], statistics=["max"], event_expression=V > 1
        )
        plan = _plan(stats)
        assert all(plan.variant_of(where) is not None for where in stats.input_expressions)
        assert plan.variant_of(stats.event_expression) is not None
        assert not plan.raw_selector_ids

    def test_no_absorption_where_a_selector_of_the_variant_is_not_grouped(self):
        # v > 4 and w > 4 are one variant; w feeds no tree, so the ordered pass computes it.
        plan = _plan(X.where(V > 1), V > 4, W > 4)
        assert not plan.sync_layout.absorbed
        assert [g.producer.rule.name for g in plan.producer_groups()] == ["condition"]


class TestSolve:
    def test_where_on_another_channel_equals_pandas(
        self, spark: SparkSession, key_value_store_db, udf_rows
    ):
        def selections(q):
            rpm = q.channel(channel_name="Engine RPM")
            spd = q.channel(channel_name="Vehicle Speed Sensor")
            return [spd.where(rpm > 1000).alias("gated"), rpm.where(rpm < 900).alias("low")]

        off, on = _solve_both(spark, key_value_store_db, selections, config=_kvs_config())
        _assert_same(on, off)
        assert any(len(s) > 0 for s in on["gated"]) and any(len(s) > 0 for s in on["low"])
        # The UDF gets the where results only, no raw rows.
        assert RAW_VARIANT not in {v for _, v in udf_rows[1]}

    def test_gated_limits_run_without_the_udf(
        self, spark: SparkSession, key_value_store_db, udf_rows, shuffle_partitions
    ):
        def selections(q):
            rpm = q.channel(channel_name="Engine RPM")
            spd = q.channel(channel_name="Vehicle Speed Sensor")
            return [
                (spd.where(rpm > 900) > 15).alias("fast_running"),
                (spd.where(rpm > 900) <= 5).debounce(2e6).alias("slow_running"),
                (rpm.where(rpm > 900) > 1200).alias("rpm_high"),
                (rpm > 1300).alias("rpm_very_high"),
            ]

        off, on, df_on = _rows_both(spark, key_value_store_db, selections, config=_kvs_config())
        assert on == off
        columns = ("fast_running", "slow_running", "rpm_high", "rpm_very_high")
        assert all(any(len(r[c]) > 0 for r in on) for c in columns)
        assert len(udf_rows) == 1
        _assert_udf_free(df_on)
        # One read in full and one narrow of the channels; one shuffle of the samples, by group.
        assert channel_data_scans(df_on) == [
            "container_id,channel_id,tstart,tend",
            "container_id,channel_id,tstart,tend,value",
        ]
        # All limits of the gated channels run in the sync pass: one shuffle of the samples.
        samples = sample_shuffles(df_on)
        assert len(samples) == 1 and SYNC_SHUFFLE.fullmatch(samples[0]), shuffles(df_on)

    def test_condition_that_never_holds_keeps_every_container(
        self, spark: SparkSession, key_value_store_db
    ):
        def selections(q):
            rpm = q.channel(channel_name="Engine RPM")
            spd = q.channel(channel_name="Vehicle Speed Sensor")
            return [(spd.where(rpm > 1e12) > 0).alias("never")]

        off, on, _ = _rows_both(spark, key_value_store_db, selections, config=_kvs_config())
        assert on == off
        assert len(on) > 0 and all(r["never"] == [] for r in on)

    def test_stats_aggregator_event_filters_run_in_the_sync_pass(
        self, spark: SparkSession, key_value_store_db, udf_rows
    ):
        # Each input is held as input.where(event): both run in the sync pass, so neither
        # channel ships raw rows; the event's intervals come from its condition rows.
        def selections(q):
            rpm = q.channel(channel_name="Engine RPM")
            spd = q.channel(channel_name="Vehicle Speed Sensor")
            stats = StatsAggregator(
                input_expressions=[spd, rpm],
                statistics=["min", "max", "mean"],
                event_expression=rpm > 1000,
            )
            return [stats.alias("stats")]

        off, on = _solve_both(spark, key_value_store_db, selections, config=_kvs_config())
        _assert_same(on, off)
        means = [
            interval["mean"]
            for result in on["stats"]
            for per_input in result["numeric_values"]
            for interval in per_input
        ]
        assert any(math.isfinite(mean) for mean in means)
        assert RAW_VARIANT not in {v for _, v in udf_rows[1]}

    def test_shipped_rows_are_bounded_by_the_result(
        self, spark: SparkSession, key_value_store_db, udf_rows
    ):
        # Next to a raw selection, the UDF gets the where's rows, one presence row per channel
        # feeding it and the raw rows of the other channel: no row of rpm, none twice.
        def selections(q):
            rpm = q.channel(channel_name="Engine RPM")
            spd = q.channel(channel_name="Vehicle Speed Sensor")
            amb = q.channel(channel_name="Ambient Air Temperature")
            return [spd.where(rpm > 1500).alias("gated"), amb.max().alias("amb_max")]

        off, on = _solve_both(spark, key_value_store_db, selections, config=_kvs_config())
        _assert_same(on, off)
        rows_on = udf_rows[1]
        spd, rpm = 7, 5
        assert rows_on[(spd, 1)] == sum(len(s) for s in on["gated"]) > 0
        containers = len(on)
        assert rows_on[(spd, PRESENCE_VARIANT)] == rows_on[(rpm, PRESENCE_VARIANT)] == containers
        assert {v for (ch, v) in rows_on if ch in (spd, rpm)} == {1, PRESENCE_VARIANT}

    def test_aliased_channels_with_unit_conversion(
        self, spark: SparkSession, key_value_store_unit_conversion_db
    ):
        # The gating condition and the gated signal compare and keep converted values.
        def selections(q):
            speed = q.channel_with_alias(channel_alias="vehicle_speed")
            engine = q.channel_with_alias(channel_alias="engine_speed")
            return [
                speed.where(engine > 1500).alias("gated"),
                (speed.where(speed > 20) * 3.6 > 100).alias("fast"),
            ]

        off, on = _solve_both(
            spark,
            key_value_store_unit_conversion_db,
            selections,
            config=_unit_conversion_config(),
        )
        _assert_same(on, off)
        assert any(len(s) > 0 for s in on["gated"])
        assert any(len(i) > 0 for i in on["fast"])

    def test_channel_also_read_by_a_selector_that_is_not_pushed(
        self, spark: SparkSession, key_value_store_unit_conversion_db, udf_rows
    ):
        # The direct and the aliased speed selector resolve to one channel in containers 1 and
        # 2: there, both channels of the where ship raw rows and pandas computes it.  In
        # container 3 the direct selector has no channel.
        def selections(q):
            speed = q.channel(channel_name="Vehicle Speed Sensor")
            engine = q.channel_with_alias(channel_alias="engine_speed")
            maximum = q.channel_with_alias(channel_alias="vehicle_speed").max()
            return [speed.where(engine > 1500).alias("gated"), maximum.alias("speed_max")]

        off, on = _solve_both(
            spark,
            key_value_store_unit_conversion_db,
            selections,
            config=_unit_conversion_config(),
        )
        _assert_same(on, off)
        gated = {c: len(s) for c, s in zip(on["container_id"], on["gated"], strict=True)}
        assert gated[1] + gated[2] > 0
        assert on["speed_max"].notna().all()
        # Raw rows only, except presence rows where the where ran (container 3).
        assert {v for _, v in udf_rows[1]} <= {RAW_VARIANT, PRESENCE_VARIANT}

    def test_where_results_as_native_calculated_channels(
        self, spark: SparkSession, key_value_store_db, udf_calls, shuffle_partitions
    ):
        def channels(q):
            rpm = q.channel(channel_name="Engine RPM")
            spd = q.channel(channel_name="Vehicle Speed Sensor")
            return [
                CalculatedChannel(spd.where(rpm > 1000), {"channel_name": "gated_speed"}),
                CalculatedChannel((rpm * 2).where(rpm < 900), {"channel_name": "idle_rpm"}),
            ]

        rows, native = _channels_both(
            spark, key_value_store_db, channels, udf_calls, config=_kvs_config()
        )
        assert udf_calls == [1, 0]
        assert rows["channel_id"].nunique() == 2 and rows["value"].gt(0).any()
        samples = sample_shuffles(native)
        assert len(samples) == 1 and SYNC_SHUFFLE.fullmatch(samples[0]), shuffles(native)
        assert container_shuffles_of_channel_data(native) == 0

    def test_string_channel_ids(
        self, spark: SparkSession, setup_key_value_store_db, mock_workspace_client
    ):
        # The sync pass keys channels by their silver ids, here strings.
        db = _kvs_db_with_channel_id(spark, mock_workspace_client, "string")
        off, on = _solve_both(
            spark, db, lambda q: [_gated_speed(q).alias("gated")], config=_kvs_config()
        )
        _assert_same(on, off)
        assert any(len(s) > 0 for s in on["gated"])

    def test_string_channel_ids_of_native_calculated_channels(
        self, spark: SparkSession, setup_key_value_store_db, mock_workspace_client, udf_calls
    ):
        db = _kvs_db_with_channel_id(spark, mock_workspace_client, "string")

        def channels(q):
            return [CalculatedChannel(_gated_speed(q), {"channel_name": "gated_speed"})]

        rows, native = _channels_both(spark, db, channels, udf_calls, config=_kvs_config())
        assert udf_calls == [1, 0]
        assert native.schema["channel_id"].dataType == T.StringType()
        assert rows["value"].gt(0).any()


def _gated_speed(q):
    rpm = q.channel(channel_name="Engine RPM")
    return q.channel(channel_name="Vehicle Speed Sensor").where(rpm > 1000)


class TestPass:
    def test_a_comparison_above_a_where_ships_its_pieces(self, spark: SparkSession):
        # 20 consecutive samples above the limit while the gate holds: the comparison's pieces,
        # built per slice as in the ordered pass, ship one row per slice, not one per sample.
        x = ([float(t) for t in range(20)], [float(t + 1) for t in range(20)], [10.0] * 20)
        v = ([0.0], [20.0], [5.0])
        limit = sync_parity.sel("x").where(sync_parity.sel("v") > 1) > 5
        for chunk_rows, pieces in ((1000, 1), (10, 3)):
            shipped = sync_parity.ship(
                spark, {(1, "x"): x, (1, "v"): v}, [limit], T.DoubleType(), chunk_rows
            )
            (vid,) = shipped.plan.pushdowns_by_variant
            rows = shipped.shipped.where(F.col(VARIANT_COL) == vid).count()
            assert 1 <= rows <= pieces
            finished = shipped.finished.where(F.col(VARIANT_COL) == vid).collect()
            assert [(r["tstart"], r["tend"]) for r in finished] == [(0.0, 20.0)]

    def test_raw_fallback_only_where_a_selector_is_raw(self, spark: SparkSession):
        channels = spark.createDataFrame(
            [(1, 1, [X.selector_id]), (1, 2, [V.selector_id])],
            "container_id long, channel_id long, selector_ids array<long>",
        )

        def plan_text(*selections) -> str:
            frame = _plan(*selections).variants_frame(channels, "container_id", "channel_id")
            return frame._jdf.queryExecution().optimizedPlan().toString()

        assert "_sy_fallback" not in plan_text(X.where(V > 1))
        assert "_sy_fallback" in plan_text(X.where(V > 1), Y.max())
