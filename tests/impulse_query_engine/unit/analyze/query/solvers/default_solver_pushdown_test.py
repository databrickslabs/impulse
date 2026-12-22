# pylint: disable=missing-function-docstring
"""DefaultSolver with ``enable_pushdown``: identical results, fewer rows into the UDF."""

import dataclasses
import logging
import re
from collections import Counter
from functools import partial

import numpy as np
import numpy.testing as nptest
import pandas as pd
import pyspark.sql.functions as F
import pyspark.sql.types as T
import pytest
from pyspark.serializers import CloudPickleSerializer
from pyspark.sql import SparkSession

from impulse_query_engine.analyze.metadata.tag_expression import TagSelector
from impulse_query_engine.analyze.metadata.time_series_expression import TimeSeriesSelector
from impulse_query_engine.analyze.query.channels.calculated_channel import CalculatedChannel
from impulse_query_engine.analyze.query.optimizer import (
    PRESENCE_VARIANT,
    RAW_VARIANT,
    VARIANT_COL,
    Classifier,
    DebouncePushdownRule,
    FilterPushdownRule,
    IntervalAndPushdownRule,
    IntervalOrPushdownRule,
    LinkContract,
    MapPushdownRule,
    MergeIntervalsPushdownRule,
    Phase,
    PushdownContext,
    PushdownPlan,
    PushdownRule,
    PushedNode,
    QueryOptimizer,
    ConditionPushdownRule,
    ResamplePushdownRule,
    SeriesArithmeticPushdownRule,
    SeriesComparisonPushdownRule,
    Shape,
    WherePushdownRule,
)
from impulse_query_engine.analyze.query.solvers.default_solver import (
    DefaultSolver,
    TimeSeriesCache,
)
from impulse_query_engine.analyze.query.solvers.solver_config import (
    ChannelMappingConfig,
    SolverConfig,
    TableConfig,
)
from impulse_query_engine.measurement_db import MeasurementDB, MeasurementDBConfig
from impulse_query_engine.model.series.intervals import Intervals
from impulse_query_engine.model.series.sample_series import SampleSeries
from tests.conftest import spark
from tests.impulse_query_engine.unit.analyze.query.optimizer.pipeline_helpers import DiffRule

RATE = 1e7  # 10 s; the fixture channels are sampled roughly every 0.9 s
_LONG_TIMES = PushdownContext(T.LongType(), T.LongType())


def _kvs_config() -> SolverConfig:
    return SolverConfig(
        project_id="SAMPLE_PROJECT",
        container_tags=TableConfig(column_name_mapping={"element_id": "key"}),
        container_metrics=TableConfig(column_name_mapping={"project": "project_id"}),
        channel_mapping=ChannelMappingConfig(),
    )


def _unit_conversion_config() -> SolverConfig:
    return SolverConfig(
        project_id="SAMPLE_PROJECT",
        container_metrics=TableConfig(column_name_mapping={"project": "project_id"}),
        channel_mapping=ChannelMappingConfig(filters={"toolbox_id": "container_concept"}),
    )


#: ``pushdown_chunk_rows`` of a few samples, so channels span many chunks.
SMALL_CHUNKS = 7


def _final_plan(df) -> str:
    """The final physical plan of *df*, which must have been executed (e.g. collected)."""
    return df._jdf.queryExecution().executedPlan().toString().split("== Initial Plan ==")[0]


def channel_data_scans(df) -> list[str]:
    """Columns of each channels-table scan in the final plan of the executed *df*."""
    return sorted(
        re.sub(r"#\d+L?", "", columns)
        for columns in re.findall(r"FileScan parquet \S+\.channels\[([^\]]*)\]", _final_plan(df))
    )


def shuffles(df) -> list[str]:
    """Partitionings of the shuffles in the final plan of the executed *df* (reuses once)."""
    return [
        re.sub(r"#\d+L?", "", e)
        for e in re.findall(r"(?<=- )Exchange (\w+\([^)]*\))", _final_plan(df))
    ]


def container_shuffles_of_channel_data(df) -> int:
    """Shuffles by container alone that read the channels table, in the executed *df*."""
    lines = _final_plan(df).splitlines()

    def depth(line: str) -> int:
        return len(line) - len(line.lstrip(" :+-"))

    count = 0
    for i, line in enumerate(lines):
        if re.search(r"- Exchange hashpartitioning\(container_id#\d+L?, \d+\)", line):
            subtree = []
            for below in lines[i + 1 :]:
                if depth(below) <= depth(line):
                    break
                subtree.append(below)
            count += any(re.search(r"FileScan parquet \S+\.channels\[", b) for b in subtree)
    return count


#: Pushed channels: one full read, and one narrow read for the series boundaries.
PUSHED_SCANS = [
    "container_id,channel_id,tstart,tend",
    "container_id,channel_id,tstart,tend,value",
]
#: Channels also used raw add one read.
MIXED_SCANS = sorted([*PUSHED_SCANS, "container_id,channel_id,tstart,tend,value"])
#: The one shuffle of the pushed samples: by channel and chunk, once per sample.
SAMPLE_SHUFFLE = "hashpartitioning(container_id, channel_id, _pd_chunk"


@pytest.fixture
def udf_rows(monkeypatch):
    """Rows reaching the grouped-map UDF, per solve: ``{(channel_id, variant): count}``."""
    recorded: list[Counter] = []
    original = DefaultSolver._apply_grouped_map

    def _recording(self, joined_df, *args, **kwargs):
        has_variants = VARIANT_COL in joined_df.columns
        cols = ["channel_id", VARIANT_COL] if has_variants else ["channel_id"]
        counts = Counter()
        for row in joined_df.groupBy(*cols).count().collect():
            variant = row[VARIANT_COL] if has_variants else None
            counts[(row["channel_id"], variant)] += row["count"]
        recorded.append(counts)
        return original(self, joined_df, *args, **kwargs)

    monkeypatch.setattr(DefaultSolver, "_apply_grouped_map", _recording)
    return recorded


def _solve_both(spark, db, make_selections, **solver_kwargs) -> tuple[pd.DataFrame, pd.DataFrame]:
    """``toPandas`` results with pushdown off and on, sorted by container."""
    results = []
    for enable_pushdown in (False, True):
        solver = DefaultSolver(
            spark,
            enable_pushdown=enable_pushdown,
            pushdown_chunk_rows=SMALL_CHUNKS,
            **solver_kwargs,
        )
        query = db.query
        pdf = query.select(*make_selections(query)).toPandas(spark, solver=solver)
        results.append(pdf.sort_values("container_id").reset_index(drop=True))
    return results[0], results[1]


def _assert_same(actual, expected):
    assert list(actual.columns) == list(expected.columns)
    assert len(actual) == len(expected) > 0
    for col in expected.columns:
        for a, e in zip(actual[col], expected[col], strict=True):
            if isinstance(e, SampleSeries):
                assert isinstance(a, SampleSeries)
                nptest.assert_array_equal(a.tstarts, e.tstarts)
                nptest.assert_array_equal(a.tends, e.tends)
                nptest.assert_array_equal(a.values, e.values)
            else:
                nptest.assert_equal(a, e)


def _derived_rows(pdf: pd.DataFrame, col: str) -> int:
    return sum(len(s) for s in pdf[col])


class TestIdenticalResults:
    def test_channel_also_read_by_a_selector_that_is_not_pushed(
        self, spark: SparkSession, key_value_store_unit_conversion_db, udf_rows
    ):
        # A direct and an aliased selector resolve to the same channel, so its rows carry
        # both selector ids. Only the direct one is pushed down: the channel ships its raw
        # rows only, and the pushed resample falls back to them.
        def selections(q):
            return [
                q.channel(channel_name="Vehicle Speed Sensor").resample(RATE).alias("speed"),
                q.channel_with_alias(channel_alias="vehicle_speed").max().alias("speed_max"),
            ]

        resampled, maximum = selections(key_value_store_unit_conversion_db.query)
        plan = QueryOptimizer().optimize([resampled, maximum], _LONG_TIMES)
        assert plan.variant_of(resampled) is not None
        assert plan.raw_selector_ids == {maximum.get_selectors()[0].selector_id}

        off, on = _solve_both(
            spark,
            key_value_store_unit_conversion_db,
            selections,
            config=_unit_conversion_config(),
        )
        _, rows_on = udf_rows
        assert {variant for _, variant in rows_on} == {RAW_VARIANT}
        _assert_same(on, off)
        # Container 3 has no "Vehicle Speed Sensor"; there the alias resolves to another
        # channel. In the others the resample is served from the raw rows.
        resampled_in = {
            c for c, s in zip(on["container_id"], on["speed"], strict=True) if len(s) > 1
        }
        assert resampled_in == {1, 2}
        assert on["speed_max"].notna().all()

    def test_resample_only(self, spark: SparkSession, key_value_store_db, udf_rows):
        off, on = _solve_both(
            spark,
            key_value_store_db,
            lambda q: [q.channel(channel_name="Engine RPM").resample(RATE).alias("rpm")],
            config=_kvs_config(),
        )
        _assert_same(on, off)
        assert all(np.isfinite(s.values).all() and len(s) > 1 for s in on["rpm"])

        rows_off, rows_on = udf_rows
        assert set(rows_on) == {(5, 1)}
        assert rows_on[(5, 1)] == _derived_rows(off, "rpm") < rows_off[(5, None)] / 5

    def test_pushed_channels_are_read_twice_and_shuffled_by_chunk(
        self, spark: SparkSession, key_value_store_db
    ):
        q = key_value_store_db.query
        result = q.select(q.channel(channel_name="Engine RPM").resample(RATE).alias("rpm")).solve(
            spark,
            solver=DefaultSolver(
                spark,
                config=_kvs_config(),
                enable_pushdown=True,
                pushdown_chunk_rows=SMALL_CHUNKS,
            ),
        )
        assert len(result.collect()) > 0  # executes result's own plan, which the checks read
        assert channel_data_scans(result) == PUSHED_SCANS
        samples = [e for e in shuffles(result) if "_pd_chunk" in e]
        assert len(samples) == 1 and samples[0].startswith(SAMPLE_SHUFFLE)
        # The grouped-map UDF still groups the shipped rows by container.
        assert container_shuffles_of_channel_data(result) == 1

    def test_channels_used_raw_add_one_read(self, spark: SparkSession, key_value_store_db):
        q = key_value_store_db.query
        result = q.select(
            q.channel(channel_name="Engine RPM").resample(RATE).alias("rpm"),
            q.channel(channel_name="Vehicle Speed Sensor").max().alias("speed_max"),
        ).solve(
            spark,
            solver=DefaultSolver(
                spark,
                config=_kvs_config(),
                enable_pushdown=True,
                pushdown_chunk_rows=SMALL_CHUNKS,
            ),
        )
        rows = result.collect()
        assert rows and all(row["speed_max"] > 0 for row in rows)
        assert channel_data_scans(result) == MIXED_SCANS

    def test_raw_use_of_the_same_channel_ships_raw_rows_only(
        self, spark: SparkSession, key_value_store_db, udf_rows
    ):
        def selections(q):
            rpm = q.channel(channel_name="Engine RPM")
            return [rpm.resample(RATE).alias("rpm_10s"), rpm.max().alias("rpm_max")]

        off, on = _solve_both(spark, key_value_store_db, selections, config=_kvs_config())
        _assert_same(on, off)
        rows_off, rows_on = udf_rows
        # Nothing is pushed down, so the frame keeps today's shape.
        assert rows_on == rows_off

    def test_mixed_channels(self, spark: SparkSession, key_value_store_db, udf_rows):
        def selections(q):
            rpm = q.channel(channel_name="Engine RPM")
            spd = q.channel(channel_name="Vehicle Speed Sensor")
            return [
                rpm.resample(RATE).alias("rpm_10s"),
                spd.max().alias("spd_max"),
                spd.resample(RATE).alias("spd_10s"),
            ]

        off, on = _solve_both(spark, key_value_store_db, selections, config=_kvs_config())
        _assert_same(on, off)
        rows_off, rows_on = udf_rows
        assert rows_on == {
            (7, RAW_VARIANT): rows_off[(7, None)],
            (5, 1): _derived_rows(off, "rpm_10s"),
        }

    def test_two_rates_and_nested_ops(self, spark: SparkSession, key_value_store_db, udf_rows):
        def selections(q):
            rpm = q.channel(channel_name="Engine RPM")
            return [
                rpm.resample(RATE).cumtrapz().alias("rpm_integral"),
                (rpm.resample(RATE / 2) > 1500).alias("rpm_high"),
                rpm.resample(RATE / 2).mean().alias("rpm_mean"),
            ]

        off, on = _solve_both(spark, key_value_store_db, selections, config=_kvs_config())
        _assert_same(on, off)
        assert any(len(intervals) > 0 for intervals in on["rpm_high"])
        _, rows_on = udf_rows
        # Resamples at both rates, and the comparison on the second one: its intervals
        # and the channel's presence row.
        assert set(rows_on) == {(5, 1), (5, 2), (5, 3), (5, PRESENCE_VARIANT)}

    def test_aliased_selector_with_unit_conversion(
        self, spark: SparkSession, key_value_store_unit_conversion_db, udf_rows
    ):
        def selections(q):
            speed = q.channel_with_alias(channel_alias="vehicle_speed")
            return [speed.resample(RATE).alias("speed_10s")]

        off, on = _solve_both(
            spark, key_value_store_unit_conversion_db, selections, config=_unit_conversion_config()
        )
        _assert_same(on, off)
        _, rows_on = udf_rows
        assert {variant for _, variant in rows_on} == {1}

    def test_alongside_points_in_time_selection(
        self, spark: SparkSession, basic_narrow_db, udf_rows
    ):
        def selections(q):
            amb = q.channel(channel_name="Ambient Air Temperature")
            dtc_count = q.poi_channel(channel_name="DTC_count")
            rpm = q.channel(channel_name="Engine RPM")
            return [
                amb.where(dtc_count.to_points_in_time()).alias("sampled"),
                rpm.resample(RATE).alias("rpm_10s"),
            ]

        off, on = _solve_both(spark, basic_narrow_db, selections)
        _assert_same(on, off)
        _, rows_on = udf_rows
        assert rows_on[(91, RAW_VARIANT)] == 3  # POI rows keep the raw variant
        assert {variant for (ch, variant) in rows_on if ch == 5} == {1}

    def test_raw_data_with_trailing_point(
        self, spark: SparkSession, setup_raw_channels_db, mock_workspace_client
    ):
        tables = {
            name: spark.read.table(f"spark_catalog.silver_raw.{name}")
            for name in ("container_metrics", "channel_metrics", "channels")
        }
        db = MeasurementDB(MeasurementDBConfig.for_debug(tables), ws=mock_workspace_client)
        off, on = _solve_both(
            spark,
            db,
            lambda q: [q.channel(channel_name="Engine RPM").resample(2e6).alias("rpm")],
            is_raw_data=True,
        )
        _assert_same(on, off)
        rpm = on["rpm"].iloc[0]
        assert rpm.tstarts[-1] == rpm.tends[-1]  # the series ends on a point

    @pytest.mark.parametrize("channel_id_type", ["int", "string"])
    def test_channel_id_types(
        self,
        spark: SparkSession,
        setup_key_value_store_db,
        mock_workspace_client,
        udf_rows,
        channel_id_type,
    ):
        tables = {
            name: spark.read.table(f"spark_catalog.silver_key_value_store.{name}")
            for name in ("container_tags", "container_metrics", "channel_metrics", "channels")
        }
        for name in ("channel_metrics", "channels"):
            tables[name] = tables[name].withColumn(
                "channel_id", F.col("channel_id").cast(channel_id_type)
            )
        db = MeasurementDB(MeasurementDBConfig.for_debug(tables), ws=mock_workspace_client)
        off, on = _solve_both(
            spark,
            db,
            lambda q: [q.channel(channel_name="Engine RPM").resample(RATE).alias("rpm")],
            config=_kvs_config(),
        )
        _assert_same(on, off)
        assert all(np.isfinite(s.values).all() and len(s) > 1 for s in on["rpm"])
        _, rows_on = udf_rows
        assert {variant for _, variant in rows_on} == {1}


class TestRowRule:
    """A selector never ships rows to the pandas UDF that it ships anyway."""

    @pytest.mark.parametrize(
        ("make", "variants"),
        [
            # One map alone ships the raw row count, computed in Spark.
            (lambda rpm: [(rpm * 60).alias("rpm_k")], {1}),
            # The map next to a resample would ship raw count plus more: raw rows, no plan.
            (lambda rpm: [(rpm * 60).alias("rpm_k"), rpm.resample(RATE).alias("rpm")], {None}),
            # A map of the shipped resample would ship its rows twice: only the resample.
            (
                lambda rpm: [
                    (rpm.resample(RATE) * 60).alias("rpm_k"),
                    rpm.resample(RATE).alias("rpm"),
                ],
                {1},
            ),
            # Under a comparison the map ships the intervals (and presence rows) only.
            (
                lambda rpm: [((rpm * 60) > 90_000).alias("high"), rpm.resample(RATE).alias("rpm")],
                {PRESENCE_VARIANT, 1, 2},
            ),
        ],
    )
    def test_rows_reaching_the_udf(self, spark, key_value_store_db, udf_rows, make, variants):
        def selections(q):
            return make(q.channel(channel_name="Engine RPM"))

        off, on = _solve_both(spark, key_value_store_db, selections, config=_kvs_config())
        _assert_same(on, off)
        _, rows_on = udf_rows
        assert {variant for _, variant in rows_on} == variants
        raw = sum(udf_rows[0].values())
        assert 0 < sum(rows_on.values()) <= raw


class TestCalculatedChannels:
    def test_calculated_channel_with_resample(
        self, spark: SparkSession, key_value_store_db, udf_rows
    ):
        results = []
        for enable_pushdown in (False, True):
            q = key_value_store_db.query
            rpm = q.channel(channel_name="Engine RPM")
            # A TSAL UDF stays in pandas: the UDF reads the resampled rows.
            expr = rpm.resample(RATE).apply(lambda series: series * 2)
            channel = CalculatedChannel(expr, {"channel_name": "rpm_x2"})
            solver = DefaultSolver(spark, config=_kvs_config(), enable_pushdown=enable_pushdown)
            df = q.select(channel).solve_calculated_channels(spark, solver=solver)
            results.append(
                df.drop("identity")
                .toPandas()
                .sort_values(["container_id", "tstart"])
                .reset_index(drop=True)
            )
        off, on = results
        assert len(off) > 0
        assert off["value"].gt(0).any()
        pd.testing.assert_frame_equal(on, off)
        assert set(udf_rows[1]) == {(5, 1)}


class TestTimeSeriesCacheVariants:
    """Channel 5 carries raw rows (variant 0) and ``resample(10)`` rows (variant 1)."""

    def _cache(
        self, rule, node, derived_rows: bool = True, matched: bool = True
    ) -> TimeSeriesCache:
        pushdown = Classifier([rule])(node)
        sid = pushdown.selector.selector_id
        plan = PushdownPlan.build([(node, pushdown)], [sid])
        pdf = pd.DataFrame(
            {
                "container_id": [1] * 5,
                "channel_id": [5] * 5,
                VARIANT_COL: [1, 1, 0, 0, 0],
                "tstart": [0, 10, 0, 5, 10],
                "tend": [10, 20, 5, 10, 20],
                "value": [1.0, 3.0, 1.0, 2.0, 3.0],
                "conversion_factor": [2.0] * 5,
                "selector_ids": [[sid], None, None, None, None],
            }
        )
        if not derived_rows:
            # The channel matches, but this container ships no derived rows for it.
            pdf = pdf.iloc[2:].reset_index(drop=True)
            pdf.at[0, "selector_ids"] = [sid]
            pdf[VARIANT_COL] = RAW_VARIANT
        if not matched:
            # Channel 5 belongs to another selector: the node's selector matches nothing.
            pdf.at[0, "selector_ids"] = [sid + 1]
        col_map = {
            "cid": "container_id",
            "ch": "channel_id",
            "ts": "tstart",
            "te": "tend",
            "val": "value",
            "conv": "conversion_factor",
        }
        return TimeSeriesCache(pdf, col_map=col_map, pushed=plan.pushed_nodes)

    def test_raw_and_derived_rows_are_served_separately(self):
        node = _rpm().resample(10)
        cache = self._cache(ResamplePushdownRule(), node)
        assert VARIANT_COL not in cache.mdf.columns
        nptest.assert_array_equal(cache.load_blob(1, 5).tstarts, [0, 5, 10])
        derived = node.build(cache)
        nptest.assert_array_equal(derived.tstarts, [0, 10])
        nptest.assert_array_equal(derived.values, [1.0, 3.0])

    def test_conversion_factor_applies_to_aliased_derived_rows(self):
        node = _rpm(uses_alias=True).resample(10)
        cache = self._cache(ResamplePushdownRule(), node)
        nptest.assert_array_equal(node.build(cache).values, [2.0, 6.0])

    def test_other_nodes_are_evaluated_from_raw_rows(self):
        rpm = _rpm()
        cache = self._cache(ResamplePushdownRule(), rpm.resample(10))
        other_rate = rpm.resample(5)  # not part of the plan
        assert cache.materialized(other_rate) is None
        nptest.assert_array_equal(other_rate.build(cache).tstarts, [0, 5, 10, 15])
        # Served by identity: an equal but separate node is not pushed down.
        assert cache.materialized(rpm.resample(10)) is None

    def test_falls_back_to_raw_rows_without_derived_rows(self):
        # E.g. the channel is also read by a selector that is not pushed down.
        node = _rpm().resample(10)
        cache = self._cache(ResamplePushdownRule(), node, derived_rows=False)
        assert cache.materialized(node) is None
        result, from_raw = node.build(cache), _rpm().resample(10).build(cache)
        assert len(result) == 2
        nptest.assert_array_equal(result.tstarts, from_raw.tstarts)
        nptest.assert_array_equal(result.values, from_raw.values)

    def test_node_without_a_matching_channel_is_evaluated_normally(self):
        node = _rpm().resample(10)
        cache = self._cache(ResamplePushdownRule(), node, matched=False)
        assert cache.materialized(node) is None
        result = node.build(cache)
        assert isinstance(result, SampleSeries) and len(result) == 0

    def test_shape_decides_the_result_type(self):
        # Any rule's rows are decoded by the codec of the shape its pushdown emits.
        class _IntervalsRule(ResamplePushdownRule):
            name = "not_built_in"

            def contract(self, pushdown):
                return LinkContract((Phase.CHANNEL,), emits=Shape.INTERVALS)

        node = _rpm().resample(10)
        result = self._cache(_IntervalsRule(), node).materialized(node)
        assert isinstance(result, Intervals)
        nptest.assert_array_equal(result.tstarts, [0, 10])
        nptest.assert_array_equal(result.tends, [10, 20])

    def test_the_udf_does_not_classify(self):
        matched = []

        class _Recording(ResamplePushdownRule):
            def match(self, node, operand):
                matched.append(node)
                return super().match(node, operand)

        resampled = _rpm().resample(10)
        cache = self._cache(_Recording(), resampled)
        matched.clear()
        integral = resampled.cumtrapz().build(cache)
        assert matched == []
        nptest.assert_array_equal(integral.tstarts, [0, 10])

    def test_optimizer_default_rules(self):
        assert [type(r) for r in QueryOptimizer().rules] == [
            ResamplePushdownRule,
            ConditionPushdownRule,
            MapPushdownRule,
            DebouncePushdownRule,
            MergeIntervalsPushdownRule,
            FilterPushdownRule,
            WherePushdownRule,
            IntervalAndPushdownRule,
            IntervalOrPushdownRule,
            SeriesArithmeticPushdownRule,
            SeriesComparisonPushdownRule,
        ]


def _rpm(uses_alias: bool = False) -> TimeSeriesSelector:
    return TimeSeriesSelector(TagSelector("channel_name") == "rpm", uses_alias=uses_alias)


def _contains(value, types) -> bool:
    """Whether *value*, or a list, tuple, dict or dataclass inside it, holds an instance of
    *types*."""
    if isinstance(value, types):
        return True
    if isinstance(value, list | tuple):
        return any(_contains(v, types) for v in value)
    if isinstance(value, dict):
        return any(_contains(v, types) for v in value.values())
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return any(_contains(getattr(value, f.name), types) for f in dataclasses.fields(value))
    return False


def test_the_udf_gets_the_pushed_nodes_not_the_plan(spark: SparkSession):
    """Pickled like Spark Connect does, the payload's nodes are the selections' nodes."""
    resampled = _rpm().resample(10)
    selections = [resampled.cumtrapz().alias("distance"), resampled.alias("rpm_10")]
    plan = QueryOptimizer().optimize(selections, _LONG_TIMES)
    assert len(plan.pushed_nodes) == 1 and plan.pushed_nodes[0].node is resampled
    udf = partial(
        DefaultSolver._solve_udf,
        selections=selections,
        col_map={},
        pushed=plan.pushed_nodes,
    )
    assert not _contains(list(udf.keywords.values()), (PushdownPlan, PushdownRule))
    # The check looks inside the entries: a shipped rule object would be found.
    assert _contains(
        [PushedNode(resampled, ResamplePushdownRule(), Shape.SAMPLES, ())], PushdownRule
    )

    serializer = CloudPickleSerializer()
    loaded, _ = serializer.loads(serializer.dumps((udf, None)))
    (entry,) = loaded.keywords["pushed"]
    distance, rpm_10 = loaded.keywords["selections"]
    assert entry.node is distance.args[0] and entry.node is rpm_10
    assert entry.selectors[0] is rpm_10.args[0]
    assert (entry.variant, entry.shape) == (1, Shape.SAMPLES)


def test_the_udf_decodes_rules_that_are_not_built_in(
    spark: SparkSession, key_value_store_db, udf_rows
):
    def solve(optimizer):
        solver = DefaultSolver(
            spark, config=_kvs_config(), enable_pushdown=True, pushdown_chunk_rows=SMALL_CHUNKS
        )
        solver.optimizer = optimizer
        q = key_value_store_db.query
        selection = q.channel(channel_name="Engine RPM").diff().alias("rpm_diff")
        pdf = q.select(selection).toPandas(spark, solver=solver)
        return pdf.sort_values("container_id").reset_index(drop=True)

    in_pandas = solve(None)
    pushed = solve(QueryOptimizer([DiffRule()]))
    # The UDF got the derived rows only and decoded them by their shape.
    assert udf_rows[0] and all(variant is None for _, variant in udf_rows[0])
    assert udf_rows[1] and all(variant == 1 for _, variant in udf_rows[1])
    _assert_same(pushed, in_pandas)
    assert any(np.any(series.values != 0) for series in pushed["rpm_diff"])


def test_pushdown_chunk_rows_must_be_positive(spark: SparkSession):
    with pytest.raises(ValueError, match="pushdown_chunk_rows must be >= 1"):
        DefaultSolver(spark, enable_pushdown=True, pushdown_chunk_rows=0)


@pytest.mark.parametrize("enable_pushdown", [False, True])
def test_unknown_disabled_pushdown_rules_are_rejected(spark: SparkSession, enable_pushdown):
    with pytest.raises(ValueError, match="unknown pushdown rules \\['wher'\\]; available"):
        DefaultSolver(spark, enable_pushdown=enable_pushdown, disabled_pushdown_rules=["wher"])


def test_disabled_pushdown_rules_are_not_in_the_optimizer(spark: SparkSession):
    solver = DefaultSolver(spark, enable_pushdown=True, disabled_pushdown_rules=["map"])
    assert "map" not in {rule.name for rule in solver.optimizer.rules}
    assert "condition" in {rule.name for rule in solver.optimizer.rules}


def test_disabling_every_rule_turns_pushdown_off(spark: SparkSession):
    every_rule = [rule.name for rule in QueryOptimizer().rules]
    solver = DefaultSolver(spark, enable_pushdown=True, disabled_pushdown_rules=every_rule)
    assert solver.optimizer is None


def test_disabled_pushdown_rules_without_pushdown_warn(spark: SparkSession, caplog):
    with caplog.at_level(logging.WARNING):
        solver = DefaultSolver(spark, disabled_pushdown_rules=["map"])
    assert solver.optimizer is None
    assert "disabled_pushdown_rules ['map'] has no effect" in caplog.text


@pytest.mark.parametrize(
    ("solver_kwargs", "expected"), [({}, 500_000), ({"pushdown_chunk_rows": 9}, 9)]
)
def test_pushdown_chunk_rows_reaches_the_pipeline(
    spark: SparkSession, key_value_store_db, monkeypatch, solver_kwargs, expected
):
    from impulse_query_engine.analyze.query.solvers import default_solver

    seen = []

    def recording(*args, chunk_rows, **kwargs):
        seen.append(chunk_rows)
        return apply(*args, chunk_rows=chunk_rows, **kwargs)

    apply = default_solver.apply_pushdowns
    monkeypatch.setattr(default_solver, "apply_pushdowns", recording)
    q = key_value_store_db.query
    solver = DefaultSolver(spark, config=_kvs_config(), enable_pushdown=True, **solver_kwargs)
    result = q.select(q.channel(channel_name="Engine RPM").resample(RATE).alias("rpm")).solve(
        spark, solver=solver
    )
    assert len(result.collect()) > 0
    assert seen and set(seen) == {expected}


class _CompleteRule(PushdownRule):
    name = "complete"

    def match(self, node, operand):
        return None

    def emit(self, ctx):
        return None

    def contract(self, pushdown):
        return LinkContract((Phase.CHANNEL,))


@pytest.mark.parametrize("missing", ["match", "emit", "contract"])
def test_every_rule_must_implement_match_emit_and_contract(missing):
    _CompleteRule()
    members = {
        k: v for k, v in vars(_CompleteRule).items() if k != missing and not k.startswith("__")
    }
    incomplete = type("_Incomplete", (PushdownRule,), members)
    with pytest.raises(TypeError, match=missing):
        incomplete()
