# pylint: disable=missing-function-docstring
"""PushdownPlan: channel variant tagging and native calculated-channel targets."""

import pyspark.sql.functions as F
import pyspark.sql.types as T
import pytest

from impulse_query_engine.analyze.metadata.tag_expression import TagSelector
from impulse_query_engine.analyze.metadata.time_series_expression import TimeSeriesSelector
from impulse_query_engine.analyze.query.channels.calculated_channel import CalculatedChannel
from impulse_query_engine.analyze.query.optimizer import (
    Classifier,
    ConditionPushdownRule,
    LinkContract,
    Phase,
    Pushdown,
    PushdownContext,
    PushdownPlan,
    QueryOptimizer,
    ResamplePushdownRule,
    producer_groups,
)
from tests.conftest import spark

_LONG = PushdownContext(T.LongType(), T.LongType())


def _channel(name, **kwargs):
    return TimeSeriesSelector(TagSelector("channel_name") == name, **kwargs)


def _cc(expr, name):
    return CalculatedChannel(expr, {"channel_name": name})


@pytest.fixture
def selectors():
    return {"pushed": _channel("rpm"), "pushed_2": _channel("spd"), "raw": _channel("temp")}


def test_channel_variants(spark, selectors):
    pushed, pushed_2, raw = selectors["pushed"], selectors["pushed_2"], selectors["raw"]
    plan = QueryOptimizer().optimize(
        [pushed.resample(1e6), pushed_2.resample(5e5), raw.max()], _LONG
    )
    pushed_variant = plan.variants_by_selector[pushed.selector_id]
    pushed_2_variant = plan.variants_by_selector[pushed_2.selector_id]
    cases = {
        "none": ([], [0]),
        "null": ([None], [0]),
        "raw": ([raw.selector_id], [0]),
        "pushed": ([pushed.selector_id], list(pushed_variant)),
        "raw_and_pushed": ([raw.selector_id, pushed.selector_id], [0]),
        "pushed_and_null": ([pushed.selector_id, None], list(pushed_variant)),
        "pushed_twice": ([pushed.selector_id, pushed.selector_id], list(pushed_variant)),
        "two_pushed": (
            [pushed.selector_id, pushed_2.selector_id],
            list(pushed_variant + pushed_2_variant),
        ),
    }
    df = spark.createDataFrame(
        [(name, ids) for name, (ids, _) in cases.items()],
        schema="name string, selector_ids array<long>",
    )
    actual = {
        r["name"]: r["variants"]
        for r in df.select(
            "name", plan.channel_variants(F.col("selector_ids")).alias("variants")
        ).collect()
    }
    assert actual == {name: expected for name, (_, expected) in cases.items()}


def test_channel_selector_ids(spark):
    df = spark.createDataFrame(
        [(0, [7, None, 7, 3]), (1, []), (2, None)], schema="i int, selector_ids array<int>"
    )
    result = df.select("i", PushdownPlan.channel_selector_ids("selector_ids").alias("ids"))
    assert result.schema["ids"].dataType.elementType == T.LongType()
    assert {r["i"]: r["ids"] for r in result.collect()} == {0: [7, 3], 1: [], 2: None}


class TestNativeTargets:
    def test_whole_expression_pushdowns(self, selectors):
        rpm, spd = selectors["pushed"], selectors["pushed_2"]
        aliased = _channel("vehicle_speed", uses_alias=True)
        channels = [
            _cc(rpm.resample(1e6), "rpm_1s"),
            _cc(rpm.resample(1e6), "rpm_1s_copy"),
            _cc(spd.resample(5e5), "spd"),
            _cc(aliased.resample(1e6), "vehicle_speed"),
        ]
        plan = QueryOptimizer().optimize(channels, _LONG)
        v_1s = plan.variant_ids[("resample", (("sample_rate", 1e6),))]
        v_half = plan.variant_ids[("resample", (("sample_rate", 5e5),))]
        assert plan.native_targets(channels) == {
            v_1s: {
                rpm.selector_id: [
                    (channels[0].channel_id, False),
                    (channels[1].channel_id, False),
                ],
                aliased.selector_id: [(channels[3].channel_id, True)],
            },
            v_half: {spd.selector_id: [(channels[2].channel_id, False)]},
        }

    def test_needs_every_selection_to_be_a_whole_pushdown(self, selectors):
        rpm, spd = selectors["pushed"], selectors["pushed_2"]
        native = _cc(rpm.resample(1e6), "rpm_1s")
        # A TSAL UDF stays in pandas.
        for other in (_cc(spd.resample(1e6).apply(lambda s: s * 2), "spd_x2"), spd.resample(1e6)):
            selections = [native, other]
            plan = QueryOptimizer().optimize(selections, _LONG)
            assert not plan.is_empty
            assert plan.native_targets(selections) is None
        assert QueryOptimizer().optimize([native], _LONG).native_targets([]) is None

    def test_maps_convert_in_spark_once(self, selectors):
        rpm = selectors["pushed"]
        aliased = _channel("vehicle_speed", uses_alias=True)
        channels = [
            _cc(rpm * 60, "rpm_per_min"),
            _cc(aliased * 3.6, "vehicle_speed_kmh"),
            _cc(aliased.resample(1e6) * 3.6, "vehicle_speed_kmh_1s"),
        ]
        plan = QueryOptimizer().optimize(
            channels, _LONG, native=lambda p: p.native_targets(channels) is not None
        )
        targets = plan.native_targets(channels)
        assert targets is not None
        # The maps of the aliased channel convert in Spark: the rows are not converted again.
        flags = [
            flag for by_selector in targets.values() for t in by_selector.values() for _, flag in t
        ]
        assert flags == [False, False, False]
        assert [node.converted for node in plan.pushed_nodes] == [False, True, True]

    def test_pushdown_whose_rows_are_not_samples_is_not_native(self, selectors):
        # Intervals are not the rows of a channel.
        channels = [_cc(selectors["pushed"] > 1, "rpm_high")]
        plan = QueryOptimizer().optimize(channels, _LONG)
        assert not plan.is_empty
        assert plan.native_targets(channels) is None

    def test_pushdown_that_finishes_is_not_native(self, selectors):
        # The native rows skip the finishing pass.
        class _Finishing(ResamplePushdownRule):
            def contract(self, pushdown):
                return LinkContract((Phase.CHANNEL, Phase.CONTAINER))

        channels = [_cc(selectors["pushed"].resample(1e6), "rpm_1s")]
        plan = QueryOptimizer([_Finishing()]).optimize(channels, _LONG)
        assert not plan.is_empty
        assert plan.native_targets(channels) is None

    def test_native_targets_match_nodes_by_identity(self, selectors):
        channels = [_cc(selectors["pushed"].resample(1e6), "rpm_1s")]
        plan = QueryOptimizer().optimize(channels, _LONG)
        assert plan.native_targets(channels) is not None
        assert plan.native_targets([_cc(selectors["pushed"].resample(1e6), "rpm_1s")]) is None


def test_a_link_that_converts_is_a_variant_of_its_own():
    # A rule computing on converted values by the selector alone, not by a param.
    class _AliasBlind(ResamplePushdownRule):
        def contract(self, pushdown):
            return LinkContract((Phase.ROW,), converted=pushdown.selector.uses_alias)

    rule = _AliasBlind()
    direct, aliased = _channel("x"), _channel("x", uses_alias=True)
    nodes = [
        (s, Pushdown(rule=rule, selector=s, params=(), consumed=(s,))) for s in (direct, aliased)
    ]
    plan = PushdownPlan.build(nodes, [direct.selector_id])
    assert len(plan.variant_ids) == 2
    assert [node.converted for node in plan.pushed_nodes] == [False, True]


class TestProducerGroups:
    def test_chains_on_one_producer_share_a_group(self):
        x = _channel("x")
        selections = [
            x.resample(2),
            x.resample(2) > 1,
            x.resample(2) <= 1,
            x.resample(3) > 1,
            x > 1,
        ]
        plan = QueryOptimizer().optimize(
            [s.alias(f"s{i}") for i, s in enumerate(selections)], _LONG
        )
        groups = plan.producer_groups()
        # A group's id is its smallest variant.
        assert [(g.id, g.rule.name, sorted(g.variants)) for g in groups] == [
            (1, "resample", [1, 2, 3]),
            (4, "resample", [4]),
            (5, "condition", [5]),
        ]
        shipped, unshipped, plain = groups
        # The producer is the chains' first link, whether it is shipped itself or not.
        assert shipped.producer is plan.pushdowns_by_variant[1]
        assert unshipped.producer is plan.pushdowns_by_variant[4].chain[0]
        assert unshipped.producer.describe() == "resample(sample_rate=3.0)"
        assert plain.producer is plan.pushdowns_by_variant[5]

    def test_two_rules_sharing_a_name_are_rejected(self):
        x = _channel("x")
        first, second = ResamplePushdownRule(), ResamplePushdownRule()
        pushdowns = {
            1: Classifier([first])(x.resample(2)),
            2: Classifier([second, ConditionPushdownRule()])(x.resample(2) > 1),
        }
        with pytest.raises(ValueError, match="two different pushdown rules"):
            producer_groups(pushdowns)
