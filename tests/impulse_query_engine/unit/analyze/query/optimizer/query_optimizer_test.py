# pylint: disable=missing-function-docstring
"""Planning tests for the rule-based pushdown optimizer (no data involved)."""

import math
import pickle

import pyspark.sql.types as T
import pytest
from pyspark import cloudpickle

from impulse_query_engine.analyze.metadata.tag_expression import TagSelector
from impulse_query_engine.analyze.metadata.time_series_expression import (
    SeriesType,
    TimeSeriesExpression,
    TimeSeriesOp,
    TimeSeriesSelector,
)
from impulse_query_engine.analyze.query.aggregations.histogram import HistogramDuration
from impulse_query_engine.analyze.query.aggregations.stats_aggregator import StatsAggregator
from impulse_query_engine.analyze.query.channels.calculated_channel import CalculatedChannel
from impulse_query_engine.analyze.query.events.sequence_of_events_expression import (
    SequenceOfEventsExpression,
)
from impulse_query_engine.analyze.query.optimizer import (
    LinkContract,
    Phase,
    Pushdown,
    PushdownContext,
    PushdownPlan,
    QueryOptimizer,
    ResamplePushdownRule,
    Shape,
)
from impulse_query_engine.analyze.query.optimizer.traversal import Classifier, discover

_LONG = PushdownContext(T.LongType(), T.LongType())
_DOUBLE = PushdownContext(T.DoubleType(), T.DoubleType())


def _channel(name: str, **kwargs) -> TimeSeriesSelector:
    return TimeSeriesSelector(TagSelector("channel_name") == name, **kwargs)


def _plan(*selections, context=_LONG, rules=None):
    return QueryOptimizer(rules).optimize(selections, context)


@pytest.fixture
def rpm():
    return _channel("rpm")


@pytest.fixture
def spd():
    return _channel("spd")


class TestPolicy:
    def test_resample_only_selection_is_pushed(self, rpm):
        plan = _plan(rpm.resample(1e6))
        assert not plan.is_empty
        assert plan.pushed_selector_ids == {rpm.selector_id}
        assert plan.raw_selector_ids == frozenset()
        assert [p.describe() for p in plan.pushdowns_by_variant.values()] == [
            "resample(sample_rate=1000000.0)"
        ]

    def test_raw_use_in_another_selection_blocks_pushdown(self, rpm):
        assert _plan(rpm.resample(1e6), rpm.max()).is_empty

    def test_raw_use_in_the_same_expression_blocks_pushdown(self, rpm):
        assert _plan(rpm.resample(1e6) + rpm).is_empty

    def test_other_channels_keep_raw_data(self, rpm, spd):
        plan = _plan(rpm.resample(1e6), spd.max(), spd.resample(1e6))
        assert plan.pushed_selector_ids == {rpm.selector_id}
        assert plan.raw_selector_ids == {spd.selector_id}

    def test_two_rates_give_two_variants(self, rpm):
        plan = _plan(rpm.resample(1e6), rpm.resample(1e5))
        assert set(plan.variant_ids.values()) == {1, 2}
        assert plan.variants_by_selector == {rpm.selector_id: (1, 2)}

    def test_equivalent_calls_share_one_variant(self, rpm):
        plan = _plan(rpm.resample(1e6), rpm.resample(sample_rate=1_000_000))
        assert plan.variants_by_selector == {rpm.selector_id: (1,)}

    def test_equal_selectors_built_separately_are_one_selector(self):
        plan = _plan(_channel("rpm").resample(1e6), _channel("rpm").max())
        assert plan.is_empty

    def test_node_shared_across_selections_and_branches(self, rpm):
        resampled = rpm.resample(1e6)
        plan = _plan(resampled + resampled, resampled.cumtrapz())
        assert plan.pushed_selector_ids == {rpm.selector_id}
        # Recorded once for the UDF, however often the node object occurs.
        (entry,) = plan.pushed_nodes
        assert entry.node is resampled and (entry.variant, entry.shape) == (1, Shape.SAMPLES)
        # The selector the rule computes from, as the very object in the tree.
        assert len(entry.selectors) == 1 and entry.selectors[0] is rpm
        assert plan.variant_of(resampled)[1] == 1

    def test_pushed_nodes_are_matched_by_identity(self, rpm):
        resampled = rpm.resample(1e6)
        plan = _plan(resampled)
        assert plan.variant_of(resampled) is not None
        assert plan.variant_of(rpm.resample(1e6)) is None

    def test_non_expression_selection_gives_empty_plan(self, rpm):
        assert _plan(rpm.resample(1e6), object()).is_empty


class TestRowRule:
    """A map adds no rows to what a selector ships to the pandas UDF."""

    def test_map_alone_is_pushed(self, rpm):
        plan = _plan((rpm * 2).max())
        assert [p.describe() for p in plan.pushdowns_by_variant.values()] == [
            "map(op=mul, scalar=2.0, scalar_first=False, alias=False)"
        ]

    def test_equal_maps_are_one_variant(self, rpm):
        # The same node twice, and both operand orders of a commutative operation.
        node = rpm * 2
        plan = _plan(node.max(), node.min(), (2 * rpm).mean())
        assert len(plan.variant_ids) == 1
        assert plan.pushed_selector_ids == {rpm.selector_id}

    @pytest.mark.parametrize(
        "other",
        [
            lambda c: c * 3,
            lambda c: c * 5 > 8000,
            lambda c: c > 1,
            lambda c: c.resample(1e6),
            lambda c: (c * 2) + 1,
        ],
    )
    def test_map_next_to_another_pushdown_of_its_channel_ships_raw_rows(self, rpm, spd, other):
        plan = _plan((rpm * 2).max(), other(rpm), spd.resample(1e6))
        assert plan.pushed_selector_ids == {spd.selector_id}
        assert rpm.selector_id in plan.raw_selector_ids

    def test_pushdowns_that_reduce_rows_are_combined(self, rpm):
        selections = [rpm.resample(1e6).mean(), rpm.resample(5e5) > 4000, rpm * 5 > 8000]
        plan = _plan(*selections)
        assert len(plan.variant_ids) == 3
        assert plan.pushed_selector_ids == {rpm.selector_id}

    def test_map_of_a_resample_alone_is_pushed(self, rpm):
        plan = _plan((rpm.resample(1e6) * 2).max(), rpm.resample(1e6) > 4000)
        chains = [[link.rule.name for link in p.chain] for p in plan.pushdowns_by_variant.values()]
        assert chains == [["resample", "map"], ["resample", "condition"]]

    @pytest.mark.parametrize(
        "other",
        [
            lambda c: c.resample(1e6).mean(),
            lambda c: (c.resample(1e6) * 3).max(),
            lambda c: ((c.resample(1e6) * 2) + 1).min(),
        ],
    )
    def test_map_of_a_resample_shipped_anyway_runs_in_pandas(self, rpm, other):
        # Both would ship the resampled rows: the resample alone is pushed.
        plan = _plan((rpm.resample(1e6) * 2).max(), other(rpm))
        assert [p.describe() for p in plan.pushdowns_by_variant.values()] == [
            "resample(sample_rate=1000000.0)"
        ]

    def test_solve_without_the_udf_keeps_every_pushdown(self, rpm):
        channels = [
            CalculatedChannel(rpm * 2, {"channel_name": "rpm_x2"}),
            CalculatedChannel(rpm * 3, {"channel_name": "rpm_x3"}),
        ]

        def native(plan):
            return plan.native_targets(channels) is not None

        plan = QueryOptimizer().optimize(channels, _LONG, native=native)
        assert len(plan.variant_ids) == 2 and native(plan)
        # In a solve with the UDF, the channel ships its raw rows once instead.
        assert QueryOptimizer().optimize(channels, _LONG).is_empty


class TestDiscovery:
    def test_inside_udf_argument(self, rpm):
        # TimeSeriesUDF stores its first operand in ``optype`` too.
        plan = _plan(rpm.resample(1e6).apply(lambda s: s))
        assert plan.pushed_selector_ids == {rpm.selector_id}

    def test_inside_calculated_channel(self, rpm):
        expr = rpm.resample(1e6).apply(lambda s: s * 2)
        plan = _plan(CalculatedChannel(expr, {"channel_name": "rpm_1hz"}))
        assert plan.pushed_selector_ids == {rpm.selector_id}

    def test_inside_stats_aggregator_and_event(self, rpm, spd):
        event = spd.resample(1e6) > 50
        stats = StatsAggregator(
            input_expressions=[rpm.resample(1e6)], statistics=["max"], event_expression=event
        )
        plan = _plan(stats, event)
        assert plan.pushed_selector_ids == {rpm.selector_id, spd.selector_id}

    def test_stats_aggregator_event_filter_is_a_where_node(self, rpm, spd):
        event = spd > 50
        stats = StatsAggregator(
            input_expressions=[rpm, spd], statistics=["max"], event_expression=event
        )
        found, leaves = discover(stats, Classifier([_MatchesWhere()]))
        assert sorted(str(node) for node, _ in found) == sorted(
            [str(rpm.where(event)), str(spd.where(event))]
        )
        # Only the event's own selector is reached outside the where nodes, and the
        # walk agrees with get_selectors().
        leaf_ids = [s.selector_id for s in leaves]
        assert leaf_ids == [spd.selector_id]
        walked = leaf_ids + [s.selector_id for _, p in found for s in p.consumed]
        assert sorted(walked) == sorted(s.selector_id for s in stats.get_selectors())

    def test_inside_histogram_and_sequence_of_events(self, rpm, spd):
        plan = _plan(
            HistogramDuration(rpm.resample(1e6), bins=[0, 1000, 2000]),
            SequenceOfEventsExpression([spd.resample(1e6) > 10, spd.resample(1e6) > 20]),
        )
        assert plan.pushed_selector_ids == {rpm.selector_id, spd.selector_id}

    def test_aliased_selector(self):
        alias = _channel("vehicle_speed", uses_alias=True)
        assert _plan(alias.resample(1e6)).pushed_selector_ids == {alias.selector_id}

    def test_walk_disagreeing_with_get_selectors_keeps_raw_data(self, rpm):
        # One selection over-counts a pushed subtree, another hides a raw use; the
        # totals would balance, so only the per-selection guard keeps rpm raw.
        resampled = rpm.resample(1e6)
        over_counted = _Opaque({"a": resampled, "b": resampled}, reported=[rpm])
        hidden_raw_use = _Opaque({"a": rpm.resample(1e6)}, reported=[rpm, rpm])
        assert _plan(over_counted, hidden_raw_use).is_empty


class _MatchesAnyNode(ResamplePushdownRule):
    """Claims every non-selector node that reads exactly one selector, of any type."""

    name = "any_node"

    def match(self, node, operand):
        if isinstance(node, TimeSeriesSelector) or not isinstance(node, TimeSeriesExpression):
            return None
        selectors = node.get_selectors()
        if len(selectors) != 1:
            return None
        return Pushdown(rule=self, selector=selectors[0], params=(), consumed=tuple(selectors))

    def supports(self, pushdown, context):
        return True


class _MatchesWhere(_MatchesAnyNode):
    """Claims every ``where`` node, consuming all selectors below it."""

    name = "any_where"

    def match(self, node, operand):
        if node.operation != "where":
            return None
        selectors = node.get_selectors()
        return Pushdown(rule=self, selector=selectors[0], params=(), consumed=tuple(selectors))


class TestOnlyOperationsArePushedDown:
    # Only TimeSeriesOp.build serves precomputed results; other node types must
    # keep their raw rows.
    def test_aggregation_node_is_not_a_candidate(self, rpm):
        found, leaves = discover(
            HistogramDuration(rpm, bins=[0, 1000]), Classifier([_MatchesAnyNode()])
        )
        assert found == []
        assert [s.selector_id for s in leaves] == [rpm.selector_id]

    def test_udf_node_is_not_a_candidate_but_its_arguments_are(self, rpm):
        found, _ = discover(rpm.resample(1e6).apply(lambda s: s), Classifier([_MatchesAnyNode()]))
        assert [node.operation for node, _ in found] == ["resample"]

    def test_other_node_types_are_not_pushed(self, rpm):
        resampled = rpm.resample(1e6)
        histogram = HistogramDuration(resampled, bins=[0, 1000])
        plan = QueryOptimizer([_MatchesAnyNode()]).optimize([histogram], _LONG)
        assert plan.variant_of(resampled) is not None
        assert plan.variant_of(histogram) is None


class _OnPushedOperand(ResamplePushdownRule):
    """Matches ``x.cumtrapz()`` on a pushed ``x``, recording the operands it sees."""

    def __init__(self, name="on_pushed", chained=False, supported=True):
        self.name = name
        self.chained = chained
        self.supported = supported
        self.seen = []

    def match(self, node, operand):
        if type(node) is not TimeSeriesOp or node.operation != "cumtrapz":
            return None
        inner = operand(node.args[0])
        self.seen.append(inner)
        if not isinstance(inner, Pushdown):
            return None
        return Pushdown(
            rule=self,
            selector=inner.selector,
            params=(("inner", inner.variant_key),),
            consumed=inner.consumed,
            sources=(inner,) if self.chained else (),
        )

    def supports(self, pushdown, context):
        return self.supported


_RESAMPLE = "resample(sample_rate=1000000.0)"


def _described(plan):
    return [p.describe() for p in plan.pushdowns_by_variant.values()]


class TestBottomUpClassification:
    def test_rules_see_their_operands_classification(self, rpm):
        rule = _OnPushedOperand()
        classify = Classifier([rule, ResamplePushdownRule()])
        for node in (rpm.cumtrapz(), rpm.resample(1e6).cumtrapz(), (rpm * 2).cumtrapz()):
            classify(node)
        channel, pushed, evaluated_in_pandas = rule.seen
        assert channel is rpm
        assert pushed.describe() == _RESAMPLE
        assert evaluated_in_pandas is None

    def test_channel_phase_on_a_pushed_operand_is_not_planned_but_its_operand_is(self, rpm):
        expr = rpm.resample(1e6).cumtrapz()
        plan = _plan(expr, rules=[_OnPushedOperand(chained=True), ResamplePushdownRule()])
        assert _described(plan) == [_RESAMPLE]
        assert plan.pushed_selector_ids == {rpm.selector_id}
        assert plan.variant_of(expr) is None
        assert plan.variant_of(expr.args[0])[1] == 1

    def test_absorbing_rule_is_planned_as_one_variant(self, rpm):
        expr = rpm.resample(1e6).cumtrapz()
        plan = _plan(expr, rules=[_OnPushedOperand(), ResamplePushdownRule()])
        (pushdown,) = plan.pushdowns_by_variant.values()
        assert pushdown.rule.name == "on_pushed" and not pushdown.sources
        assert pushdown.consumed == (rpm,)
        hit, variant = plan.variant_of(expr)
        assert hit.variant_key == pushdown.variant_key and variant == 1
        assert plan.variant_of(expr.args[0]) is None

    def test_unsupported_parent_falls_back_to_its_pushed_operand(self, rpm):
        expr = rpm.resample(1e6).cumtrapz()
        plan = _plan(expr, rules=[_OnPushedOperand(supported=False), ResamplePushdownRule()])
        assert _described(plan) == [_RESAMPLE]
        assert plan.variant_of(expr) is None
        assert plan.variant_of(expr.args[0])[1] == 1

    def test_first_matching_rule_decides(self, rpm):
        # Support never changes which rule classifies a node: an unsupported first
        # rule does not hand the node to the next one.
        expr = rpm.resample(1e6).cumtrapz()
        rules = [
            _OnPushedOperand("unsupported", supported=False),
            _OnPushedOperand("supported"),
            ResamplePushdownRule(),
        ]
        plan = _plan(expr, rules=rules)
        assert _described(plan) == [_RESAMPLE]
        assert plan.variant_of(expr) is None
        assert plan.variant_of(expr.args[0])[1] == 1

    def test_shared_nodes_are_matched_once(self, rpm):
        matched = []

        class _Recording(ResamplePushdownRule):
            def match(self, node, operand):
                matched.append(node)
                return super().match(node, operand)

        resampled = rpm.resample(1e6)
        plan = _plan(resampled + resampled, resampled.cumtrapz(), rules=[_Recording()])
        assert len(matched) == len({id(node) for node in matched}) == 3
        assert plan.pushed_selector_ids == {rpm.selector_id}

    def test_chained_pushdowns_are_their_own_variant(self, rpm):
        inner = Classifier([ResamplePushdownRule()])(rpm.resample(1e6))
        chained = Pushdown(
            rule=inner.rule, selector=rpm, params=inner.params, consumed=(rpm,), sources=(inner,)
        )
        assert inner.variant_key == ("resample", (("sample_rate", 1e6),))
        assert chained.variant_key != inner.variant_key
        assert chained.describe() == f"{_RESAMPLE} on {_RESAMPLE}"
        assert chained.chain == (inner, chained) and inner.chain == (inner,)

    def test_pushdowns_with_several_sources_cannot_be_planned(self, rpm, spd):
        rpm_1s = Classifier([ResamplePushdownRule()])(rpm.resample(1e6))
        spd_1s = Classifier([ResamplePushdownRule()])(spd.resample(1e6))
        combined = Pushdown(
            rule=rpm_1s.rule,
            selector=rpm,
            params=(),
            consumed=(rpm, spd),
            sources=(rpm_1s, spd_1s),
        )
        assert combined.chain is None
        assert combined.describe() == f"resample() on ({_RESAMPLE}, {_RESAMPLE})"
        with pytest.raises(ValueError, match="several sources"):
            PushdownPlan.build([(rpm.resample(1e6), combined)], [rpm.selector_id])


class TestRuleNames:
    @pytest.mark.parametrize("name", ["Bad", "a__b", "_x", "x_", "1x", ""])
    def test_invalid_rule_names_are_rejected(self, name):
        rule = type("_Named", (ResamplePushdownRule,), {"name": name})()
        with pytest.raises(ValueError, match="rule name"):
            QueryOptimizer([rule])

    def test_rule_names_must_be_unique(self):
        with pytest.raises(ValueError, match="unique"):
            QueryOptimizer([ResamplePushdownRule(), ResamplePushdownRule()])

    def test_plan_rejects_two_rules_sharing_a_name(self, rpm, spd):
        first, second = ResamplePushdownRule(), ResamplePushdownRule()
        rpm_1s, spd_2s = rpm.resample(1e6), spd.resample(2e6)
        plan = PushdownPlan.build(
            [(rpm_1s, Classifier([first])(rpm_1s)), (spd_2s, Classifier([second])(spd_2s))],
            [rpm.selector_id, spd.selector_id],
        )
        with pytest.raises(ValueError, match="two different pushdown rules"):
            plan.producer_groups()


class TestDisabledRules:
    _SYNC = ["where", "interval_and", "interval_or", "series_arithmetic", "series_comparison"]
    _ALL = ["resample", "condition", "map", "debounce", "merge_intervals", "filter", *_SYNC]

    def test_all_built_in_rules_by_default(self):
        assert [rule.name for rule in QueryOptimizer().rules] == self._ALL
        assert QueryOptimizer().disabled == frozenset()

    def test_disabled_rules_are_left_out(self):
        optimizer = QueryOptimizer(disabled=["condition", "filter", "condition"])
        assert [rule.name for rule in optimizer.rules] == [
            "resample",
            "map",
            "debounce",
            "merge_intervals",
            *self._SYNC,
        ]
        assert optimizer.disabled == {"condition", "filter"}

    def test_disabled_applies_to_custom_rules(self):
        assert QueryOptimizer([ResamplePushdownRule()], disabled=["resample"]).rules == ()
        with pytest.raises(ValueError, match="available: resample$"):
            QueryOptimizer([ResamplePushdownRule()], disabled=["condition"])

    def test_unknown_names_are_rejected_listing_the_rules(self):
        with pytest.raises(ValueError, match=r"\['wher'\]; available: condition, debounce"):
            QueryOptimizer(disabled=["condition", "wher"])

    def test_a_bare_string_is_rejected(self):
        with pytest.raises(TypeError, match="list of names"):
            QueryOptimizer(disabled="condition")

    def test_check_disabled_returns_the_names_without_an_optimizer(self):
        assert QueryOptimizer.check_disabled(["map", "map", "filter"]) == {"map", "filter"}
        assert QueryOptimizer.check_disabled([]) == frozenset()
        with pytest.raises(ValueError, match="available: resample$"):
            QueryOptimizer.check_disabled(["map"], [ResamplePushdownRule()])

    def test_a_disabled_rule_is_not_planned(self, rpm, spd):
        selections = (rpm > 4000, (rpm > 4000).debounce(1e6), spd.resample(1e6))
        assert len(_plan(*selections).pushdowns_by_variant) == 3
        # The interval rules compute on the condition's intervals, so they stop too.
        plan = QueryOptimizer(disabled=["condition"]).optimize(selections, _LONG)
        assert _described(plan) == [_RESAMPLE]
        assert plan.raw_selector_ids == {rpm.selector_id}

    def test_compositions_on_a_disabled_rule_are_not_planned(self, rpm):
        assert not _plan(rpm.resample(1e6) > 4000).is_empty
        assert (
            QueryOptimizer(disabled=["resample"])
            .optimize([rpm.resample(1e6) > 4000], _LONG)
            .is_empty
        )


class _Opaque(TimeSeriesExpression):
    """Node whose attributes disagree with the selectors it reports."""

    def __init__(self, attributes, reported):
        super().__init__()
        self.__dict__.update(attributes)
        self._reported = lambda: list(reported)  # not visible to the walk

    def build(self, cache):
        return None

    def get_selectors(self):
        return self._reported()

    def get_required_tag_exprs(self):
        return set()

    def required_tags(self):
        return set()

    def get_selector_expr(self):
        return None

    def __str__(self):
        return "_Opaque"


class TestResampleRule:
    @pytest.mark.parametrize(
        "make",
        [
            lambda c: (c * 2).resample(1e6),
            lambda c: c.resample(True),
            lambda c: c.resample(0),
            lambda c: c.resample(-1e6),
            lambda c: c.resample(math.nan),
            lambda c: c.resample(math.inf),
            lambda c: c.resample(c),
            lambda c: c.resample(1e6, 2),
            lambda c: c.resample(1e6, sample_rate=1e6),
            lambda c: c.resample(rate=1e6),
            lambda c: c.rolling_average(1e6),
        ],
    )
    def test_unsupported_calls_are_not_matched(self, rpm, make):
        assert Classifier([ResamplePushdownRule()])(make(rpm)) is None

    def test_default_rate(self, rpm):
        pushdown = Classifier([ResamplePushdownRule()])(rpm.resample())
        assert pushdown.params == (("sample_rate", 1.0),)
        assert pushdown.selector is rpm

    def test_points_in_time_selector_is_not_matched(self):
        poi = _channel("dtc", series_type=SeriesType.POINTS_IN_TIME)
        assert Classifier([ResamplePushdownRule()])(poi.resample(1e6)) is None

    def test_fractional_rate_needs_double_time_columns(self, rpm):
        assert _plan(rpm.resample(0.5), context=_LONG).is_empty
        assert not _plan(rpm.resample(0.5), context=_DOUBLE).is_empty

    @pytest.mark.parametrize(
        "time_type", [T.FloatType(), T.DecimalType(20, 0), T.TimestampType(), T.StringType()]
    )
    def test_unsupported_time_column_types(self, rpm, time_type):
        assert _plan(rpm.resample(1e6), context=PushdownContext(time_type, time_type)).is_empty


class TestContract:
    @pytest.mark.parametrize(
        "contract",
        [
            LinkContract((Phase.ROW, Phase.CONTAINER)),
            LinkContract((Phase.ROW,), may_emit_nothing=True),
        ],
    )
    def test_per_sample_producers_can_neither_emit_nothing_nor_finish(self, rpm, contract):
        # Presence rows and the finishing pass only exist in the ordered pass.
        class _PerSample(ResamplePushdownRule):
            def contract(self, pushdown):
                return contract

        with pytest.raises(ValueError, match="need an ordered producer"):
            _plan(rpm.resample(1e6), rules=[_PerSample()])

    @pytest.mark.parametrize("shape", [Shape.POINTS, Shape.SCALAR])
    def test_shape_without_a_codec_is_dropped(self, rpm, shape):
        class _Emits(ResamplePushdownRule):
            def contract(self, pushdown):
                return LinkContract((Phase.CHANNEL,), emits=shape)

        assert _plan(rpm.resample(1e6), rules=[_Emits()]).is_empty

    def test_phase_no_pass_runs_is_dropped(self, rpm):
        class _Aggregates(ResamplePushdownRule):
            def contract(self, pushdown):
                return LinkContract((Phase.CHANNEL, Phase.AGGREGATE))

        assert _plan(rpm.resample(1e6), rules=[_Aggregates()]).is_empty


class TestResultTypeCheck:
    def test_misdeclared_shape_is_dropped(self, rpm):
        # The node evaluates to a SampleSeries, not to what intervals decode into.
        class _IntervalsResample(ResamplePushdownRule):
            def contract(self, pushdown):
                return LinkContract((Phase.CHANNEL,), emits=Shape.INTERVALS)

        assert _plan(rpm.resample(1e6), rules=[_IntervalsResample()]).is_empty

    def test_failing_type_inference_drops_candidate(self, rpm):
        class _Exploding(ResamplePushdownRule):
            def match(self, node, operand):
                pushdown = super().match(node, operand)
                if pushdown is not None:
                    node.evaluation_type = _raise
                return pushdown

        def _raise():
            raise RuntimeError("boom")

        assert _plan(rpm.resample(1e6), rules=[_Exploding()]).is_empty


class TestPushedNodesInExecutor:
    @pytest.mark.parametrize("dumps", [pickle.dumps, cloudpickle.dumps])
    def test_pushed_nodes_and_selections_survive_pickling(self, rpm, spd, dumps):
        selections = [rpm.resample(1e6).cumtrapz(), spd.resample(1e6), spd.max()]
        plan = _plan(*selections)
        pushed2, selections2 = pickle.loads(dumps((plan.pushed_nodes, selections)))

        # spd is needed raw by spd.max(), so only rpm's resample is pushed down.
        (entry,) = pushed2
        assert entry.node is selections2[0].args[0] and entry.variant == 1
        assert entry.selectors[0] is entry.node.args[0]
        assert entry.selectors[0].selector_id == rpm.selector_id
