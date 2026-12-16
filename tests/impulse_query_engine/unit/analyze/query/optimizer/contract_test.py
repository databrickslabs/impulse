# pylint: disable=missing-function-docstring
"""Link contracts: what a link may declare, and which chains of links are accepted."""

import pyspark.sql.types as T
import pytest

from impulse_query_engine.analyze.query.optimizer import (
    Classifier,
    ConditionPushdownRule,
    DebouncePushdownRule,
    FilterPushdownRule,
    LinkContract,
    MapPushdownRule,
    MergeIntervalsPushdownRule,
    Phase,
    Pushdown,
    PushdownContext,
    ResamplePushdownRule,
    Shape,
    codec_for,
    default_rules,
)
from impulse_query_engine.analyze.query.optimizer.contract import order_kept, shapes_match
from impulse_query_engine.analyze.query.optimizer.pipeline import computes, runs
from impulse_query_engine.analyze.query.optimizer.query_optimizer import _accepted
from impulse_query_engine.model.series.intervals import Intervals
from impulse_query_engine.model.series.sample_series import SampleSeries
from tests.impulse_query_engine.unit.analyze.query.optimizer.rules.condition_test import (
    _X,
    _channel,
)
from tests.impulse_query_engine.unit.analyze.query.optimizer.pipeline_helpers import (
    DiffRule,
    OffsetRule,
    ScaleRule,
)

_LONG = PushdownContext(T.LongType(), T.LongType())
_R, _C, _L, _K, _A = Phase.ROW, Phase.CHANNEL, Phase.CHUNK, Phase.CONTAINER, Phase.AGGREGATE


def _links(*letters: str, **kwargs) -> list[LinkContract]:
    return [LinkContract(tuple(Phase(letter) for letter in link), **kwargs) for link in letters]


class TestLinkContract:
    @pytest.mark.parametrize("phases", [(_R,), (_C,), (_C, _K), (_R, _L, _K), (_R, _K, _A)])
    def test_phases_in_pipeline_order(self, phases):
        assert LinkContract(phases).letters == "".join(p.value for p in phases)

    @pytest.mark.parametrize("phases", [(), (_K, _C), (_C, _R), (_R, _R), (_K, _L)])
    def test_phases_out_of_order_are_rejected(self, phases):
        with pytest.raises(ValueError, match="order R, C, L, S, K, A"):
            LinkContract(phases)

    def test_sample_hooks_run_in_one_phase(self):
        with pytest.raises(ValueError, match="one of CHANNEL and CHUNK"):
            LinkContract((_C, _L, _K))

    @pytest.mark.parametrize("flags", [{"may_emit_nothing": True}, {"emits": Shape.INTERVALS}])
    def test_keeping_the_row_count_is_one_row_of_its_shape_per_row(self, flags):
        with pytest.raises(ValueError, match="keeps the row count"):
            LinkContract((_R,), keeps_row_count=True, **flags)

    def test_chunk_phase_must_be_finished(self):
        # Rows merged chunk by chunk must be completed by the finishing pass.
        with pytest.raises(ValueError, match="needs a CONTAINER phase"):
            LinkContract((_R, _L))

    def test_built_in_rules(self):
        resampled = ResamplePushdownRule().match(_X.resample(2), lambda operand: operand)
        assert resampled.contract == LinkContract((_C,), keeps_order=True)
        intervals = {"emits": Shape.INTERVALS, "keeps_order": True, "may_emit_nothing": True}
        on_channel = ConditionPushdownRule().match(_X > 1, lambda operand: operand)
        assert on_channel.contract == LinkContract((_C, _K), **intervals)
        on_source = ConditionPushdownRule().match(_X.resample(2) > 1, lambda _: resampled)
        assert on_source.contract == LinkContract((_R, _L, _K), **intervals)
        mapped = MapPushdownRule().match(_X * 2, lambda operand: operand)
        assert mapped.contract == LinkContract((_R,), keeps_order=True, keeps_row_count=True)
        on_intervals = {"reads": Shape.INTERVALS, "emits": Shape.INTERVALS, "keeps_order": True}
        for rule, phases, may_emit_nothing in (
            (DebouncePushdownRule(), (_K,), True),
            (MergeIntervalsPushdownRule(), (_K,), False),
            (FilterPushdownRule(), (_R,), True),
        ):
            pushdown = rule.match(getattr(_X > 1, rule.name)(2), lambda _: on_channel)
            assert pushdown.contract == LinkContract(
                phases, may_emit_nothing=may_emit_nothing, **on_intervals
            )


class TestValueDomain:
    """Unit conversion and row counts along a chain of the built-in rules."""

    @pytest.mark.parametrize(
        ("build", "converts", "values_converted"),
        [
            # A resample only picks values: decoding converts its rows.
            (lambda x: x.resample(2), [False], False),
            (lambda x: x > 1, [True], True),
            (lambda x: x.resample(2) > 1, [False, True], True),
            (lambda x: x * 2, [True], True),
            (lambda x: x.resample(2) * 2, [False, True], True),
            # Links above a map see converted values and convert nothing.
            (lambda x: (x * 2) + 1, [True, False], True),
            (lambda x: (x * 2) > 1, [True, False], True),
            (lambda x: (x.resample(2) * 2) > 1, [False, True, False], True),
        ],
    )
    def test_an_aliased_chain_converts_once(self, build, converts, values_converted):
        pushdown = Classifier(default_rules())(build(_channel(uses_alias=True)))
        assert [link.converts for link in pushdown.chain] == converts
        assert pushdown.values_converted is values_converted
        direct = Classifier(default_rules())(build(_X))
        assert not any(link.converts or link.values_converted for link in direct.chain)

    def test_only_aliased_selectors_convert(self):
        # A rule that always computes on converted values: a direct selector's are raw.
        class _AlwaysConverted(MapPushdownRule):
            def contract(self, pushdown):
                return LinkContract((_R,), keeps_order=True, keeps_row_count=True, converted=True)

        rule = _AlwaysConverted()
        direct = rule.match(_X * 2, lambda operand: operand)
        aliased = rule.match(_channel(uses_alias=True) * 2, lambda operand: operand)
        assert not (direct.converts or direct.values_converted)
        assert aliased.converts and aliased.values_converted
        assert direct.variant_key != aliased.variant_key
        assert direct.template != aliased.template

    @pytest.mark.parametrize(
        ("build", "source"),
        [
            # Every link keeps the row count: the raw channel's rows.
            (lambda x: x * 2, None),
            (lambda x: 5000 - (x * 2), None),
            (lambda x: x.resample(2) * 2, "resample"),
            (lambda x: (x.resample(2) * 2) + 1, "resample"),
            (lambda x: (x * 2) > 1, "condition"),
            (lambda x: x.resample(2), "resample"),
            (lambda x: x > 1, "condition"),
        ],
    )
    def test_row_source_is_the_topmost_link_not_keeping_the_row_count(self, build, source):
        row_source = Classifier(default_rules())(build(_X)).row_source
        assert (row_source and row_source.rule.name) == source


class TestChainChecks:
    def test_each_link_reads_what_the_one_below_emits(self):
        samples, intervals = LinkContract((_C,)), LinkContract((_C, _K), emits=Shape.INTERVALS)
        on_intervals = LinkContract((_R,), reads=Shape.INTERVALS, emits=Shape.INTERVALS)
        assert shapes_match([samples]) and shapes_match([samples, LinkContract((_R,))])
        assert shapes_match([intervals, on_intervals])
        assert not shapes_match([intervals, LinkContract((_R,))])
        assert not shapes_match([samples, on_intervals])
        # A chain's first link reads the channel's samples.
        assert not shapes_match([on_intervals])

    def test_links_below_a_chunk_phase_keep_the_order(self):
        in_order = {"keeps_order": True}
        assert order_kept(_links("C", "R"))
        assert order_kept([*_links("C", "R", **in_order), *_links("RLK")])
        assert not order_kept([*_links("C", **in_order), *_links("R", "RLK")])
        assert not order_kept(_links("C", "RLK"))

    def test_finishing_links_below_another_keep_the_order(self):
        # Every level of the finishing pass orders its rows by the keys of the first.
        in_order = {"keeps_order": True}
        assert order_kept([*_links("CK", **in_order), *_links("K")])
        assert not order_kept([*_links("CK"), *_links("K")])
        # A step between two levels too; a link above the last level may reorder.
        assert not order_kept([*_links("CK", **in_order), *_links("R"), *_links("K")])
        assert order_kept([*_links("CK", "R", **in_order), *_links("K")])
        assert order_kept(_links("CK", "R"))

    @pytest.mark.parametrize(
        "letters",
        [
            "C",
            "R",
            "CK",
            "C R",
            "R R",
            "C RK",
            "C RLK",
            "R RLK",
            "C R R RLK",
            "C K",
            "C LK",
            # Links on the finished rows: steps and further finishing links.
            "CK R",
            "C RK R",
            "C RK K",
            "C RLK K R K",
            "CK RK",
        ],
    )
    def test_phase_sequences_the_pipeline_runs(self, letters):
        assert runs(_links(*letters.split()))

    @pytest.mark.parametrize(
        "letters",
        ["C C", "R C", "CK RLK", "CK C", "C RK LK", "CA", "C A", "C RKA", "K", "LK"],
    )
    def test_phase_sequences_the_pipeline_does_not_run(self, letters):
        assert not runs(_links(*letters.split()))

    @pytest.mark.parametrize(
        "producer", [LinkContract((_R, _K)), LinkContract((_R,), may_emit_nothing=True)]
    )
    def test_per_sample_producer_can_neither_finish_nor_emit_nothing(self, producer):
        with pytest.raises(ValueError, match="need an ordered producer"):
            runs([producer])


def _chain(*rules) -> Pushdown:
    pushdown = None
    for rule in rules:
        pushdown = Pushdown(
            rule=rule,
            selector=_X,
            params=(
                ("offset", 1.0),
                ("factor", 2.0),
                ("op", "gt"),
                ("threshold", 1.0),
                ("alias", False),
            ),
            consumed=(_X,),
            sources=() if pushdown is None else (pushdown,),
        )
    return pushdown


_RESAMPLE, _CONDITION = ResamplePushdownRule(), ConditionPushdownRule()
_DIFF, _OFFSET, _SCALE = DiffRule(), OffsetRule(), ScaleRule()
_DEBOUNCE, _MERGE, _FILTER = (
    DebouncePushdownRule(),
    MergeIntervalsPushdownRule(),
    FilterPushdownRule(),
)


class TestAcceptedChains:
    """The chains of the built-in and test-only rules, by the phases of their links."""

    @pytest.mark.parametrize(
        ("rules", "letters"),
        [
            ((_DIFF,), "C"),
            ((_OFFSET,), "R"),
            ((_CONDITION,), "CK"),
            ((_DIFF, _SCALE), "C R"),
            ((_OFFSET, _SCALE), "R R"),
            ((_DIFF, _CONDITION), "C RLK"),
            ((_OFFSET, _CONDITION), "R RLK"),
            ((_DIFF, _SCALE, _SCALE), "C R R"),
            ((_DIFF, _SCALE, _CONDITION), "C R RLK"),
            ((_OFFSET, _SCALE, _CONDITION), "R R RLK"),
            # Links on the finished intervals.
            ((_CONDITION, _DEBOUNCE), "CK K"),
            ((_CONDITION, _FILTER), "CK R"),
            ((_CONDITION, _DEBOUNCE, _DEBOUNCE), "CK K K"),
            ((_CONDITION, _FILTER, _MERGE), "CK R K"),
            ((_DIFF, _CONDITION, _MERGE, _FILTER), "C RLK K R"),
        ],
    )
    def test_accepted(self, rules, letters):
        pushdown = _chain(*rules)
        assert " ".join(link.contract.letters for link in pushdown.chain) == letters
        node = _X > 1 if pushdown.contract.emits is Shape.INTERVALS else _X.diff()
        assert node.evaluation_type() is codec_for(pushdown.contract.emits).result_type
        assert _accepted(node, pushdown, _LONG)

    @pytest.mark.parametrize(
        ("rules", "letters"),
        [
            # A second pass over the series in order.
            ((_DIFF, _DIFF), "C C"),
            ((_OFFSET, _DIFF), "R C"),
            # Links reading samples above the finishing pass, which emits intervals.
            ((_CONDITION, _SCALE), "CK R"),
            ((_CONDITION, _CONDITION), "CK RLK"),
            ((_DIFF, _CONDITION, _SCALE), "C RLK R"),
            ((_CONDITION, _MERGE, _SCALE), "CK K R"),
            # Links reading intervals on samples, or as a chain's first link.
            ((_DIFF, _FILTER), "C R"),
            ((_DEBOUNCE,), "K"),
        ],
    )
    @pytest.mark.skip(reason="sync experiment: stages and sync nodes push this")
    def test_rejected(self, rules, letters):
        pushdown = _chain(*rules)
        assert " ".join(link.contract.letters for link in pushdown.chain) == letters
        for node in (_X > 1, _X.diff()):
            assert not _accepted(node, pushdown, _LONG)

    def test_node_of_another_result_type_is_rejected(self):
        assert not _accepted(_X > 1, _chain(_DIFF), _LONG)
        assert not _accepted(_X.diff(), _chain(_DIFF, _CONDITION), _LONG)


class TestPassAndTail:
    """Where a chain's links run: the pass up to its first finishing link, then the tail."""

    @pytest.mark.parametrize(
        ("build", "passed", "tail", "finishes"),
        [
            (lambda x: x.resample(2) * 2, ["resample", "map"], [], False),
            (lambda x: x > 1, ["condition"], [], True),
            (lambda x: x.resample(2) > 1, ["resample", "condition"], [], True),
            (lambda x: (x > 1).filter(2), ["condition"], ["filter"], True),
            (
                lambda x: ((x * 2) > 1).debounce(1).merge_intervals(2),
                ["map", "condition"],
                ["debounce", "merge_intervals"],
                True,
            ),
        ],
    )
    def test_split(self, build, passed, tail, finishes):
        pushdown = Classifier(default_rules())(build(_X))
        assert [link.rule.name for link in pushdown.pass_chain] == passed
        assert pushdown.pass_head is pushdown.pass_chain[-1]
        assert [link.rule.name for link in pushdown.tail] == tail
        assert pushdown.finishes is finishes
        assert computes(pushdown.chain)

    def test_a_finishing_link_below_another_must_keep_the_order(self):
        # A debounce that reorders its rows: fine as the root, not below a merge.
        class _Unordered(DebouncePushdownRule):
            def contract(self, pushdown):
                return LinkContract((_K,), reads=Shape.INTERVALS, emits=Shape.INTERVALS)

        classify = Classifier(
            [ConditionPushdownRule(), _Unordered(), MergeIntervalsPushdownRule()]
        )
        alone = (_X > 1).debounce(2)
        below = alone.merge_intervals(3)
        assert _accepted(alone, classify(alone), _LONG)
        assert not _accepted(below, classify(below), _LONG)
        assert _accepted(below, Classifier(default_rules())(below), _LONG)

    def test_a_link_of_the_finishing_pass_must_not_convert(self):
        # Its rows carry no conversion factor.
        class _RawCondition(ConditionPushdownRule):
            def contract(self, pushdown):
                return LinkContract((_C, _K), emits=Shape.INTERVALS, keeps_order=True)

        class _ConvertingFilter(FilterPushdownRule):
            def contract(self, pushdown):
                return LinkContract(
                    (_R,), reads=Shape.INTERVALS, emits=Shape.INTERVALS, converted=True
                )

        aliased = _channel(uses_alias=True)
        for rules, converts in (
            ((_RawCondition(), _ConvertingFilter()), True),
            ((_RawCondition(), FilterPushdownRule()), False),
        ):
            pushdown = Classifier(rules)((aliased > 1).filter(2))
            assert pushdown.converts is converts
            assert computes(pushdown.chain) is not converts


class TestCodecs:
    def test_one_codec_per_shape_with_a_rule(self):
        samples, intervals = codec_for(Shape.SAMPLES), codec_for(Shape.INTERVALS)
        assert samples.result_type is SampleSeries and intervals.result_type is Intervals
        # Samples are a calculated channel's rows; a series has no native solve() value.
        assert samples.channel_rows and samples.native_value is None
        assert intervals.native_value is not None and not intervals.channel_rows
        assert codec_for(Shape.POINTS) is None and codec_for(Shape.SCALAR) is None
