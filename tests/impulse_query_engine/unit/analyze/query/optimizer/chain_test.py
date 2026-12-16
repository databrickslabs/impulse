# pylint: disable=missing-function-docstring
"""Chains: a producer's pass with the row-local steps of the links above it.

The test-only :class:`ScaleRule` is a step only, so these tests cover the chain
mechanism itself, independently of the built-in rules.
"""

import numpy as np
import numpy.testing as nptest
import pyspark.sql.functions as F
import pyspark.sql.types as T
import pytest

from impulse_query_engine.analyze.query.optimizer import (
    Classifier,
    ConditionPushdownRule,
    LinkContract,
    Phase,
    Pushdown,
    PushdownContext,
    QueryOptimizer,
    ResamplePushdownRule,
    SeriesContext,
    Shape,
    apply_pushdowns,
    producer_groups,
)
from impulse_query_engine.analyze.query.optimizer.pipeline import _partition
from impulse_query_engine.analyze.query.optimizer.query_optimizer import _accepted
from tests.conftest import spark
from tests.impulse_query_engine.unit.analyze.query.optimizer.rules.condition_test import (
    _X,
    _assert_parity,
    _evaluate,
)
from tests.impulse_query_engine.unit.analyze.query.optimizer.pipeline_helpers import (
    CONFIG,
    DiffRule,
    OffsetRule,
    ScaleRule,
    StepRule,
    channel_rows,
    plan_for,
    random_series,
    run,
)

_CH = 7
_LONG = PushdownContext(T.LongType(), T.LongType())
_RULES = [ResamplePushdownRule(), ScaleRule(), ConditionPushdownRule()]


def _series(seed: int, sizes=(1, 2, 30, 45)) -> dict:
    rng = np.random.default_rng(seed)
    return {cid: random_series(rng, n) for cid, n in enumerate(sizes)}


def _assert_scaled(result, scaled_vid, source_vid, factor):
    for (cid, ch, vid), source in result.items():
        if vid != source_vid:
            continue
        scaled = result[(cid, ch, scaled_vid)]
        nptest.assert_array_equal(scaled.tstarts, source.tstarts)
        nptest.assert_array_equal(scaled.tends, source.tends)
        nptest.assert_array_equal(scaled.values, source.values * factor)


@pytest.mark.parametrize("chunk_size", [None, 2])
def test_step_on_an_ordered_producer(spark, chunk_size):
    diff = Pushdown(rule=DiffRule(), selector=_X, params=(), consumed=(_X,))
    scaled = ScaleRule().pushdown(diff, -2.5)
    series = {(cid, _CH, vid): s for cid, s in _series(3).items() for vid in (1, 2)}
    result = run(spark, series, {1: scaled, 2: diff}, chunk_size=chunk_size, include_raw=False)
    assert {vid for _, _, vid in result} == {1, 2}
    _assert_scaled(result, scaled_vid=1, source_vid=2, factor=-2.5)


def test_step_on_a_per_sample_producer_runs_in_the_row_branch(spark):
    offset = Pushdown(rule=OffsetRule(), selector=_X, params=(("offset", 1.0),), consumed=(_X,))
    scaled = ScaleRule().pushdown(offset, 3.0)
    series = {(cid, _CH, vid): s for cid, s in _series(5).items() for vid in (0, 1, 2)}
    result = run(spark, series, {1: scaled, 2: offset})
    _assert_scaled(result, scaled_vid=1, source_vid=2, factor=3.0)
    # The raw rows pass unchanged.
    for (cid, ch, vid), raw in result.items():
        if vid == 0:
            nptest.assert_array_equal(result[(cid, ch, 2)].values, raw.values + 1.0)


def test_step_reads_the_sample_s_own_times_and_ships_them_unchanged(spark):
    # A single sample is emitted with its own times, left out of the element.  The step
    # reads them, and the shipped times are the raw longs, which no double holds.
    base = 1_700_000_000_123_456_789
    series = {
        (1, _CH, 1): ([base], [base + 1000], [2.0]),
        (2, _CH, 1): ([base], [base], [2.0]),
    }
    lasting = StepRule(
        "lasting",
        keep=lambda row: row.tend > row.tstart,
        row=lambda row, ctx: ctx.element(value=row.value + 1),
    )
    pushdown = lasting.pushdown(Classifier(_RULES)(_X.resample(1)))
    df, variants = channel_rows(spark, series)
    result = apply_pushdowns(df, variants, plan_for({1: pushdown}), CONFIG, include_raw=False)
    rows = [(r["container_id"], r["tstart"], r["tend"], r["value"]) for r in result.collect()]
    assert rows == [(1, base, base + 1000, 3.0)]


@pytest.mark.parametrize("chunk_size", [None, 3])
def test_step_row_sets_times_and_keeps_those_left_out(spark, chunk_size):
    resampled = Classifier(_RULES)(_X.resample(2))
    capped = StepRule(
        "capped", row=lambda row, ctx: ctx.element(tend=row.tstart + 1, value=row.value)
    )
    series = {(cid, _CH, vid): s for cid, s in _series(13).items() for vid in (1, 2)}
    result = run(
        spark,
        series,
        {1: capped.pushdown(resampled), 2: resampled},
        chunk_size=chunk_size,
        include_raw=False,
    )
    sources = {key: rows for key, rows in result.items() if key[2] == 2}
    assert len(sources) == 4
    for (cid, ch, _), source in sources.items():
        actual = result[(cid, ch, 1)]
        nptest.assert_array_equal(actual.tstarts, source.tstarts)
        nptest.assert_array_equal(actual.tends, source.tstarts + 1)
        nptest.assert_array_equal(actual.values, source.values)


@pytest.mark.parametrize("chunk_rows", [None, 1, 3])
def test_two_steps_then_the_finishing_pass(spark, chunk_rows):
    # resample -> scale -> condition: the condition steps on the scaled resampled rows,
    # then merges them.
    expr = (_X.resample(2) * -1.0) > -1.5
    outcome = _evaluate(spark, expr, _series(7), chunk_rows=chunk_rows, rules=_RULES)
    (pushdown,) = outcome.plan.pushdowns_by_variant.values()
    assert [link.rule.name for link in pushdown.chain] == ["resample", "scale", "condition"]
    _assert_parity(outcome, str(chunk_rows))


def test_steps_compose_with_plain_variants_of_the_channel(spark):
    # The resample on its own, the comparison on it and on its scaled rows share the
    # resample's pass; each variant gets its own steps.
    exprs = [_X.resample(2), _X.resample(2) > 1, (_X.resample(2) * 2.0) > 1]
    plan = QueryOptimizer(_RULES).optimize([e.alias(f"s{i}") for i, e in enumerate(exprs)], _LONG)
    chains = [[link.rule.name for link in p.chain] for p in plan.pushdowns_by_variant.values()]
    assert chains == [["resample"], ["resample", "condition"], ["resample", "scale", "condition"]]
    (group,) = plan.producer_groups()
    assert group.rule.name == "resample" and sorted(group.variants) == [1, 2, 3]
    for expr in exprs[1:]:
        _assert_parity(_evaluate(spark, expr, _series(11), chunk_rows=3, rules=_RULES), str(expr))


def test_link_without_a_row_phase_is_not_stepped(spark):
    # Its step hooks would drop every row; only a ROW phase runs them.
    class _Finishing(StepRule):
        phases = (Phase.CONTAINER,)

    diff = Pushdown(rule=DiffRule(), selector=_X, params=(), consumed=(_X,))
    dropping = {"keep": lambda _: F.lit(False)}
    stepped = StepRule("dropping", **dropping).pushdown(diff)
    unstepped = _Finishing("finishing", **dropping).pushdown(diff)
    series = {(cid, _CH, vid): s for cid, s in _series(11).items() for vid in (1, 2, 3)}
    result = run(spark, series, {1: diff, 2: stepped, 3: unstepped}, include_raw=False)
    assert {vid for _, _, vid in result} == {1, 3}
    for (cid, ch, vid), rows in result.items():
        if vid == 3:
            nptest.assert_array_equal(rows.values, result[(cid, ch, 1)].values)
            nptest.assert_array_equal(rows.tstarts, result[(cid, ch, 1)].tstarts)


def test_chunk_phase_on_a_per_sample_producer_runs_in_the_ordered_pass(spark):
    # Without presence rows: only the CHUNK phase takes the chain to the ordered pass.
    class _NoPresence(ConditionPushdownRule):
        def contract(self, pushdown):
            phases = (Phase.ROW, Phase.CHUNK, Phase.CONTAINER)
            return LinkContract(phases, emits=Shape.INTERVALS, keeps_order=True)

    offset = Pushdown(rule=OffsetRule(), selector=_X, params=(("offset", 1.0),), consumed=(_X,))
    above = Pushdown(
        rule=_NoPresence(),
        selector=_X,
        params=(("op", "gt"), ("threshold", 1.0), ("alias", False)),
        consumed=(_X,),
        sources=(offset,),
    )
    ordered, per_sample = _partition(producer_groups({1: above}))
    assert [group.id for group in ordered] == [1] and not per_sample
    # Four touching samples above the threshold ship as one piece, not as four rows.
    series = {(0, _CH, 1): ([0, 1, 2, 3], [1, 2, 3, 4], [5.0, 5.0, 5.0, 5.0])}
    result = run(spark, series, {1: above}, include_raw=False)
    (pieces,) = result.values()
    assert (list(pieces.tstarts), list(pieces.tends)) == ([0], [4])


def test_pipeline_refuses_a_chain_it_does_not_run(spark):
    # A second ordered pass on derived rows: the plan was not built by the optimizer.
    resampled = Classifier(_RULES)(_X.resample(2))
    on_source = Pushdown(
        rule=ResamplePushdownRule(),
        selector=_X,
        params=(("sample_rate", 1.0),),
        consumed=(_X,),
        sources=(resampled,),
    )
    df, variants = channel_rows(spark, {(0, _CH, 1): ([0, 1], [1, 2], [1.0, 2.0])})
    with pytest.raises(ValueError, match=r"cannot compute .* \(phases C C\)"):
        apply_pushdowns(df, variants, plan_for({1: on_source}), CONFIG)


class TestAcceptance:
    def test_chain_of_steps_is_accepted(self):
        expr = (_X.resample(2) * 2.0) > 1
        pushdown = Classifier(_RULES)(expr)
        assert _accepted(expr, pushdown, _LONG)

    def test_unsupported_link_rejects_the_chain(self):
        # The resample cannot grid a fractional rate on integral times.
        expr = _X.resample(2.5) > 1
        assert not _accepted(expr, Classifier(_RULES)(expr), _LONG)

    @pytest.mark.skip(reason="sync experiment: stages and sync nodes push this")
    def test_channel_phase_on_a_source_rejects_the_chain(self):
        resampled = Classifier(_RULES)(_X.resample(2))
        on_source = Pushdown(
            rule=ResamplePushdownRule(),
            selector=_X,
            params=(("sample_rate", 1.0),),
            consumed=(_X,),
            sources=(resampled,),
        )
        # A node of the pushdown's result type, so only the phase sequence rejects it.
        assert on_source.contract.phases == (Phase.CHANNEL,)
        assert not _accepted(_X.resample(1), on_source, _LONG)

    def test_a_comparison_of_intervals_is_rejected(self):
        # The comparison reads samples; the one below it emits intervals.
        condition = Classifier(_RULES)(_X > 1)
        above = Pushdown(
            rule=ConditionPushdownRule(),
            selector=_X,
            params=condition.params,
            consumed=(_X,),
            sources=(condition,),
        )
        assert [link.contract.letters for link in above.chain] == ["CK", "RLK"]
        assert not _accepted(_X > 2, above, _LONG)

    def test_scale_of_a_comparison_is_not_matched(self):
        # Its rows are intervals, not samples.
        assert Classifier(_RULES)((_X > 1) * 2.0) is None

    def test_chunk_phase_needs_its_source_in_order(self):
        # The condition joins the rows of each chunk, so its source must keep the order.
        class _Unordered(ResamplePushdownRule):
            def contract(self, pushdown):
                return LinkContract((Phase.CHANNEL,), keeps_order=False)

        unordered = _Unordered()
        expr = _X.resample(2) > 1
        pushdown = Classifier([unordered, ConditionPushdownRule()])(expr)
        assert pushdown.chain[0].rule is unordered
        assert not _accepted(expr, pushdown, _LONG)
        assert _accepted(expr, Classifier(_RULES)(expr), _LONG)


@pytest.mark.parametrize("service", ["n", "last", "block", "block_end"])
def test_chunk_by_chunk_hooks_see_only_their_chunk(spark, service):
    # Chunk by chunk (the CHUNK phase), nothing beyond the chunk is available.
    pushdown = Classifier(_RULES)(_X > 1)
    ctx = SeriesContext(
        pushdown.rule, {1: pushdown}, ["k"], ["ts", "te", "v"], True, {}, chunk_local=True
    )
    # The in-chunk services are available.
    _ = ctx.first_in_chunk, ctx.prev, ctx.next, ctx.in_chunk
    with pytest.raises(TypeError, match="not available chunk by chunk"):
        getattr(ctx, service)
