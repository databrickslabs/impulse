# pylint: disable=missing-function-docstring
"""Per-variant expressions: built once per template, parameters looked up by id."""

import math

import numpy as np
import pyspark.sql.functions as F
import pytest
from pyspark.sql import Column

from impulse_query_engine.analyze.metadata.tag_expression import TagSelector
from impulse_query_engine.analyze.metadata.time_series_expression import TimeSeriesSelector
from impulse_query_engine.analyze.query.optimizer import (
    VARIANT_COL,
    Classifier,
    ConditionPushdownRule,
    ResamplePushdownRule,
)
from impulse_query_engine.analyze.query.optimizer.context import (
    _lookup,
    _member,
    _per_variant,
    _templated,
)
from impulse_query_engine.analyze.query.optimizer.rules.condition import _holds
from tests.conftest import spark

_X = TimeSeriesSelector(TagSelector("channel_name") == "x")
_CLASSIFY = Classifier([ResamplePushdownRule(), ConditionPushdownRule()])


@pytest.mark.parametrize("ids", [[1], [1, 2, 3], list(range(1, 14)), [5, 7, 9], [0, 2]])
def test_lookup_is_null_for_unknown_ids(spark, ids):
    # An array over the ids' range: raw (0) and presence (-1) ids, gaps, and ids below or
    # past the range are unknown alike.
    values = {vid: vid * 1.5 for vid in ids}
    keys = sorted({-1, 0, *ids, min(ids) - 1, max(ids) + 1, max(ids) + 40, 6})
    df = spark.createDataFrame([(k,) for k in [*keys, None]], "k int")
    got = [r[0] for r in df.select(_lookup(values, F.col("k"))).collect()]
    assert got == [values.get(k) for k in keys] + [None]


def test_member_is_never_null(spark):
    df = spark.createDataFrame([(k,) for k in (-1, 0, 2, 3, 4, None)], "k int")
    rows = df.select(_member([4, 2], F.col("k")), _member([], F.col("k"))).collect()
    assert [r[0] for r in rows] == [False, False, True, False, True, False]
    assert [r[1] for r in rows] == [False] * 6


def test_lookup_needs_an_id():
    with pytest.raises(ValueError, match="at least one id"):
        _lookup({}, F.col("k"))


def test_thresholds_are_data_but_nan_ones_are_not():
    limits = [_CLASSIFY(_X > t) for t in (1.0, 2.0, math.nan)]
    assert limits[0].template == limits[1].template != limits[2].template
    assert limits[0].variant_key != limits[1].variant_key
    # Another operator is another template.
    assert _CLASSIFY(_X >= 1.0).template != limits[0].template


def test_templated_pushdowns_look_up_differing_data_params(spark):
    variants = {1: _CLASSIFY(_X > 1.0), 2: _CLASSIFY(_X > 2.0), 3: _CLASSIFY(_X > 1.0)}
    assert _templated(variants, [1, 3], F.col("k")) is variants[1]
    threshold = dict(_templated(variants, [1, 2, 3], F.col("k")).params)["threshold"]
    assert isinstance(threshold, Column)
    df = spark.createDataFrame([(1,), (2,), (3,)], "k int")
    assert [r[0] for r in df.select(threshold).collect()] == [1.0, 2.0, 1.0]
    # A data parameter cannot be used as a Python value.
    with pytest.raises(TypeError):
        float(threshold)


def test_templated_pushdowns_look_up_their_sources_data_params(spark):
    # Comparisons of a channel resampled at different rates share a template.
    variants = {vid: _CLASSIFY(_X.resample(rate) > 5.0) for vid, rate in ((1, 1.0), (2, 2.0))}
    assert variants[1].template == variants[2].template
    templated = _templated(variants, [1, 2], F.col("k"))
    assert dict(templated.params)["threshold"] == 5.0
    rate = dict(templated.sources[0].params)["sample_rate"]
    df = spark.createDataFrame([(1,), (2,)], "k int")
    assert [r[0] for r in df.select(rate).collect()] == [1.0, 2.0]
    # Sources without differing data parameters are kept.
    same = {vid: _CLASSIFY(_X.resample(1.0) > t) for vid, t in ((1, 1.0), (2, 2.0))}
    assert _templated(same, [1, 2], F.col("k")).sources[0] is same[1].sources[0]


def test_per_variant_matches_numpy(spark):
    # Eight variants in four templates: > and != with a NaN threshold each, and with three
    # other thresholds looked up by variant.
    ops = {"gt": lambda x, t: x > t, "ne": lambda x, t: x != t}
    cases = [(op, t) for op in ops for t in (0.5, 1.5, 2.5, math.nan)]
    variants = {vid: _CLASSIFY(ops[op](_X, t)) for vid, (op, t) in enumerate(cases, start=1)}
    values = [0.0, 1.0, 2.0, 3.0, math.nan]
    df = spark.createDataFrame(
        [(vid, v) for vid in [*variants, 99] for v in values], f"{VARIANT_COL} int, value double"
    )
    holds = _per_variant(variants, lambda p: _holds(p, F.col("value")))
    got = {(r[0], str(r[1])): r[2] for r in df.select(VARIANT_COL, "value", holds).collect()}
    expected = {(99, str(v)): None for v in values}
    for vid, (op, t) in enumerate(cases, start=1):
        for v in values:
            # As numpy compares: NaN values satisfy only !=.
            expected[(vid, str(v))] = bool(np.greater(v, t) if op == "gt" else np.not_equal(v, t))
    assert got == expected
