# pylint: disable=missing-function-docstring
"""The sync pass equals pandas on random series (``sync_parity``): the cases one by one on a
pinned subset of the data configurations, and all cases on all configurations in one solve."""

import pyspark.sql.types as T
import pytest
from pyspark.sql import SparkSession

from tests.conftest import spark
from tests.impulse_query_engine.unit.analyze.query.optimizer.sync_parity import (
    CASES,
    CONFIGS,
    make_data,
    run,
    sweep,
)

#: Every data configuration for the basic shapes (two inputs), two for the compositions.
_ALL = ("double", "long", "nslong", "missing", "inner_points")
_BASIC = (
    "where",
    "where_same_channel",
    "alias",
    "and",
    "and_same_channel",
    "or",
    "add",
    "sub_div",
    "compare",
)
_RUNS = [
    *[(case, config) for case in _BASIC for config in _ALL],
    *[(case, config) for case in CASES if case not in _BASIC for config in ("double", "nslong")],
]
_CONTAINERS = 6


@pytest.mark.parametrize("case, config", _RUNS)
def test_sync_pass_equals_pandas(spark: SparkSession, case, config):
    data = make_data(case, config, _CONTAINERS)
    for chunk_rows in (1, 1000):
        result = run(spark, data, CASES[case], CONFIGS[config].time_type, chunk_rows)
        assert result.mismatches == [], (chunk_rows, result.plan.describe())
        # The sync pass computed something: a sync tree is pushed in every case.
        assert not result.plan.sync_layout.is_empty
        assert result.shipped_rows > 0


@pytest.mark.parametrize("chunk_rows", [1, 4, 1000])
@pytest.mark.parametrize("time_type", [T.DoubleType(), T.LongType()], ids=["double", "long"])
def test_all_cases_on_all_data_in_one_solve(spark: SparkSession, time_type, chunk_rows):
    # Each case on channels of its own, each data configuration on containers of its own.
    assert sweep(spark, time_type, chunk_rows, containers=30) == []
