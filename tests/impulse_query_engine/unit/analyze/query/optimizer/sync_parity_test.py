# pylint: disable=missing-function-docstring
"""The sync pass equals pandas on random series: a pinned subset of the e2e ``sync_parity`` sweep.

The full sweep (every case on every data configuration, chunk sizes 1, 4 and 1000, more
containers) runs on Databricks (``tests/e2e/e2e_sync_parity.py``).
"""

import pytest
from pyspark.sql import SparkSession

from tests.conftest import spark
from tests.impulse_query_engine.unit.analyze.query.optimizer.sync_parity import (
    CASES,
    CONFIGS,
    make_data,
    run,
)

#: Every data configuration for the basic shapes, two for the compositions.
_ALL = ("double", "long", "nslong", "missing", "inner_points")
_RUNS = [
    *[(case, config) for case in ("where", "where_same_channel", "alias") for config in _ALL],
    *[
        (case, config)
        for case in CASES
        if case not in ("where", "where_same_channel", "alias")
        for config in ("double", "nslong")
    ],
]
_CONTAINERS = 6


@pytest.mark.parametrize("case, config", _RUNS)
def test_sync_pass_equals_pandas(spark: SparkSession, case, config):
    data = make_data(case, config, _CONTAINERS)
    for chunk_rows in (1, 1000):
        result = run(spark, data, CASES[case], CONFIGS[config].time_type, chunk_rows)
        assert result.mismatches == [], (chunk_rows, result.plan.describe())
        # The sync pass computed something: a where is pushed in every case.
        assert not result.plan.sync_layout.is_empty
        assert result.shipped_rows > 0
