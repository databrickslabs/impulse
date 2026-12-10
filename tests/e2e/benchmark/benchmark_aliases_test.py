# pylint: disable=missing-function-docstring
"""The benchmark's channel mapping and unit table (ingest transforms), and the aliased limits."""

import os
import sys

import numpy as np
import pyspark.sql.types as T
import pytest
from pyspark.sql import SparkSession

from impulse_query_engine.analyze.query.solvers.default_solver import DefaultSolver
from impulse_query_engine.analyze.query.solvers.solver_config import SolverConfig
from impulse_query_engine.measurement_db import MeasurementDB, MeasurementDBConfig
from tests.conftest import spark

# The notebooks import the benchmark and ingest modules from their folders.
_HERE = os.path.dirname(__file__)
sys.path.insert(0, _HERE)
sys.path.insert(0, os.path.join(_HERE, "ingest", "modules"))
import benchmark_report as br  # noqa: E402
from utils.transforms import channel_mapping_df, unit_conversion_df  # noqa: E402
from utils.units import TARGET_UNITS, UNIT_FAMILIES  # noqa: E402

# (signal_id, signal_name, unit) of `dim_signal_info`.
_SIGNALS = [
    (1, "PwrL.Total", "W"),
    (2, "Vhcl.PoI.vx_1", "m/s"),
    (3, "Brake.Park", "none"),
    (4, "Env.Temperature", "degC"),
]


@pytest.fixture
def mapping(spark: SparkSession):
    signal_info = spark.createDataFrame(_SIGNALS, "signal_id int, signal_name string, unit string")
    return channel_mapping_df(signal_info)


def test_one_alias_per_signal_with_its_target_unit(mapping):
    rows = {r.source_channel: r for r in mapping.collect()}
    assert {name: rows[name].channel_alias for name in rows} == {
        "PwrL.Total": "pwrl_total",
        "Vhcl.PoI.vx_1": "vhcl_poi_vx_1",
        "Brake.Park": "brake_park",
        "Env.Temperature": "env_temperature",
    }
    assert {name: (rows[name].source_unit, rows[name].target_unit) for name in rows} == {
        "PwrL.Total": ("W", "kW"),
        "Vhcl.PoI.vx_1": ("m/s", "km/h"),
        # Unitless and offset units keep their values.
        "Brake.Park": ("none", None),
        "Env.Temperature": ("degC", None),
    }
    assert all(r.priority is None for r in rows.values())
    assert mapping.schema["priority"].dataType == T.IntegerType()


def test_every_target_unit_is_in_its_source_unit_s_family(spark: SparkSession):
    units = {
        (r.group_id, r.unit): r.conversion_factor for r in unit_conversion_df(spark).collect()
    }
    assert len(units) == sum(len(family) for family in UNIT_FAMILIES.values())
    family = {unit: group for group, unit in units}
    for source, target in TARGET_UNITS.items():
        assert family[source] == family[target], (source, target)
    # Each family has its base unit.
    assert all(1.0 in family_units.values() for family_units in UNIT_FAMILIES.values())


def _db(spark, mapping, mock_workspace_client):
    """One container with the four signals, sampled at four points, and the alias tables."""
    channel_metrics = spark.createDataFrame(
        [(1, i, name, unit) for i, name, unit in _SIGNALS],
        "container_id long, channel_id int, channel_name string, unit string",
    )
    values = {1: [1500.0, 2500.0, 500.0, 3000.0], 2: [10.0, 20.0, 15.0, 5.0]}
    channels = spark.createDataFrame(
        [(1, ch, t, t + 1, values.get(ch, [1.0] * 4)[t]) for ch in range(1, 5) for t in range(4)],
        "container_id long, channel_id int, tstart long, tend long, value double",
    )
    tables = {
        "container_metrics": spark.createDataFrame([(1,)], "container_id long"),
        "channel_metrics": channel_metrics,
        "channels": channels,
        "channel_mapping": mapping,
        "unit_conversion": unit_conversion_df(spark),
    }
    return MeasurementDB(MeasurementDBConfig.for_debug(tables), ws=mock_workspace_client), tables


def _solver(spark, enable_pushdown=False):
    # The solver config of the aliased scenarios, as the report config passes it.
    config = br.alias_config("")["query_engine"]["solver_config"]
    return DefaultSolver(
        spark,
        config=SolverConfig(**config),
        enable_pushdown=enable_pushdown,
        pushdown_chunk_rows=2,
    )


def test_aliased_signals_are_converted_to_their_target_units(
    spark: SparkSession, mapping, mock_workspace_client
):
    db, _ = _db(spark, mapping, mock_workspace_client)
    q = db.query
    selections = [
        q.channel_with_alias(channel_alias=a).alias(a)
        for a in ["pwrl_total", "vhcl_poi_vx_1", "brake_park"]
    ]
    pdf = q.select(*selections).toPandas(spark, solver=_solver(spark))
    row = pdf.iloc[0]
    np.testing.assert_array_equal(row.pwrl_total.values, [1.5, 2.5, 0.5, 3.0])
    np.testing.assert_allclose(row.vhcl_poi_vx_1.values, [36.0, 72.0, 54.0, 18.0], rtol=1e-12)
    np.testing.assert_array_equal(row.brake_park.values, [1.0] * 4)


def test_thresholds_use_the_solver_s_factor(spark: SparkSession, mapping, mock_workspace_client):
    db, tables = _db(spark, mapping, mock_workspace_client)
    for name, df in tables.items():
        df.createOrReplaceTempView(name)
    aliases = br.signal_aliases(spark, "")
    assert aliases["PwrL.Total"] == ("pwrl_total", 1.0 / 1e3)
    assert aliases["Brake.Park"] == ("brake_park", None)
    # The aliased comparison in the target unit, with and without pushdown.
    alias, factor = aliases["PwrL.Total"]
    q = db.query
    results = []
    for pushdown in (False, True):
        expr = (q.channel_with_alias(channel_alias=alias) > 2000 * factor).alias("high")
        rows = q.select(expr).solve(spark, solver=_solver(spark, pushdown)).collect()
        results.append(rows[0]["high"])
    assert results[0] == results[1]
    assert [list(i) for i in results[1]] == [[1.0, 2.0], [3.0, 4.0]]


def test_only_aliased_scenarios_get_the_alias_tables():
    config = br.scenario_config("serverless", "limits_aliased_pushdown", "cat.sch.")
    assert config["source"] == {
        "channel_mapping_table": "cat.sch.channel_mapping",
        "unit_conversion_table": "cat.sch.unit_conversion",
    }
    # Merged with the pushdown settings of the scenario.
    assert config["query_engine"]["enable_pushdown"] is True
    assert config["query_engine"]["max_channels_per_batch"] is None
    assert "solver_config" in config["query_engine"]
    assert "source" not in br.scenario_config("serverless", "limits_pushdown", "cat.sch.")
    assert br.scenario_config("cluster", "limits_aliased", "cat.sch.")["source"]
    assert br.PUSHDOWN_PAIRS["limits_aliased_pushdown"] == "limits_aliased"
