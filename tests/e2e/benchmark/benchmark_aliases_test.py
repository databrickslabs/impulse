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

# (signal_id, signal_name, unit) of `dim_signal_info`; `Vhcl.PoI.vx_1` is the twin of `Vhcl.PoI.vx`.
_SIGNALS = [
    (1, "PwrL.Total", "W"),
    (2, "Vhcl.PoI.vx_1", "m/s"),
    (3, "Brake.Park", "none"),
    (4, "Env.Temperature", "degC"),
    (5, "Vhcl.PoI.vx", "m/s"),
]


@pytest.fixture
def mapping(spark: SparkSession):
    signal_info = spark.createDataFrame(_SIGNALS, "signal_id int, signal_name string, unit string")
    return channel_mapping_df(signal_info)


def test_one_alias_per_signal_with_its_target_unit(mapping):
    rows = {(r.channel_alias, r.source_channel): r for r in mapping.collect()}
    assert {key: (r.priority, r.source_unit, r.target_unit) for key, r in rows.items()} == {
        ("pwrl_total", "PwrL.Total"): (1, "W", "kW"),
        ("vhcl_poi_vx_1", "Vhcl.PoI.vx_1"): (1, "m/s", "km/h"),
        # Unitless and offset units keep their values.
        ("brake_park", "Brake.Park"): (1, "none", None),
        ("env_temperature", "Env.Temperature"): (1, "degC", None),
        # The twin is the second source of the alias.
        ("vhcl_poi_vx", "Vhcl.PoI.vx"): (1, "m/s", "km/h"),
        ("vhcl_poi_vx", "Vhcl.PoI.vx_1"): (2, "m/s", "km/h"),
    }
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
    """Two containers with the signals sampled at four points, the second without
    `Vhcl.PoI.vx`, and the alias tables."""
    signals = {cid: _SIGNALS if cid == 1 else _SIGNALS[:4] for cid in (1, 2)}
    channel_metrics = spark.createDataFrame(
        [(cid, i, name, unit) for cid, rows in signals.items() for i, name, unit in rows],
        "container_id long, channel_id int, channel_name string, unit string",
    )
    values = {
        1: [1500.0, 2500.0, 500.0, 3000.0],
        2: [10.0, 20.0, 15.0, 5.0],
        5: [11.0, 21.0, 16.0, 6.0],
    }
    channels = spark.createDataFrame(
        [
            (cid, i, t, t + 1, values.get(i, [1.0] * 4)[t])
            for cid, rows in signals.items()
            for i, _, _ in rows
            for t in range(4)
        ],
        "container_id long, channel_id int, tstart long, tend long, value double",
    )
    tables = {
        "container_metrics": spark.createDataFrame([(1,), (2,)], "container_id long"),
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
    row = pdf.set_index("container_id").loc[1]
    np.testing.assert_array_equal(row.pwrl_total.values, [1.5, 2.5, 0.5, 3.0])
    np.testing.assert_allclose(row.vhcl_poi_vx_1.values, [36.0, 72.0, 54.0, 18.0], rtol=1e-12)
    np.testing.assert_array_equal(row.brake_park.values, [1.0] * 4)


def test_aliases_resolve_by_priority(spark: SparkSession, mapping, mock_workspace_client):
    db, _ = _db(spark, mapping, mock_workspace_client)
    q = db.query
    selection = q.channel_with_alias(channel_alias="vhcl_poi_vx").alias("vx")
    pdf = q.select(selection).toPandas(spark, solver=_solver(spark)).set_index("container_id")
    # Container 1 has both sources: the first, `Vhcl.PoI.vx`; container 2 only the twin.
    np.testing.assert_allclose(pdf.loc[1].vx.values, [39.6, 75.6, 57.6, 21.6], rtol=1e-12)
    np.testing.assert_allclose(pdf.loc[2].vx.values, [36.0, 72.0, 54.0, 18.0], rtol=1e-12)


def test_thresholds_use_the_solver_s_factor(spark: SparkSession, mapping, mock_workspace_client):
    db, tables = _db(spark, mapping, mock_workspace_client)
    for name, df in tables.items():
        df.createOrReplaceTempView(name)
    try:
        aliases = br.signal_aliases(spark, "")
    finally:
        for name in tables:
            spark.catalog.dropTempView(name)
    assert aliases["PwrL.Total"] == ("pwrl_total", 1.0 / 1e3)
    assert aliases["Brake.Park"] == ("brake_park", None)
    # A signal's own alias, not the one it is the fallback of.
    assert aliases["Vhcl.PoI.vx_1"][0] == "vhcl_poi_vx_1"
    # The aliased comparison in the target unit, with and without pushdown.
    alias, factor = aliases["PwrL.Total"]
    q = db.query
    results = []
    for pushdown in (False, True):
        expr = (q.channel_with_alias(channel_alias=alias) > 2000 * factor).alias("high")
        rows = q.select(expr).solve(spark, solver=_solver(spark, pushdown)).collect()
        results.append({r["container_id"]: [list(i) for i in r["high"]] for r in rows})
    assert results[0] == results[1]
    assert results[1] == {1: [[1.0, 2.0], [3.0, 4.0]], 2: [[1.0, 2.0], [3.0, 4.0]]}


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


def test_mapped_limits_with_and_without_pushdown(
    spark: SparkSession, mapping, mock_workspace_client
):
    db, _ = _db(spark, mapping, mock_workspace_client)
    q = db.query
    threshold = 2000 / 1e3 * br.MAP_SCALE + br.MAP_OFFSET
    results = []
    for pushdown in (False, True):
        signal = q.channel_with_alias(channel_alias="pwrl_total") * br.MAP_SCALE + br.MAP_OFFSET
        rows = q.select((signal > threshold).alias("high")).solve(
            spark, solver=_solver(spark, pushdown)
        )
        results.append({r["container_id"]: [list(i) for i in r["high"]] for r in rows.collect()})
    assert results[0] == results[1]
    assert results[1] == {1: [[1.0, 2.0], [3.0, 4.0]], 2: [[1.0, 2.0], [3.0, 4.0]]}


def test_mapped_scenarios_are_aliased_pushdown_pairs():
    assert br.LIMITS_SCENARIOS["limits_mapped_pushdown"] == {"aliased": True, "mapped": True}
    assert br.PUSHDOWN_PAIRS["limits_mapped_pushdown"] == "limits_mapped"
    assert {"limits_mapped", "limits_mapped_pushdown"} <= br.ALIASED_SCENARIOS
    assert {"limits_mapped", "limits_mapped_pushdown"} <= br.FRESH_GOLD_SCENARIOS
    assert br.scenario_config("cluster", "limits_mapped_pushdown", "cat.sch.")["source"]
