# pylint: disable=missing-function-docstring
"""Channel synchronization in Spark (experiment): results equal pandas, solver end to end."""

import math

import numpy as np
import numpy.testing as nptest
import pandas as pd
import pyspark.sql.functions as F
import pyspark.sql.types as T
import pytest

from impulse_query_engine.analyze.query.optimizer import PushdownContext, QueryOptimizer
from impulse_query_engine.analyze.query.solvers.default_solver import DefaultSolver
from impulse_query_engine.measurement_db import MeasurementDB, MeasurementDBConfig
from impulse_query_engine.model.series.intervals import Intervals
from impulse_query_engine.model.series.sample_series import SampleSeries
from tests.conftest import mock_workspace_client, spark  # noqa: F401

RPM, SPD, AMB, INTAKE = (
    "Engine RPM",
    "Vehicle Speed Sensor",
    "Ambient Air Temperature",
    "Intake Air Temperature",
)


def random_series(rng, n, p_point=0.2, p_nan_end=0.0, p_nan_value=0.05, unit=1):
    """Samples in time order, never overlapping; gaps, a zero-duration last sample."""
    ts, te, vals = [], [], []
    t = int(rng.choice([0, 1, 3])) * unit
    for i in range(n):
        if ts and rng.random() < 0.3:
            t += int(rng.choice([1, 2])) * unit
        d = 0 if (i == n - 1 and rng.random() < p_point) else int(rng.choice([1, 2, 3])) * unit
        ts.append(t)
        te.append(t + d)
        t += d
        vals.append(math.nan if rng.random() < p_nan_value else float(rng.integers(0, 10)))
    if n and rng.random() < p_nan_end:
        te[-1] = math.nan
    return ts, te, vals


def make_db(spark, ws, series, time_type=T.LongType()):
    """A MeasurementDB with the basic fixture's metadata and *series* as channel data.

    *series* maps ``(container_id, channel_name)`` to ``(tstarts, tends, values)``; every
    container gets the four channels of the fixture's container 1.
    """
    containers = sorted({cid for cid, _ in series})
    cm = spark.read.table("spark_catalog.silver.container_metrics").where(
        F.col("container_id") == 1
    )
    chm = spark.read.table("spark_catalog.silver.channel_metrics").where(
        F.col("container_id") == 1
    )
    ids = spark.createDataFrame([(c,) for c in containers], "new_id long")
    cm = cm.crossJoin(ids).withColumn("container_id", F.col("new_id")).drop("new_id")
    chm = chm.crossJoin(ids).withColumn("container_id", F.col("new_id")).drop("new_id")
    names = {
        r["channel_name"]: r["channel_id"]
        for r in chm.select("channel_name", "channel_id").distinct().collect()
    }
    rows = []
    for (cid, name), (tss, tes, vals) in series.items():
        for t, e, v in zip(tss, tes, vals, strict=True):
            if isinstance(time_type, T.IntegralType):
                t, e = int(t), int(e)
            rows.append((cid, names[name], t, e, None if v is None else float(v)))
    schema = T.StructType(
        [
            T.StructField("container_id", T.LongType()),
            T.StructField("channel_id", T.IntegerType()),
            T.StructField("tstart", time_type),
            T.StructField("tend", time_type),
            T.StructField("value", T.DoubleType()),
        ]
    )
    channels = spark.createDataFrame(rows, schema)
    tables = {
        "container_metrics": cm,
        "channel_metrics": chm,
        "channels": channels,
        "poi_channels": spark.read.table("spark_catalog.silver.poi_channels"),
    }
    return MeasurementDB(MeasurementDBConfig.for_debug(tables), ws=ws)


def solve_both(spark, db, make_selections, chunk_rows=7, **kwargs):
    results = []
    for pushdown in (False, True):
        solver = DefaultSolver(
            spark, enable_pushdown=pushdown, pushdown_chunk_rows=chunk_rows, **kwargs
        )
        query = db.query
        pdf = query.select(*make_selections(query)).toPandas(spark, solver=solver)
        results.append(pdf.sort_values("container_id").reset_index(drop=True))
    return results


def assert_same(actual: pd.DataFrame, expected: pd.DataFrame, label=""):
    assert list(actual.columns) == list(expected.columns), label
    assert len(actual) == len(expected) > 0, label
    for col in expected.columns:
        for i, (a, e) in enumerate(zip(actual[col], expected[col], strict=True)):
            where = f"{label} {col} row {i}"
            if isinstance(e, SampleSeries):
                assert isinstance(a, SampleSeries), where
                nptest.assert_array_equal(a.tstarts, e.tstarts, err_msg=where)
                nptest.assert_array_equal(a.tends, e.tends, err_msg=where)
                nptest.assert_array_equal(a.values, e.values, err_msg=where)
            else:
                nptest.assert_equal(a, e, err_msg=where)


def pushed(selections_fn, db) -> str:
    q = db.query
    plan = QueryOptimizer().optimize(selections_fn(q), PushdownContext(T.LongType(), T.LongType()))
    return plan.describe()


def _series(seed, containers=6, n=(0, 14), names=(RPM, SPD, AMB, INTAKE), **kwargs):
    rng = np.random.default_rng(seed)
    return {
        (cid, name): random_series(rng, int(rng.integers(*n)), **kwargs)
        for cid in range(1, containers + 1)
        for name in names
    }


@pytest.mark.parametrize("chunk_rows", [1, 3, 1000])
def test_where_on_another_channel(spark, mock_workspace_client, chunk_rows):
    db = make_db(spark, mock_workspace_client, _series(1))

    def selections(q):
        rpm, spd = q.channel(channel_name=RPM), q.channel(channel_name=SPD)
        return [rpm.where(spd > 4).alias("gated")]

    assert "where" in pushed(selections, db)
    expected, actual = solve_both(spark, db, selections, chunk_rows=chunk_rows)
    assert_same(actual, expected)


def _ops(q):
    rpm, spd, amb, intake = (q.channel(channel_name=n) for n in (RPM, SPD, AMB, INTAKE))
    return {
        "where": rpm.where(spd > 4),
        "where_and": rpm.where((spd > 3) & (amb > 5)),
        "and": (rpm > 4) & (spd > 3),
        "or": (rpm > 4) | (spd > 3),
        "add": rpm + spd,
        "div": rpm / spd,
        "compare": rpm > spd,
        "above": (rpm.where(spd > 4) > 3).debounce(2),
        "nested": rpm + (spd * intake),
        "stage": rpm.resample(2) * spd,
        "stage_two": (rpm * spd).resample(2) > 8,
    }


@pytest.mark.parametrize(
    "name",
    [
        "where",
        "where_and",
        "and",
        "add",
        "div",
        "compare",
        "above",
        "nested",
        "stage",
        "stage_two",
    ],
)
@pytest.mark.parametrize("chunk_rows", [1, 5])
def test_ops_equal_pandas(spark, mock_workspace_client, name, chunk_rows):
    # Long times without NaN (the channels table is long): every op equals pandas.
    db = make_db(spark, mock_workspace_client, _series(3, containers=5))

    def selections(q):
        return [_ops(q)[name].alias(name)]

    assert "raw selectors []" in pushed(selections, db)
    expected, actual = solve_both(spark, db, selections, chunk_rows=chunk_rows)
    assert_same(actual, expected, name)


def test_intervals_solve_without_the_udf(spark, mock_workspace_client, monkeypatch):
    # Interval results of synchronized operations are solved natively in Spark.
    db = make_db(spark, mock_workspace_client, _series(4, containers=4))
    calls = []
    original = DefaultSolver._apply_grouped_map

    def recording(self, *args, **kwargs):
        calls.append(1)
        return original(self, *args, **kwargs)

    monkeypatch.setattr(DefaultSolver, "_apply_grouped_map", recording)

    def selections(q):
        ops = _ops(q)
        return [ops["and"].alias("both"), ops["compare"].alias("faster")]

    expected, actual = solve_both(spark, db, selections)
    assert_same(actual, expected)
    assert calls == [1], "only the run without pushdown uses the UDF"
