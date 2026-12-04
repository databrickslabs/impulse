# Databricks notebook source
# MAGIC %md
# MAGIC # e2e: fleet Python UDFs
# MAGIC The benchmark's Python UDF report on 5 trips. For 2 trips, `braking` and
# MAGIC `brake_applications` must equal the UDFs run in pandas; the gold tables must match
# MAGIC `expected/fleet/fleet_udfs.json`.

# COMMAND ----------

import pyspark.sql.functions as F
from e2e_utils import assert_same_rows, check_fingerprint, event_ids, gold, params, spark
from fleet_utils import UDF_CONTAINERS, build_udf_report, fleet_report, raw_rows
from fleet_utils import benchmark_udfs as udfs
from pyspark import cloudpickle

from impulse_query_engine.model.series.sample_series import SampleSeries

# Executors can't import the workspace file: pickle the UDFs by value.
cloudpickle.register_pickle_by_value(udfs)

p = params()
report = fleet_report(p, p.prefix, containers=UDF_CONTAINERS)
build_udf_report(report)
report.run()

# COMMAND ----------

# A short and a longer trip, recomputed in pandas.
ORACLE_TRIPS = [25, 45]


def brake_series(container_id):
    rows = (
        raw_rows(spark, p.fleet_source, [container_id], ["VC.Brake"]).orderBy("tstart").toPandas()
    )
    return SampleSeries(rows.tstart, rows.tend, rows.value)


braking_id = event_ids(p)["braking"]
for trip in ORACLE_TRIPS:
    series = brake_series(trip)
    intervals = udfs.hysteresis(series)
    expected = spark.createDataFrame(
        [
            (float(s), float(e))
            for s, e in zip(intervals.tstarts, intervals.tends, strict=True)
            if s < e
        ],
        "start_ts double, end_ts double",
    )
    actual = (
        gold(p, "event_instance_fact")
        .where((F.col("event_id") == braking_id) & (F.col("container_id") == trip))
        .select(F.col("start_ts").cast("double"), F.col("end_ts").cast("double"))
    )
    assert expected.count() > 0, f"trip {trip}: no braking in the oracle"
    assert_same_rows(f"trip {trip} braking", actual, expected)

    edges = udfs.rising_edge_count(series).values
    metrics = (
        gold(p, "calculated_channel_metrics")
        .where((F.col("channel_name") == "brake_applications") & (F.col("container_id") == trip))
        .first()
    )
    assert metrics is not None, f"trip {trip}: no brake_applications metrics"
    assert (metrics["min"], metrics["max"]) == (edges.min(), edges.max()), (
        f"trip {trip}: brake_applications from {metrics['min']} to {metrics['max']}, "
        f"expected {edges.min()} to {edges.max()}"
    )
    print(f"trip {trip}: brake_applications OK ({edges.max():.0f} applications)")

# COMMAND ----------

check_fingerprint(p, p.prefix, "fleet_udfs")
