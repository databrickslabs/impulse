# Databricks notebook source
# MAGIC %md
# MAGIC # e2e: fleet report
# MAGIC The benchmark's mixed report on the fleet trips, without pushdown, plus an oracle page.
# MAGIC Checks the oracle page against plain Spark, event invariants and
# MAGIC `expected/fleet/fleet_report.json`.

# COMMAND ----------

import pyspark.sql.functions as F
from e2e_utils import assert_windows_tile, check, check_fingerprint, event_ids, gold, params, spark
from pyspark.sql import Window
from fleet_utils import (
    FLEET_CONTAINERS,
    GAS_BINS,
    ORACLE_SIGNALS,
    US,
    add_oracle_page,
    build_report,
    fleet_report,
    hv_containers,
    oracle_histogram,
    oracle_stats,
)

p = params()
report = fleet_report(p, p.prefix)
build_report(report)
add_oracle_page(report)
report.run()

# COMMAND ----------

ids = event_ids(p)
events = gold(p, "event_instance_fact").withColumn("length", F.col("end_ts") - F.col("start_ts"))
trips = gold(p, "measurement_dimension").select("container_id", "start_ts", "stop_ts")
assert sorted(r.container_id for r in trips.collect()) == FLEET_CONTAINERS, "fleet trips"


def instances(name):
    return events.where(F.col("event_id") == ids[name])


# One trip instance per trip, spanning it.
trip_bounds = instances("trip").join(
    trips.withColumnRenamed("start_ts", "t0").withColumnRenamed("stop_ts", "t1"), "container_id"
)
assert trip_bounds.count() == len(FLEET_CONTAINERS), "one trip instance per trip"
assert trip_bounds.where("start_ts != t0 OR end_ts != t1").count() == 0, "trip bounds"

assert instances("slow_down").count() > 0, "no slow_down events"
assert instances("slow_down").where("length != 0").count() == 0, "point events with a length"
assert_windows_tile(instances("five_min"), trips, 300 * US)
for name in ["driving_cycle", "charging", "recuperation"]:
    assert instances(name).where("length <= 0").count() == 0, f"empty {name} intervals"
# Stops shorter than 30 s are merged, cycles shorter than 60 s dropped.
assert instances("driving_cycle").where(f"length < {60 * US}").count() == 0, "short cycles"
previous_end = F.lag("end_ts").over(Window.partitionBy("container_id").orderBy("start_ts"))
stops = instances("driving_cycle").withColumn("stop", F.col("start_ts") - previous_end)
assert stops.where(f"stop < {30 * US}").count() == 0, "unmerged short stops"

# Trips without HV battery signals have no battery events.
hv = hv_containers(spark, p.fleet_source, FLEET_CONTAINERS)
assert set(hv) != set(FLEET_CONTAINERS), "the fleet trips need some without HV signals"
battery_events = events.where(F.col("event_id").isin(ids["charging"], ids["recuperation"]))
assert battery_events.where(~F.col("container_id").isin(hv)).count() == 0, "battery events"
assert battery_events.count() > 0, "no battery events at all"

# COMMAND ----------

# The oracle page against plain Spark.
stats = gold(p, "stats_aggregator_fact")
oracle_visual = (
    gold(p, "stats_aggregator_dimension").where("name = 'oracle_stats'").first().visual_id
)
actual_stats = stats.where(F.col("visual_id") == oracle_visual).select(
    "container_id", "channel_name", "aggregation_label", "statistic_value"
)
expected_stats = oracle_stats(spark, p.fleet_source, FLEET_CONTAINERS, ORACLE_SIGNALS)
check(p, "oracle_stats", actual_stats, expected_stats)

hist_visual = gold(p, "histogram_dimension").where("name = 'oracle_gas_hist'").first().visual_id
histogram = gold(p, "histogram_fact").where(F.col("visual_id") == hist_visual)
actual_hist = histogram.select("container_id", "lower_bound", "upper_bound", "hist_value")
expected_hist = oracle_histogram(spark, p.fleet_source, FLEET_CONTAINERS, "VC.Gas", GAS_BINS)
check(p, "oracle_gas_hist", actual_hist, expected_hist)

# The gas pedal stays within the bins: its histogram adds up to the trip duration.
totals = histogram.groupBy("container_id").agg(F.sum("hist_value").alias("total"))
off = totals.join(trips, "container_id", "full").where(
    F.coalesce(F.abs(F.col("total") - (F.col("stop_ts") - F.col("start_ts"))), F.lit(1e9)) > 1e-3
)
assert off.count() == 0, f"gas histogram doesn't add up to the trip durations: {off.take(5)}"

# COMMAND ----------

check_fingerprint(p, p.prefix, "fleet_report")
