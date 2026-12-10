"""Shared code of the fleet tests: reports on the benchmark's dataset, its check and the oracles."""

import hashlib
import os
import sys

import pyspark.sql.functions as F
from e2e_utils import config, new_report
from pyspark.sql import Window

from impulse_reporting.aggregations.histogram import HistogramDuration
from impulse_reporting.aggregations.stats_aggregator import StatsAggregator
from impulse_reporting.core.page import Page
from impulse_reporting.events.container_event import ContainerEvent

sys.path.append(os.path.join(os.path.dirname(os.path.abspath(__file__)), "benchmark"))
import benchmark_report  # noqa: E402
import benchmark_udfs  # noqa: E402, F401
from benchmark_report import (  # noqa: E402, F401
    MEASUREMENT_DIMENSIONS,
    US,
    build_limits_report,
    build_report,
    build_udf_report,
    limit_signals,
    wide_signal_stats,
)

# ~4 % of the samples: EVs, both hybrid types and combustion trips without HV signals (81, 87).
FLEET_CONTAINERS = [7, 14, 16, 25, 50, 73, 81, 87]
# Fewer trips for the slower Python UDFs.
UDF_CONTAINERS = [7, 25, 45, 50, 81]

# The full dataset as ingested by benchmark/ingest.
EXPECTED_CONTAINERS = 100
EXPECTED_SAMPLES = 5_076_151_061
# SHA-256 of the sorted lines "<container_id>,<channels>,<samples>", joined by newlines.
EXPECTED_CHECKSUM = "d4e2d13aa60176a4fb6f27b7d3784c27556fff1c90adca9b2c8079448cbe160d"
# The channel mapping and unit table: one alias per signal of the dataset, 450 of them converted.
EXPECTED_ALIASES = 681
EXPECTED_UNITS = 28
# SHA-256 of the sorted lines "<alias>,<source_channel>,<source_unit>,<target_unit>".
EXPECTED_ALIAS_CHECKSUM = "e5299877c8eadf0493e99f868d2d5c8edfcc6bc3965b57330fc0df14bdb1078d"


def check_fleet_source(spark, source):
    """Fail unless the silver tables `<source>*` hold the benchmark's dataset."""
    containers = (
        spark.read.table(f"{source}container_metrics")
        .select("container_id")
        .join(
            spark.read.table(f"{source}channel_metrics")
            .groupBy("container_id")
            .agg(F.count("*").alias("channels"), F.sum("sample_count").alias("samples")),
            "container_id",
            "left",
        )
        .collect()
    )
    lines = sorted(f"{r.container_id},{r.channels},{r.samples}" for r in containers)
    checksum = hashlib.sha256("\n".join(lines).encode()).hexdigest()
    samples = sum(r.samples or 0 for r in containers)
    if (len(containers), samples, checksum) != (
        EXPECTED_CONTAINERS,
        EXPECTED_SAMPLES,
        EXPECTED_CHECKSUM,
    ):
        print("container_id,channels,samples")
        print("\n".join(lines))
        raise AssertionError(
            f"source data isn't the benchmark dataset: {len(containers)} containers, {samples} "
            f"samples, checksum {checksum}; expected {EXPECTED_CONTAINERS}, {EXPECTED_SAMPLES}, "
            f"{EXPECTED_CHECKSUM}. The actual rows are printed above."
        )
    print(f"source data OK: {len(containers)} containers, {samples} samples")


def check_alias_source(spark, source):
    """Fail unless `<source>channel_mapping` and `<source>unit_conversion` are the benchmark's."""
    rows = spark.read.table(f"{source}channel_mapping").collect()
    fields = ["channel_alias", "source_channel", "source_unit", "target_unit"]
    lines = sorted(",".join(r[f] or "" for f in fields) for r in rows)
    checksum = hashlib.sha256("\n".join(lines).encode()).hexdigest()
    units = spark.read.table(f"{source}unit_conversion").count()
    if (len(rows), checksum, units) != (
        EXPECTED_ALIASES,
        EXPECTED_ALIAS_CHECKSUM,
        EXPECTED_UNITS,
    ):
        raise AssertionError(
            f"alias tables aren't the benchmark's: {len(rows)} aliases, checksum {checksum}, "
            f"{units} units; expected {EXPECTED_ALIASES}, {EXPECTED_ALIAS_CHECKSUM}, "
            f"{EXPECTED_UNITS}. Run the ingest job (its channel_mapping task)."
        )
    print(f"alias tables OK: {len(rows)} aliases, {units} units")


def fleet_report(p, prefix, containers=FLEET_CONTAINERS, pushdown=False):
    """A report on `containers`, writing `<prefix>_*`. Without pushdown, solves hold at most 10
    channels, which serverless Python workers need."""
    query_engine = {"enable_pushdown": True} if pushdown else {"max_channels_per_batch": 10}
    cfg = config(
        p,
        source=p.fleet_source,
        calculated_channels={"emit_channel_metrics": True},
        query_engine=query_engine,
        container_filters={
            "metric_filters": [
                [{"column_name": "container_id", "comparator": "==", "value": c}]
                for c in containers
            ]
        },
    )
    cfg["measurement_dimensions"] = MEASUREMENT_DIMENSIONS
    cfg["unity_sink"]["table_prefix"] = prefix
    return new_report(cfg)


def hv_containers(spark, source, containers):
    """The `containers` with HV battery signals (electric and hybrid vehicles)."""
    rows = (
        spark.read.table(f"{source}channel_metrics")
        .where(F.col("container_id").isin(containers))
        .where(F.col("channel_name") == "PT.BattHV.Current")
        .select("container_id")
        .distinct()
        .collect()
    )
    return sorted(r.container_id for r in rows)


# Raw signals at ~100 Hz, ~50 Hz and a few Hz; the engine speed is one constant sample in EVs.
ORACLE_SIGNALS = ["Car.ax", "Vhcl.Steer.Ang", "VC.Gas", "VC.Brake", "PT.Engine.rotv"]
ORACLE_STATISTICS = ["min", "max", "mean"]
# The gas pedal reaches 1.0, the closed edge of the last bin.
GAS_BINS = [round(0.1 * i, 1) for i in range(11)]


def add_oracle_page(report):
    """Stats of `ORACLE_SIGNALS` and a gas pedal histogram over the report's ContainerEvent."""
    query = report.get_db().query
    trip = next((e for e in report.events if isinstance(e, ContainerEvent)), None)
    if trip is None:
        trip = ContainerEvent(name="oracle_trip", desc="Whole trip, for the oracle page")
        report.add_event(trip)
    page = Page(page_number=90)
    page.add_aggregation(
        StatsAggregator(
            name="oracle_stats",
            input_expressions=[query.channel(channel_name=n) for n in ORACLE_SIGNALS],
            channel_names=ORACLE_SIGNALS,
            statistics=ORACLE_STATISTICS,
            event=trip,
        )
    )
    page.add_aggregation(
        HistogramDuration(
            name="oracle_gas_hist",
            base_expr=query.channel(channel_name="VC.Gas"),
            bins=GAS_BINS,
            event=trip,
            channel_name="VC.Gas",
            bins_unit="1",
            values_unit="us",
        )
    )
    report.add_page(page)


def raw_rows(spark, source, containers, names):
    """Silver RLE rows of the channels `names` in `containers`."""
    channels = (
        spark.read.table(f"{source}channel_metrics")
        .where(F.col("container_id").isin(containers) & F.col("channel_name").isin(names))
        .select("container_id", "channel_id", "channel_name")
    )
    return (
        spark.read.table(f"{source}channels")
        .join(channels, ["container_id", "channel_id"])
        .select("container_id", "channel_name", "tstart", "tend", "value")
    )


def _valid(column="value"):
    return F.col(column).isNotNull() & ~F.isnan(column)


def oracle_stats(spark, source, containers, names):
    """Min, max and duration-weighted mean per trip and channel, like a StatsAggregator over a
    ContainerEvent: NaN rows count only in the duration, a zero-length last row not at all."""
    rows = raw_rows(spark, source, containers, names)
    extent = rows.groupBy("container_id").agg(
        F.min("tstart").alias("w0"), F.max("tend").alias("w1")
    )
    rows = rows.join(extent, "container_id").where("tend > w0 AND tstart < w1")
    duration = (F.col("tend") - F.col("tstart")).cast("double")
    value = F.when(_valid(), F.col("value"))
    stats = rows.groupBy("container_id", "channel_name").agg(
        F.min(value).alias("min"),
        F.max(value).alias("max"),
        (F.sum(value * duration) / F.sum(duration)).alias("mean"),
    )
    labels = ", ".join(f"'{s}', `{s}`" for s in ORACLE_STATISTICS)
    return stats.selectExpr(
        "container_id",
        "channel_name",
        f"stack({len(ORACLE_STATISTICS)}, {labels}) AS (aggregation_label, statistic_value)",
    )


def oracle_histogram(spark, source, containers, name, bins):
    """Duration histogram per trip, like HistogramDuration over a ContainerEvent: the last bin
    closed, values outside the bins dropped."""
    rows = raw_rows(spark, source, containers, [name]).where(_valid())
    v = F.col("value")
    bin_index = F.lit(None).cast("int")
    for i in reversed(range(len(bins) - 1)):
        upper = v <= bins[i + 1] if i == len(bins) - 2 else v < bins[i + 1]
        bin_index = F.when((v >= bins[i]) & upper, F.lit(i)).otherwise(bin_index)
    sums = (
        rows.withColumn("bin", bin_index)
        .where(F.col("bin").isNotNull())
        .groupBy("container_id", "bin")
        .agg(F.sum((F.col("tend") - F.col("tstart")).cast("double")).alias("hist_value"))
    )
    edges = spark.createDataFrame(
        [(i, float(bins[i]), float(bins[i + 1])) for i in range(len(bins) - 1)],
        "bin int, lower_bound double, upper_bound double",
    )
    trips = spark.createDataFrame([(int(c),) for c in containers], "container_id long")
    return (
        trips.crossJoin(edges)
        .join(sums, ["container_id", "bin"], "left")
        .select(
            "container_id",
            "lower_bound",
            "upper_bound",
            F.coalesce("hist_value", F.lit(0.0)).alias("hist_value"),
        )
    )


def limit_conditions(signals):
    """(event name, channel, op, threshold) of `build_limits_report`'s raw limits."""
    conditions = []
    for i, s in enumerate(limit_signals(signals)):
        conditions.append(
            (f"limit_{i:02d}_high", s["name"], ">", benchmark_report._round(s["p90"]))
        )
        conditions.append(
            (f"limit_{i:02d}_low", s["name"], "<", benchmark_report._round(s["p10"]))
        )
    return conditions


def oracle_intervals(spark, source, containers, conditions):
    """Event instances of raw comparisons: the qualifying rows, merged where they touch or
    overlap, without empty intervals."""
    conds = spark.createDataFrame(
        conditions, "event_name string, channel_name string, op string, threshold double"
    )
    names = sorted({c[1] for c in conditions})
    holds = F.when(F.col("op") == ">", F.col("value") > F.col("threshold")).otherwise(
        F.col("value") < F.col("threshold")
    )
    selected = (
        raw_rows(spark, source, containers, names)
        .join(conds, "channel_name")
        .where(_valid() & holds)
    )
    series = Window.partitionBy("container_id", "event_name").orderBy("tstart", "tend")
    reached = F.max("tend").over(series.rowsBetween(Window.unboundedPreceding, -1))
    starts = selected.withColumn(
        "new", F.when(reached.isNull() | (F.col("tstart") > reached), 1).otherwise(0)
    ).withColumn("piece", F.sum("new").over(series.rowsBetween(Window.unboundedPreceding, 0)))
    return (
        starts.groupBy("container_id", "event_name", "piece")
        .agg(
            F.min("tstart").cast("double").alias("start_ts"),
            F.max("tend").cast("double").alias("end_ts"),
        )
        .where("end_ts > start_ts")
        .drop("piece")
    )
