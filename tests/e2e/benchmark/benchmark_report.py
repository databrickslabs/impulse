"""The benchmark reports on the Renumics fleet telemetry (100 trips, epoch-µs timestamps).

- `build_report` (`full`, `incremental_noop`, `incremental_delta`, `full_pushdown`): a mix of the
  report features, ~50 channels per trip in one solve. `full_pushdown` runs it with Spark pushdown.
- `build_wide_report` (`wide_report`): 100 channels, many events and histograms, a chain of
  calculated channels.
- `build_udf_report` (`python_udfs`): Python extensions (`benchmark_udfs.py`).
- `build_limits_report` (`limits`, `limits_debounced`, `limits_resampled_10hz`,
  `limits_aliased_mapped` and their `_pushdown` runs): limit detection, events of 60 signals above
  their p90 and below their p10. `limits` compares the raw signals, which pushdown solves without
  the pandas UDF; `limits_debounced` debounces and merges the limits, which pushdown also solves
  without the UDF; `limits_resampled_10hz` compares the signals
  resampled to 0.1 s, many rows per signal, which pushdown solves without the UDF too;
  `limits_aliased_mapped` selects the signals by their aliases in `channel_mapping`, in their
  target units (`unit_conversion`), through a scalar map, `signal * 1.8 + 32`, also without the
  UDF with pushdown. `limits_gated` (`signal.where(Vhcl.v > 1)`) and `limits_combined`
  (`(signal > p90) & (Vhcl.v > 10)`) synchronize each signal with the vehicle speed, which
  pushdown does in its sync pass without the UDF.
- `build_power_report` (`power_limits` and its `_pushdown` run): limits of the HV power
  `current * voltage`, an arithmetic of two series, also synchronized without the UDF.

`REFERENCE_SCENARIOS` run only when needed; otherwise `compare` uses their stored rows.

Bump `BENCHMARK_VERSION` when a change alters what an existing scenario measures (its report, its
config or its compute); new scenarios start their own baselines without a bump. A change that
alters what one scenario costs on purpose, e.g. an accepted regression, bumps that scenario's entry
in `SCENARIO_VERSIONS` instead.
"""

import math

import benchmark_udfs as udfs
import numpy as np
from benchmark_plans import PlanInvariant, check, check_pair
from impulse_query_engine.analyze.metadata.time_series_expression import TimeSeriesExpression
from impulse_query_engine.analyze.query.aggregations.custom_statistic import (
    CrossChannelStatistic,
    PerChannelStatistic,
)

from impulse_reporting.aggregations.histogram import (
    HistogramCustomWeights,
    HistogramDistance,
    HistogramDuration,
)
from impulse_reporting.aggregations.histogram2d import Histogram2DDistance, Histogram2DDuration
from impulse_reporting.aggregations.point_value_aggregator import PointValueAggregator
from impulse_reporting.aggregations.stats_aggregator import StatsAggregator
from impulse_reporting.channels.calculated_channel import CalculatedChannel
from impulse_reporting.core.page import Page
from impulse_reporting.events.basic_event import BasicEvent
from impulse_reporting.events.container_event import ContainerEvent
from impulse_reporting.events.points_in_time_event import PointsInTimeEvent
from impulse_reporting.events.time_window_event import TimeWindowEvent
from pyspark.sql import functions as F

BENCHMARK_VERSION = 5

# Per scenario, a version that restarts only its baseline: bump it when a change alters what that
# scenario costs or measures on purpose, e.g. an accepted regression, and say why and in which PR.
# Its next runs start a new baseline; the other scenarios keep theirs. Default 0.
SCENARIO_VERSIONS: dict[str, int] = {
    # #201: the sync pass shuffles the samples once more, and reads the channels it synchronizes
    # once more (+17 % wall, +11 % executor time on the job cluster); an accepted cost.
    "full_pushdown": 1,
}


def scenario_version(scenario):
    """*scenario*'s version in `SCENARIO_VERSIONS`, 0 if it has none."""
    return SCENARIO_VERSIONS.get(scenario, 0)


def of_current_scenario_version():
    """A condition on results rows: of their scenario's current version. Rows from before the
    `scenario_version` column are of version 0."""
    current = F.lit(0)
    for scenario, version in SCENARIO_VERSIONS.items():
        current = F.when(F.col("scenario") == scenario, version).otherwise(current)
    return F.coalesce(F.col("scenario_version"), F.lit(0)) == current


# Scenarios of each run task (by task key), in order, and their schema suffix.
TASKS = {
    "run": ("", ["full", "incremental_noop", "incremental_delta"]),
    "run_wide": ("_wide", ["wide_report"]),
    "run_udfs": ("_udfs", ["python_udfs"]),
    "run_pushdown": ("_pushdown", ["full_pushdown"]),
    "run_limits": ("_limits", ["limits"]),
    "run_limits_pushdown": (
        "_limitspushdown",
        [
            "limits_pushdown",
            "limits_debounced_pushdown",
            "limits_resampled_10hz_pushdown",
            "limits_aliased_mapped_pushdown",
            "limits_gated_pushdown",
            "limits_combined_pushdown",
            "power_limits_pushdown",
        ],
    ),
    # The pandas references that run only when needed (`REFERENCE_SCENARIOS`).
    "run_references": (
        "_references",
        [
            "limits_debounced",
            "limits_resampled_10hz",
            "limits_aliased_mapped",
            "limits_gated",
            "limits_combined",
            "power_limits",
        ],
    ),
}
SCENARIOS = [scenario for _, scenarios in TASKS.values() for scenario in scenarios]

# The limit scenarios, by their `build_limits_report` options.
LIMITS_SCENARIOS = {
    "limits": {},
    "limits_pushdown": {},
    "limits_debounced": {"debounced": True},
    "limits_debounced_pushdown": {"debounced": True},
    "limits_resampled_10hz": {"resampled": 10},
    "limits_resampled_10hz_pushdown": {"resampled": 10},
    "limits_aliased_mapped": {"aliased": True, "mapped": True},
    "limits_aliased_mapped_pushdown": {"aliased": True, "mapped": True},
    "limits_gated": {"gated": True},
    "limits_gated_pushdown": {"gated": True},
    "limits_combined": {"combined": True},
    "limits_combined_pushdown": {"combined": True},
}
# The scenarios of `build_power_report`.
POWER_SCENARIOS = {"power_limits", "power_limits_pushdown"}
# The limit scenarios that select their signals by alias, with unit conversion.
ALIASED_SCENARIOS = {s for s, options in LIMITS_SCENARIOS.items() if options.get("aliased")}

# Scenarios that run another report than the task's previous scenario: their gold tables are
# dropped first, as the report config is incremental.
FRESH_GOLD_SCENARIOS = {
    "limits_debounced",
    "limits_debounced_pushdown",
    "limits_resampled_10hz",
    "limits_resampled_10hz_pushdown",
    "limits_aliased_mapped",
    "limits_aliased_mapped_pushdown",
    "limits_gated",
    "limits_gated_pushdown",
    "limits_combined",
    "limits_combined_pushdown",
    "power_limits",
    "power_limits_pushdown",
}

# Scenarios run with Spark pushdown, by the scenario they must equal bit for bit.
PUSHDOWN_PAIRS = {
    "full_pushdown": "full",
    "limits_pushdown": "limits",
    "limits_debounced_pushdown": "limits_debounced",
    "limits_resampled_10hz_pushdown": "limits_resampled_10hz",
    "limits_aliased_mapped_pushdown": "limits_aliased_mapped",
    "limits_gated_pushdown": "limits_gated",
    "limits_combined_pushdown": "limits_combined",
    "power_limits_pushdown": "power_limits",
}

# Pandas references that cost as much as `limits`: run only when needed (`references_to_run`).
REFERENCE_SCENARIOS = set(TASKS["run_references"][1])

# Scenarios whose gated metrics `compare` checks against the baseline: the longer scenarios.
GATED_SCENARIOS = {
    "wide_report",
    "python_udfs",
    *PUSHDOWN_PAIRS,
    *(set(PUSHDOWN_PAIRS.values()) - REFERENCE_SCENARIOS),
}

# `references` job parameter: `auto` runs references without a stored row, `always` all.
REFERENCE_MODES = {"auto", "always"}


def references_to_run(mode, requested, stored, overridden):
    """The references to run: all if `always` or `overridden`, else `requested` or not `stored`."""
    if mode == "always" or overridden:
        return set(REFERENCE_SCENARIOS)
    return {s for s in REFERENCE_SCENARIOS if s in requested or s not in stored}


def pair_reference(reference, current, stored):
    """`reference`'s row in `current`, else in `stored` (or `None`), and whether it's stored."""
    if reference in current:
        return current[reference], False
    if reference in stored:
        return stored[reference], True
    return None, False


# Scenarios whose executed plans are collected (`benchmark_plans`): the pushdown scenarios and their
# pairs, so that a run shows what pushdown changes in the plans.
PLAN_SCENARIOS = {*PUSHDOWN_PAIRS, *PUSHDOWN_PAIRS.values()}

# Plan invariants of a scenario: bounds on keys of its `plan` map, per solve query (`solve.*`) or
# per solve query with a chunk shuffle (`chunk.*`). Scan budget: each pass of the pushdown pipeline
# (one shuffle of the samples, `pushdown_passes`) may read the channel data once in full and once
# narrowly, for its chunk bounds; channels a solve also uses raw add one full read. The bounds are
# on the scans beyond that (`extra_full_scans`, `extra_narrow_scans`).
#
# Every pushed solve: one shuffle of the samples by chunk, which the chunk summaries reuse, and no
# narrow read beyond the budget. The count guards keep the bounds from holding because no solve
# query was detected.
_PUSHED_PLAN = [
    PlanInvariant("solve.count", ">=", 1),
    PlanInvariant("chunk.count", ">=", 1),
    PlanInvariant("chunk.max.chunk_shuffles", "<=", 1),
    PlanInvariant("chunk.min.chunk_reuses", ">=", 1),
    PlanInvariant("solve.max.extra_narrow_scans", "<=", 0),
]
# A solve computed in the sync pass alone: one shuffle of the samples, by group and chunk, none
# by channel, no read beyond the pass's budget, and no pandas UDF.
_SYNCED_PLAN = [
    PlanInvariant("solve.count", ">=", 1),
    PlanInvariant("solve.min.sync_shuffles", ">=", 1),
    PlanInvariant("solve.max.sync_shuffles", "<=", 1),
    PlanInvariant("solve.max.chunk_shuffles", "==", 0),
    PlanInvariant("solve.max.extra_full_scans", "<=", 0),
    PlanInvariant("solve.max.extra_narrow_scans", "<=", 0),
    PlanInvariant("solve.max.python_udf_ops", "==", 0),
]
_PLAN_INVARIANTS = {
    # Its solves also use channels raw: one more full read.
    "full_pushdown": [*_PUSHED_PLAN, PlanInvariant("solve.max.extra_full_scans", "<=", 1)],
    "limits_pushdown": [
        *_PUSHED_PLAN,
        PlanInvariant("solve.max.extra_full_scans", "<=", 0),
        # Every solve holds comparisons only: no pandas UDF.
        PlanInvariant("solve.max.python_udf_ops", "==", 0),
    ],
    "limits_debounced_pushdown": [
        *_PUSHED_PLAN,
        PlanInvariant("solve.max.extra_full_scans", "<=", 0),
        # Every solve holds debounced and merged comparisons only: no pandas UDF.
        PlanInvariant("solve.max.python_udf_ops", "==", 0),
    ],
    "limits_resampled_10hz_pushdown": [
        *_PUSHED_PLAN,
        PlanInvariant("solve.max.extra_full_scans", "<=", 0),
        # Every solve holds comparisons of resampled signals only: no pandas UDF.
        PlanInvariant("solve.max.python_udf_ops", "==", 0),
    ],
    "limits_aliased_mapped_pushdown": [
        *_PUSHED_PLAN,
        PlanInvariant("solve.max.extra_full_scans", "<=", 0),
        # Every solve holds comparisons of mapped, converted signals only: no pandas UDF.
        PlanInvariant("solve.max.python_udf_ops", "==", 0),
    ],
    # Every solve synchronizes its signals with the gate in the sync pass: one shuffle of the
    # samples, by group and chunk, and no pandas UDF.
    "limits_gated_pushdown": _SYNCED_PLAN,
    # Every solve combines its limits with the speed in the sync pass (`&`), likewise.
    "limits_combined_pushdown": _SYNCED_PLAN,
    # Every solve multiplies current and voltage in the sync pass, likewise.
    "power_limits_pushdown": _SYNCED_PLAN,
}
# Scenarios solved without the pandas UDF; on serverless they stay in Photon.
_NATIVE = {
    "limits_pushdown",
    "limits_debounced_pushdown",
    "limits_resampled_10hz_pushdown",
    "limits_aliased_mapped_pushdown",
    "limits_gated_pushdown",
    "limits_combined_pushdown",
    "power_limits_pushdown",
}
_IN_PHOTON = PlanInvariant("solve.max.photon_fallbacks", "==", 0)
# By compute; only serverless tells which operators ran in Photon.
PLAN_INVARIANTS = {
    "cluster": _PLAN_INVARIANTS,
    "serverless": {
        s: [*i, _IN_PHOTON] if s in _NATIVE else i for s, i in _PLAN_INVARIANTS.items()
    },
}


def broken_invariants(scenario, compute, plan):
    """The messages of *scenario*'s broken or unverifiable plan invariants on *compute*, given its
    `plan` map; `None` if it declares none. Shared by `run_benchmark` (the `plan_broken` column)
    and `compare` (the gate), so that both judge alike."""
    invariants = PLAN_INVARIANTS[compute].get(scenario)
    return check(invariants, plan) if invariants else None


def broken_pair_invariants(plan, pair_plan):
    """The broken `PAIR_INVARIANTS` of a pushdown scenario's `plan` map against its pair's."""
    return check_pair(PAIR_INVARIANTS, plan, pair_plan)


# Whether a broken or unverifiable plan invariant fails the gate, by compute; otherwise it's a
# warning. Turn a compute off while its plan facts are being worked out (e.g. a new runtime).
PLAN_INVARIANTS_GATED = {"cluster": True, "serverless": True}

# A pushdown scenario's `plan` keys bounded by its pair's: no more rows into the container
# repartition than without pushdown.
PAIR_INVARIANTS = [("solve.sum.container_shuffle_rows", "<=")]
# Whether a broken pair invariant fails the gate, by compute; else a warning.
PAIR_INVARIANTS_GATED = {"cluster": False, "serverless": False}

# Report config of a scenario, by compute, merged per section after the compute's overrides and
# before the run's (`report_config`); `None` removes a setting. With pushdown, most of the
# resampled signals reach the pandas UDF at 1 Hz and the limits as intervals, so serverless
# workers fit a trip's channels in one solve: the pushdown scenarios drop the compute's cap of 10
# for Impulse's default.
_PUSHDOWN = {"enable_pushdown": True}
SCENARIO_CONFIG = {
    "cluster": {s: {"query_engine": _PUSHDOWN} for s in PUSHDOWN_PAIRS},
    "serverless": {
        s: {"query_engine": {**_PUSHDOWN, "max_channels_per_batch": None}} for s in PUSHDOWN_PAIRS
    },
}


def alias_config(source):
    """The report config of an aliased scenario: the `channel_mapping` and `unit_conversion`
    tables of `source`, joined to `channel_metrics` by channel name only (it has no `data_key`)."""
    return {
        "source": {
            "channel_mapping_table": f"{source}channel_mapping",
            "unit_conversion_table": f"{source}unit_conversion",
        },
        "query_engine": {
            "solver_config": {
                "channel_mapping": {
                    "join_keys": [{"mapping_col": "source_channel", "metrics_col": "channel_name"}]
                }
            }
        },
    }


def scenario_config(compute, scenario, source):
    """The `SCENARIO_CONFIG` of `scenario` on `compute`, with `alias_config(source)` for the
    aliased scenarios, merged per section."""
    config = {
        key: dict(value) for key, value in SCENARIO_CONFIG[compute].get(scenario, {}).items()
    }
    if scenario in ALIASED_SCENARIOS:
        for key, value in alias_config(source).items():
            config[key] = {**config.get(key, {}), **value}
    return config


# Scenarios per compute. Serverless skips `wide_report`: its workers run out of memory.
COMPUTE_SCENARIOS = {
    "cluster": SCENARIOS,
    "serverless": [s for s in SCENARIOS if s != "wide_report"],
}

# Container filters of a scenario, by compute, added to the compute's; without, all trips. Trip
# 39 (4.35 h) runs the wide report's calculated channels out of executor memory; the limit
# scenarios, on the same signals, skip it too, so that their raw signals fit one pandas UDF task
# without pushdown (serverless excludes it for every scenario).
_NOT_TRIP_39 = [{"column_name": "container_id", "comparator": "!=", "value": 39}]
SCENARIO_FILTERS = {
    "cluster": {
        "wide_report": _NOT_TRIP_39,
        **{s: _NOT_TRIP_39 for s in LIMITS_SCENARIOS},
    },
    "serverless": {
        "python_udfs": [{"column_name": "container_id", "comparator": "<", "value": 30}]
    },
}

# Trips re-ingested before `incremental_delta`: 5 %, of all powertrains and of typical lengths.
DELTA_CONTAINERS = [7, 16, 28, 45, 73]

US = 1e6  # Timestamps are epoch microseconds.

MEASUREMENT_DIMENSIONS = [
    "container_id",
    "vehicle_key",
    "manufacturer",
    "powertrain_type",
    "start_ts",
    "stop_ts",
]

# Signals per StatsAggregator of the 1 Hz overview.
OVERVIEW_GROUP = 10

# 40 signals at ~100 Hz, logged in every trip.
WIDE_SIGNALS = [
    *[f"Car.{s}" for s in ["ax", "ay", "az", "YawRate", "YawVel", "YawAcc"]],
    *[f"Car.{s}" for s in ["PitchVel", "PitchAcc", "RollAcc"]],
    *[f"Car.Aero.Frc_1.{a}" for a in "xyz"],
    *[f"Vhcl.PoI.{s}" for s in ["ax", "ay", "az", "vx", "vy", "vz"]],
    *[f"Vhcl.PoI.{s}_1" for s in ["ax", "ay", "az", "vx", "vy", "vz"]],
    *[f"Vhcl.{w}.t{a}" for w in ["FL", "FR"] for a in "xyz"],
    *[f"PwrD.Susp.Total{w}" for w in ["", "FL", "FR", "RL", "RR"]],
    *[f"PwrL.{s}" for s in ["Susp", "Tire", "Aero"]],
    *[f"Vhcl.{s}" for s in ["YawRate", "RollVel"]],
]


def _bins(start, stop, step):
    return [float(start + i * step) for i in range(round((stop - start) / step) + 1)]


def build_report(report):
    """Adds the benchmark's events, calculated channels and pages to `report`."""
    query = report.get_db().query
    ch = lambda name: query.channel(channel_name=name)

    # Signals. The speed carries implausible spikes > 2000 m/s, the battery temperature is
    # logged in Kelvin and the SOC is 0 while the BMS initialises.
    v = ch("Vhcl.v")
    speed_kmh = v.where(v < 100) * 3.6
    current, voltage = ch("PT.BattHV.Current"), ch("PT.PwrSupply.HV1.Voltage")
    soc = ch("PT.BCU.BattHV.SOC")
    soc = soc.where(soc > 0)
    batt_temp_c = ch("PT.BattHV.Temp") - 273.15
    hv_power_kw = voltage * current / 1000
    ax, ay = ch("Car.ax"), ch("Car.ay")
    engine_rpm = ch("PT.Engine.rotv") * (60 / (2 * math.pi))
    gas, brake, steer = ch("VC.Gas"), ch("VC.Brake"), ch("Vhcl.Steer.Ang")
    distance_km = ch("Vhcl.Distance") / 1000

    # Events.
    trip = ContainerEvent(name="trip", desc="Whole trip")
    driving = BasicEvent(
        name="driving_cycle",
        expr=(speed_kmh > 1).merge_intervals(30 * US).filter(60 * US),
        desc="Moving > 1 km/h; stops < 30 s merged, cycles >= 60 s",
    )
    charging = BasicEvent(
        name="charging",
        expr=((current < -10) & (v < 0.1)).filter(60 * US),
        desc="HV current < -10 A at standstill for at least 60 s",
    )
    recuperation = BasicEvent(
        name="recuperation",
        expr=(current < -5) & (speed_kmh > 5),
        desc="HV current < -5 A above 5 km/h",
    )
    # Drop zero-length intervals at a trip's end: their end points duplicate the previous ones.
    slow_down = PointsInTimeEvent(
        name="slow_down",
        expr=(speed_kmh > 50).filter(1).end_points(),
        desc="Speed drops to 50 km/h",
    )
    five_min = TimeWindowEvent(name="five_min", window_length=300 * US, desc="5-minute windows")
    for event in [trip, driving, charging, recuperation, slow_down, five_min]:
        report.add_event(event)

    for name, expr in [("hv_power_kw", hv_power_kw), ("engine_rpm", engine_rpm)]:
        report.add_calculated_channel(
            CalculatedChannel(name=name, expr=expr, identity={"channel_name": name})
        )

    # Driving.
    page = Page(page_number=1)
    page.add_aggregation(
        HistogramDuration(
            name="speed_hist",
            base_expr=speed_kmh,
            bins=_bins(0, 260, 10),
            event=driving,
            channel_name="speed_kmh",
            bins_unit="km/h",
            values_unit="us",
        )
    )
    page.add_aggregation(
        HistogramDuration(
            name="accel_hist",
            base_expr=ax,
            bins=_bins(-10, 10, 0.5),
            event=trip,
            channel_name="Car.ax",
            bins_unit="m/s^2",
            values_unit="us",
        )
    )
    page.add_aggregation(
        Histogram2DDuration(
            name="speed_accel",
            x_expr=speed_kmh,
            y_expr=ax,
            x_bins=_bins(0, 260, 10),
            y_bins=_bins(-10, 10, 0.5),
            event=driving,
            x_channel_name="speed_kmh",
            y_channel_name="Car.ax",
            values_unit="us",
        )
    )
    page.add_aggregation(
        Histogram2DDuration(
            name="rpm_speed",
            x_expr=engine_rpm,
            y_expr=speed_kmh,
            x_bins=_bins(0, 8000, 250),
            y_bins=_bins(0, 260, 10),
            event=trip,
            x_channel_name="engine_rpm",
            y_channel_name="speed_kmh",
            values_unit="us",
        )
    )
    page.add_aggregation(
        Histogram2DDuration(
            name="rpm_gas",
            x_expr=engine_rpm,
            y_expr=gas,
            x_bins=_bins(0, 8000, 250),
            y_bins=_bins(0, 1, 0.1),
            event=trip,
            x_channel_name="engine_rpm",
            y_channel_name="VC.Gas",
            values_unit="us",
        )
    )
    driving_signals = {
        "speed_kmh": speed_kmh,
        "Car.ax": ax,
        "Car.ay": ay,
        "distance_km": distance_km,
        "engine_rpm": engine_rpm,
        "VC.Gas": gas,
        "VC.Brake": brake,
        "Vhcl.Steer.Ang": steer,
    }
    page.add_aggregation(
        StatsAggregator(
            name="driving_stats",
            input_expressions=list(driving_signals.values()),
            channel_names=list(driving_signals),
            statistics=["min", "mean", "max"],
            event=driving,
        )
    )
    page.add_aggregation(
        StatsAggregator(
            name="window_stats",
            input_expressions=[speed_kmh, engine_rpm],
            channel_names=["speed_kmh", "engine_rpm"],
            statistics=["mean", "max"],
            event=five_min,
        )
    )
    page.add_aggregation(
        PointValueAggregator(
            name="slow_down_values",
            input_expressions=[speed_kmh, ax, engine_rpm],
            channel_names=["speed_kmh", "Car.ax", "engine_rpm"],
            event=slow_down,
        )
    )
    report.add_page(page)

    # HV battery (electric and hybrid vehicles).
    page = Page(page_number=2)
    battery_signals = {
        "soc": soc,
        "hv_power_kw": hv_power_kw,
        "current_a": current,
        "voltage_v": voltage,
        "batt_temp_c": batt_temp_c,
    }
    page.add_aggregation(
        StatsAggregator(
            name="charging_stats",
            input_expressions=list(battery_signals.values()),
            channel_names=list(battery_signals),
            statistics=["min", "mean", "max"],
            event=charging,
        )
    )
    for name, event in [
        ("charging_power_hist", charging),
        ("recuperation_power_hist", recuperation),
    ]:
        page.add_aggregation(
            HistogramDuration(
                name=name,
                base_expr=hv_power_kw,
                bins=_bins(-400, 400, 20),
                event=event,
                channel_name="hv_power_kw",
                bins_unit="kW",
                values_unit="us",
            )
        )
    report.add_page(page)

    # Overview of 40 signals at 1 Hz, in aggregations of 10.
    page = Page(page_number=3)
    for i in range(0, len(WIDE_SIGNALS), OVERVIEW_GROUP):
        names = WIDE_SIGNALS[i : i + OVERVIEW_GROUP]
        page.add_aggregation(
            StatsAggregator(
                name=f"trip_overview_1hz_{i // OVERVIEW_GROUP}",
                input_expressions=[ch(name).resample(1 * US) for name in names],
                channel_names=names,
                statistics=["min", "mean", "max"],
                event=trip,
            )
        )
    report.add_page(page)
    return report


# The wide report: statistics of the selected signals in chunks (an aggregation is solved in one
# batch), and threshold events, histograms and statistics for a subset.
# 95 signals plus the helper channels make 100 channels.
WIDE_SIGNAL_COUNT = 95
WIDE_STATS_CHUNK = 50
WIDE_THRESHOLD_SIGNALS = 60
WIDE_DISTANCE_SIGNALS = 20
WIDE_CHAIN_LENGTH = 10


def wide_signal_stats(spark, source):
    """The signals logged in every trip, sorted by name, with medians over the trips of their
    `channel_metrics` (`std`, `min`, `max`, `pz10`, `pz90`). Deterministic, as `setup` checks
    the dataset."""
    rows = spark.sql(f"""
        SELECT channel_name AS name, median(std) AS std, median(min) AS lo, median(max) AS hi,
               median(pz10) AS p10, median(pz90) AS p90
        FROM {source}channel_metrics
        GROUP BY channel_name
        HAVING count(DISTINCT container_id) = (SELECT count(*) FROM {source}container_metrics)
        ORDER BY channel_name
        """).collect()
    return [r.asDict() for r in rows]


def _round(x):
    return float(f"{x:.6g}")


def _varying_signals(signals):
    """`WIDE_SIGNAL_COUNT` of the varying `signals`, evenly spaced over the sorted names."""
    varying = [
        s
        for s in signals
        if s["std"] and s["hi"] > s["lo"] and s["p90"] is not None and s["p90"] > s["p10"]
    ]
    n = min(WIDE_SIGNAL_COUNT, len(varying))
    return [varying[i * len(varying) // n] for i in range(n)]


def _pick(varying, n, offset=0):
    """`n` of the `varying` signals, evenly spaced, from `offset`."""
    return [varying[(offset + i * len(varying) // n) % len(varying)] for i in range(n)]


def limit_signals(signals):
    """The signals of the limit events: those of the wide report's limit section."""
    return _pick(_varying_signals(signals), WIDE_THRESHOLD_SIGNALS)


def build_wide_report(report, signals, max_channels=None):
    """Adds the wide report to `report`; `signals` as returned by `wide_signal_stats`.

    With `max_channels` (`max_channels_per_batch`), the statistics chunks and the chain are
    shortened to fit a batch, as an aggregation is solved in one batch.
    """
    stats_chunk = min(WIDE_STATS_CHUNK, max_channels or WIDE_STATS_CHUNK)
    chain_length = min(WIDE_CHAIN_LENGTH, (max_channels or WIDE_CHAIN_LENGTH + 1) - 1)
    query = report.get_db().query
    ch = lambda name: query.channel(channel_name=name)
    varying = _varying_signals(signals)
    pick = lambda n, offset=0: _pick(varying, n, offset)

    trip = ContainerEvent(name="trip", desc="Whole trip")
    report.add_event(trip)

    # Statistics of the selected signals over the trip.
    page = Page(page_number=1)
    names = [s["name"] for s in varying]
    for i in range(0, len(names), stats_chunk):
        chunk = names[i : i + stats_chunk]
        page.add_aggregation(
            StatsAggregator(
                name=f"signal_stats_{i // stats_chunk:02d}",
                input_expressions=[ch(n) for n in chunk],
                channel_names=chunk,
                statistics=["start", "end", "min", "max", "mean"],
                event=trip,
            )
        )
    report.add_page(page)

    # Limit events (above p90, below p10) with stats of 5 signals, and a histogram per signal.
    page = Page(page_number=2)
    index = {s["name"]: i for i, s in enumerate(varying)}
    for i, s in enumerate(pick(WIDE_THRESHOLD_SIGNALS)):
        signal = ch(s["name"])
        group = [varying[(index[s["name"]] + k) % len(varying)]["name"] for k in range(5)]
        for side, expr in [
            ("high", signal > _round(s["p90"])),
            ("low", signal < _round(s["p10"])),
        ]:
            event = BasicEvent(
                name=f"limit_{i:02d}_{side}",
                expr=expr.debounce(0.5 * US).merge_intervals(2 * US),
                desc=f"{s['name']} {'above p90' if side == 'high' else 'below p10'}",
            )
            report.add_event(event)
            page.add_aggregation(
                StatsAggregator(
                    name=f"limit_{i:02d}_{side}_stats",
                    input_expressions=[ch(n) for n in group],
                    channel_names=group,
                    statistics=["min", "max", "mean"],
                    event=event,
                )
            )
        page.add_aggregation(
            HistogramDuration(
                name=f"limit_{i:02d}_hist",
                base_expr=signal,
                bins=[_round(b) for b in np.linspace(s["lo"], s["hi"], 101)],
                event=trip,
                channel_name=s["name"],
                values_unit="us",
            )
        )
    report.add_page(page)

    # Distance-weighted and custom-weighted histograms.
    page = Page(page_number=3)
    distance = ch("Vhcl.Distance")
    bins = lambda s, n=21: [_round(b) for b in np.linspace(s["lo"], s["hi"], n)]
    distance_signals = pick(
        WIDE_DISTANCE_SIGNALS, offset=len(varying) // (2 * WIDE_DISTANCE_SIGNALS)
    )
    for i, s in enumerate(distance_signals):
        page.add_aggregation(
            HistogramDistance(
                name=f"distance_hist_{i:02d}",
                base_expr=ch(s["name"]),
                weights_expr=distance,
                bins=bins(s),
                event=trip,
                channel_name=s["name"],
                weights_channel_name="Vhcl.Distance",
            )
        )
    for i in range(4):
        x, y = distance_signals[2 * i], distance_signals[2 * i + 1]
        page.add_aggregation(
            Histogram2DDistance(
                name=f"distance_2d_{i}",
                x_expr=ch(x["name"]),
                y_expr=ch(y["name"]),
                weights_expr=distance,
                x_bins=bins(x),
                y_bins=bins(y),
                event=trip,
                x_channel_name=x["name"],
                y_channel_name=y["name"],
            )
        )
    v = ch("Vhcl.v")
    hv_power_kw = ch("PT.PwrSupply.HV1.Voltage") * ch("PT.BattHV.Current") / 1000
    for name, base, base_bins in [
        ("speed_kmh", v.where(v < 100) * 3.6, _bins(0, 260, 10)),
        ("engine_rpm", ch("PT.Engine.rotv") * (60 / (2 * math.pi)), _bins(0, 8000, 250)),
    ]:
        page.add_aggregation(
            HistogramCustomWeights(
                name=f"{name}_by_hv_power",
                base_expr=base,
                weights_expr=hv_power_kw,
                bins=base_bins,
                event=trip,
                channel_name=name,
                weights_channel_name="hv_power_kw",
            )
        )
    report.add_page(page)

    # A chain of calculated channels, each on the previous one, and their statistics.
    page = Page(page_number=4)
    chain_inputs = pick(chain_length + 1, offset=1)
    expr = ch(chain_inputs[0]["name"]) - ch(chain_inputs[1]["name"])
    chain = []
    for i in range(chain_length):
        if i:
            expr = expr * 0.5 + ch(chain_inputs[i + 1]["name"])
        name = f"chain_{i:02d}"
        report.add_calculated_channel(
            CalculatedChannel(name=name, expr=expr, identity={"channel_name": name})
        )
        chain.append((name, expr))
    page.add_aggregation(
        StatsAggregator(
            name="chain_stats",
            input_expressions=[e for _, e in chain],
            channel_names=[n for n, _ in chain],
            statistics=["min", "max", "mean"],
            event=trip,
        )
    )
    report.add_page(page)
    return report


def signal_aliases(spark, source):
    """Each signal's alias (whose first source it is) and conversion factor (`None` without one)
    in `channel_mapping` and `unit_conversion` of `source`, computed as the solver computes it."""
    rows = spark.sql(f"""
        SELECT m.source_channel AS name, m.channel_alias AS alias,
               src.conversion_factor / tgt.conversion_factor AS factor
        FROM {source}channel_mapping m
        LEFT JOIN {source}unit_conversion src ON src.unit = m.source_unit
        LEFT JOIN {source}unit_conversion tgt
          ON tgt.unit = m.target_unit AND tgt.group_id = src.group_id
        WHERE m.priority = 1
        """).collect()
    return {r.name: (r.alias, r.factor) for r in rows}


# The map of `build_limits_report(mapped=True)`: `signal * MAP_SCALE + MAP_OFFSET`.
MAP_SCALE, MAP_OFFSET = 1.8, 32
# The gate of `build_limits_report(gated=True)`: the vehicle moves (m/s).
GATE = ("Vhcl.v", 1.0)
# The state of `build_limits_report(combined=True)`: the vehicle drives faster than 10 m/s.
STATE = ("Vhcl.v", 10.0)


def build_limits_report(
    report,
    signals,
    debounced=False,
    resampled=None,
    aliases=None,
    mapped=False,
    gated=False,
    combined=False,
):
    """Adds limit events to `report`: each of the wide report's limit signals above its p90 and
    below its p10; `signals` as returned by `wide_signal_stats`.

    Only events, so a solve holds nothing but the limits. Raw comparisons are solved without the
    pandas UDF with pushdown; `debounced` limits drop violations shorter than 0.5 s and merge
    those less than 2 s apart, as limit toolboxes do, also without the UDF. `resampled` limits
    compare the signals resampled to that rate in Hz, also solved without the UDF with pushdown.
    With `aliases` (as returned by `signal_aliases`), the signals are selected by alias and
    compared in their target units. `mapped` limits compare `signal * MAP_SCALE + MAP_OFFSET`
    with the mapped thresholds, also solved without the UDF with pushdown. `gated` limits only
    hold while the vehicle moves (`signal.where(Vhcl.v > 1.0)`, `GATE`), `combined` limits
    while it drives faster than 10 m/s (`(signal > p90) & (Vhcl.v > 10.0)`, `STATE`); both
    are solved in the sync pass without the UDF with pushdown.
    """
    query = report.get_db().query
    gate = query.channel(channel_name=GATE[0]) > GATE[1] if gated else None
    state = query.channel(channel_name=STATE[0]) > STATE[1] if combined else None
    for i, s in enumerate(limit_signals(signals)):
        p10, p90 = s["p10"], s["p90"]
        if aliases:
            alias, factor = aliases[s["name"]]
            signal = query.channel_with_alias(channel_alias=alias)
            if factor is not None:
                p10, p90 = p10 * factor, p90 * factor
        else:
            signal = query.channel(channel_name=s["name"])
        if resampled:
            signal = signal.resample(US / resampled)
        if mapped:
            signal = signal * MAP_SCALE + MAP_OFFSET
            p10, p90 = p10 * MAP_SCALE + MAP_OFFSET, p90 * MAP_SCALE + MAP_OFFSET
        if gated:
            signal = signal.where(gate)
        for side, expr in [
            ("high", signal > _round(p90)),
            ("low", signal < _round(p10)),
        ]:
            if combined:
                expr = expr & state
            if debounced:
                expr = expr.debounce(0.5 * US).merge_intervals(2 * US)
            report.add_event(
                BasicEvent(
                    name=f"limit_{i:02d}_{side}",
                    expr=expr,
                    desc=f"{s['name']} {'above p90' if side == 'high' else 'below p10'}",
                )
            )
    return report


# The limits of `build_power_report`, in W: HV power above and below.
POWER_LIMITS = (20000.0, -30000.0)


def build_power_report(report):
    """Adds limit events of the HV power `current * voltage` to `report` (`POWER_LIMITS`): an
    arithmetic of two series, solved in the sync pass without the UDF with pushdown. Trips
    without an HV battery have no such events."""
    query = report.get_db().query
    current = query.channel(channel_name="PT.BattHV.Current")
    voltage = query.channel(channel_name="PT.PwrSupply.HV1.Voltage")
    power = current * voltage
    high, low = POWER_LIMITS
    for name, expr, desc in [
        ("power_high", power > high, f"HV power above {high:g} W"),
        ("power_low", power < low, f"HV power below {low:g} W"),
    ]:
        report.add_event(BasicEvent(name=name, expr=expr, desc=desc))
    return report


def build_udf_report(report):
    """Adds the report of Python extensions (`benchmark_udfs`) to `report`."""
    query = report.get_db().query
    ch = lambda name: query.channel(channel_name=name)
    udf = TimeSeriesExpression.udf

    v = ch("Vhcl.v")
    speed_kmh = v.where(v < 100) * 3.6
    brake = ch("VC.Brake")
    current, voltage = ch("PT.BattHV.Current"), ch("PT.PwrSupply.HV1.Voltage")
    signals = {
        "accel_smooth": udf(udfs.smoothed_gradient)(v),
        "ax_lowpass": udf(udfs.lowpass)(ch("Car.ax")),
        "energy_kwh": udf(udfs.cumulative_energy_kwh)(voltage, current),
        "brake_applications": udf(udfs.rising_edge_count)(brake),
    }
    for name, expr in signals.items():
        report.add_calculated_channel(
            CalculatedChannel(name=name, expr=expr, identity={"channel_name": name})
        )

    trip = ContainerEvent(name="trip", desc="Whole trip")
    driving = BasicEvent(
        name="driving_cycle",
        expr=(speed_kmh > 1).merge_intervals(30 * US).filter(60 * US),
        desc="Moving > 1 km/h; stops < 30 s merged, cycles >= 60 s",
    )
    braking = BasicEvent(
        name="braking",
        expr=udf(udfs.hysteresis)(brake),
        desc="Brake pedal above 0.2 until below 0.05 (UDF detector)",
    )
    for event in [trip, driving, braking]:
        report.add_event(event)

    page = Page(page_number=1)
    page.add_aggregation(
        StatsAggregator(
            name="udf_channel_stats",
            input_expressions=list(signals.values()),
            channel_names=list(signals),
            statistics=["min", "max", "mean", "end"],
            event=driving,
        )
    )
    custom_signals = {
        "speed_kmh": speed_kmh,
        "accel_smooth": signals["accel_smooth"],
        "ax_lowpass": signals["ax_lowpass"],
        **{
            name: ch(name)
            for name in ["Car.ay", "VC.Gas", "VC.Brake", "Vhcl.Steer.Ang", "PT.Engine.rotv"]
        },
    }
    page.add_aggregation(
        StatsAggregator(
            name="driving_percentiles",
            input_expressions=list(custom_signals.values()),
            channel_names=list(custom_signals),
            statistics=["mean"],
            event=driving,
            per_channel_custom_statistics=[
                PerChannelStatistic(
                    func=udfs.percentiles_and_integral,
                    aggregation_labels=["p5", "p50", "p95", "integral"],
                )
            ],
        )
    )
    page.add_aggregation(
        StatsAggregator(
            name="braking_stats",
            input_expressions=[brake, voltage, current, speed_kmh],
            channel_names=["VC.Brake", "voltage_v", "current_a", "speed_kmh"],
            statistics=["max"],
            event=braking,
            cross_channel_custom_statistics=[
                CrossChannelStatistic(
                    func=udfs.energy_kwh,
                    aggregation_labels=["energy_kwh"],
                    inputs=["voltage_v", "current_a"],
                    channel_name="hv_energy",
                ),
                CrossChannelStatistic(
                    func=udfs.time_share_above,
                    aggregation_labels=["brake_share"],
                    inputs=["VC.Brake"],
                    channel_name="brake_share",
                    params={"threshold": 0.1},
                ),
            ],
        )
    )
    page.add_aggregation(
        HistogramDuration(
            name="accel_smooth_hist",
            base_expr=signals["accel_smooth"],
            bins=_bins(-10, 10, 0.5),
            event=driving,
            channel_name="accel_smooth",
            bins_unit="m/s^2",
            values_unit="us",
        )
    )
    page.add_aggregation(
        HistogramCustomWeights(
            name="speed_by_energy",
            base_expr=speed_kmh,
            weights_expr=signals["energy_kwh"],
            bins=_bins(0, 260, 10),
            event=trip,
            channel_name="speed_kmh",
            weights_channel_name="energy_kwh",
            math_fct_for_weights="diff",
        )
    )
    report.add_page(page)
    return report
