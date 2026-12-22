# Databricks notebook source
# MAGIC %md
# MAGIC # Benchmark: run
# MAGIC Runs and measures this task's scenarios (`TASKS` in `benchmark_report.py`):
# MAGIC
# MAGIC - `run`: `full` (into an empty schema), `incremental_noop` (nothing to update) and
# MAGIC   `incremental_delta` (5 trips re-ingested).
# MAGIC - `run_wide`: `wide_report`, the wide report.
# MAGIC - `run_udfs`: `python_udfs`, the report of Python extensions.
# MAGIC - `run_pushdown`: `full_pushdown`, the `full` report with Spark pushdown.
# MAGIC - `run_limits`: `limits`, limit detection without pushdown.
# MAGIC - `run_limits_pushdown`: `limits_pushdown`, `limits_debounced_pushdown`,
# MAGIC   `limits_resampled_10hz_pushdown`, `limits_aliased_mapped_pushdown`,
# MAGIC   `limits_gated_pushdown`, `limits_combined_pushdown` and `power_limits_pushdown`, with
# MAGIC   pushdown.
# MAGIC - `run_references`: `limits_debounced`, `limits_resampled_10hz`, `limits_aliased_mapped`,
# MAGIC   `limits_gated`, `limits_combined` and `power_limits`, their pandas references, only when
# MAGIC   needed (`references_to_run`, job parameter `references`).
# MAGIC
# MAGIC Appends one row per scenario to the results table, with plan facts of the pushdown scenarios
# MAGIC and their pairs (`PLAN_SCENARIOS`); a failed scenario is recorded and fails the task.

# COMMAND ----------

# The bundle's wheel, installed per notebook: as a cluster library it breaks the metastore init.
import glob

whl = max(glob.glob(f"{dbutils.widgets.get('wheel_dir')}/databricks_impulse-*.whl"))

# COMMAND ----------

# MAGIC %pip install --quiet $whl

# COMMAND ----------

import datetime
import functools
import json

import benchmark_udfs
import pyspark.sql.functions as F
from bench_utils import (
    RESULTS_SCHEMA,
    fingerprint,
    params,
    report_config,
    run_info,
    spark,
    verified_rows,
)
from benchmark_metrics import Measurement, PlanOptions, compute_kind
from benchmark_report import (
    DELTA_CONTAINERS,
    FRESH_GOLD_SCENARIOS,
    GATED_SCENARIOS,
    LIMITS_SCENARIOS,
    PLAN_SCENARIOS,
    POWER_SCENARIOS,
    PUSHDOWN_PAIRS,
    REFERENCE_SCENARIOS,
    broken_invariants,
    SCENARIO_FILTERS,
    TASKS,
    build_limits_report,
    build_power_report,
    build_report,
    build_udf_report,
    build_wide_report,
    references_to_run,
    scenario_config as scenario_settings,
    scenario_version,
    signal_aliases,
    wide_signal_stats,
)
from databricks.sdk import WorkspaceClient
from pyspark import cloudpickle

from impulse_reporting.core.report import Report

# The executors can't import the workspace file the UDFs are in: pickle them by value.
cloudpickle.register_pickle_by_value(benchmark_udfs)

p = params()
task_run_id = dbutils.widgets.get("task_run_id")
suffix, scenarios = TASKS[p.task_key]
scenarios = p.selected(scenarios)
# Pandas references only when needed; `compare` uses their stored rows otherwise.
if references := set(scenarios) & REFERENCE_SCENARIOS:
    stored = {
        r.scenario
        for r in verified_rows(p, run_info(p))
        .where(F.col("scenario").isin(*references))
        .select("scenario")
        .distinct()
        .collect()
    }
    selected = references_to_run(p.references, p.scenarios, stored, bool(p.overrides))
    print(f"references: {sorted(selected)} run, {sorted(references - selected)} stored")
    scenarios = [s for s in scenarios if s not in REFERENCE_SCENARIOS or s in selected]
p.schema += suffix
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {p.catalog}.{p.schema}")
scenario_filters = SCENARIO_FILTERS[compute_kind()]

# `incremental_delta` re-ingests trips in a copy of container_metrics, read by the task's scenarios.
silver_copy = None
if "incremental_delta" in scenarios:
    silver_copy = f"{p.catalog}.{p.schema}.silver_container_metrics"
    spark.sql(f"CREATE TABLE {silver_copy} AS SELECT * FROM {p.source}container_metrics")


def scenario_config(scenario):
    return report_config(
        p,
        silver_copy,
        scenario_filters.get(scenario),
        scenario_settings(compute_kind(), scenario, p.source),
    )


@functools.cache
def signal_stats():
    """`wide_signal_stats` of the source, which no scenario changes: one query per task."""
    return wide_signal_stats(spark, p.source)


@functools.cache
def aliases():
    """`signal_aliases` of the source: one query per task."""
    return signal_aliases(spark, p.source)


def builder(scenario, cfg):
    if scenario == "wide_report":
        signals = signal_stats()
        cap = cfg.get("query_engine", {}).get("max_channels_per_batch")
        return lambda report: build_wide_report(report, signals, cap)
    if scenario == "python_udfs":
        return build_udf_report
    if scenario in LIMITS_SCENARIOS:
        options = dict(LIMITS_SCENARIOS[scenario])
        if options.pop("aliased", False):
            options["aliases"] = aliases()
        signals = signal_stats()
        return lambda report: build_limits_report(report, signals, **options)
    if scenario in POWER_SCENARIOS:
        return build_power_report
    return build_report


def prepare(scenario):
    """What happens in the silver and gold layers before the scenario's run."""
    if scenario in FRESH_GOLD_SCENARIOS:
        # Another report than the previous scenario's: start from an empty gold layer. Only
        # the gold tables, so that other tables of the task's schema stay.
        for table in spark.sql(f"SHOW TABLES IN {p.catalog}.{p.schema}").collect():
            if table.tableName.startswith(f"{p.prefix}_"):
                spark.sql(f"DROP TABLE {p.catalog}.{p.schema}.{table.tableName}")
    if scenario == "incremental_delta":
        ids = ", ".join(str(c) for c in DELTA_CONTAINERS)
        spark.sql(
            f"UPDATE {silver_copy} SET _ingested_at = current_timestamp() "
            f"WHERE container_id IN ({ids})"
        )


def plan_options(scenario, cfg):
    """What the plan facts of *scenario* need, if its plans are collected (`PLAN_SCENARIOS`)."""
    if scenario not in PLAN_SCENARIOS:
        return None
    capture = None
    if p.plan_capture:
        capture = f"{p.plan_captures}/{p.job_run_id}/{compute_kind()}/{scenario}"
    return PlanOptions(channel_table=cfg["source"]["channels_uri"], capture_dir=capture)


def plan_broken_column(scenario, plan):
    """The `plan_broken` column: the broken plan invariants, `; `-joined (empty if they hold);
    `None` if the scenario declares none."""
    broken = broken_invariants(scenario, compute_kind(), plan)
    return None if broken is None else "; ".join(broken)


def record(scenario, status, metrics=None, error=None, prints=None, plan=None, plan_broken=None):
    row = {
        **run_info(p),
        "ts": datetime.datetime.now(datetime.timezone.utc),
        "scenario": scenario,
        "status": status,
        "error": error,
        **(metrics or {}),
        "fingerprint": prints,
        "plan": plan,
        "gated": scenario in GATED_SCENARIOS,
        "pushdown_pair": PUSHDOWN_PAIRS.get(scenario),
        "plan_broken": plan_broken,
        "scenario_version": scenario_version(scenario),
    }
    df = spark.createDataFrame([row], RESULTS_SCHEMA)
    df.write.mode("append").option("mergeSchema", "true").saveAsTable(p.results)


# COMMAND ----------

summary = {}
for scenario in scenarios:
    measurement = None
    try:
        cfg = scenario_config(scenario)
        print(scenario, json.dumps(cfg, indent=2))
        measurement = Measurement(task_run_id, plan_options(scenario, cfg))
        build = builder(scenario, cfg)
        prepare(scenario)
        # A new report object per run, as a scheduled job would build it. Errors in the
        # definition or the config overrides are recorded like errors of the run.
        report = Report(
            name="benchmark", spark=spark, workspace_client=WorkspaceClient(), config=cfg
        )
        build(report)
        with measurement:
            report.run()
    except Exception as e:
        wall_s = getattr(measurement, "wall_s", None)
        record(scenario, "failed", {"wall_s": wall_s}, error=repr(e)[:4000])
        raise
    metrics = measurement.metrics()
    # The gold tables after each scenario that computes something.
    prints = fingerprint(p) if scenario != "incremental_noop" else None
    record(
        scenario,
        "success",
        metrics,
        prints=prints,
        plan=measurement.plan,
        plan_broken=plan_broken_column(scenario, measurement.plan),
    )
    summary[scenario] = metrics
    print(scenario, json.dumps(metrics, indent=2))

dbutils.notebook.exit(json.dumps(summary))
