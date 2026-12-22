"""Shared helpers for the benchmark notebooks."""

import json
import os
import sys
from importlib.metadata import version

from databricks.sdk.runtime import dbutils
from pyspark.sql import functions as F
from pyspark.sql import types as T

# The e2e helpers are one folder up.
sys.path.append(os.path.abspath(".."))
from benchmark_metrics import METRICS, cluster_spec, is_serverless  # noqa: E402
from benchmark_report import (  # noqa: E402
    BENCHMARK_VERSION,
    MEASUREMENT_DIMENSIONS,
    REFERENCE_MODES,
    SCENARIO_VERSIONS,
)
from e2e_utils import config, spark  # noqa: E402

import fingerprints  # noqa: E402

PARAMS = [
    "catalog",
    "schema",
    "source_catalog",
    "source_schema",
    "results_schema",
    "prefix",
    "expected_dir",
    "actual_dir",
    "git_sha",
    "git_ref",
    "trigger",
    "compute_overrides",
    "environment_version",
    "config_overrides",
    "baseline_ref",
    "max_regression",
    "job_run_id",
    "task_key",
    "scenarios",
    "plan_capture",
    "references",
]

RESULTS_SCHEMA = T.StructType(
    [
        T.StructField("job_run_id", T.StringType()),
        T.StructField("ts", T.TimestampType()),
        T.StructField("git_sha", T.StringType()),
        T.StructField("git_ref", T.StringType()),
        T.StructField("trigger", T.StringType()),
        T.StructField("impulse_version", T.StringType()),
        T.StructField("benchmark_version", T.IntegerType()),
        T.StructField("compute", T.StringType()),
        T.StructField("config_overrides", T.StringType()),
        T.StructField("scenario", T.StringType()),
        T.StructField("status", T.StringType()),
        T.StructField("error", T.StringType()),
        *[T.StructField(m, T.DoubleType()) for m in METRICS],
        # Set by `compare`: whether the run passed the gate.
        T.StructField("gate_passed", T.BooleanType()),
        T.StructField("fingerprint", T.MapType(T.StringType(), T.DoubleType())),
        # Facts about the executed plans of the scenario's queries (`benchmark_plans.aggregate`).
        T.StructField("plan", T.MapType(T.StringType(), T.DoubleType())),
        # Written with each row, for the dashboard: whether the scenario's metrics are gated
        # (`GATED_SCENARIOS`), its scenario without pushdown (`PUSHDOWN_PAIRS`), and its broken
        # plan invariants (`; `-joined; empty if they hold, null if it declares none or failed).
        T.StructField("gated", T.BooleanType()),
        T.StructField("pushdown_pair", T.StringType()),
        T.StructField("plan_broken", T.StringType()),
        # Set by `compare`: whether the scenario regressed; such rows never join a baseline. Null
        # in rows from before the column, whose run's `gate_passed` decides instead.
        T.StructField("regressed", T.BooleanType()),
        # The scenario's `SCENARIO_VERSIONS` entry; null (version 0) in rows from before the column.
        T.StructField("scenario_version", T.IntegerType()),
    ]
)


class Params:
    def __init__(self):
        for name in PARAMS:
            setattr(self, name, dbutils.widgets.get(name))
        self.source = f"{self.source_catalog}.{self.source_schema}."
        self.results = f"{self.catalog}.{self.results_schema}.results"
        # Settings the compute needs (part of `compute`), and the run's experiment (compared with
        # baselines that have none).
        self.compute_overrides = json.loads(self.compute_overrides or "{}")
        self.overrides = json.loads(self.config_overrides or "{}")
        self.max_regression = float(self.max_regression)
        # Comma-separated scenarios to run; empty for all.
        self.scenarios = {s.strip() for s in self.scenarios.split(",") if s.strip()}
        # Writes the raw plans of the plan facts to `plan_captures`, for inspection.
        self.plan_capture = self.plan_capture.strip().lower() == "true"
        self.plan_captures = f"/Volumes/{self.catalog}/{self.results_schema}/plan_captures"
        # When the pandas references run (`references_to_run`).
        self.references = self.references.strip().lower() or "auto"
        if self.references not in REFERENCE_MODES:
            raise ValueError(f"references must be one of {sorted(REFERENCE_MODES)}")

    def selected(self, scenarios):
        """`scenarios` without those the `scenarios` parameter leaves out."""
        return [s for s in scenarios if not self.scenarios or s in self.scenarios]


def params():
    return Params()


def report_config(p, container_metrics_table=None, container_filters=None, scenario_config=None):
    """The benchmark's report config, with `compute_overrides`, `scenario_config`, then
    `config_overrides` merged per section; a `None` value removes a setting, so that its default
    applies.

    `container_metrics_table` replaces the source's (a copy that `incremental_delta` updates);
    `container_filters` are added to every filter group (the groups are OR-combined).
    """
    cfg = config(
        p,
        incremental={"enabled": True, "silver_last_modified_column": "_ingested_at"},
        calculated_channels={"emit_channel_metrics": True},
    )
    cfg["measurement_dimensions"] = MEASUREMENT_DIMENSIONS
    if container_metrics_table:
        cfg["source"]["container_metrics_table"] = container_metrics_table
    for overrides in [p.compute_overrides, scenario_config or {}, p.overrides]:
        for key, value in overrides.items():
            if isinstance(value, dict):
                merged = {**cfg.get(key, {}), **value}
                cfg[key] = {k: v for k, v in merged.items() if v is not None}
            else:
                cfg[key] = value
    if container_filters:
        filters = dict(cfg.get("container_filters") or {})
        groups = filters.get("metric_filters") or [[]]
        filters["metric_filters"] = [[*group, *container_filters] for group in groups]
        cfg["container_filters"] = filters
    return cfg


def compute(p):
    """The compute a run measured on, with its overrides; runs compare only within one."""
    name = f"serverless env {p.environment_version}" if is_serverless() else cluster_spec()
    if p.compute_overrides:
        name += f" {json.dumps(p.compute_overrides, sort_keys=True)}"
    return name


def run_info(p):
    """The columns that identify a run and what it measured."""
    return {
        "job_run_id": p.job_run_id,
        "git_sha": p.git_sha,
        "git_ref": p.git_ref,
        "trigger": p.trigger,
        # The wheel's version has a build-time suffix (dynamic_version in databricks.yml).
        "impulse_version": version("databricks-impulse").split("+")[0],
        "benchmark_version": BENCHMARK_VERSION,
        "compute": compute(p),
        "config_overrides": json.dumps(p.overrides, sort_keys=True),
    }


def _current_scenario_version():
    """Each row's scenario's current version (`SCENARIO_VERSIONS`), as a column."""
    version = F.lit(0)
    for scenario, number in SCENARIO_VERSIONS.items():
        version = F.when(F.col("scenario") == scenario, number).otherwise(version)
    return version


def verified_rows(p, info, exclude_job_run_id=None):
    """Verified `baseline_ref` rows of `info`'s version and compute, and of their scenario's
    current version, newest first."""
    results = spark.read.table(p.results)
    rows = results.where(
        (F.col("status") == "success")
        # Rows from before `regressed`: their run's verdict.
        & ~F.coalesce(F.col("regressed"), ~F.col("gate_passed"))
        & (F.col("git_ref") == p.baseline_ref)
        & (F.col("benchmark_version") == info["benchmark_version"])
        & (F.col("compute") == info["compute"])
        & (F.col("config_overrides") == "{}")
        & (F.coalesce(F.col("scenario_version"), F.lit(0)) == _current_scenario_version())
    )
    if exclude_job_run_id is not None:
        rows = rows.where(F.col("job_run_id") != exclude_job_run_id)
    return rows.orderBy(F.col("ts").desc())


def fingerprint(p):
    """The fingerprint of the scenario's gold tables (`fingerprints.fingerprint`)."""
    return fingerprints.fingerprint(spark, p.catalog, p.schema, p.prefix)
