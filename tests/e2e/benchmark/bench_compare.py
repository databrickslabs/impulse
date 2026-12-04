# Databricks notebook source
# MAGIC %md
# MAGIC # Benchmark: compare
# MAGIC Compares each scenario with the median of its last 5 runs on `baseline_ref` that passed the
# MAGIC gate (same benchmark version and compute, no config overrides). Returns markdown, stores the
# MAGIC verdict in `gate_passed` and sets the task value `regressions` for `gate`. Warns when gold
# MAGIC tables differ from the baseline's, or `incremental_delta`'s from `full`'s. Gold tables of a
# MAGIC pushdown scenario (`PUSHDOWN_PAIRS`, e.g. `full_pushdown`) that aren't bit-identical to
# MAGIC those of its scenario without pushdown (`full`, `rows_hash`) are a regression. Reports the plan
# MAGIC facts of `PLAN_SCENARIOS` and checks the invariants of `PLAN_INVARIANTS`: broken or
# MAGIC unverifiable ones are a regression where `PLAN_INVARIANTS_GATED`, else a warning, like plan
# MAGIC facts that differ from the baseline's. Stores each scenario's verdict for the dashboard:
# MAGIC `gated`, `pushdown_pair` and `plan_broken`.

# COMMAND ----------

# The bundle's wheel, installed per notebook: as a cluster library it breaks the metastore init.
import glob

whl = max(glob.glob(f"{dbutils.widgets.get('wheel_dir')}/databricks_impulse-*.whl"))

# COMMAND ----------

# MAGIC %pip install --quiet $whl

# COMMAND ----------

import json
import statistics

import pyspark.sql.functions as F
from bench_utils import params, spark
from benchmark_metrics import GATED, METRICS, compute_kind
from benchmark_plans import check
from benchmark_plans import diff as plan_diff
from benchmark_report import (
    COMPUTE_SCENARIOS,
    PLAN_INVARIANTS,
    PLAN_INVARIANTS_GATED,
    PLAN_SCENARIOS,
    PUSHDOWN_PAIRS,
)

p = params()
BASELINE_RUNS = 5
# Gated metrics of this compute, checked in the longer scenarios.
GATED = GATED[compute_kind()]
GATED_SCENARIOS = {"wide_report", "python_udfs", *PUSHDOWN_PAIRS, *PUSHDOWN_PAIRS.values()} & set(
    p.selected(COMPUTE_SCENARIOS[compute_kind()])
)
# Fingerprint sums may differ in the last digits, as Spark sums in any order.
FINGERPRINT_RTOL = 1e-6
# With and without pushdown, in one run: the sums of the gold tables without `rows_hash`.
PUSHDOWN_RTOL = 1e-12

results = spark.read.table(p.results)
current = {r.scenario: r for r in results.where(F.col("job_run_id") == p.job_run_id).collect()}
if not current:
    raise RuntimeError(f"no results of run {p.job_run_id}")
first = next(iter(current.values()))
baseline_rows = (
    results.where(
        (F.col("status") == "success")
        & F.col("gate_passed")
        & (F.col("git_ref") == p.baseline_ref)
        & (F.col("benchmark_version") == first.benchmark_version)
        & (F.col("compute") == first.compute)
        & (F.col("config_overrides") == "{}")
        & (F.col("job_run_id") != p.job_run_id)
    )
    .orderBy(F.col("ts").desc())
    .collect()
)

# COMMAND ----------


def fmt(metric, value):
    if value is None:
        return "–"
    if metric.endswith("_bytes"):
        return f"{value / 2**30:.2f} GiB"
    if metric.endswith("_s"):
        return f"{value:.1f} s"
    if metric.endswith("_share"):
        return f"{value:.0%}"
    return f"{value:,.0f}"


def fingerprint_diff(actual, expected, rtol=FINGERPRINT_RTOL, exact_hashes=False):
    """Keys that differ; the `rows_hash`es (exactly) only with `exact_hashes`, as last digits
    of the values may change between commits."""
    keys = sorted(
        k
        for k in set(actual or {}) | set(expected or {})
        if not k.endswith("_hash") or (exact_hashes and k.endswith(".rows_hash"))
    )
    return [
        k
        for k in keys
        if k not in actual
        or k not in expected
        or (k.endswith("_hash") and actual[k] != expected[k])
        or abs(actual[k] - expected[k]) > rtol * max(abs(expected[k]), 1.0)
    ]


def plan_findings(scenario, run, base):
    """The plan line of *scenario*'s run, its broken plan invariants (`None` if it declares
    none), and its plan changes."""
    invariants = PLAN_INVARIANTS[compute_kind()].get(scenario, [])
    complete = run["plan_complete"] == 1
    broken = check(invariants, run["plan"]) if invariants else None
    previous = base[0]["plan"] if base else None
    changed = plan_diff(run["plan"], previous) if previous is not None else []
    facts = [
        f"{fmt('', run['solve_queries'])} solve queries of {fmt('', run['plan_queries'])}",
        f"per solve query at most {fmt('', run['max_channel_scans'])} channel scans, "
        f"{fmt('', run['max_shuffles'])} shuffles, "
        f"{fmt('', run['max_python_udf_ops'])} Python UDF operators",
    ]
    if run["photon_share"] is not None:
        facts.append(f"Photon {fmt('photon_share', run['photon_share'])} of the task time")
    text = f"Plan: {'; '.join(facts)}" + ("" if complete else " (incomplete)") + "."
    lines = [text]
    if invariants and not broken:
        lines.append(
            "✅ Plan invariants hold: " + ", ".join(f"`{i.describe()}`" for i in invariants) + "."
        )
    return lines, broken, changed


lines = [
    f"## Impulse benchmark (`{first.git_ref}` @ `{first.git_sha[:8]}`)",
    "",
    f"Impulse {first.impulse_version}, benchmark v{first.benchmark_version}, {first.compute}, "
    f"overrides `{first.config_overrides}`, baseline: last {BASELINE_RUNS} runs on "
    f"`{p.baseline_ref}`.",
]
regressions, warnings = [], []
# Per recorded scenario, stored for the dashboard: whether it's gated, its scenario without
# pushdown, and its broken plan invariants (`; `-joined, empty if they hold, null if none declared).
verdicts = {
    scenario: (scenario in GATED_SCENARIOS, PUSHDOWN_PAIRS.get(scenario), None)
    for scenario in current
}
for scenario in p.selected(COMPUTE_SCENARIOS[compute_kind()]):
    run = current.get(scenario)
    if run is None:  # Its task failed before recording anything.
        lines += ["", f"### `{scenario}` (not run)"]
        regressions.append(f"{scenario} not run")
        continue
    base = [r for r in baseline_rows if r.scenario == scenario][:BASELINE_RUNS]
    lines += ["", f"### `{scenario}` ({run.status})", ""]
    if run.status != "success":
        lines.append(f"Failed: `{run.error}`")
        regressions.append(f"{scenario} failed")
        continue
    if not base:
        lines += ["No baseline yet: this run starts it.", ""]
    lines += [f"| Metric | This run | Baseline (n={len(base)}) | Δ |", "|---|---|---|---|"]
    for metric in METRICS:
        value = run[metric]
        if value is None:  # A metric of the other compute.
            continue
        values = [r[metric] for r in base if r[metric] is not None]
        median = statistics.median(values) if values else None
        # No relative change against a baseline of (nearly) nothing.
        significant = median and abs(median) >= 1e-3 * max(abs(value), 1.0)
        delta = (value - median) / median if significant else None
        flag = ""
        gated = scenario in GATED_SCENARIOS and metric in GATED
        if gated and delta is not None and delta > p.max_regression:
            regressions.append(f"{scenario}.{metric} {delta:+.0%}")
            flag = " ❌"
        delta_text = f"{delta:+.1%}{flag}" if delta is not None else "–"
        lines.append(
            f"| `{metric}` | {fmt(metric, value)} | {fmt(metric, median)} | {delta_text} |"
        )
    if run.fingerprint is not None and base and base[0].fingerprint is not None:
        diff = fingerprint_diff(run.fingerprint, base[0].fingerprint)
        if diff:
            warnings.append(f"{scenario}: gold tables differ from the baseline: {diff[:10]}")
    if scenario in PLAN_SCENARIOS:
        plan_lines, broken, changed = plan_findings(scenario, run, base)
        lines += ["", *plan_lines]
        if broken is not None:
            verdicts[scenario] = (*verdicts[scenario][:2], "; ".join(broken))
            (regressions if PLAN_INVARIANTS_GATED[compute_kind()] else warnings).extend(
                f"{scenario}: plan {message}" for message in broken
            )
        if changed:
            warnings.append(f"{scenario}: plan facts differ from the baseline: {changed[:10]}")

# Re-ingested trips give the same gold tables again.
full, delta = current.get("full"), current.get("incremental_delta")
if full and delta and full.fingerprint is not None and delta.fingerprint is not None:
    diff = fingerprint_diff(delta.fingerprint, full.fingerprint)
    if diff:
        warnings.append(f"incremental_delta: gold tables differ from full's: {diff[:10]}")

# Pushdown changes how, not what, is computed: the gold tables equal those without it.
for name, reference in PUSHDOWN_PAIRS.items():
    pushdown, plain = current.get(name), current.get(reference)
    if not (plain and pushdown and plain.status == "success" and pushdown.status == "success"):
        continue
    if plain.fingerprint is None or pushdown.fingerprint is None:
        regressions.append(f"{name}: no fingerprint to compare with {reference}'s")
    else:
        diff = fingerprint_diff(
            pushdown.fingerprint, plain.fingerprint, rtol=PUSHDOWN_RTOL, exact_hashes=True
        )
        hashed = sorted(
            k.removesuffix(".rows_hash") for k in plain.fingerprint if k.endswith(".rows_hash")
        )
        if diff:
            regressions.append(f"{name}: gold tables differ from {reference}'s: {diff[:10]}")
        elif not hashed:
            regressions.append(f"{name}: no rows_hash to compare with {reference}'s")
        else:
            lines += [
                "",
                f"✅ `{name}`: gold tables bit-identical to `{reference}`'s "
                f"({', '.join(hashed)}); the others' sums within {PUSHDOWN_RTOL:g}.",
            ]
    changes = [
        f"`{m}` {(pushdown[m] - plain[m]) / plain[m]:+.1%}"
        for m in GATED
        if pushdown[m] is not None and plain[m]
    ]
    lines += ["", f"`{name}` vs `{reference}` of this run: {', '.join(changes)}."]

lines.append("")
lines += [f"⚠️ {w}" for w in warnings]
limit = f"{p.max_regression:.0%}"
if regressions:
    lines.append(f"❌ Failed or above {limit}: {', '.join(regressions)}")
else:
    lines.append(
        f"✅ No regression above {limit} in {', '.join(GATED)} of "
        f"{', '.join(sorted(GATED_SCENARIOS))}."
    )
markdown = "\n".join(lines)
print(markdown)

verdict_rows = spark.createDataFrame(
    [(p.job_run_id, scenario, *verdict) for scenario, verdict in verdicts.items()],
    "job_run_id string, scenario string, gated boolean, pushdown_pair string, plan_broken string",
)
verdict_rows.createOrReplaceTempView("scenario_verdicts")
spark.sql(
    f"MERGE INTO {p.results} r USING scenario_verdicts v "
    "ON r.job_run_id = v.job_run_id AND r.scenario = v.scenario "
    "WHEN MATCHED THEN UPDATE SET r.gated = v.gated, r.pushdown_pair = v.pushdown_pair, "
    "r.plan_broken = v.plan_broken"
)
spark.sql(
    f"UPDATE {p.results} SET gate_passed = {not regressions} WHERE job_run_id = '{p.job_run_id}'"
)
dbutils.jobs.taskValues.set(key="regressions", value=json.dumps(regressions))
dbutils.notebook.exit(markdown)
