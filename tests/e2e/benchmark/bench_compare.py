# Databricks notebook source
# MAGIC %md
# MAGIC # Benchmark: compare
# MAGIC Compares each scenario with the median of its last 5 runs on `baseline_ref` in which it didn't
# MAGIC regress (same benchmark version and compute, no config overrides). Returns markdown, stores the
# MAGIC verdicts in `gate_passed` (the run) and `regressed` (each scenario), and sets the task value
# MAGIC `regressions` for `gate`. A memory metric at most `MEMORY_NOISE_SHARE` or `MEMORY_NOISE_BYTES`
# MAGIC above the baseline, whichever is larger, is noise, not a regression. Warns when gold
# MAGIC tables differ from the baseline's, or `incremental_delta`'s from `full`'s. Gold tables of a
# MAGIC pushdown scenario (`PUSHDOWN_PAIRS`, e.g. `full_pushdown`) that aren't bit-identical to
# MAGIC those of its scenario without pushdown (`full`, `rows_hash`) are a regression of both; a pair
# MAGIC whose other half failed or didn't run doesn't join a baseline either. A pandas reference
# MAGIC that didn't run is replaced by its stored row; `WARNED` metrics only warn. A pushdown
# MAGIC scenario must ship no more rows into the container repartition than its pair
# MAGIC (`PAIR_INVARIANTS`): a regression where `PAIR_INVARIANTS_GATED`, else a warning. Reports the plan
# MAGIC facts of `PLAN_SCENARIOS` and checks the invariants of `PLAN_INVARIANTS`: broken or
# MAGIC unverifiable ones are a regression where `PLAN_INVARIANTS_GATED`, else a warning, like plan
# MAGIC facts that differ from the baseline's.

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
from bench_utils import params, spark, verified_rows
from benchmark_metrics import (
    GATED,
    MEMORY_NOISE_BYTES,
    MEMORY_NOISE_SHARE,
    METRICS,
    WARNED,
    compute_kind,
    within_noise,
)
from benchmark_plans import diff as plan_diff
from benchmark_report import GATED_SCENARIOS as ALL_GATED_SCENARIOS
from benchmark_report import (
    COMPUTE_SCENARIOS,
    PLAN_INVARIANTS,
    PAIR_INVARIANTS_GATED,
    PLAN_INVARIANTS_GATED,
    PLAN_SCENARIOS,
    PUSHDOWN_PAIRS,
    REFERENCE_SCENARIOS,
    broken_invariants,
    broken_pair_invariants,
    pair_reference,
)
from fingerprints import fingerprint_diff

p = params()
BASELINE_RUNS = 5
# Gated metrics of this compute, checked in the longer scenarios.
GATED = GATED[compute_kind()]
WARNED = WARNED[compute_kind()]
GATED_SCENARIOS = ALL_GATED_SCENARIOS & set(p.selected(COMPUTE_SCENARIOS[compute_kind()]))
# Fingerprint sums may differ in the last digits, as Spark sums in any order.
FINGERPRINT_RTOL = 1e-6
# With and without pushdown, in one run: the sums of the gold tables without `rows_hash`.
PUSHDOWN_RTOL = 1e-12

results = spark.read.table(p.results)
current = {r.scenario: r for r in results.where(F.col("job_run_id") == p.job_run_id).collect()}
if not current:
    raise RuntimeError(f"no results of run {p.job_run_id}")
first = next(iter(current.values()))
baseline_rows = verified_rows(p, first, exclude_job_run_id=p.job_run_id).collect()
# The latest verified row of each pandas reference, for runs without it.
stored = {}
for row in baseline_rows:
    if row.scenario in REFERENCE_SCENARIOS:
        stored.setdefault(row.scenario, row)

# COMMAND ----------


def gib(nbytes):
    return f"{nbytes / 2**30:.2f} GiB"


def fmt(metric, value):
    if value is None:
        return "–"
    if metric.endswith("_bytes"):
        return gib(value)
    if metric.endswith("_s"):
        return f"{value:.1f} s"
    if metric.endswith("_share"):
        return f"{value:.0%}"
    return f"{value:,.0f}"


def regress(scenario, message):
    """Records a regression of *scenario*, which keeps its row out of later baselines."""
    regressions.append(message)
    regressed.add(scenario)


def plan_findings(scenario, run, base):
    """The plan line of *scenario*'s run, its broken plan invariants, and its plan changes."""
    invariants = PLAN_INVARIANTS[compute_kind()].get(scenario, [])
    complete = run["plan_complete"] == 1
    messages = broken_invariants(scenario, compute_kind(), run["plan"]) or []
    broken = [f"{scenario}: plan {message}" for message in messages]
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
regressions, warnings, regressed = [], [], set()
for scenario in p.selected(COMPUTE_SCENARIOS[compute_kind()]):
    run = current.get(scenario)
    if run is None and scenario in REFERENCE_SCENARIOS:
        reference = stored.get(scenario)
        lines += ["", f"### `{scenario}` (not run)", ""]
        lines.append(
            f"Its pushdown scenario is compared with its stored row of run {reference.job_run_id}."
            if reference
            else "No stored row either: its pushdown scenario is unverified."
        )
        continue
    if run is None:  # Its task failed before recording anything.
        lines += ["", f"### `{scenario}` (not run)"]
        regressions.append(f"{scenario} not run")
        continue
    base = [r for r in baseline_rows if r.scenario == scenario][:BASELINE_RUNS]
    lines += ["", f"### `{scenario}` ({run.status})", ""]
    if run.status != "success":
        lines.append(f"Failed: `{run.error}`")
        regress(scenario, f"{scenario} failed")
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
        warned = scenario in GATED_SCENARIOS and metric in WARNED
        if warned and delta is not None and delta > p.max_regression:
            warnings.append(f"{scenario}.{metric} {delta:+.0%} (not gated)")
            flag = " ⚠️"
        if gated and delta is not None and delta > p.max_regression:
            if within_noise(metric, value, median):
                flag = (
                    f" (noise: ≤ {MEMORY_NOISE_SHARE:.0%} or {gib(MEMORY_NOISE_BYTES)} more, "
                    "not gated)"
                )
            else:
                regress(scenario, f"{scenario}.{metric} {delta:+.0%}")
                flag = " ❌"
        delta_text = f"{delta:+.1%}{flag}" if delta is not None else "–"
        lines.append(
            f"| `{metric}` | {fmt(metric, value)} | {fmt(metric, median)} | {delta_text} |"
        )
    if run.fingerprint is not None and base and base[0].fingerprint is not None:
        diff = fingerprint_diff(run.fingerprint, base[0].fingerprint, FINGERPRINT_RTOL)
        if diff:
            warnings.append(f"{scenario}: gold tables differ from the baseline: {diff[:10]}")
    if scenario in PLAN_SCENARIOS:
        plan_lines, broken, changed = plan_findings(scenario, run, base)
        lines += ["", *plan_lines]
        for message in broken:
            if PLAN_INVARIANTS_GATED[compute_kind()]:
                regress(scenario, message)
            else:
                warnings.append(message)
        if changed:
            warnings.append(f"{scenario}: plan facts differ from the baseline: {changed[:10]}")

# Re-ingested trips give the same gold tables again.
full, delta = current.get("full"), current.get("incremental_delta")
if full and delta and full.fingerprint is not None and delta.fingerprint is not None:
    diff = fingerprint_diff(delta.fingerprint, full.fingerprint, FINGERPRINT_RTOL)
    if diff:
        warnings.append(f"incremental_delta: gold tables differ from full's: {diff[:10]}")

# Pushdown changes how, not what, is computed: the gold tables equal those without it.
for name, reference in PUSHDOWN_PAIRS.items():
    pushdown = current.get(name)
    plain, is_stored = pair_reference(reference, current, stored)
    if not (plain and pushdown and plain.status == "success" and pushdown.status == "success"):
        # Unverified gold tables: neither half joins a baseline.
        regressed.update({name, reference})
        if pushdown and plain is None:
            warnings.append(f"{name}: unverified, no `{reference}` in this run or stored")
        continue
    source = f"of run {plain.job_run_id}" if is_stored else "of this run"
    failure = None
    if plain.fingerprint is None or pushdown.fingerprint is None:
        failure = f"{name}: no fingerprint to compare with {reference}'s"
    else:
        diff = fingerprint_diff(
            pushdown.fingerprint, plain.fingerprint, rtol=PUSHDOWN_RTOL, exact_hashes=True
        )
        hashed = sorted(
            k.removesuffix(".rows_hash") for k in plain.fingerprint if k.endswith(".rows_hash")
        )
        if diff:
            failure = f"{name}: gold tables differ from {reference}'s {source}: {diff[:10]}"
            if is_stored:
                failure += " (or that row is stale: rerun with references=always)"
        elif not hashed:
            failure = f"{name}: no rows_hash to compare with {reference}'s"
        else:
            lines += [
                "",
                f"✅ `{name}`: gold tables bit-identical to `{reference}`'s {source} "
                f"({', '.join(hashed)}); the others' sums within {PUSHDOWN_RTOL:g}.",
            ]
    if failure:
        # Either half may be wrong; a stored reference was verified in its run.
        regress(name, failure)
        if not is_stored:
            regressed.add(reference)
    # No more rows into the container repartition than without pushdown.
    for message in broken_pair_invariants(pushdown.plan, plain.plan):
        message = f"{name}: {message} (`{reference}` {source})"
        if is_stored and "pair's plan facts" in message:
            message += ": rerun with references=always"
        if PAIR_INVARIANTS_GATED[compute_kind()]:
            regress(name, message)
        else:
            warnings.append(message)
    changes = [
        f"`{m}` {(pushdown[m] - plain[m]) / plain[m]:+.1%}"
        for m in GATED
        if pushdown[m] is not None and plain[m]
    ]
    for m in ("container_shuffle_rows", "channel_scan_rows"):
        if pushdown[m] is not None and plain[m] is not None:
            changes.append(f"`{m}` {fmt(m, pushdown[m])} vs {fmt(m, plain[m])}")
    lines += ["", f"`{name}` vs `{reference}` {source}: {', '.join(changes)}."]

lines.append("")
lines += [f"⚠️ {w}" for w in warnings]
limit = f"{p.max_regression:.0%}"
if regressions:
    lines.append(f"❌ Failed or above {limit}: {', '.join(regressions)}")
else:
    lines.append(
        f"✅ No regression above {limit} (memory: also more than {MEMORY_NOISE_SHARE:.0%} and "
        f"{gib(MEMORY_NOISE_BYTES)}) in "
        f"{', '.join(GATED)} of {', '.join(sorted(GATED_SCENARIOS))}"
        + (f"; {', '.join(WARNED)} only warns." if WARNED else ".")
    )
markdown = "\n".join(lines)
print(markdown)

flagged = ", ".join(f"'{s}'" for s in sorted(regressed)) or "NULL"
spark.sql(
    f"UPDATE {p.results} SET gate_passed = {not regressions}, "
    f"regressed = coalesce(scenario IN ({flagged}), false) WHERE job_run_id = '{p.job_run_id}'"
)
dbutils.jobs.taskValues.set(key="regressions", value=json.dumps(regressions))
dbutils.notebook.exit(markdown)
