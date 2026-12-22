# End-to-end tests

Runs Impulse reports on Databricks serverless compute and compares the results with the expected files in `expected/`. A separate job measures performance; see [Performance benchmark](#performance-benchmark).

## Job

The job is defined in `resources/e2e_job.yml`. Each task is a notebook in this folder. After `setup`, the tests run in one temporary schema `e2e_<run_id>`, each with its own table prefix (the task name). At most 4 run at a time, so that the job leaves serverless capacity to others, e.g. a benchmark run: they run in 4 lanes, each test after the previous one of its lane, whatever its result.

| Task | Notebook | Checks |
|---|---|---|
| `setup` | `setup_schema` | Creates the schema, drops this job's schemas older than one day, checks the source data against `expected/containers.csv` |
| `rpm_histogram` | `e2e_rpm_histogram` | Baseline report (event `Engine RPM > 2000`, duration histogram of `Engine RPM`): a compute-only run writes nothing and gives the expected histogram and events; two persisted runs update the gold tables in place (same Delta table, new version); the histogram adds up to the event durations |
| `incremental` | `e2e_incremental` | Baseline report on a silver copy that receives the containers in two loads, run incrementally in batches of 15; the second load leaves the first load's rows untouched and commits one MERGE per batch; must equal `rpm_histogram` |
| `incremental_updates` | `e2e_incremental_updates` | A rerun without changes rewrites no fact table; a re-ingested container (half its samples) is recomputed, its histogram matching its new events, while the other containers' rows stay untouched; changed histogram bins recompute only the histogram, which still adds up to the event durations; the result equals a full run |
| `pipeline` | `e2e_pipeline` | Container event, per-container statistics, an RPM x speed heatmap and a calculated channel; the calculated channel's samples must give the same statistics as the StatsAggregator |
| `container_filter` | `e2e_container_filter` | Baseline report on (`experiment_1` or `experiment_2`) and longer than 30 minutes; must equal those containers' `rpm_histogram` rows, with the containers selected independently in SQL |
| `events` | `e2e_events` | Points-in-time, sequence and 5-minute window events with point values and window statistics; point events have zero length; windows tile each container without gaps or overlaps; each slow_down has one value per channel, with speed at most 100 |
| `pushdown` | `e2e_pushdown` | A report of `resample` expressions (calculated channels, one channel at two rates, an event condition, a histogram next to a raw-channel event, a `diff` above a resample, and a channel also used raw) runs without Spark pushdown, with it, and with it on small chunks; the pushdown runs log a pushdown plan with both rates and solve the calculated channels without the pandas UDF, and their gold tables equal the run without pushdown; the calculated channels lie on their 1 s or 5 s grid. A gated report (`where` on another channel and on the same one, a debounce above it) solves its events without the pandas UDF and its `where` channel natively, equal to the run without pushdown |
| `fleet_setup` | `e2e_fleet_setup` | Checks that the [fleet data](#fleet-data) is the benchmark's dataset, with its channel mapping and unit table; the `fleet_*` tests follow it |
| `fleet_report` | `e2e_fleet_report` | The benchmark's mixed report without pushdown, plus an oracle page (raw signal statistics, a gas pedal histogram) that must equal plain Spark; event invariants. Fingerprint `fleet_report` |
| `fleet_pushdown` | `e2e_fleet_pushdown` | The same report with Spark pushdown and default batching. Fingerprint `fleet_report` |
| `fleet_limits_raw` | `e2e_fleet_limits` | The benchmark's 120 limit events without pushdown; they must equal plain Spark. Fingerprint `fleet_limits_raw` |
| `fleet_limits_debounced` | `e2e_fleet_limits` | The same limits, debounced and merged. Fingerprint `fleet_limits_debounced` |
| `fleet_limits_aliased` | `e2e_fleet_limits` | The raw limits with the signals selected by alias and compared in their target units; they must equal plain Spark on the converted values. Fingerprint `fleet_limits_aliased` |
| `fleet_limits_mapped` | `e2e_fleet_limits` | The aliased limits through the benchmark's scalar map (`signal * 1.8 + 32`); they must equal plain Spark on the mapped, converted values. Fingerprint `fleet_limits_mapped` |
| `fleet_limits_gated` | `e2e_fleet_limits` | The raw limits while the vehicle moves (`signal.where(Vhcl.v > 1.0) > p90`). Fingerprint `fleet_limits_gated` |
| `fleet_limits_combined` | `e2e_fleet_limits` | The raw limits while the vehicle drives faster than 10 m/s (`(signal > p90) & (Vhcl.v > 10.0)`). Fingerprint `fleet_limits_combined` |
| `fleet_limits_pushdown` | `e2e_fleet_limits_pushdown` | All six with Spark pushdown; the same checks |
| `fleet_udfs` | `e2e_fleet_udfs` | The benchmark's Python UDF report on 5 trips; for 2 trips, a UDF event and channel must equal the UDFs run in pandas. Fingerprint `fleet_udfs` |
| `teardown` | `teardown` | Drops the schema; runs only if all tests passed, otherwise it ends as upstream failed, which fails the job run |

Shared code (report config, baseline report, comparison) is in `e2e_utils.py`; the fleet tests' in `fleet_utils.py` and `fleet_limits.py`, and `fingerprints.py` (shared with the benchmark). When a test fails, its schema is kept for debugging.

## Running

```bash
make test-e2e
```

This deploys the bundle (`databricks.yml`) and runs the job. It needs the Databricks CLI and workspace authentication.

CI runs it via `.github/workflows/e2e.yml` on every push to a PR into main, nightly and on demand. Each PR deploys its own copy of the bundle and job (bundle variable `suffix`, e.g. `-pr-123`), which is removed when the PR is closed. Fork PRs are skipped; mirror them with `make fork-sync PR=<n>`. Dependabot PRs are skipped too; run the workflow by hand on the PR's branch.

## Input data

The reports read the silver tables in `<source_catalog>.<source_schema>` (bundle variables in `databricks.yml`) and write to temporary schemas in `<catalog>`. They were created from MF4 files with the [Impulse MF4 ingest solution accelerator](https://github.com/databricks-industry-solutions/impulse-mf4-ingest).

`expected/containers.csv` lists the MF4 file (`experiment_id` folder and `filename`) behind each container id. Use it to rebuild the silver layer from scratch with the accelerator. If the rebuild assigns different container ids, refresh the expected files.

### Fleet data

The `fleet_*` tests run the benchmark's reports (`benchmark/benchmark_report.py`) on 8 trips of the [benchmark's dataset](#re-creating-the-benchmark-dataset) (`FLEET_CONTAINERS` in `fleet_utils.py`, ~4 % of the samples). Unlike the MF4 data, it has epoch-µs timestamps, ~50 channels per trip at different rates, and channels missing in some trips.

## Expected results

`expected/<test>/<table>.csv` holds the expected gold rows of a test (without `_` bookkeeping columns). `incremental` and `container_filter` reuse `expected/rpm_histogram/`; `incremental_updates` compares with full reference runs instead of expected files. `pushdown` also compares with a reference run without pushdown, and has no expected file for `calculated_channel_fact` (too many rows).

The fleet tests compare fingerprints instead of rows: `expected/fleet/<name>.json` holds each gold table's row count, column sums (within a relative 1e-6, absolute below 1: `SUM_RTOL`, Spark sums in no fixed order) and `rows_hash` (exact; see [Metrics](#metrics)).

To refresh them after an intended change, run the job. On a mismatch, the test uploads its actual rows as CSV to `<bundle root>/actual/<test>/` and logs the path. Review them, then copy them into `expected/`. A fleet test uploads its actual fingerprint (`<prefix>.json`) and its smaller gold tables.

## Adding a test

Add a notebook `e2e_<name>.py` that builds a report with `config(p)` and `new_report(...)` from `e2e_utils`, runs it, and calls `check(p, table, gold(p, table))`. Add a task `<name>` to the job and to the `depends_on` of `teardown`. The first run fails and uploads the actual rows; review them and save them as `expected/<name>/`. A fleet test uses `fleet_report(...)` and `check_fingerprint(p, prefix, name)` instead, and depends on `fleet_setup`.

## Performance benchmark

Measures the runtime and memory of Impulse reports on a large dataset, so that changes and releases can be compared with a baseline. Two jobs run the same scenarios with the same notebooks (`benchmark/`): `benchmark` on [fixed-size job clusters](#cluster) (`resources/benchmark_job.yml`), and `benchmark_serverless` on [serverless](#serverless) (`resources/benchmark_serverless_job.yml`). Both read the [Renumics fleet telemetry](#re-creating-the-benchmark-dataset): 100 trips, 680 signals, 5.08 B samples.

The scenarios cover first runs and incremental reruns after new data in the silver layer, a mixed report, a wide definition, Python extensions and limit detection, each pushdown shape also with Spark pushdown. The reports are in `benchmark/benchmark_report.py`:

| Scenario | Report | Trips | Measures |
|---|---|---|---|
| `full` | The mixed report: six events (the trip, driving cycles with merged intervals, charging and recuperation from battery thresholds, slow-downs as points in time, 5-minute windows), two calculated channels, 1D and 2D histograms, statistics per event, point values, and statistics of 40 signals resampled to 1 Hz in 4 aggregations of 10 (what Spark pushdown can speed up). With Impulse's default batching, each trip's ~50 channels are solved together | all | A first run into an empty schema |
| `incremental_noop` | The same | all | An incremental rerun with nothing to update: the fixed cost of a triggered run |
| `incremental_delta` | The same | all | An incremental rerun after 5 trips were re-ingested (`DELTA_CONTAINERS`, their `_ingested_at` updated in a copy of `container_metrics`): detection, recomputation and the update of the gold tables. Its gold tables must equal `full`'s |
| `full_pushdown` | The same, with Spark pushdown (`query_engine.enable_pushdown`, `SCENARIO_CONFIG`). On serverless with Impulse's default `max_channels_per_batch` (500) instead of the job's 10 | all | A first run like `full`. Its gold tables must be bit-identical to `full`'s (`rows_hash`), otherwise `compare` fails the run |
| `wide_report` | A wide definition: 100 channels: statistics of 95 signals logged in every trip (aggregations of 50, one solve per trip with the default batching), 120 threshold events (p90/p10 of 60 signals, debounced and merged) with statistics of 5 signals each, a 101-bin histogram per threshold signal, 26 weighted histograms and a chain of 10 calculated channels | all but trip 39 (`SCENARIO_FILTERS`) | A first run |
| `python_udfs` | Python extensions (`benchmark/benchmark_udfs.py`): UDF calculated channels (smoothed gradient, Butterworth low-pass, energy integral, edge counter), a UDF event detector (hysteresis), per-channel and cross-channel custom statistics, and histograms over them | all (30 on serverless) | A first run |
| `limits` | Limit detection: 120 events, each of the wide report's 60 threshold signals above its p90 and below its p10, as raw comparisons (`signal > p90`); nothing else | all but trip 39 on the job cluster (`SCENARIO_FILTERS`) | A first run |
| `limits_pushdown` | The same, with Spark pushdown, as `full_pushdown` configures it. Every solve holds raw comparisons only, so it runs without the pandas UDF | as `limits` | A first run like `limits`. Its gold tables must be bit-identical to `limits`' |
| `limits_debounced` | The same limits, debounced (0.5 s) and merged (2 s) like a limit toolbox's | as `limits` | Only when needed: the pandas reference of `limits_debounced_pushdown` (see [Pandas references](#pandas-references)) |
| `limits_debounced_pushdown` | The same, with Spark pushdown: `debounce` and `merge_intervals` run in Spark on the comparisons' intervals, so every solve runs without the pandas UDF | as `limits` | A first run like `limits_debounced`. Its gold tables must be bit-identical to `limits_debounced`', of the run or stored |
| `limits_resampled_10hz` | The same limits on the signals resampled to 0.1 s (`signal.resample(1e5) > p90`): many resampled rows per signal | as `limits` | Only when needed: the pandas reference of `limits_resampled_10hz_pushdown` (see [Pandas references](#pandas-references)) |
| `limits_resampled_10hz_pushdown` | The same, with Spark pushdown: each comparison runs on its resampled rows in the resample's pass, so every solve runs without the pandas UDF | as `limits` | A first run like `limits_resampled_10hz`. Its gold tables must be bit-identical to `limits_resampled_10hz`', of the run or stored |
| `limits_aliased_mapped` | The same limits, with each signal selected by its alias (`channel_with_alias`), in its target unit, e.g. `kW` for `W` (the dataset's `channel_mapping` and `unit_conversion`, `alias_config`), through a scalar map: `signal * 1.8 + 32` compared with the mapped thresholds (`MAP_SCALE`, `MAP_OFFSET`) | as `limits` | Only when needed: the pandas reference of `limits_aliased_mapped_pushdown` (see [Pandas references](#pandas-references)) |
| `limits_aliased_mapped_pushdown` | The same, with Spark pushdown: the unit conversions, maps and comparisons run in Spark, so every solve runs without the pandas UDF | as `limits` | A first run like `limits_aliased_mapped`. Its gold tables must be bit-identical to `limits_aliased_mapped`', of the run or stored |
| `limits_gated` | The same limits while the vehicle moves: each signal gated by the speed (`signal.where(Vhcl.v > 1.0) > p90`, `GATE`) | as `limits` | Only when needed: the pandas reference of `limits_gated_pushdown` (see [Pandas references](#pandas-references)) |
| `limits_gated_pushdown` | The same, with Spark pushdown: each solve's signals and the speed are synchronized in the sync pass, one shuffle of their samples, so every solve runs without the pandas UDF | as `limits` | A first run like `limits_gated`. Its gold tables must be bit-identical to `limits_gated`', of the run or stored |
| `limits_combined` | The same limits while the vehicle drives faster than 10 m/s: each comparison combined with the speed (`(signal > p90) & (Vhcl.v > 10.0)`, `STATE`) | as `limits` | Only when needed: the pandas reference of `limits_combined_pushdown` (see [Pandas references](#pandas-references)) |
| `limits_combined_pushdown` | The same, with Spark pushdown: each `&` runs in the sync pass, so every solve runs without the pandas UDF | as `limits` | A first run like `limits_combined`. Its gold tables must be bit-identical to `limits_combined`', of the run or stored |
| `power_limits` | Limits of the HV power, an arithmetic of two series: `current * voltage` above 20 kW and below -30 kW (`POWER_LIMITS`); trips without an HV battery have none | all | Only when needed: the pandas reference of `power_limits_pushdown` (see [Pandas references](#pandas-references)) |
| `power_limits_pushdown` | The same, with Spark pushdown: the product and the comparisons run in the sync pass, so every solve runs without the pandas UDF | all | A first run like `power_limits`. Its gold tables must be bit-identical to `power_limits`', of the run or stored |

| Task | Notebook | Does |
|---|---|---|
| `setup` | `bench_setup` | Creates the results table `<catalog>.<bench_results_schema>.results`, or adds new metric columns to it, and the run's schema `bench_<run_id>`. Drops this job's schemas older than one day and checks that the source data is the full dataset, with its channel mapping and unit table. With `plan_capture`, creates the volume of the plan captures |
| `run`, `run_wide`, `run_udfs`, `run_pushdown`, `run_limits`, `run_limits_pushdown`, `run_references` | `run_benchmark` | Each on its own schema (`TASKS` in `benchmark_report.py`), in 4 lanes: on the job cluster one per [cluster](#cluster), on serverless as in [Serverless](#serverless). `run` runs `full`, `incremental_noop`, `incremental_delta`; `run_wide` runs `wide_report` (job cluster only); `run_udfs` runs `python_udfs`; `run_pushdown` runs `full_pushdown`; `run_limits` runs `limits`; `run_limits_pushdown` runs `limits_pushdown`, `limits_debounced_pushdown`, `limits_resampled_10hz_pushdown`, `limits_aliased_mapped_pushdown`, `limits_gated_pushdown`, `limits_combined_pushdown`, then `power_limits_pushdown`; `run_references` runs those of `limits_debounced`, `limits_resampled_10hz`, `limits_aliased_mapped`, `limits_gated`, `limits_combined` and `power_limits` that are needed ([Pandas references](#pandas-references)), usually none. The debounced, resampled, aliased mapped, gated, combined and power scenarios start from an empty gold layer: their task's gold tables are dropped first (`FRESH_GOLD_SCENARIOS`). Appends one row per scenario to the results table |
| `compare` | `bench_compare` | Compares each scenario with the median of its last 5 runs on `baseline_ref` in which it didn't regress (same benchmark version, scenario version and compute, no `config_overrides`), so that another scenario's regression or failure doesn't shrink its baseline. Also compares the fingerprints of each pushdown scenario with its scenario without pushdown (`PUSHDOWN_PAIRS`: `full_pushdown` with `full`, `limits_pushdown` with `limits`, `limits_debounced_pushdown` with `limits_debounced`, `limits_resampled_10hz_pushdown` with `limits_resampled_10hz`, `limits_aliased_mapped_pushdown` with `limits_aliased_mapped`, `limits_gated_pushdown` with `limits_gated`, `limits_combined_pushdown` with `limits_combined`, `power_limits_pushdown` with `power_limits`): a different `rows_hash`, or a sum more than 1e-6 apart (`SUM_RTOL`; only `calculated_channel_metrics` has no `rows_hash`), is a regression of both scenarios, as either may be wrong. A pandas reference that didn't run is replaced by its stored row ([Pandas references](#pandas-references)); a difference from it is a regression of the pushdown scenario only. A scenario whose pair failed or didn't run, and has no stored row, isn't verified, so it doesn't join a baseline either. Shows each pushdown scenario's gated metrics relative to its pair (of the run or stored), and the plan facts of `PLAN_SCENARIOS` with the result of their `PLAN_INVARIANTS` (see [Plan facts](#plan-facts)). Warns about serverless `wall_s` above the limit (`WARNED` in `benchmark_metrics.py`) without gating it. Returns the tables as markdown and stores the run's verdict in `gate_passed` and each scenario's in `regressed`, so a scenario's regression never becomes part of its baseline. |
| `gate` | `bench_gate` | Fails if a scenario failed or didn't run (pandas references that weren't needed aside), if the gold tables of a pushdown scenario differ from its pair's, if a plan invariant of a compute with `PLAN_INVARIANTS_GATED` is broken or unverifiable, or if a gated metric of `full`, `limits`, `wide_report`, `python_udfs` or a pushdown scenario of `PUSHDOWN_PAIRS` is more than `max_regression` above the baseline. On the job cluster: `wall_s`, `executor_run_time_s`, `peak_executor_python_rss_bytes`, default 10 % (identical runs differ by less than 1 %). On serverless: `task_time_s`, `peak_driver_python_rss_bytes`, default 25 %; its run tasks run in parallel, which skews `wall_s` but hardly the task time. A memory metric must also be more than 20 % and more than 0.25 GiB above the baseline (`MEMORY_NOISE_SHARE` and `MEMORY_NOISE_BYTES` in `benchmark_metrics.py`): identical runs differ by up to ~0.2 GiB in the scenarios of ~0.5 GiB, and by up to ~17 % in the larger ones. `compare` marks such changes as noise. The incremental scenarios are short, so they're reported but not gated |
| `teardown` | `bench_teardown` | Drops the run's schemas, also after a failure |

### Cluster

The run tasks run in 4 lanes, each on a job cluster of the same fixed size, so that runs are comparable and the tasks don't disturb each other's measurements: `run` then `run_limits`, `run_wide`, `run_udfs` then `run_references`, and `run_pushdown` then `run_limits_pushdown`. More parallel clusters exhaust the workspace subnet's IP addresses. Each half of a pushdown pair runs on a cluster that ran a task before. `setup`, `compare`, `gate` and `teardown` share the first cluster:
- Databricks Runtime 17.3 LTS;
- a driver and 4 workers of the memory-optimized `r6id.2xlarge` (8 cores, 64 GB each), 32 worker cores;
- no autoscaling, no Photon;
- on-demand nodes only, so no spot instance is lost during a measurement.

Before each scenario's measurement, the run task waits 80 s (`PYTHON_WORKER_IDLE_S`), so that Spark has stopped the idle Python workers of the scenario before it on the cluster. They would otherwise count towards this scenario's Python memory.

The bundle variables `bench_spark_version`, `bench_node_type` and `bench_num_workers` set it. The cluster spec is stored with each run (`compute`), and runs only compare with runs of the same spec, so a new spec starts a new baseline. The cluster starts (~4 min) aren't measured. The `run` task takes ~41 min and `run_limits` ~20 min, `run_udfs` ~11 min, `run_pushdown` ~14 min and `run_limits_pushdown` ~30 min, and `run_wide` ~80 min, so the whole job takes ~1.5 h; `run_references` adds up to ~60 min when it runs all three references (timeout 12 h). The job's principal needs the `allow-cluster-create` entitlement.

The notebooks install the wheel the bundle built (task parameter `wheel_dir`) with `%pip`, rather than as a cluster library: in the benchmark workspace, a cluster library keeps the notebooks from starting ("Hive metastore initialization failed").

### Serverless

`benchmark_serverless` runs on serverless environment 5 (bundle variable `bench_serverless_environment_version`). Its compute isn't fixed, so its numbers vary more and compare only with other serverless runs.

Serverless Python workers have limited memory, so the job's `compute_overrides` cap solves at 10 channels and exclude trip 39 (4.35 h); otherwise workers run out of memory. `compute_overrides` is stored with the compute, so runs only compare with runs of the same. For the same reason, serverless skips `wide_report` (`COMPUTE_SCENARIOS`) and runs `python_udfs` on 30 trips. The pushdown scenarios drop the cap for Impulse's default of 500 (`SCENARIO_CONFIG`; `config_overrides` can still set it): with pushdown, most of the resampled signals reach the pandas UDF at 1 Hz and the limits as intervals, so a trip's channels fit in one solve. On serverless, their comparison with their pairs therefore measures pushdown and the larger batches together. Each run task has its own environment. The run tasks run in 4 lanes, at most 4 at a time, so that the job leaves serverless capacity to others: `run`, `run_limits`, `run_udfs`, and `run_pushdown` then `run_limits_pushdown`. In parallel they share the serverless capacity, which skews their wall times but hardly their task times, so `compare` gates `task_time_s` and only warns about `wall_s`. `run_references` runs after all of them, so that the pandas references don't change the capacity the other tasks share. The job takes ~45 min, or up to ~1.5 h when it runs all three references (timeout 4 h).

### Metrics

Per scenario, on the job cluster:

| Metric | Source |
|---|---|
| `wall_s` | Wall time of `report.run()` |
| `num_stages`, `executor_run_time_s`, `executor_cpu_time_s`, `jvm_gc_time_s`, `input_bytes`, `output_bytes`, `shuffle_read_bytes`, `shuffle_write_bytes`, `memory_spilled_bytes`, `disk_spilled_bytes`, `num_tasks`, `failed_tasks` | Spark UI REST API of the driver, summed over the stages the scenario ran. `executor_run_time_s` is the time spent in tasks on all executors, which depends less on the cluster size than `wall_s` |
| `peak_executor_python_rss_bytes` | Largest memory of the Python processes on one executor, i.e. the pandas UDF workers that run Impulse's expressions (Spark's process-tree metrics, `spark.executor.processTreeMetrics.enabled`). The previous scenario's workers are gone by then (see [Cluster](#cluster)) |
| `peak_executor_jvm_rss_bytes`, `peak_executor_jvm_heap_bytes`, `peak_executor_onheap_execution_bytes` | The executors' JVM memory peaks, same source |
| `peak_driver_jvm_heap_bytes` | The driver's JVM heap peak (over the cluster's lifetime) |
| `peak_driver_python_rss_bytes` | Peak memory of the notebook's Python process, where Impulse plans and collects (psutil, every second) |
| `fingerprint` | Row count and sums of the numeric columns of each gold table, without ids and hashes, which differ per run. If it differs from the baseline's, `compare` warns: a faster run with other results isn't comparable. Also `<table>.rows_hash`, an exact hash of the rows that doesn't depend on their order: the sum of the xxHash64 of each row (ids included; bookkeeping and `_hash` columns left out), modulo 2^52. It's left out for `calculated_channel_metrics`, whose Spark aggregations aren't bit-identical between runs, and compared between the scenarios of a pushdown pair of one run (the fleet e2e tests also compare it with their expected files) |
| `gate_passed`, `regressed` | Set by `compare`: whether the run passed the gate, and whether the scenario regressed. A baseline takes the scenario's rows that didn't regress; rows from before `regressed` count only if their run passed |
| `gated`, `pushdown_pair`, `plan_broken` | For the [dashboard](#dashboard), written with each row: whether the scenario's metrics are gated (`GATED_SCENARIOS` in `benchmark_report.py`), its scenario without pushdown (`PUSHDOWN_PAIRS`), and its broken plan invariants (`; `-joined; empty if they all hold, null if it declares none or failed) |
| `scenario_version` | The scenario's entry in `SCENARIO_VERSIONS` (`benchmark_report.py`), 0 if it has none; null in rows from before the column, which count as 0. A baseline takes only rows of the scenario's current version |

Serverless has no Spark UI and no executor memory metrics. There, `num_queries`, `max_query_s`, `task_time_s`, `photon_task_time_s`, `read_bytes`, `read_rows`, `written_bytes`, `written_rows`, `spilled_bytes`, `num_tasks` and `failed_tasks` come from the query history of the task run, summed over the queries the scenario ran. `wall_s`, `peak_driver_python_rss_bytes` and `fingerprint` are measured as on the job cluster. A run fills the columns of its compute; the others stay empty.

### Plan facts

For the pushdown scenarios and their pairs (`PLAN_SCENARIOS` in `benchmark_report.py`), the run also reads the executed plan of every query the scenario ran: on the job cluster, the final physical plan of each SQL execution submitted during `report.run()`, from the Spark UI REST API (Databricks prints it formatted: a tree, then a section per operator; the job cluster keeps 1000 executions, `spark.sql.ui.retainedExecutions`, as Databricks keeps only 100; if the Spark UI no longer retains all of a scenario's executions, the facts are incomplete); on serverless, the plans of each query from the query history (`include_plans`), one per Spark execution, with the operators' metadata (scanned table and columns, shuffle partitioning). `benchmark_plans.py` normalizes both into operator counts per query. A *solve query* is a query that scans the channel-data table (`channels_uri`); the facts are aggregated over the solve queries (`solve`) and over those with the pushdown pipeline's shuffle by chunk (`chunk`), so that bounds per query hold however many solve batches a report has. They're collected after `report.run()`, so they don't count in `wall_s`; a failure to collect them makes them incomplete but doesn't fail the scenario.

| Metric | Meaning |
|---|---|
| `plan_queries`, `solve_queries` | The scenario's queries, and of those the solve queries |
| `max_channel_scans`, `max_shuffles`, `max_python_udf_ops` | The most scans of the channel data, shuffles and Python UDF operators (pandas UDF, Arrow evaluation) of one solve query |
| `plan_complete` | 1 if every plan was read in full (final, retained by the Spark UI, kept by the query history), else 0. On serverless, queries without a plan, e.g. metadata queries, count as read. Failed queries are counted (`plan_failed`) but not part of the facts: their plans may not be final, and their retries are measured |
| `photon_share` | Serverless, every scenario: Photon's share of the task time (`photon_task_time_s / task_time_s`) |
| `channel_scan_rows`, `container_shuffle_rows` | Over the solve queries: rows read from the channel data, and rows into shuffles by `container_id` alone: the container repartition (the pandas UDF's or the native finish's input), plus a few metadata rows |
| `max_broadcast_bytes` | The largest broadcast join build side of one solve query |
| `max_photon_fallbacks` | Serverless: the most operators of one solve query that compute outside Photon, apart from the pandas UDF and the row-based operators taking its output |
| `plan` | All facts as a map: `<subset>.count`, and `<subset>.<max, min or sum>.<fact>` for the facts `channel_scans`, `channel_full_scans` (reading the values) and `channel_narrow_scans`, `pushdown_passes` (the pushdown pipeline's shuffles of the samples: `chunk_shuffles` and `sync_shuffles`), `extra_full_scans` and `extra_narrow_scans` (the channel scans beyond the passes' budget, see below), `shuffles` (hash or range partitioned), `chunk_shuffles`, `sync_shuffles` (the sync pass's shuffle of the samples, by container, `_ps_group` and `_ps_chunk`), `single_exchanges` (into one partition; on serverless, executor broadcasts too), `broadcasts`, `reused_exchanges`, `chunk_reuses`, `sorts`, `windows`, `smj`, `bhj`, `python_udf_ops`, plus `op.<operator>` per operator (`op.raw.<name>` for operators the facts don't know yet), `plan_incomplete`, `plan_failed` (failed queries) and, on serverless, `solve.photon_share` |

`PLAN_INVARIANTS` declares, per compute and pushdown scenario, bounds on keys of `plan`: a pushed solve shuffles the samples once by chunk, a shuffle its chunk summaries reuse. The channel reads have a budget per pass of the pushdown pipeline (`pushdown_passes`, one shuffle of the samples, by chunk in the ordered pass or by group and chunk in the sync pass): one full read, and one narrow read for its chunk bounds; channels a solve also uses raw add one full read. The invariants bound a solve's scans beyond the budget of all its passes (`extra_full_scans`, `extra_narrow_scans`): none, apart from `full_pushdown`'s full read of its raw channels. So a solve with more passes may read more; a pass that reads less leaves its budget to the others. A solve of `limits_pushdown`, `limits_debounced_pushdown`, `limits_resampled_10hz_pushdown` or `limits_aliased_mapped_pushdown` runs no Python UDF operator; a solve of `limits_gated_pushdown` shuffles the samples once, in the sync pass (`sync_shuffles`), none by chunk of the ordered pass, and runs no Python UDF operator. Both computes show these facts. `compare` checks them; a fact that wasn't collected never passes. A broken invariant is a regression on both computes (`PLAN_INVARIANTS_GATED`; turn a compute off to make them warnings, e.g. while a new runtime's plans are worked out). Plan facts that differ from the baseline's are warnings.

Rows, sizes and times (`measures` in `benchmark_plans.py`) come from the operators' metrics: the query profile on serverless, the Spark UI's SQL metrics on the job cluster. `plan` also holds `chunk_shuffle_rows`, `sync_shuffle_rows`, `udf_time_s` (time in the pandas UDF), `photon_fallbacks` and `op.fallback.<operator>`. On serverless, the pushdown scenarios without the pandas UDF run no operator outside Photon (`solve.max.photon_fallbacks == 0`).

`compare` also checks that a pushdown scenario ships no more rows into the container repartition than its pair (`PAIR_INVARIANTS`), from the run or its stored row; a broken check is a warning (`PAIR_INVARIANTS_GATED`).

With the job parameter `plan_capture=true`, the run also writes each query's raw plan to the volume `<catalog>.<bench_results_schema>.plan_captures` (`<job_run_id>/<compute>/<scenario>/<query id>.json`; `setup` drops the captures of runs whose results are older than 30 days), to see how a compute names its operators. Plans contain literals of the reports, so captures stay in the workspace and test fixtures of `benchmark_plans_test.py` are written by hand.

### Pandas references

The pandas references of the debounced, resampled, aliased mapped and gated limits (`REFERENCE_SCENARIOS` in `benchmark_report.py`) cost as much as `limits`: without pushdown, moving the raw samples to the pandas UDF dominates, and the variants' extra work is negligible. So they're only run to check that their pushdown scenarios compute the same, and only when needed. Otherwise `compare` compares a pushdown scenario with its reference's stored row: the latest row on `baseline_ref` that baselines come from (same benchmark version, scenario version and compute, no `config_overrides`, not regressed), verified against its pushdown scenario in its run. The job parameter `references` decides when they run:

- `auto` (default): those without a stored row, e.g. in the first runs after a `BENCHMARK_VERSION` bump or a bump of their `SCENARIO_VERSIONS` entry, and all in a run with `config_overrides`;
- `always`: all, e.g. for a change to the pandas path, which a stored row doesn't reflect. A pushdown scenario that differs from a stored row fails with that hint.

A reference named in `scenarios` runs too. The references aren't gated: `limits` measures the pandas path.

### Running

```bash
make benchmark              # job cluster
make benchmark-serverless   # serverless
```

This deploys the bundle and runs the job with the default parameters (`git_ref=manual`). CI runs `.github/workflows/benchmark.yml` after every merge into main that changes more than docs (no schedule, as a run takes hours); it starts both jobs in parallel and writes both comparison tables to the summary. Once the workflow is on main, you can also start it on any branch or tag (Actions > benchmark > Run workflow), optionally with `config_overrides`, `baseline_ref` and `references`. The comparison table is written to the workflow's summary. Each ref deploys its own copy of the bundle (suffix `-benchmark-<ref>`), which is removed after the run; the results table is shared. Runs of different refs run in parallel, each on its own cluster. For one ref, GitHub keeps one pending run, so a newer run replaces a pending one.

`config_overrides` is JSON merged into the report config per section, e.g. `{"query_engine": {"enable_pushdown": true}}`. It's merged last, after a scenario's own config (`SCENARIO_CONFIG`). A run with overrides compares with the baseline runs, which have none.

The job parameter `scenarios` (comma-separated, empty for all) runs only some scenarios, e.g. `full,full_pushdown`; `compare` then reports only those. To skip the other run tasks' compute, start the run with `only`, e.g. `databricks jobs run-now --json '{"job_id": <id>, "only": ["setup", "run", "run_pushdown", "compare", "gate", "teardown"], "job_parameters": {"scenarios": "full,full_pushdown"}}'`.

Bump `BENCHMARK_VERSION` in `benchmark_report.py` whenever a change alters what an existing scenario measures: its report, its config or its compute. Runs only compare with runs of the same version, so the next runs on main start a new baseline. A new scenario needs no bump: it starts its own baseline ("No baseline yet") while the others keep theirs. New metric columns, e.g. plan facts, need none either.

A change that alters what one scenario costs or measures on purpose, e.g. a regression that a PR accepts, bumps that scenario's entry in `SCENARIO_VERSIONS` instead, next to `BENCHMARK_VERSION`, with the reason and the PR in a comment. Runs compare only with runs of the same scenario version (`scenario_version`, 0 by default), so the next runs on main start a new baseline for that scenario alone. Unlike a larger `max_regression` or a `BENCHMARK_VERSION` bump, it leaves the other scenarios' gate and baselines as they are.

To query the results:

```sql
SELECT ts, git_ref, git_sha, impulse_version, scenario, status, wall_s, executor_run_time_s, peak_executor_python_rss_bytes
FROM impulse_testing_catalog.impulse_benchmark.results ORDER BY ts DESC
```

### Dashboard

The AI/BI dashboard `Impulse benchmark` (`benchmark/dashboard/benchmark.lvdash.json`) shows the results table. It compares every run with the same baseline as `compare`, and flags the same regressions:

| Page | Shows |
|---|---|
| Latest run | Tiles per compute for the latest run of a git ref (default `main`): commit, gate, failed scenarios (failed, or with a broken plan invariant) and the largest change of each gated metric among the gated scenarios. Below them, each scenario's change and plan invariants |
| Trends | The gated metrics of each run over time, for one compute (job cluster by default), git ref (`main`) and the gated scenarios |
| Pushdown | Per pushdown scenario and compute: the task-time speedup over its scenario without pushdown over time (comparable across computes; serverless wall time depends on the parallel lanes), and in a table the wall-time and task-time speedup (of the same run, or its stored row, column Reference), whether their gold tables are bit-identical, its plan invariants, and the facts of its executed plans |
| Run history | One row per run and scenario, with its gate and error |

The changes are green below half the regression limit, yellow below the limit and red above it; serverless wall time isn't gated, so it's yellow above the limit too. The limits are the jobs' default `max_regression`: 10 % on the job cluster, 25 % on serverless. Task time is `executor_run_time_s` on the job cluster and `task_time_s` on serverless. Python memory is `peak_executor_python_rss_bytes` on the job cluster and `peak_driver_python_rss_bytes` on serverless, as in the gate: a change above the limit by at most 20 % or 0.25 GiB, whichever is larger, is noise, yellow and left out of the tile. Which scenarios are gated, and each pushdown scenario's pair, come from the rows (`gated`, `pushdown_pair`); rows from before those columns use the scenarios and pairs of their runs.

The dashboard has its own bundle (`benchmark/dashboard/databricks.yml`), so that the e2e bundle that every PR and benchmark run deploys doesn't create a copy of it. To deploy it:

```bash
cd tests/e2e/benchmark/dashboard
databricks bundle deploy
```

The bundle variables `catalog` and `results_schema` (defaults `impulse_testing_catalog`, `impulse_benchmark`) choose the results table, and `warehouse_id` the SQL warehouse (by default the one named `Serverless Starter Warehouse`). After editing the dashboard in the workspace, write the changes back into the repository with `databricks bundle generate dashboard --resource benchmark --force`.

## Re-creating the benchmark dataset

The benchmark reads `<source_catalog>.<bench_source_schema>` (`impulse_testing_catalog.impulse_renumics` by default). The silver tables there come from the [Synthetic Vehicle Fleet Telemetry](https://huggingface.co/datasets/renumics/synthetic-vehicle-fleet-telemetry) dataset on Hugging Face (CC BY-SA 4.0). It is published by [Renumics](https://renumics.com/), based on joint work between Volkswagen AG Group Innovation, IPG Automotive and Renumics; see `NOTICE.md` for the citation. The bundle in `benchmark/ingest/` builds them: it downloads ~52 GB and takes about 35 minutes on serverless.

1. **Prerequisites:**
   - Databricks CLI authentication to the workspace, e.g. a profile (`-p <profile>`) or `DATABRICKS_HOST` with a token. The bundle has no workspace URL.
   - Serverless compute with internet access to `huggingface.co`.
   - Privileges to create a schema and a volume in the catalog, or both created beforehand.
2. **Deploy the bundle.** The variables `catalog`, `schema` and `raw_volume` (defaults `impulse_testing_catalog`, `impulse_renumics`, `raw_data`) choose where the data goes:

   ```bash
   cd tests/e2e/benchmark/ingest
   databricks bundle deploy -t data
   ```

3. **Download the dataset** into `/Volumes/<catalog>/<schema>/<raw_volume>/synthetic-vehicle-fleet-telemetry`. This takes about 5 minutes. The schema and volume are created if missing. The Hugging Face revision is pinned. Files already copied are skipped, so rerun the job if it fails.

   ```bash
   databricks bundle run -t data Renumics_HF_Download
   ```

4. **Ingest the trips** in five batches of 20. Each run takes about 6 minutes. The first run registers all 100 trips in the `status` table, and each run ingests the next batch. A failed batch is rolled back and retried by the next run. `--params reset=True` starts over.

   ```bash
   for i in 1 2 3 4 5; do databricks bundle run -t data Renumics_Ingest --params max_containers_per_run=20; done
   ```

5. **Verify** that all trips are in. The query should return `100, 100, 5076151061`:

   ```sql
   SELECT (SELECT count(*) FROM impulse_testing_catalog.impulse_renumics.status WHERE status = 'succeeded'),
          (SELECT count(DISTINCT container_id) FROM impulse_testing_catalog.impulse_renumics.channel_metrics),
          (SELECT count(*) FROM impulse_testing_catalog.impulse_renumics.channels)
   ```

   The benchmark's `setup` task also checks the number of containers and samples, and a checksum of every container's id, channel count and sample count (constants in `fleet_utils.py`; the e2e job's `fleet_setup` checks them too). It also checks the row counts and contents (checksums) of the channel mapping and unit table. This keeps data derived from the dataset out of the repository. If a rebuild assigns other container ids or counts, `setup` fails and prints the actual rows. Review them, update the constants, and bump `BENCHMARK_VERSION`, since the old baseline no longer applies.
6. **Grant the CI service principal read access:**

   ```sql
   GRANT USE SCHEMA, SELECT ON SCHEMA impulse_testing_catalog.impulse_renumics TO `<service principal application id>`
   ```

Besides the signals, every run writes two dataset-level tables:
- `channel_mapping`: one alias per signal, its name in lower case with `_` for other characters (`Vhcl.PoI.vx` is `vhcl_poi_vx`), and a target unit for 450 signals (`TARGET_UNITS` in `ingest/modules/utils/units.py`). Unitless signals, and `degC`, which a factor can't convert, keep their values. The 9 signals with a twin in frame Fr1 (`Vhcl.PoI.vx` and `Vhcl.PoI.vx_1`) have the twin as a second source with priority 2, so aliases resolve by priority.
- `unit_conversion`: the unit families of those units with their factors (`UNIT_FAMILIES`).

Quirks of the data:
- `PT.BattHV.Temp` is labelled `degC` but logged in Kelvin.
- `Vhcl.v` has spikes above 2000 m/s.
- The SOC is 0 while the BMS initialises.
- Only the 63 electric and hybrid trips have HV battery signals.

The benchmark report handles these in its signal definitions; see `benchmark/ingest/README.md` for the table layout and license.
