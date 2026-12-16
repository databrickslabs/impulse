"""Runtime and memory metrics of a benchmark scenario, on the job cluster or on serverless.

- Job cluster: the Spark UI REST API of the driver, summed over the scenario's stages, with the
  executors' memory peaks (process-tree metrics need `spark.executor.processTreeMetrics.enabled`).
  Each scenario first waits until the Python workers of the previous one on the cluster are gone.
- Serverless: the query history of the task run in the scenario's time window; no executor memory.
- Both: the driver's Python memory, sampled with psutil.

With `PlanOptions`, also facts about the executed plans of the scenario's queries
(`benchmark_plans`): the physical plans of the Spark UI's SQL executions on the job cluster, the
query profiles of the query history on serverless. They are collected after the measured block,
and a failure to collect them leaves them incomplete (`plan_complete` 0) rather than failing the
scenario.
"""

import json
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass

import psutil
import requests
from benchmark_plans import (
    QueryPlan,
    aggregate,
    block_executions,
    parse_query_profile,
    parse_spark_plan_text,
    profile_is_final,
)
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()
ws = WorkspaceClient()

# Job cluster: stage metrics summed over a scenario's stages, by result column, with their scale.
STAGE_SUMS = {
    "executor_run_time_s": ("executorRunTime", 1e-3),
    "executor_cpu_time_s": ("executorCpuTime", 1e-9),
    "jvm_gc_time_s": ("jvmGcTime", 1e-3),
    "input_bytes": ("inputBytes", 1),
    "output_bytes": ("outputBytes", 1),
    "shuffle_read_bytes": ("shuffleReadBytes", 1),
    "shuffle_write_bytes": ("shuffleWriteBytes", 1),
    "memory_spilled_bytes": ("memoryBytesSpilled", 1),
    "disk_spilled_bytes": ("diskBytesSpilled", 1),
    "num_tasks": ("numCompleteTasks", 1),
    "failed_tasks": ("numFailedTasks", 1),
}

# Job cluster: executor memory peaks (max over the scenario's stages and executors).
EXECUTOR_PEAKS = {
    "peak_executor_python_rss_bytes": "ProcessTreePythonRSSMemory",
    "peak_executor_jvm_rss_bytes": "ProcessTreeJVMRSSMemory",
    "peak_executor_jvm_heap_bytes": "JVMHeapMemory",
    "peak_executor_onheap_execution_bytes": "OnHeapExecutionMemory",
}

# Job cluster: wait before each scenario until Spark has stopped the previous one's idle Python
# workers (60 s without Python, checked every 10 s), whose memory would count towards this one.
PYTHON_WORKER_IDLE_S = 80

# Serverless: query metrics summed over a scenario's queries, by result column, with their scale.
QUERY_SUMS = {
    "task_time_s": ("task_total_time_ms", 1e-3),
    "photon_task_time_s": ("photon_total_time_ms", 1e-3),
    "read_bytes": ("read_bytes", 1),
    "read_rows": ("rows_read_count", 1),
    "written_bytes": ("write_remote_bytes", 1),
    "written_rows": ("write_remote_rows", 1),
    "spilled_bytes": ("spill_to_disk_bytes", 1),
}

# Plan facts as result columns (`benchmark_plans.aggregate`); the others go into the `plan` map.
PLAN_METRICS = [
    "plan_queries",
    "solve_queries",
    "max_channel_scans",
    "max_shuffles",
    "max_python_udf_ops",
    "plan_complete",
    # From the operators' metrics (`benchmark_plans.MEASURES`); Photon fallbacks on serverless only.
    "channel_scan_rows",
    "container_shuffle_rows",
    "max_broadcast_bytes",
    "max_photon_fallbacks",
]

CLUSTER_METRICS = [
    "wall_s",
    "num_stages",
    *STAGE_SUMS,
    *EXECUTOR_PEAKS,
    "peak_driver_jvm_heap_bytes",
    "peak_driver_python_rss_bytes",
    *PLAN_METRICS,
]
SERVERLESS_METRICS = [
    "wall_s",
    "num_queries",
    "max_query_s",
    *QUERY_SUMS,
    "num_tasks",
    "failed_tasks",
    "peak_driver_python_rss_bytes",
    *PLAN_METRICS,
    # Photon's share of the task time.
    "photon_share",
]
# Columns of the results table; a run fills those of its compute, the others stay empty.
METRICS = list(dict.fromkeys(CLUSTER_METRICS + SERVERLESS_METRICS))

# Metrics `gate` checks, by compute. Parallel serverless tasks skew wall times, not task times.
GATED = {
    "cluster": ["wall_s", "executor_run_time_s", "peak_executor_python_rss_bytes"],
    "serverless": ["task_time_s", "peak_driver_python_rss_bytes"],
}
# Metrics `compare` only warns about above `max_regression`, by compute.
WARNED = {"cluster": [], "serverless": ["wall_s"]}
# Gated memory metrics, and the increase over the baseline that's still noise: identical runs
# differ by up to ~0.2 GiB in the scenarios of ~0.5 GiB, and by up to ~17 % in the larger ones.
MEMORY_METRICS = {"peak_executor_python_rss_bytes", "peak_driver_python_rss_bytes"}
MEMORY_NOISE_BYTES = 2**28
MEMORY_NOISE_SHARE = 0.20


def within_noise(metric, value, baseline):
    """Whether *value* of *metric* is at most its noise above *baseline*."""
    noise = max(MEMORY_NOISE_BYTES, MEMORY_NOISE_SHARE * baseline)
    return metric in MEMORY_METRICS and value - baseline <= noise


# Parallel requests for the plans of a scenario's queries, and attempts per request (backoff
# 1, 2, 4, 8, 16 s: query profiles may lag, and parallel requests may be rate limited).
_PLAN_WORKERS = 8
_PLAN_ATTEMPTS = 6


@dataclass(frozen=True)
class PlanOptions:
    """What the plan facts of a scenario need.

    Attributes
    ----------
    channel_table : str
        The channel-data table; queries scanning it are solve queries.
    capture_dir : str, optional
        Directory to write each query's raw plan to (`plan_capture`), for inspection.
    """

    channel_table: str
    capture_dir: str | None = None


def _retrying(fetch, done=lambda result: result is not None, attempts=_PLAN_ATTEMPTS):
    """*fetch()*, retried with backoff until *done*; the last result (`None` if it failed).

    A missing resource (HTTP 404) isn't retried.
    """
    result = None
    for attempt in range(attempts):
        if attempt:
            time.sleep(2 ** (attempt - 1))
        try:
            result = fetch()
        except Exception as e:  # noqa: BLE001  (rate limits, server errors, lag)
            print(f"plan request failed ({attempt + 1}/{attempts}): {e!r}"[:500])
            if _not_found(e):
                return None
            result = None
        if result is not None and done(result):
            return result
    return result


def _not_found(error: Exception) -> bool:
    """Whether a request failed because what it asked for doesn't exist (HTTP 404)."""
    if isinstance(error, NotFound):
        return True
    response = getattr(error, "response", None)
    return isinstance(error, requests.HTTPError) and getattr(response, "status_code", None) == 404


def _capture(options, query_id, content):
    """Writes a query's raw plan to the capture directory; a debugging aid that never fails."""
    if not options.capture_dir:
        return
    try:
        os.makedirs(options.capture_dir, exist_ok=True)
        with open(os.path.join(options.capture_dir, f"{query_id}.json"), "w") as f:
            json.dump(content, f)
    except Exception as e:  # noqa: BLE001
        print(f"plan of {query_id} not captured: {e!r}"[:500])


def _isolated(query_plan):
    """*query_plan(query_id, item)* for one query; an incomplete plan if it fails."""

    def plan(query_id, item):
        try:
            return query_plan(query_id, item)
        except Exception as e:  # noqa: BLE001  (one query's plan never fails the others)
            print(f"plan of {query_id} not read: {e!r}"[:500])
            return QueryPlan(query_id, complete=False)

    return plan


def is_serverless():
    """Whether the notebook runs on serverless: Spark Connect, without a SparkContext."""
    try:
        return spark.sparkContext is None
    except Exception:
        return True


class _RssSampler(threading.Thread):
    """Peak RSS of the notebook's Python process and its children, sampled every second."""

    def __init__(self):
        super().__init__(daemon=True)
        self.peak = 0
        self._done = threading.Event()

    def run(self):
        process = psutil.Process()
        while not self._done.is_set():
            try:
                rss = process.memory_info().rss + sum(
                    c.memory_info().rss for c in process.children(recursive=True)
                )
                self.peak = max(self.peak, rss)
            except psutil.Error:
                pass
            self._done.wait(1.0)

    def stop(self):
        self._done.set()
        self.join()
        return self.peak


class _Measurement:
    """Wall time and driver memory of a `with` block. Nothing else may run on the compute.

    With *plans*, `metrics` also has the plan facts' columns and `plan` their map.
    """

    def __init__(self, plans: PlanOptions | None = None):
        self.plans = plans
        self.plan: dict[str, float] | None = None

    def __enter__(self):
        self._sampler = _RssSampler()
        self._sampler.start()
        self._start_ms = int(time.time() * 1000)
        self._start = time.perf_counter()
        return self

    def __exit__(self, *exc):
        self.wall_s = time.perf_counter() - self._start
        self._end_ms = int(time.time() * 1000)
        self.driver_python_rss = self._sampler.stop()
        return False

    def metrics(self):
        """Metrics of the block, by column of `METRICS`."""
        result = {"wall_s": self.wall_s, **self._spark_metrics()}
        result["peak_driver_python_rss_bytes"] = self.driver_python_rss
        if self.plans is not None:
            result.update(self._plan_metrics())
        return {k: float(v) for k, v in result.items()}

    def _plan_metrics(self):
        """The plan facts' columns; sets `plan`. Incomplete rather than failing."""
        try:
            columns, self.plan = aggregate(self._query_plans(), self.plans.channel_table)
        except Exception as e:  # noqa: BLE001  (plan facts never fail a scenario)
            print(f"plan facts not collected: {e!r}"[:2000])
            return {"plan_complete": 0.0}
        return columns

    def _query_plans(self) -> list[QueryPlan]:
        """The executed plans of the block's queries; incomplete ones for plans not found."""
        raise NotImplementedError


class _ClusterMeasurement(_Measurement):
    """Spark metrics from the driver's Spark UI REST API."""

    def __init__(self, plans=None):
        super().__init__(plans)
        self._sc = spark.sparkContext

    def _api(self, path):
        base = f"{self._sc.uiWebUrl}/api/v1/applications/{self._sc.applicationId}"
        response = requests.get(base + path, timeout=60)
        response.raise_for_status()
        return response.json()

    def _stages(self):
        return self._api("/stages?details=false&withSummaries=false")

    def _executor_peaks(self, driver):
        """Lifetime memory peaks of the driver, or of the executors."""
        return [
            e.get("peakMemoryMetrics") or {}
            for e in self._api("/allexecutors")
            if (e["id"] == "driver") == driver
        ]

    def _executions(self):
        """All SQL executions the Spark UI retains, without their plans."""
        executions, offset = [], 0
        while True:
            page = self._api(
                f"/sql?details=false&planDescription=false&offset={offset}&length=500"
            )
            executions += page
            if len(page) < 500:
                return executions
            offset += len(page)

    def __enter__(self):
        time.sleep(PYTHON_WORKER_IDLE_S)
        self._last_stage = max((s["stageId"] for s in self._stages()), default=-1)
        return super().__enter__()

    def _query_plans(self):
        # After _spark_metrics, which let the listener catch up. The cluster runs other tasks'
        # scenarios before: only the executions submitted in the block count.
        retained = _retained_executions()
        executions, evicted = block_executions(
            self._executions(), self._start_ms, self._end_ms, retained
        )

        @_isolated
        def plan(query_id, execution):
            if execution.get("status") == "FAILED":
                # Counted only (`QueryPlan.failed`): its plan may not be final.
                return QueryPlan(query_id, failed=True)
            if execution.get("status") == "RUNNING":
                return QueryPlan(query_id, complete=False)
            # With the operators' metrics (`details`), for the measures.
            detail = _retrying(
                lambda: self._api(f"/sql/{query_id}?details=true&planDescription=true")
            )
            if detail is None:
                return QueryPlan(query_id, complete=False)
            _capture(self.plans, query_id, detail)
            return parse_spark_plan_text(query_id, detail.get("planDescription") or "")

        with ThreadPoolExecutor(_PLAN_WORKERS) as pool:
            plans = list(pool.map(lambda e: plan(str(e["id"]), e), executions))
        if evicted:
            # The Spark UI may no longer retain the block's first executions.
            plans.append(QueryPlan("evicted", complete=False))
        return plans

    def _spark_metrics(self):
        # Let the listener process the last stages and executor heartbeats.
        time.sleep(15)
        stages = [s for s in self._stages() if s["stageId"] > self._last_stage]
        result = {"num_stages": len(stages)}
        for column, (field, scale) in STAGE_SUMS.items():
            result[column] = sum(s.get(field) or 0 for s in stages) * scale
        peaks = [s.get("peakExecutorMetrics") or {} for s in stages]
        if not any(peaks):
            # The stage list doesn't carry them: the executors' lifetime peaks instead.
            peaks = self._executor_peaks(driver=False)
        for column, field in EXECUTOR_PEAKS.items():
            result[column] = max((p.get(field) or 0 for p in peaks), default=0)
        # The driver's JVM peak is only known for the application's lifetime.
        driver = self._executor_peaks(driver=True)
        result["peak_driver_jvm_heap_bytes"] = driver[0].get("JVMHeapMemory", 0) if driver else 0
        return result


class _ServerlessMeasurement(_Measurement):
    """Spark metrics from the query history of this task run."""

    def __init__(self, task_run_id, plans=None):
        super().__init__(plans)
        self.task_run_id = str(task_run_id)
        # The block's queries, as `_spark_metrics` found them.
        self._final = []

    def _queries(self):
        """Queries of this task run that started in the block, as returned by the API.

        The raw API, as the SDK's `QueryMetrics` drops `task_progress`.
        """
        query = {
            "include_metrics": "true",
            "max_results": 1000,
            "filter_by.query_start_time_range.start_time_ms": self._start_ms,
            "filter_by.query_start_time_range.end_time_ms": self._end_ms,
        }
        queries = []
        while True:
            page = ws.api_client.do("GET", "/api/2.0/sql/history/queries", query=query)
            queries += [
                q
                for q in page.get("res", [])
                if str(q.get("query_source", {}).get("job_info", {}).get("job_task_run_id"))
                == self.task_run_id
            ]
            if not page.get("has_next_page"):
                return queries
            # Further pages take only the token.
            query = {"include_metrics": "true", "page_token": page["next_page_token"]}

    def _final_queries(self, timeout_s=300):
        """The block's queries, once the history has all of them with their final metrics."""
        deadline = time.monotonic() + timeout_s
        previous = None
        while True:
            queries = self._queries()
            final = all(q.get("is_final") and q.get("metrics") for q in queries)
            # Two equal polls in a row: the history has caught up.
            if final and queries and previous == len(queries):
                return queries
            if time.monotonic() > deadline:
                print(f"query history incomplete after {timeout_s} s: {len(queries)} queries")
                return queries
            previous = len(queries) if final else None
            time.sleep(15)

    def _spark_metrics(self):
        queries = self._final = self._final_queries()
        metrics = [q.get("metrics") or {} for q in queries]
        progress = [m.get("task_progress") or {} for m in metrics]
        result = {
            "num_queries": len(queries),
            "max_query_s": max((q.get("duration", 0) for q in queries), default=0) / 1000,
            "num_tasks": sum(p.get("completed_task_count", 0) for p in progress),
            "failed_tasks": sum(p.get("failed_task_count", 0) for p in progress),
        }
        for column, (field, scale) in QUERY_SUMS.items():
            result[column] = sum(m.get(field) or 0 for m in metrics) * scale
        if result["task_time_s"]:
            result["photon_share"] = result["photon_task_time_s"] / result["task_time_s"]
        return result

    def _query_plans(self):
        # After _spark_metrics, which waited for the history's final metrics.
        queries = self._final

        @_isolated
        def profile(query_id, query):
            if query.get("status") in _FAILED_QUERIES:
                # Counted only (`QueryPlan.failed`): its plan may not be final.
                return QueryPlan(query_id, failed=True)
            path = f"/api/2.0/sql/history/queries/{query_id}"
            # The plans may lag behind the query's final state: retry until they're final.
            response = _retrying(
                lambda: ws.api_client.do(
                    "GET", path, query={"include_metrics": "true", "include_plans": "true"}
                ),
                done=profile_is_final,
            )
            if response is None:
                return QueryPlan(query_id, complete=False)
            # Also responses without final plans: they show what the facts miss.
            _capture(self.plans, query_id, response)
            plan = parse_query_profile(query_id, response)
            metrics = query.get("metrics") or {}
            plan.task_time_ms = float(metrics.get("task_total_time_ms") or 0)
            plan.photon_time_ms = float(metrics.get("photon_total_time_ms") or 0)
            plan.complete = plan.complete and bool(query.get("is_final"))
            return plan

        with ThreadPoolExecutor(_PLAN_WORKERS) as pool:
            plans = list(pool.map(lambda q: profile(q["query_id"], q), queries))
        # No query in the history yet: the facts are unknown, not empty.
        return plans or [QueryPlan("none", complete=False)]


#: Query-history statuses of queries that didn't finish.
_FAILED_QUERIES = {"FAILED", "CANCELED"}


def _retained_executions() -> int:
    """How many SQL executions the Spark UI keeps (`spark.sql.ui.retainedExecutions`).

    Read without a fallback, so the runtime's own default applies when the key isn't set.
    """
    try:
        return int(spark.conf.get("spark.sql.ui.retainedExecutions"))
    except Exception:  # noqa: BLE001  (not readable: Databricks' default)
        return 100


def Measurement(task_run_id, plans=None):
    """Measures the Spark work of a `with` block on this notebook's compute.

    With *plans* (`PlanOptions`), also the plan facts of the block's queries.
    """
    if is_serverless():
        return _ServerlessMeasurement(task_run_id, plans)
    return _ClusterMeasurement(plans)


def compute_kind():
    """ "serverless" or "cluster", the key of `GATED`."""
    return "serverless" if is_serverless() else "cluster"


def cluster_spec():
    """Runtime, node types and size of the job cluster; runs compare only within one spec."""
    tag = lambda name: spark.conf.get(f"spark.databricks.clusterUsageTags.{name}", "")
    return (
        f"{tag('sparkVersion')} driver={tag('driverNodeType')} "
        f"workers={tag('clusterTargetWorkers')}x{tag('clusterNodeType')}"
    )
