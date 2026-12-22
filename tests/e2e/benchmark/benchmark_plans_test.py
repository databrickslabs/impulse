# pylint: disable=missing-function-docstring
"""The benchmark's plan facts (`benchmark_plans`): parsing, aggregation and invariants."""

import json
import os
import sys

import pytest
from pyspark.sql import SparkSession

from impulse_query_engine.analyze.query.solvers.default_solver import DefaultSolver
from tests.conftest import spark
from tests.impulse_query_engine.unit.analyze.query.solvers.default_solver_condition_pushdown_test import (  # noqa: E501
    RPM_HIGH,
)
from tests.impulse_query_engine.unit.analyze.query.solvers.default_solver_pushdown_test import (
    RATE,
    SMALL_CHUNKS,
    _final_plan,
    _kvs_config,
    channel_data_scans,
    shuffles,
)

# The notebooks import the benchmark modules from their folder.
sys.path.insert(0, os.path.dirname(__file__))
import benchmark_plans as bp  # noqa: E402

_CHANNELS = "cat.sch.channels"

# The shape of a pushed solve's final plan as Spark prints it: scans, the chunk shuffle and its
# reuse, a broadcast, a sort, and the grouped-map UDF.
_PLAN = """== Physical Plan ==
AdaptiveSparkPlan isFinalPlan=true
+- == Final Plan ==
   *(5) Project [container_id#1L, x#9]
   +- FlatMapGroupsInPandas [container_id#1L], solve(container_id#1L, value#5)#8, [x#9]
      +- *(4) Sort [container_id#1L ASC NULLS FIRST], false, 0
         +- AQEShuffleRead coalesced
            +- ShuffleQueryStage 3
               +- Exchange hashpartitioning(container_id#1L, 200), ENSURE_REQUIREMENTS, [plan_id=40]
                  +- *(3) BroadcastHashJoin [container_id#1L, _pd_chunk#7L], Inner, BuildRight
                     :- ShuffleQueryStage 0
                     :  +- Exchange hashpartitioning(container_id#1L, channel_id#2L, _pd_chunk#7L, 200), ENSURE_REQUIREMENTS, [plan_id=12]
                     :     +- *(1) FileScan parquet cat.sch.channels[container_id#1L,channel_id#2L,tstart#3L,tend#4L,value#5] Batched: true
                     +- BroadcastQueryStage 2
                        +- BroadcastExchange HashedRelationBroadcastMode(List(input[0, bigint, false])), [plan_id=30]
                           +- *(2) HashAggregate(keys=[container_id#1L], functions=[max(x#6)])
                              +- ShuffleQueryStage 1
                                 +- ReusedExchange [container_id#1L, channel_id#2L, tstart#3L, tend#4L, value#5, _pd_chunk#7L], Exchange hashpartitioning(container_id#1L, channel_id#2L, _pd_chunk#7L, 200), ENSURE_REQUIREMENTS, [plan_id=12]
                     :     +- *(1) FileScan parquet cat.sch.channels[container_id#1L,channel_id#2L,tstart#3L,tend#4L] Batched: true
+- == Initial Plan ==
   Project [container_id#1L, x#9]
   +- Exchange hashpartitioning(container_id#1L, 200), ENSURE_REQUIREMENTS, [plan_id=5]
      +- FileScan parquet cat.sch.channels[container_id#1L,value#5] Batched: true
"""


def test_plan_text_of_a_pushed_solve():
    plan = bp.parse_spark_plan_text("1", _PLAN)
    assert plan.complete
    facts = bp.facts(plan, _CHANNELS)
    assert facts["channel_scans"] == 2
    assert (facts["channel_full_scans"], facts["channel_narrow_scans"]) == (1, 1)
    assert facts["shuffles"] == 2 and facts["chunk_shuffles"] == 1
    assert facts["reused_exchanges"] == 1 and facts["chunk_reuses"] == 1
    assert facts["broadcasts"] == 1 and facts["bhj"] == 1 and facts["sorts"] == 1
    assert facts["python_udf_ops"] == 1
    # Operators the facts don't know keep their name; the initial plan doesn't count.
    assert facts["op.raw.AQEShuffleRead"] == 1 and facts["op.raw.HashAggregate"] == 1
    assert facts["op.raw.Project"] == 1


def test_plan_that_is_not_final_is_incomplete():
    text = _PLAN.replace("isFinalPlan=true", "isFinalPlan=false")
    assert not bp.parse_spark_plan_text("1", text).complete


def test_plan_text_without_operators_is_incomplete():
    # E.g. a plan the Spark UI didn't return: it may have been a solve query.
    for text in ("", " \n", "== Physical Plan ==\n"):
        assert not bp.parse_spark_plan_text("1", text).complete


def test_nested_adaptive_subquery_in_the_final_plan():
    text = """AdaptiveSparkPlan isFinalPlan=true
+- == Final Plan ==
   *(2) Filter (value#5 > Subquery subquery#9)
   :  +- Subquery subquery#9
   :     +- AdaptiveSparkPlan isFinalPlan=true
   :        +- == Final Plan ==
   :           HashAggregate(keys=[], functions=[max(x#1)])
   :        +- == Initial Plan ==
   :           HashAggregate(keys=[], functions=[max(x#1)])
   :           +- Exchange hashpartitioning(container_id#1L, channel_id#2, _pd_chunk#6L, 200)
   :              +- FileScan parquet cat.sch.channels[container_id#1L,value#5] Batched: true
   +- Exchange hashpartitioning(container_id#1L, channel_id#2, _pd_chunk#6L, 200)
      +- FileScan parquet cat.sch.channels[container_id#1L,value#5] Batched: true
+- == Initial Plan ==
   Filter (value#5 > Subquery subquery#9)
   +- FileScan parquet cat.sch.channels[container_id#1L,value#5] Batched: true
"""
    facts = bp.facts(bp.parse_spark_plan_text("1", text), _CHANNELS)
    # The operators after the subquery's initial plan count; neither initial plan does.
    assert facts["chunk_shuffles"] == 1 and facts["channel_scans"] == 1
    assert facts["op.raw.HashAggregate"] == 1


def _execution(execution_id, submitted, duration=0, status="COMPLETED"):
    return {
        "id": execution_id,
        "status": status,
        "submissionTime": submitted,
        "duration": duration,
    }


def test_submission_time():
    # calendar.timegm of 2026-11-27 13:17:43 UTC, plus the milliseconds.
    assert bp.submission_ms("2026-11-27T13:17:43.164GMT") == 1795785463164


def test_block_executions_by_submission_time():
    start, end = bp.submission_ms("2026-11-27T13:00:00.000GMT"), bp.submission_ms(
        "2026-11-27T13:10:00.000GMT"
    )
    executions = [
        _execution(1, "2026-11-27T12:59:59.999GMT"),  # before the block (e.g. a DROP TABLE)
        _execution(2, "2026-11-27T13:00:00.000GMT"),
        # Ids skip 3 and 4: not an eviction.
        _execution(5, "2026-11-27T13:05:00.000GMT"),
        _execution(6, "2026-11-27T13:10:00.001GMT"),  # after the block
    ]
    selected, evicted = bp.block_executions(executions, start, end, retained=1000)
    assert [e["id"] for e in selected] == [2, 5] and not evicted
    # A full Spark UI keeping an execution that finished before the block dropped none of it:
    # Spark drops the executions that finished first.
    assert not bp.block_executions(executions, start, end, retained=4)[1]
    # Without one, it may have dropped executions of the block.
    assert bp.block_executions(executions[1:], start, end, retained=3)[1]
    # An older execution that finished only in the block, or still runs, proves nothing.
    late = [_execution(0, "2026-11-27T12:00:00.000GMT", duration=3_700_000), *executions[1:]]
    running = [_execution(0, "2026-11-27T12:00:00.000GMT", status="RUNNING"), *executions[1:]]
    assert bp.block_executions(late, start, end, retained=4)[1]
    assert bp.block_executions(running, start, end, retained=4)[1]


def test_plan_without_adaptive_execution():
    text = (
        "*(1) Sort [a#1 ASC NULLS FIRST], true, 0\n+- FileScan parquet db.other[a#1] Batched: true"
    )
    facts = bp.facts(bp.parse_spark_plan_text("1", text), _CHANNELS)
    assert facts["sorts"] == 1 and facts["channel_scans"] == 0 and facts["op.Scan"] == 1


@pytest.mark.parametrize(
    "raw, name",
    [
        ("ArrowEvalPython", bp.PYTHON),
        ("MapInPandas", bp.PYTHON),
        ("WindowInPandas", bp.PYTHON),
        ("Window", bp.WINDOW),
        ("PhotonShuffleExchangeSink", bp.SHUFFLE),
        ("PhotonShuffleExchangeSource", "raw.PhotonShuffleExchangeSource"),
        ("PhotonBroadcastExchange", bp.BROADCAST),
        ("SortAggregate", "raw.SortAggregate"),
    ],
)
def test_normalized_names(raw, name):
    assert bp.normalize(raw) == name


# The shape of Databricks' formatted plans (Spark UI): a tree of `Name (id)`, then a section per
# operator; a broadcast is an executor broadcast, a reuse names the operator it reuses.
_FORMATTED = """== Physical Plan ==
AdaptiveSparkPlan (9)
+- == Final Plan ==
   ResultQueryStage (8)
   +- * Project (7)
      +- * BroadcastHashJoin Inner BuildRight (6)
         :- ShuffleQueryStage (3)
         :  +- Exchange (2)
         :     +- Scan parquet cat.sch.channels (1)
         +- ShuffleQueryStage (5)
            +- ReusedExchange (4)


(1) Scan parquet cat.sch.channels
Output [5]: [container_id#1L, channel_id#2, tstart#3L, tend#4L, value#5]
Batched: true

(2) Exchange
Input [6]: [container_id#1L, channel_id#2, tstart#3L, tend#4L, value#5, _pd_chunk#6L]
Arguments: hashpartitioning(container_id#1L, channel_id#2, _pd_chunk#6L, 200), ENSURE_REQUIREMENTS, [plan_id=12]

(3) ShuffleQueryStage
Output [6]: [container_id#1L, channel_id#2, tstart#3L, tend#4L, value#5, _pd_chunk#6L]
Arguments: 0

(4) ReusedExchange [Reuses operator id: 2]
Output [6]: [container_id#7L, channel_id#8, tstart#9L, tend#10L, value#11, _pd_chunk#12L]

(5) ShuffleQueryStage
Output [6]: [container_id#7L, channel_id#8, tstart#9L, tend#10L, value#11, _pd_chunk#12L]
Arguments: 1

(6) BroadcastHashJoin
Left keys [1]: [container_id#1L]

(7) Project [codegen id : 2]
Output [1]: [container_id#1L]

(8) ResultQueryStage
Output [1]: [container_id#1L]

(9) AdaptiveSparkPlan
Output [1]: [container_id#1L]
Arguments: isFinalPlan=true

===== Subqueries =====

Subquery:1 Hosting operator id = 1 Hosting Expression = container_id#1L IN dynamicpruning#20
AdaptiveSparkPlan (12)
+- == Final Plan ==
   +- Exchange (11)
      +- Scan parquet cat.sch.channel_metrics (10)


(10) Scan parquet cat.sch.channel_metrics
Output [1]: [container_id#21L]

(11) Exchange
Input [1]: [container_id#21L]
Arguments: SinglePartition, EXECUTOR_BROADCAST, [plan_id=30]

(12) AdaptiveSparkPlan
Output [1]: [container_id#21L]
Arguments: isFinalPlan=true
"""


def test_formatted_plan_text():
    plan = bp.parse_spark_plan_text("1", _FORMATTED)
    assert plan.complete
    facts = bp.facts(plan, _CHANNELS)
    assert facts["channel_scans"] == 1 and facts["channel_full_scans"] == 1
    assert facts["op.Scan"] == 2
    assert facts["shuffles"] == 1 and facts["chunk_shuffles"] == 1
    # The reuse of the chunk shuffle, by the operator id it names.
    assert facts["reused_exchanges"] == 1 and facts["chunk_reuses"] == 1
    # An executor broadcast (in the subquery) is a broadcast, not a shuffle.
    assert facts["broadcasts"] == 1 and facts["bhj"] == 1
    assert facts["op.raw.ShuffleQueryStage"] == 2


def test_formatted_plan_that_is_not_final_is_incomplete():
    text = _FORMATTED.replace("isFinalPlan=true", "isFinalPlan=false", 1)
    assert not bp.parse_spark_plan_text("1", text).complete


def _node(tag, **metadata):
    return {
        "id": tag,
        "tag": tag,
        "meta_data": [{"key": k, "value": v} for k, v in metadata.items()],
    }


# The shape of a query-history response (serverless): a plan per Spark execution, with nodes by
# tag and their metadata.
_PROFILE = {
    "query_id": "q1",
    "plans_state": "EXISTS",
    "plans": [
        {"nodes": [_node("EXECUTED_COMMAND_EXEC")], "source": "QUERY_EXECUTION_END"},
        {
            "nodes": [
                _node(
                    "PHOTON_PARQUET_FILE_SCAN_EXEC",
                    SCAN_IDENTIFIER=_CHANNELS,
                    OUTPUT=["container_id", "channel_id", "tstart", "tend", "value"],
                ),
                _node(
                    "PHOTON_PARQUET_FILE_SCAN_EXEC",
                    SCAN_IDENTIFIER=_CHANNELS,
                    OUTPUT=["container_id", "channel_id", "tstart", "tend"],
                ),
                _node(
                    "UNKNOWN.PhotonShuffleExchangeSink",
                    PARTITIONING_TYPE="Hash",
                    SHUFFLE_ATTRIBUTES=["container_id", "channel_id", "_pd_chunk"],
                ),
                # Photon's map stage of the same shuffle doesn't count again.
                _node("PHOTON_SHUFFLE_MAP_STAGE_EXEC", PARTITIONING_TYPE="Hash"),
                _node("REUSED_EXCHANGE_EXEC", OUTPUT=["container_id", "_pd_chunk"]),
                _node("UNKNOWN.PhotonShuffleExchangeSink", PARTITIONING_TYPE="Single"),
                _node("PHOTON_SORT_EXEC"),
                _node("UNKNOWN.PhotonWindow"),
                _node("PHOTON_BROADCAST_HASH_JOIN_EXEC"),
                _node("UNKNOWN.FlatMapGroupsInPandas"),
            ],
            "source": "QUERY_EXECUTION_END",
        },
    ],
}


def test_query_profile():
    plan = bp.parse_query_profile("q1", json.loads(json.dumps(_PROFILE)))
    assert plan.complete
    facts = bp.facts(plan, _CHANNELS)
    assert facts["channel_scans"] == 2
    assert (facts["channel_full_scans"], facts["channel_narrow_scans"]) == (1, 1)
    assert facts["shuffles"] == 1 and facts["chunk_shuffles"] == 1
    assert facts["single_exchanges"] == 1
    assert facts["reused_exchanges"] == 1 and facts["chunk_reuses"] == 1
    assert facts["sorts"] == 1 and facts["windows"] == 1 and facts["bhj"] == 1
    assert facts["python_udf_ops"] == 1
    # Tags name operators as Spark does, e.g. Photon's map stage of a shuffle.
    assert facts["op.raw.PhotonShuffleMapStage"] == 1


def _measured(tag, rows=None, metrics=None, **metadata):
    node = _node(tag, **metadata)
    if rows is not None:
        node["key_metrics"] = {"rows_num": rows}
    node["metrics"] = [{"label": k, "value": v} for k, v in (metrics or {}).items()]
    return node


_FULL = ["container_id", "channel_id", "tstart", "tend", "value"]
_MEASURES = ["channel_scan_rows", "chunk_shuffle_rows", "container_shuffle_rows", "udf_time_s"]

# A pushed solve with the pandas UDF, its nodes parent first, with their metrics.
_MEASURED_PROFILE = {
    "query_id": "q2",
    "plans_state": "EXISTS",
    "plans": [
        {
            "nodes": [
                _measured("ADAPTIVE_SPARK_PLAN_EXEC"),
                _measured("UNKNOWN.PhotonRowToColumnar", rows=10),
                # Row-based, as it takes the UDF's output: no fallback.
                _measured("PROJECT_EXEC", rows=10),
                _measured(
                    "UNKNOWN.FlatMapGroupsInPandas",
                    rows=10,
                    metrics={"Time to run Python workers": 2500},
                ),
                _measured("UNKNOWN.ColumnarToRow", rows=40),
                _measured("PHOTON_SORT_EXEC", rows=40),
                # The container repartition: the UDF's input.
                _measured(
                    "UNKNOWN.PhotonShuffleExchangeSink",
                    rows=40,
                    PARTITIONING_TYPE="Hash",
                    SHUFFLE_ATTRIBUTES=["container_id"],
                ),
                _measured(
                    "PHOTON_BROADCAST_HASH_JOIN_EXEC",
                    rows=900,
                    metrics={"Hashed relation size": 4096},
                ),
                _measured(
                    "UNKNOWN.PhotonShuffleExchangeSink",
                    rows=900,
                    PARTITIONING_TYPE="Hash",
                    SHUFFLE_ATTRIBUTES=["container_id", "channel_id", "_pd_chunk"],
                ),
                _measured("SHUFFLE_QUERY_STAGE_EXEC", rows=900),
                _measured(
                    "PHOTON_PARQUET_FILE_SCAN_EXEC",
                    rows=1000,
                    SCAN_IDENTIFIER=_CHANNELS,
                    OUTPUT=_FULL,
                ),
                _measured(
                    "PHOTON_PARQUET_FILE_SCAN_EXEC",
                    rows=1000,
                    SCAN_IDENTIFIER=_CHANNELS,
                    OUTPUT=_FULL[:4],
                ),
                # The metadata: a small shuffle by container and a broadcast of its table.
                _measured(
                    "UNKNOWN.PhotonShuffleExchangeSink",
                    rows=3,
                    PARTITIONING_TYPE="Hash",
                    SHUFFLE_ATTRIBUTES=["container_id"],
                ),
                _measured(
                    "PHOTON_BROADCAST_HASH_JOIN_EXEC",
                    rows=3,
                    metrics={"Hashed relation size": 8192},
                ),
                _measured(
                    "PHOTON_PARQUET_FILE_SCAN_EXEC",
                    rows=3,
                    SCAN_IDENTIFIER="cat.sch.container_metrics",
                ),
                # Computes outside Photon.
                _measured("UNKNOWN.MapPartitions", rows=3),
            ],
            "source": "QUERY_EXECUTION_END",
        },
        # Another execution of the query, e.g. a write's read of the Delta log, outside Photon.
        {
            "nodes": [
                _measured("UNKNOWN.SerializeFromObject", rows=0),
                _measured("RDD_SCAN_EXEC", rows=0),
            ],
            "source": "QUERY_EXECUTION_END",
        },
    ],
}


def test_measures_of_a_query_profile():
    plan = bp.parse_query_profile("q2", json.loads(json.dumps(_MEASURED_PROFILE)))
    facts = bp.facts(plan, _CHANNELS)
    assert facts["channel_scan_rows"] == 2000
    assert facts["chunk_shuffle_rows"] == 900
    # Also the metadata's shuffle by container, a few rows per query.
    assert facts["container_shuffle_rows"] == 43
    assert facts["udf_time_s"] == 2.5
    assert facts["broadcast_bytes"] == 8192
    assert facts["photon_fallbacks"] == 1 and facts["op.fallback.raw.MapPartitions"] == 1


def test_measures_need_the_operators_metrics():
    # Without metrics, the measures are missing, not zero.
    profile = bp.parse_query_profile("q1", json.loads(json.dumps(_PROFILE)))
    facts = bp.facts(profile, _CHANNELS)
    for key in ("channel_scan_rows", "chunk_shuffle_rows", "udf_time_s"):
        assert key not in facts
    # No broadcast size is the largest one of none; no fallback here.
    assert facts["broadcast_bytes"] == 0 and facts["photon_fallbacks"] == 0
    # The job cluster's plan text has no metrics: no measures at all.
    text = bp.facts(_text_plan("1"), _CHANNELS)
    assert not set(_MEASURES) & set(text)


def test_aggregate_measures():
    plans = [
        bp.parse_query_profile(q, json.loads(json.dumps(_MEASURED_PROFILE))) for q in ("1", "2")
    ]
    columns, plan_map = bp.aggregate(plans, _CHANNELS)
    assert columns["channel_scan_rows"] == 4000 and columns["container_shuffle_rows"] == 86
    assert columns["max_broadcast_bytes"] == 8192 and columns["max_photon_fallbacks"] == 1
    assert plan_map["solve.sum.chunk_shuffle_rows"] == 1800
    assert plan_map["solve.sum.op.fallback.raw.MapPartitions"] == 2
    # The UDF's time varies between runs: no plan change.
    later = {**plan_map, "solve.sum.udf_time_s": 9.0}
    assert bp.diff(later, plan_map) == []


def test_check_pair():
    invariants = [("solve.sum.container_shuffle_rows", "<=")]
    pushdown = {"plan_incomplete": 0.0, "solve.sum.container_shuffle_rows": 40.0}
    pair = {"plan_incomplete": 0.0, "solve.sum.container_shuffle_rows": 900.0}
    assert bp.check_pair(invariants, pushdown, pair) == []
    assert bp.check_pair(invariants, pair, pushdown) == [
        "solve.sum.container_shuffle_rows = 900, expected <= 40"
    ]
    # Unverifiable: a pair recorded without the measure, or incomplete facts.
    (message,) = bp.check_pair(invariants, pushdown, {"plan_incomplete": 0.0})
    assert "not in the pair's plan facts" in message
    (message,) = bp.check_pair(invariants, {**pushdown, "plan_incomplete": 1.0}, pair)
    assert "plan facts incomplete" in message


_DETAIL_TEXT = """== Physical Plan ==
*(1) Project [a#1]
+- FlatMapGroupsInPandas [a#1], f(a#1)#2, [a#1]
   +- Exchange hashpartitioning(container_id#1L, 99), REPARTITION_BY_NUM
      +- BroadcastHashJoin [channel_id#2L], [channel_id#5L], Inner, BuildRight
         :- Exchange hashpartitioning(container_id#1L, channel_id#2L, _pd_chunk#3L, 200)
         :  +- FileScan parquet cat.sch.channels[container_id#1L,value#3] Batched
         +- Exchange SinglePartition, EXECUTOR_BROADCAST
            +- LocalTableScan [channel_id#5L]
"""


def _graph_node(node_id, name, **metrics):
    return {
        "nodeId": node_id,
        "nodeName": name,
        "metrics": [{"name": k.replace("_", " "), "value": v} for k, v in metrics.items()],
    }


# The shape of a Spark UI SQL execution with `details=true`: the plan text and the SQL graph's
# nodes, in the text's order by node id.
_DETAIL = {
    "planDescription": _DETAIL_TEXT,
    "nodes": [
        _graph_node(0, "Project"),
        _graph_node(
            1,
            "FlatMapGroupsInPandas",
            time_to_run_Python_workers="total (min, med, max (stageId: taskId))\n1.5 m (0 ms)",
        ),
        _graph_node(2, "Exchange", shuffle_records_written="1,234"),
        _graph_node(3, "BroadcastHashJoin", number_of_output_rows="5,000,000"),
        _graph_node(4, "Exchange", shuffle_records_written="5,000,000"),
        _graph_node(5, "Scan parquet cat.sch.channels", number_of_output_rows="6,000,000"),
        _graph_node(6, "Exchange", data_size="1.5 KiB"),
        _graph_node(7, "LocalTableScan", number_of_output_rows="3"),
    ],
}


def test_measures_of_a_spark_ui_execution():
    plan = bp.parse_spark_detail("1", json.loads(json.dumps(_DETAIL)))
    assert plan.measured and plan.complete
    facts = bp.facts(plan, _CHANNELS)
    assert facts["channel_scan_rows"] == 6_000_000
    assert facts["chunk_shuffle_rows"] == 5_000_000
    assert facts["container_shuffle_rows"] == 1234
    assert facts["udf_time_s"] == 90
    assert facts["broadcast_bytes"] == 1536
    # No Photon on the job cluster.
    assert "photon_fallbacks" not in facts


def test_spark_ui_metrics_need_matching_operators():
    detail = json.loads(json.dumps(_DETAIL))
    detail["nodes"] = [n for n in detail["nodes"] if n["nodeId"] != 6]
    plan = bp.parse_spark_detail("1", detail)
    assert not plan.measured and not set(_MEASURES) & set(bp.facts(plan, _CHANNELS))
    # The plan facts stay.
    assert bp.facts(plan, _CHANNELS)["chunk_shuffles"] == 1


@pytest.mark.parametrize(
    "detail, keys",
    [
        ("hashpartitioning(container_id, 99), REPARTITION_BY_NUM", ("container_id",)),
        (
            "hashpartitioning(cast(container_id as bigint), _pd_chunk, 200), ENSURE_REQUIREMENTS",
            ("cast(container_id as bigint)", "_pd_chunk"),
        ),
        ("SinglePartition, EXECUTOR_BROADCAST", None),
    ],
)
def test_hash_keys(detail, keys):
    # Of an exchange's arguments without expression ids, as the parsers pass them.
    assert bp._hash_keys(detail) == keys


def test_sync_shuffles_are_the_shuffles_of_samples_by_group_and_chunk():
    # The summary pivot also partitions by the chunk, but is no shuffle of the samples.
    keys = [bp.SYNC_KEYS, (*bp.SYNC_KEYS, "_groupingexpression"), ("container_id", "_ps_group")]
    operators = [
        bp.Operator(bp.SHUFFLE, detail=f"hashpartitioning({', '.join(k)}, 4)", keys=k, rows=10.0)
        for k in keys
    ]
    plan = bp.QueryPlan("1", operators, complete=True, measured=True)
    facts = bp.facts(plan, _CHANNELS)
    assert facts["sync_shuffles"] == 1 and facts["shuffles"] == 3
    assert facts["pushdown_passes"] == 1
    assert facts["sync_shuffle_rows"] == 10


@pytest.mark.parametrize(
    "tags, fallbacks",
    [
        # The projection of the UDF's output, listed directly before it.
        (["PROJECT_EXEC", "UNKNOWN.FlatMapGroupsInPandas"], [False, False]),
        # Another non-Photon operator before it, e.g. the end of a sibling's subtree.
        (["UNKNOWN.MapPartitions", "UNKNOWN.FlatMapGroupsInPandas"], [True, False]),
        (["PROJECT_EXEC", "PHOTON_SORT_EXEC"], [True, False]),
        # A reused subquery computes nothing: the subquery it reuses is counted where it runs.
        (["REUSED_SUBQUERY_EXEC", "SUBQUERY_EXEC"], [False, False]),
    ],
)
def test_photon_fallbacks(tags, fallbacks):
    assert bp._fallbacks(tags) == fallbacks


@pytest.mark.parametrize(
    "value, amount",
    [
        ("1,234", 1234),
        ("1.5 KiB", 1536),
        (
            "total (min, med, max (stageId: taskId))\n2.0 s (0 ms, 1 s, 1 s (stage 1.0: task 2))",
            2000,
        ),
        ("disabled", None),
        (None, None),
    ],
)
def test_spark_ui_metric_values(value, amount):
    assert bp._amount(value) == amount


@pytest.mark.parametrize(
    "state, complete, final",
    [
        ("EMPTY", True, True),
        ("IGNORED_SMALL_DURATION", True, True),
        ("IGNORED_LARGE_PLANS_SIZE", False, True),
        (None, False, False),
    ],
)
def test_query_profile_without_plans(state, complete, final):
    response = {"query_id": "q1", "plans_state": state}
    plan = bp.parse_query_profile("q1", response)
    assert not plan.operators and plan.complete is complete
    assert bp.profile_is_final(response) is final


def _text_plan(query_id, *, chunk=True, sync=False, udf=False, scans=2, narrow=0):
    lines = ["*(1) Project [a#1]"]
    if udf:
        lines.append("+- FlatMapGroupsInPandas [a#1], f(a#1)#2, [a#1]")
    if sync:
        lines.append(
            "+- Exchange hashpartitioning(container_id#1L, _ps_group#5, _ps_chunk#6L, 200)"
        )
    if chunk:
        lines.append("+- Exchange hashpartitioning(container_id#1L, _pd_chunk#2L, 200)")
        lines.append("+- ReusedExchange [a#1], Exchange hashpartitioning(_pd_chunk#2L, 200)")
    lines += ["+- FileScan parquet cat.sch.channels[container_id#1L,value#3] Batched"] * scans
    lines += ["+- FileScan parquet cat.sch.channels[container_id#1L,tstart#4] Batched"] * narrow
    return bp.parse_spark_plan_text(query_id, "\n".join(lines))


def test_aggregate_over_solve_and_chunk_queries():
    plans = [
        _text_plan("1"),
        _text_plan("2", udf=True, scans=3),
        _text_plan("3", chunk=False, scans=1),
        _text_plan("4", scans=0),
    ]
    plans[3].complete = False
    columns, plan_map = bp.aggregate(plans, _CHANNELS)
    assert columns["plan_queries"] == 4 and columns["solve_queries"] == 3
    assert columns["max_channel_scans"] == 3 and columns["max_python_udf_ops"] == 1
    assert columns["plan_complete"] == 0 and plan_map["plan_incomplete"] == 1
    assert plan_map["solve.count"] == 3 and plan_map["chunk.count"] == 2
    assert plan_map["chunk.min.chunk_reuses"] == 1 and plan_map["chunk.max.chunk_shuffles"] == 1
    assert plan_map["solve.sum.python_udf_ops"] == 1 and plan_map["solve.min.channel_scans"] == 1
    # Operator counts: max and sum only.
    assert plan_map["solve.max.op.raw.Project"] == 1 and "solve.min.op.raw.Project" not in plan_map
    assert plan_map["plan_failed"] == 0


def test_scan_budget_per_pushdown_pass():
    # Each pass (shuffle of the samples by chunk) may read once in full and once narrowly.
    plans = [
        _text_plan("1", scans=1, narrow=1),
        # Raw channels too: one more full read.
        _text_plan("2", scans=2, narrow=1),
        # No pass: every read is beyond the budget.
        _text_plan("3", chunk=False, scans=1, narrow=1),
    ]
    per_query = [bp.facts(p, _CHANNELS) for p in plans]
    assert [f["pushdown_passes"] for f in per_query] == [1, 1, 0]
    assert [f["extra_full_scans"] for f in per_query] == [0, 1, 1]
    assert [f["extra_narrow_scans"] for f in per_query] == [0, 0, 1]
    _, plan_map = bp.aggregate(plans, _CHANNELS)
    assert plan_map["chunk.max.extra_full_scans"] == 1
    assert plan_map["chunk.max.extra_narrow_scans"] == 0
    assert plan_map["solve.max.extra_narrow_scans"] == 1
    # The sync pass is a pass too: with the ordered pass and raw channels, one extra full read.
    both = bp.facts(_text_plan("5", sync=True, scans=3, narrow=2), _CHANNELS)
    assert (both["sync_shuffles"], both["pushdown_passes"]) == (1, 2)
    assert (both["extra_full_scans"], both["extra_narrow_scans"]) == (1, 0)
    # Scan widths unknown: no widths, no budget facts.
    unknown = bp.QueryPlan("4", [bp.Operator(bp.SCAN, table=_CHANNELS)])
    widths = {
        "channel_full_scans",
        "channel_narrow_scans",
        "extra_full_scans",
        "extra_narrow_scans",
    }
    assert not widths & set(bp.facts(unknown, _CHANNELS))


def test_failed_queries_are_counted_but_not_measured():
    # A failed query's plan may not be final; its retry is measured instead.
    failed = bp.QueryPlan("2", complete=False, failed=True)
    columns, plan_map = bp.aggregate([_text_plan("1"), failed], _CHANNELS)
    assert plan_map["plan_failed"] == 1 and plan_map["plan_incomplete"] == 0
    assert columns["plan_complete"] == 1 and columns["plan_queries"] == 2
    assert plan_map["solve.count"] == 1


def test_photon_share_from_the_query_metrics():
    plans = [_text_plan("1"), _text_plan("2", scans=0)]
    plans[0].task_time_ms, plans[0].photon_time_ms = 100.0, 75.0
    plans[1].task_time_ms, plans[1].photon_time_ms = 100.0, 25.0
    columns, plan_map = bp.aggregate(plans, _CHANNELS)
    # Of the solve queries; the scenario's share is a serverless metric of its own.
    assert plan_map["solve.photon_share"] == 0.75 and "photon_share" not in columns


def test_check_invariants():
    invariants = [
        bp.PlanInvariant("solve.count", ">=", 1),
        bp.PlanInvariant("solve.max.python_udf_ops", "==", 0),
        bp.PlanInvariant("chunk.min.chunk_reuses", ">=", 1),
    ]
    plan_map = {"plan_incomplete": 0.0, "solve.count": 2.0, "solve.max.python_udf_ops": 1.0}
    assert bp.check(invariants, plan_map) == [
        "solve.max.python_udf_ops = 1, expected == 0",
        "chunk.min.chunk_reuses >= 1: chunk.min.chunk_reuses not collected",
    ]
    # Incomplete facts never pass.
    incomplete = bp.check(invariants, {**plan_map, "plan_incomplete": 1.0})
    assert len(incomplete) == 3 and all("incomplete" in m for m in incomplete)
    assert len(bp.check(invariants, None)) == 3
    assert bp.check([], None) == []
    with pytest.raises(ValueError):
        bp.PlanInvariant("solve.count", "<", 1)


def test_diff_of_plan_maps():
    before = {"solve.max.sorts": 2.0, "solve.photon_share": 0.5, "solve.max.op.raw.X": 1.0}
    after = {"solve.max.sorts": 3.0, "solve.photon_share": 0.6, "solve.max.op.raw.Y": 1.0}
    assert bp.diff(after, before) == [
        "solve.max.op.raw.X 1→–",
        "solve.max.op.raw.Y –→1",
        "solve.max.sorts 2→3",
    ]
    assert bp.diff(after, None) == []


# --- the parser on real plans of pushed solves (local Spark) ----------------------------------


def _solve(spark, db, selections, enable_pushdown=True):
    solver = DefaultSolver(
        spark,
        enable_pushdown=enable_pushdown,
        pushdown_chunk_rows=SMALL_CHUNKS,
        config=_kvs_config(),
    )
    df = db.query.select(*selections(db.query)).solve(spark, solver=solver)
    df.collect()
    return df, bp.parse_spark_plan_text("1", _final_plan(df))


@pytest.mark.parametrize(
    "selections, native",
    [
        (lambda q: [(q.channel(channel_name="Engine RPM") > RPM_HIGH).alias("x")], True),
        (lambda q: [q.channel(channel_name="Engine RPM").resample(RATE).max().alias("x")], False),
    ],
)
def test_facts_agree_with_the_pushdown_tests(
    spark: SparkSession, key_value_store_db, selections, native
):
    df, plan = _solve(spark, key_value_store_db, selections)
    facts = bp.facts(plan, "channels")
    assert plan.complete
    assert facts["channel_scans"] == len(channel_data_scans(df)) == 2
    assert facts["shuffles"] == len(shuffles(df))
    assert facts["chunk_shuffles"] == sum(bp.CHUNK_KEY in s for s in shuffles(df)) == 1
    assert facts["chunk_reuses"] >= 1
    assert (facts["python_udf_ops"] == 0) == native
    # One pass, read once in full and once narrowly: within its budget.
    assert facts["pushdown_passes"] == 1
    assert (facts["extra_full_scans"], facts["extra_narrow_scans"]) == (0, 0)


def test_facts_without_pushdown(spark: SparkSession, key_value_store_db):
    df, plan = _solve(
        spark,
        key_value_store_db,
        lambda q: [(q.channel(channel_name="Engine RPM") > RPM_HIGH).alias("x")],
        enable_pushdown=False,
    )
    facts = bp.facts(plan, "channels")
    assert facts["channel_scans"] == len(channel_data_scans(df)) >= 1
    assert facts["chunk_shuffles"] == 0 and facts["python_udf_ops"] >= 1
    assert facts["pushdown_passes"] == 0 and facts["extra_narrow_scans"] == 0
