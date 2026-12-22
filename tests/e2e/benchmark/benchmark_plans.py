"""Facts about the executed Spark plans of a benchmark scenario, and the invariants they must meet.

Pure Python, so the notebooks and the unit tests import it alike. Two sources, normalized into one
operator model (`QueryPlan`):

- Job cluster: the physical plan text of each SQL execution (Spark UI REST API), the final plan
  of adaptive query execution (`parse_spark_plan_text`).
- Serverless: the query profile of each query in the query history (`parse_query_profile`).

A *solve query* is a query whose plan scans the channel-data table. Facts are counts per query
(`facts`), plus measures from the operators' metrics where the source has them (`measures`); a
scenario aggregates them over its solve queries, and over the solve queries with a chunk shuffle of
the pushdown pipeline (`aggregate`), so that bounds hold however many batches a report has. `check`
evaluates the invariants a scenario declares (`PlanInvariant`), `check_pair` those between a
pushdown scenario and its pair.
"""

import re
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone

#: Column of the pushdown pipeline's chunk id: its hash shuffles partition by it.
CHUNK_KEY = "_pd_chunk"
#: Keys of the sync pass's one shuffle of a group's samples: container, group and chunk.
SYNC_KEYS = ("container_id", "_ps_group", "_ps_chunk")
#: The channel data's value column: scans reading it are full scans.
VALUE_COLUMN = "value"
#: The container column: a shuffle by it alone is the container repartition.
CONTAINER_KEY = "container_id"

#: Normalized names of the operators the facts count. `SINGLE` is an exchange into one partition
#: (e.g. before a limit); executor broadcasts are `BROADCAST` on the job cluster, but `SINGLE` on
#: serverless, whose query profiles don't tell them apart.
SCAN, SHUFFLE, SINGLE, BROADCAST = (
    "Scan",
    "Exchange",
    "SinglePartitionExchange",
    "BroadcastExchange",
)
REUSED, SORT, WINDOW = "ReusedExchange", "Sort", "Window"
SMJ, BHJ, PYTHON = "SortMergeJoin", "BroadcastHashJoin", "PythonUDF"

# Operator names to normalized ones: (pattern on the Spark name, normalized name), in order; the
# first match wins. Names without a match keep their raw name (`op.raw.<name>`).
_NAMES = [
    (re.compile(r"Reused\w*Exchange"), REUSED),
    (re.compile(r"\w*BroadcastExchange(Sink)?"), BROADCAST),
    # Photon's shuffle is a sink (writing) and a source or map stage (reading): the sink counts.
    (re.compile(r"(Shuffle)?Exchange|PhotonShuffleExchange(Sink)?"), SHUFFLE),
    (re.compile(r"\w*Scan"), SCAN),
    (re.compile(r"(Photon)?Sort"), SORT),
    (re.compile(r"(Photon)?Window"), WINDOW),
    (re.compile(r"(Photon)?SortMergeJoin"), SMJ),
    (re.compile(r"(Photon)?BroadcastHashJoin"), BHJ),
    (
        re.compile(
            r"\w*(InPandas|InArrow|EvalPython|EvalPythonUDTF|PythonUDF|PythonUDTF|PythonRunner)"
        ),
        PYTHON,
    ),
]
#: Normalized names that are facts of their own, by fact.
_COUNTED = {
    "shuffles": SHUFFLE,
    "single_exchanges": SINGLE,
    "broadcasts": BROADCAST,
    "reused_exchanges": REUSED,
    "sorts": SORT,
    "windows": WINDOW,
    "smj": SMJ,
    "bhj": BHJ,
    "python_udf_ops": PYTHON,
}
#: Facts every query has (zero when absent), so that `min` and the bounds see them.
COUNT_FACTS = [
    "channel_scans",
    *_COUNTED,
    "chunk_shuffles",
    "chunk_reuses",
    "sync_shuffles",
    "pushdown_passes",
]
#: Statistics of the facts per subset of queries; operator counts (`op.*`) get `max` and `sum`.
_STATS = {"max": max, "min": min, "sum": sum}
_OP_STATS = ("max", "sum")
#: Result columns from the `measures`, by their `plan` key.
MEASURE_COLUMNS = {
    "channel_scan_rows": "solve.sum.channel_scan_rows",
    "container_shuffle_rows": "solve.sum.container_shuffle_rows",
    "max_broadcast_bytes": "solve.max.broadcast_bytes",
    "max_photon_fallbacks": "solve.max.photon_fallbacks",
}
#: Suffixes of `plan` keys measured from time, which differ between runs: `diff` skips them.
_VARYING = ("photon_share", "udf_time_s")
#: The query subsets facts are aggregated over.
SOLVE, CHUNK = "solve", "chunk"


def normalize(raw_name: str) -> str:
    """The normalized name of an operator, or `raw.<raw name>` if the facts don't know it."""
    for pattern, name in _NAMES:
        if pattern.fullmatch(raw_name):
            return name
    return f"raw.{raw_name}"


@dataclass(frozen=True)
class Operator:
    """One operator of an executed plan.

    Attributes
    ----------
    name : str
        Normalized name (`normalize`).
    table : str, optional
        The table a scan reads.
    columns : tuple of str, optional
        The columns a scan reads; `None` when the source doesn't tell.
    detail : str
        What identifies the operator's data, without expression ids: an exchange's partitioning,
        the partitioning of the exchange a reused exchange reuses, or its output columns.
    keys : tuple of str, optional
        The columns a hash exchange partitions by.
    rows : float, optional
        Rows a scan read or an exchange wrote, from the operator's metrics.
    size_bytes : float, optional
        Bytes of a broadcast join's build side.
    time_ms : float, optional
        Milliseconds a pandas UDF operator ran its Python workers.
    fallback : bool, optional
        Ran outside Photon, though it computes; `None` where the source doesn't tell.
    execution : int
        Index of the query's Spark execution it belongs to.
    """

    name: str
    table: str | None = None
    columns: tuple[str, ...] | None = None
    detail: str = ""
    keys: tuple[str, ...] | None = None
    rows: float | None = None
    size_bytes: float | None = None
    time_ms: float | None = None
    fallback: bool | None = None
    execution: int = 0


@dataclass
class QueryPlan:
    """The executed plan of one query (SQL execution or query-history query).

    `complete` is false when the plan could not be read in full (still running, not final,
    too large to keep); a query-history query without a plan (e.g. a metadata query) has no
    operators and is complete. `failed` marks a query that failed: it is counted, but its plan
    is not part of the facts (its retry is). The task times are known on serverless only.
    `measured` tells that the operators carry their metrics (`measures`).
    """

    id: str
    operators: list[Operator] = field(default_factory=list)
    complete: bool = True
    failed: bool = False
    task_time_ms: float = 0.0
    photon_time_ms: float = 0.0
    measured: bool = False


def _same_table(table: str | None, channel_table: str) -> bool:
    if not table:
        return False
    a, b = table.replace("`", "").lower(), channel_table.replace("`", "").lower()
    return a == b or a.endswith("." + b) or b.endswith("." + a)


def _exchange(partitioning: str) -> str:
    """The normalized name of an exchange with the given partitioning.

    Spark's arguments (`hashpartitioning(...)`, `SinglePartition, EXECUTOR_BROADCAST`) or a
    query profile's `PARTITIONING_TYPE` (`Hash`, `Single`, `Broadcast`).
    """
    partitioning = partitioning.lstrip()
    if "EXECUTOR_BROADCAST" in partitioning or partitioning.startswith("Broadcast"):
        return BROADCAST
    if partitioning.startswith("Single"):
        return SINGLE
    return SHUFFLE


# --- job cluster: plan text -----------------------------------------------------------------

_IDS = re.compile(r"#\d+L?")
_TREE = re.compile(r"^[\s:|+\-]*(\*\(\d+\)\s*)?")
_SCAN = re.compile(r"^\w*Scan\s+\w+\s+([\w.`]+)\[([^\]]*)\]")
# Formatted plans (Databricks): a tree of `Name (id)` lines, then a section per operator.
_SECTION = re.compile(r"^\((\d+)\) ([^\n]*)\n(.*?)(?=\n\n|\Z)", re.M | re.S)
_SECTION_START = re.compile(r"^\(\d+\) ")
_TREE_NODE = re.compile(r"^(?P<indent>[\s:|+\-]*)(?:\*\s*)?\S[^\n]*? \((?P<id>\d+)\)")
_NAME = re.compile(r"[A-Za-z]\w*")
_ARGUMENTS = re.compile(r"^Arguments: (.*)$", re.M)
_SECTION_SCAN = re.compile(r"^\w*Scan \w+ (\S+)$")
_OUTPUT = re.compile(r"^Output \[\d+\]: \[(.*)\]$", re.M)
_REUSES = re.compile(r"Reuses operator id: (\d+)")


def parse_spark_plan_text(query_id: str, text: str) -> QueryPlan:
    """The operators of a physical plan as Spark prints it (Spark UI, `explain`).

    Formatted plans (as the Databricks Spark UI prints them) are read from their operator
    sections, other plans from their tree. Only the final plans of adaptive query execution
    count, subqueries included; a plan that isn't final, or text without any operator (e.g. a
    plan the Spark UI didn't return), is incomplete.
    """
    sections = {m.group(1): (m.group(2), m.group(3)) for m in _SECTION.finditer(text)}
    if sections:
        return _parse_formatted(query_id, text, sections)
    return _parse_tree(query_id, text)


def _final_ids(text: str) -> list[str]:
    """Ids of the tree lines of a formatted plan that belong to final plans, in order."""
    ids: dict[str, None] = {}
    final, in_section = True, False
    for line in text.splitlines():
        if in_section:
            in_section = bool(line.strip())
            continue
        if _SECTION_START.match(line):
            in_section = True
            continue
        if "== Final Plan ==" in line:
            final = True
            continue
        if "== Initial Plan ==" in line:
            final = False
            continue
        node = _TREE_NODE.match(line)
        if node is None:
            continue
        if not node.group("indent"):
            # A tree of its own (the plan, a subquery): final unless adaptive and not yet.
            final = True
        if final:
            ids.setdefault(node.group("id"))
    return list(ids)


def _parse_formatted(query_id, text, sections) -> QueryPlan:
    def arguments(body: str) -> str:
        match = _ARGUMENTS.search(body)
        return _IDS.sub("", match.group(1)) if match else ""

    operators, complete = [], True
    for node_id in _final_ids(text) or list(sections):
        if node_id not in sections:
            continue
        header, body = sections[node_id]
        raw = _NAME.match(header)
        raw = raw.group(0) if raw else "Unknown"
        if raw == "AdaptiveSparkPlan":
            complete = complete and "isFinalPlan=true" in body
        scan = _SECTION_SCAN.match(header)
        if scan:
            output = _OUTPUT.search(body)
            columns = None
            if output:
                columns = tuple(c.strip() for c in _IDS.sub("", output.group(1)).split(","))
            operators.append(Operator(SCAN, table=scan.group(1), columns=columns))
            continue
        name = normalize(raw)
        detail = arguments(body)
        if name == SHUFFLE:
            name = _exchange(detail)
        elif name == REUSED:
            reused = _REUSES.search(header)
            if reused and reused.group(1) in sections:
                detail = arguments(sections[reused.group(1)][1])
        operators.append(Operator(name, detail=detail, keys=_hash_keys(detail)))
    return QueryPlan(query_id, operators, complete=complete and bool(operators))


def _tree_section(text: str) -> tuple[list[str], bool]:
    """The lines of the final physical plan of a tree, and whether it is final."""
    lines = text.splitlines()
    if "== Physical Plan ==" in lines:
        lines = lines[lines.index("== Physical Plan ==") + 1 :]
        end = next((i for i, line in enumerate(lines) if line.startswith("== ")), len(lines))
        lines = lines[:end]
    adaptive = any("AdaptiveSparkPlan" in line for line in lines[:2])
    if not adaptive:
        return lines, True
    final = any("isFinalPlan=true" in line for line in lines[:2])
    start = next((i for i, line in enumerate(lines) if "== Final Plan ==" in line), None)
    if start is None:
        return lines, False
    # The plan's own initial plan is at the column of its final plan; nested adaptive subqueries
    # have theirs further in, and their operators below it until the tree moves back out.
    column = lines[start].index("== Final Plan ==")
    section, nested = [], None
    for line in lines[start + 1 :]:
        marker = line.find("== Initial Plan ==")
        if marker == column:
            break
        if nested is not None and _content_column(line) >= nested:
            continue
        nested = marker if marker >= 0 else None
        if nested is None:
            section.append(line)
    return section, final


def _content_column(line: str) -> int:
    """Column of the first character of a tree line after its tree prefix (`:`, `+-`, spaces)."""
    return len(line) - len(line.lstrip(" :|+-"))


def _parse_tree(query_id: str, text: str) -> QueryPlan:
    lines, final = _tree_section(text)
    operators = []
    for line in lines:
        body = _IDS.sub("", _TREE.sub("", line).strip())
        match = _NAME.match(body)
        if not match or body.startswith("=="):
            continue
        detail = body[match.end() :].strip()
        scan = _SCAN.match(body)
        if scan:
            columns = tuple(c.strip() for c in scan.group(2).split(",") if c.strip())
            operators.append(Operator(SCAN, table=scan.group(1), columns=columns, detail=detail))
            continue
        name = normalize(match.group(0))
        if name == SHUFFLE:
            name = _exchange(detail)
        operators.append(Operator(name, detail=detail, keys=_hash_keys(detail)))
    return QueryPlan(query_id, operators, complete=final and bool(operators))


def _hash_keys(detail: str) -> tuple[str, ...] | None:
    """The keys of a `hashpartitioning(...)` in an exchange's arguments, without its count."""
    start = detail.find("hashpartitioning(")
    if start < 0:
        return None
    keys, key, depth = [], "", 0
    for char in detail[start + len("hashpartitioning(") :]:
        if depth == 0 and char in ",)":
            keys.append(key.strip())
            key = ""
            if char == ")":
                break
            continue
        depth += {"(": 1, ")": -1}.get(char, 0)
        key += char
    return tuple(k for k in keys if k and not k.isdigit())


# --- job cluster: operator metrics ---------------------------------------------------------------

_UNITS = {
    "B": 1,
    "KiB": 2**10,
    "MiB": 2**20,
    "GiB": 2**30,
    "TiB": 2**40,
    "ms": 1,
    "s": 1e3,
    "m": 6e4,
    "h": 3.6e6,
    "d": 8.64e7,
}
_AMOUNT = re.compile(r"^([\d,]+(?:\.\d+)?)\s*([A-Za-z]*)")


def _amount(value: str | None) -> float | None:
    """A Spark UI metric value in its base unit (rows, bytes, ms); a total where it has one."""
    if value is None:
        return None
    value = value.split("\n")[-1] if value.startswith("total") else value
    match = _AMOUNT.match(value.strip())
    if not match or match.group(2) not in ("", *_UNITS):
        return None
    return float(match.group(1).replace(",", "")) * _UNITS.get(match.group(2), 1)


#: The operators whose metrics the SQL graph gives, by kind of normalized name.
_KINDS = {
    SCAN: SCAN,
    SHUFFLE: "exchange",
    SINGLE: "exchange",
    BROADCAST: "exchange",
    PYTHON: PYTHON,
}
#: The SQL-graph metric of each kind's measure; a broadcast exchange's is its size.
_GRAPH_METRICS = {
    SCAN: ("rows", "number of output rows"),
    "exchange": ("rows", "shuffle records written"),
    BROADCAST: ("size_bytes", "data size"),
    PYTHON: ("time_ms", "time to run Python workers"),
}


def parse_spark_detail(query_id: str, detail: Mapping) -> QueryPlan:
    """The plan text's operators of a Spark UI SQL execution (`details=true`), with the metrics
    of the SQL graph's scans, exchanges and pandas UDFs in order; none if their counts differ."""
    plan = parse_spark_plan_text(query_id, detail.get("planDescription") or "")
    nodes = sorted(detail.get("nodes") or [], key=lambda n: n.get("nodeId", 0))
    if not nodes:
        return plan
    text = [(i, _KINDS.get(o.name)) for i, o in enumerate(plan.operators)]
    text = [(i, kind) for i, kind in text if kind]
    graph = [(n, _KINDS.get(normalize((n.get("nodeName") or "").split(" ")[0]))) for n in nodes]
    graph = [(n, kind) for n, kind in graph if kind]
    if [k for _, k in text] != [k for _, k in graph]:
        print(f"plan of {query_id}: the SQL graph doesn't match the plan text, no measures")
        return plan
    operators = list(plan.operators)
    for (i, kind), (node, _) in zip(text, graph, strict=True):
        op = operators[i]
        attr, name = _GRAPH_METRICS[BROADCAST if op.name == BROADCAST else kind]
        value = next(
            (m.get("value") for m in node.get("metrics") or [] if m.get("name") == name), None
        )
        operators[i] = replace(op, **{attr: _amount(value)})
    return replace(plan, operators=operators, measured=True)


def submission_ms(submission_time: str) -> int:
    """Epoch milliseconds of a Spark UI `submissionTime`, e.g. `2026-11-27T13:17:43.164GMT`."""
    parsed = datetime.strptime(submission_time.removesuffix("GMT"), "%Y-%m-%dT%H:%M:%S.%f")
    return int(parsed.replace(tzinfo=timezone.utc).timestamp() * 1000)


def block_executions(
    executions: Sequence[Mapping], start_ms: int, end_ms: int, retained: int
) -> tuple[list[Mapping], bool]:
    """The Spark UI's SQL executions submitted in a measured block, and whether some may be gone.

    *executions* are all the Spark UI retains, at most *retained*. Spark drops the executions
    that finished first: when it holds that many and none of them finished before the block
    started, executions of the block may have been dropped.
    """
    times = [(submission_ms(e["submissionTime"]), e) for e in executions]
    selected = [e for t, e in sorted(times, key=lambda x: x[0]) if start_ms <= t <= end_ms]
    finished_before = any(
        e.get("status") != "RUNNING" and t + (e.get("duration") or 0) < start_ms for t, e in times
    )
    evicted = len(executions) >= retained and not finished_before
    return selected, evicted


# --- serverless: query profile ----------------------------------------------------------------

#: `plans_state` of a query-history query whose plans are final: they exist, or there are none
#: to keep (no plan, too short, not a Spark plan). Too large plans aren't kept: incomplete.
PROFILE_STATES = {
    "EXISTS": True,
    "EMPTY": True,
    "IGNORED_SMALL_DURATION": True,
    "IGNORED_SPARK_PLAN_TYPE": True,
    "IGNORED_LARGE_PLANS_SIZE": False,
}


def profile_is_final(response: Mapping) -> bool:
    """Whether a query-history response has its final plans (`PROFILE_STATES`)."""
    return response.get("plans_state") in PROFILE_STATES


def _metadata(node: Mapping) -> dict:
    return {m.get("key"): m.get("value", m.get("values")) for m in node.get("meta_data") or []}


def _profile_name(tag: str) -> str:
    """The normalized name of a query-profile tag.

    Tags `UNKNOWN.<name>` carry the Spark name; others spell it in capitals with an `_EXEC`
    suffix (`PHOTON_SORT_EXEC` is `PhotonSort`).
    """
    if tag.startswith("UNKNOWN."):
        return normalize(tag.removeprefix("UNKNOWN."))
    return normalize("".join(w.capitalize() for w in tag.removesuffix("_EXEC").split("_")))


def _names(values) -> tuple[str, ...]:
    return tuple(str(v) for v in values or ())


#: Query-profile tags outside Photon that don't compute: wrappers, stages, transitions, commands.
_STRUCTURAL_TAGS = {
    "EXECUTED_COMMAND_EXEC",
    "UNKNOWN.AtomicReplaceTableAsSelect",
    "UNKNOWN.OverwriteByExpressionExecV1",
    "ADAPTIVE_SPARK_PLAN_EXEC",
    "RESULT_QUERY_STAGE_EXEC",
    "SHUFFLE_QUERY_STAGE_EXEC",
    "BROADCAST_QUERY_STAGE_EXEC",
    "REUSED_EXCHANGE_EXEC",
    "SUBQUERY_EXEC",
    "REUSED_SUBQUERY_EXEC",
    "COLLECT_LIMIT_EXEC",
    "WHOLE_STAGE_CODEGEN_EXEC",
    "UNKNOWN.ColumnarToRow",
}
_HASHED_RELATION_SIZE = "Hashed relation size"
_PYTHON_TIME = "Time to run Python workers"


def _in_photon(tag: str) -> bool:
    return tag.startswith("PHOTON_") or tag.startswith("UNKNOWN.Photon")


def _metric(node: Mapping, label: str) -> float | None:
    value = next(
        (m.get("value") for m in node.get("metrics") or [] if m.get("label") == label), None
    )
    return None if value is None else float(value)


def _fallbacks(tags: Sequence[str]) -> list[bool]:
    """Per node, listed parent first: computes outside Photon, apart from a pandas UDF and the
    projection of its output listed directly before it."""
    python = [_profile_name(t) == PYTHON for t in tags]
    result = [
        not _in_photon(t) and t not in _STRUCTURAL_TAGS and not p
        for t, p in zip(tags, python, strict=True)
    ]
    for i, is_python in enumerate(python):
        if is_python and i and tags[i - 1] == "PROJECT_EXEC":
            result[i - 1] = False
    return result


def parse_query_profile(query_id: str, response: Mapping) -> QueryPlan:
    """The operators of a query from the query history (`include_plans=true`).

    Every plan of the query (one per Spark execution) counts. Scans name their table
    (`SCAN_IDENTIFIER`) and columns (`OUTPUT`); a shuffle's partitioning is its
    `PARTITIONING_TYPE` and `SHUFFLE_ATTRIBUTES`; a reused exchange is identified by its output.
    Operators carry their metrics for `measures`.
    """
    state = response.get("plans_state")
    if state not in PROFILE_STATES:
        return QueryPlan(query_id, complete=False)
    operators = []
    for execution, plan in enumerate(response.get("plans") or []):
        nodes = plan.get("nodes") or []
        fallbacks = _fallbacks([node.get("tag") or "" for node in nodes])
        for node, fallback in zip(nodes, fallbacks, strict=True):
            name, md = _profile_name(node.get("tag") or ""), _metadata(node)
            rows = (node.get("key_metrics") or {}).get("rows_num")
            rows = None if rows is None else float(rows)
            if name == SCAN:
                columns = _names(md["OUTPUT"]) if md.get("OUTPUT") is not None else None
                operators.append(
                    Operator(
                        SCAN,
                        table=md.get("SCAN_IDENTIFIER"),
                        columns=columns,
                        rows=rows,
                        fallback=fallback,
                        execution=execution,
                    )
                )
                continue
            detail, keys, size, time_ms = "", None, None, None
            if name == SHUFFLE:
                kind = str(md.get("PARTITIONING_TYPE") or "")
                name = _exchange(kind)
                keys = _names(md.get("SHUFFLE_ATTRIBUTES"))
                detail = f"{kind} {list(keys)}"
            elif name == REUSED:
                detail = f"output {list(_names(md.get('OUTPUT')))}"
            elif name == BHJ:
                size = _metric(node, _HASHED_RELATION_SIZE)
            elif name == PYTHON:
                time_ms = _metric(node, _PYTHON_TIME)
            operators.append(
                Operator(
                    name,
                    detail=detail,
                    keys=keys,
                    rows=rows,
                    size_bytes=size,
                    time_ms=time_ms,
                    fallback=fallback,
                    execution=execution,
                )
            )
    return QueryPlan(query_id, operators, complete=PROFILE_STATES[state], measured=True)


# --- facts ------------------------------------------------------------------------------------


def facts(plan: QueryPlan, channel_table: str) -> dict[str, float]:
    """Counts of one query's operators: `COUNT_FACTS`, the channel scans by width and `op.*`,
    plus its `measures`.

    `pushdown_passes` counts the pushdown pipeline's shuffles of the samples: by chunk in the
    ordered pass (`chunk_shuffles`), by group and chunk in the sync pass (`sync_shuffles`). Each
    pass may read the channel data once in full and once narrowly (its chunk bounds):
    `extra_full_scans` and `extra_narrow_scans` are the scans beyond that. They,
    `channel_full_scans` (reading `VALUE_COLUMN`) and `channel_narrow_scans` are only present when
    every channel scan's columns are known.
    """
    result = dict.fromkeys(COUNT_FACTS, 0.0)
    scans = [o for o in plan.operators if o.name == SCAN and _same_table(o.table, channel_table)]
    result["channel_scans"] = float(len(scans))
    if scans and all(o.columns is not None for o in scans):
        full = sum(VALUE_COLUMN in o.columns for o in scans)
        result["channel_full_scans"] = float(full)
        result["channel_narrow_scans"] = float(len(scans) - full)
    names = Counter(o.name for o in plan.operators)
    for fact, name in _COUNTED.items():
        result[fact] = float(names.get(name, 0))
    for fact, name in (("chunk_shuffles", SHUFFLE), ("chunk_reuses", REUSED)):
        result[fact] = float(sum(o.name == name and CHUNK_KEY in o.detail for o in plan.operators))
    result["sync_shuffles"] = float(sum(_sync_shuffle(o) for o in plan.operators))
    passes = result["pushdown_passes"] = result["chunk_shuffles"] + result["sync_shuffles"]
    if "channel_full_scans" in result:
        result["extra_full_scans"] = result["channel_full_scans"] - passes
        result["extra_narrow_scans"] = result["channel_narrow_scans"] - passes
    for name, count in names.items():
        result[f"op.{name}"] = float(count)
    result.update(measures(plan, channel_table))
    return result


def _sync_shuffle(operator: Operator) -> bool:
    """Whether *operator* is the sync pass's shuffle of samples (`SYNC_KEYS`)."""
    return operator.name == SHUFFLE and tuple(operator.keys or ()) == SYNC_KEYS


def _total(values) -> float | None:
    """The sum of *values*; `None` if one of them is unknown."""
    values = list(values)
    return None if any(v is None for v in values) else float(sum(values))


def measures(plan: QueryPlan, channel_table: str) -> dict[str, float]:
    """One query's measures from its operators' metrics, missing where a metric is; fallbacks
    only in the executions that read the channel data, also as `op.fallback.<name>`."""
    if not plan.measured:
        return {}
    ops = plan.operators
    solving = {o.execution for o in ops if o.name == SCAN and _same_table(o.table, channel_table)}
    shuffles = [o for o in ops if o.name == SHUFFLE]
    udf_ms = _total(o.time_ms for o in ops if o.name == PYTHON)
    values = {
        "channel_scan_rows": _total(
            o.rows for o in ops if o.name == SCAN and _same_table(o.table, channel_table)
        ),
        "chunk_shuffle_rows": _total(o.rows for o in shuffles if CHUNK_KEY in (o.keys or ())),
        "sync_shuffle_rows": _total(o.rows for o in shuffles if _sync_shuffle(o)),
        "container_shuffle_rows": _total(
            o.rows for o in shuffles if tuple(o.keys or ()) == (CONTAINER_KEY,)
        ),
        "udf_time_s": None if udf_ms is None else udf_ms / 1000,
        "broadcast_bytes": max((o.size_bytes for o in ops if o.size_bytes is not None), default=0),
    }
    if any(o.fallback is not None for o in ops):
        fallbacks = [o for o in ops if o.fallback and o.execution in solving]
        values["photon_fallbacks"] = len(fallbacks)
        for name, count in Counter(o.name for o in fallbacks).items():
            values[f"op.fallback.{name}"] = count
    return {k: float(v) for k, v in values.items() if v is not None}


def _photon_share(plans: Sequence[QueryPlan]) -> float | None:
    task = sum(p.task_time_ms for p in plans)
    photon = sum(p.photon_time_ms for p in plans)
    return photon / task if task else None


def aggregate(
    plans: Sequence[QueryPlan], channel_table: str
) -> tuple[dict[str, float], dict[str, float]]:
    """A scenario's plan facts: result columns and the `plan` map.

    The map has `<subset>.count`, `<subset>.<stat>.<fact>` for subsets `solve` (queries scanning
    the channel data) and `chunk` (of those, the ones with a chunk shuffle), `plan_incomplete`,
    `plan_failed`, and `solve.photon_share` where the plans carry time metrics.
    """
    # Failed queries are counted only: their plans may not be final, their retries are measured.
    measured = [p for p in plans if not p.failed]
    per_query = [(p, facts(p, channel_table)) for p in measured]
    solve = [(p, f) for p, f in per_query if f["channel_scans"] > 0]
    chunk = [(p, f) for p, f in solve if f["chunk_shuffles"] > 0]
    plan_map: dict[str, float] = {
        "plan_incomplete": float(sum(not p.complete for p in measured)),
        "plan_failed": float(len(plans) - len(measured)),
    }
    for subset, members in ((SOLVE, solve), (CHUNK, chunk)):
        plan_map[f"{subset}.count"] = float(len(members))
        keys = sorted({k for _, f in members for k in f})
        for key in keys:
            # A fact missing from a query is unknown there, not zero: no statistic then.
            if key.startswith("op."):
                values, stats = [f.get(key, 0.0) for _, f in members], _OP_STATS
            else:
                values, stats = [f[key] for _, f in members if key in f], _STATS
                if len(values) < len(members):
                    continue
            for stat in stats:
                plan_map[f"{subset}.{stat}.{key}"] = float(_STATS[stat](values))
    share = _photon_share([p for p, _ in solve])
    if share is not None:
        plan_map["solve.photon_share"] = share
    columns = {
        "plan_queries": float(len(plans)),
        "solve_queries": float(len(solve)),
        "plan_complete": float(all(p.complete for p in measured)),
    }
    for column, key in (
        ("max_channel_scans", "solve.max.channel_scans"),
        ("max_shuffles", "solve.max.shuffles"),
        ("max_python_udf_ops", "solve.max.python_udf_ops"),
        *MEASURE_COLUMNS.items(),
    ):
        if key in plan_map:
            columns[column] = plan_map[key]
    return columns, plan_map


# --- invariants -------------------------------------------------------------------------------

_OPS = {
    "<=": lambda a, b: a <= b,
    ">=": lambda a, b: a >= b,
    "==": lambda a, b: a == b,
}


@dataclass(frozen=True)
class PlanInvariant:
    """A bound on a key of the `plan` map.

    E.g. `PlanInvariant("solve.max.python_udf_ops", "==", 0)`: no solve query runs a Python UDF.
    """

    key: str
    op: str
    bound: float

    def __post_init__(self):
        if self.op not in _OPS:
            raise ValueError(f"unknown comparison {self.op!r}; use one of {sorted(_OPS)}")

    def describe(self) -> str:
        return f"{self.key} {self.op} {self.bound:g}"


def check(invariants: Sequence[PlanInvariant], plan_map: Mapping[str, float] | None) -> list[str]:
    """The broken invariants, violated or unverifiable, as messages.

    Plan facts that are incomplete (`plan_incomplete`), or a key the map lacks, make an
    invariant unverifiable: a missing fact never passes.
    """
    if not invariants:
        return []
    if plan_map is None or plan_map.get("plan_incomplete", 1) > 0:
        return [f"{i.describe()}: plan facts incomplete" for i in invariants]
    broken = []
    for invariant in invariants:
        value = plan_map.get(invariant.key)
        if value is None:
            broken.append(f"{invariant.describe()}: {invariant.key} not collected")
        elif not _OPS[invariant.op](value, invariant.bound):
            broken.append(
                f"{invariant.key} = {value:g}, expected {invariant.op} {invariant.bound:g}"
            )
    return broken


def check_pair(
    invariants: Sequence[tuple[str, str]],
    plan_map: Mapping[str, float] | None,
    pair_map: Mapping[str, float] | None,
) -> list[str]:
    """The broken `(key, comparison)` invariants of a pushdown scenario's `plan` map, bounded by
    its pair's, as in `check`; unverifiable where the pair's facts lack the key."""
    known = pair_map is not None and pair_map.get("plan_incomplete", 1) == 0
    unknown = [
        f"{key} {op} pair: not in the pair's plan facts"
        for key, op in invariants
        if not known or key not in pair_map
    ]
    bounds = [
        PlanInvariant(key, op, pair_map[key])
        for key, op in invariants
        if known and key in pair_map
    ]
    return unknown + check(bounds, plan_map)


def diff(actual: Mapping[str, float] | None, expected: Mapping[str, float] | None) -> list[str]:
    """Keys of two `plan` maps that differ, as `key a→b` (added or removed keys too)."""
    if not actual or not expected:
        return []
    changed = []
    for key in sorted(set(actual) | set(expected)):
        a, b = expected.get(key), actual.get(key)
        if key.endswith(_VARYING) and a is not None and b is not None:
            continue
        if a != b:
            changed.append(f"{key} {_fmt(a)}→{_fmt(b)}")
    return changed


def _fmt(value: float | None) -> str:
    return "–" if value is None else f"{value:g}"
