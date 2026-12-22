"""Random parity of the sync pass against pandas: cases, data and a pipeline-level runner,
used by ``sync_parity_test.py`` and the code-size tests of ``pipeline_test.py``."""

from __future__ import annotations

import dataclasses
import math
import zlib
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field

import numpy as np
import pyspark.sql.functions as F
import pyspark.sql.types as T
from pyspark.sql import DataFrame

from impulse_query_engine.analyze.metadata.tag_expression import TagSelector
from impulse_query_engine.analyze.metadata.time_series_expression import TimeSeriesSelector
from impulse_query_engine.analyze.query.optimizer import (
    FACTOR_COL,
    FEEDS_COL,
    VARIANTS_COL,
    PushdownContext,
    PushdownPlan,
    QueryOptimizer,
    VARIANT_COL,
    apply_pushdowns,
    finish_rows,
    with_raw_fallback,
)
from impulse_query_engine.analyze.query.solvers.default_solver import TimeSeriesCache
from impulse_query_engine.analyze.query.solvers.solver_config import SolverConfig
from impulse_query_engine.model.series.intervals import Intervals
from impulse_query_engine.model.series.sample_series import SampleSeries

CONFIG = SolverConfig()
NAMES = ("a", "b", "c", "d")
#: ns-epoch longs above 2**53, with an odd offset that doubles round.
_NS_BASE = 1_774_000_000_000_000_000 + 333


def sel(name: str, alias: bool = False) -> TimeSeriesSelector:
    """The selector of channel *name*; aliased selectors compare converted values."""
    return TimeSeriesSelector(TagSelector("channel_name") == name, uses_alias=alias)


#: A selector by channel name and alias flag, as a case builds its expressions.
Selectors = Callable[..., TimeSeriesSelector]


@dataclass(frozen=True)
class Case:
    """Expressions solved together, built on selectors of the channels ``a`` to ``d``, and the
    conversion factors of aliased channels by name.

    ``inner_points``: whether the case is exact on series with zero-duration samples inside
    them; trees of three or more leaves can miss the closed last point there (decision 4).
    ``inner_nan_ends``: whether it is exact on series with NaN ends inside them; trees nested on
    the right can differ there.  Both are outside the input contract.
    """

    build: Callable[[Selectors], list]
    factors: Mapping[str, float] = field(default_factory=dict)
    inner_points: bool = True
    inner_nan_ends: bool = True

    def exprs(self, selectors: Selectors = sel) -> list:
        return self.build(selectors)


def _where_alias(s: Selectors) -> list:
    b, aa, ba, ca = s("b"), s("a", True), s("b", True), s("c", True)
    return [aa.where(ba > 4), (aa * 3).where(ca > 2), aa.where(b > 4) > 3]


CASES: dict[str, Case] = {
    "where": Case(lambda s: [s("a").where(s("b") > 4)]),
    "where_same_channel": Case(lambda s: [s("a").where(s("a") < 5)]),
    "where_map_leaf": Case(lambda s: [(s("a") * 2).where(s("b") > 4)]),
    "where_map_condition": Case(lambda s: [s("a").where((s("b") * 2) > 9)]),
    "where_thresholds": Case(
        lambda s: [s("a").where(s("b") > 2), s("a").where(s("b") > 6), s("c").where(s("b") <= 3)]
    ),
    "above_condition": Case(lambda s: [s("a").where(s("b") > 4) > 3]),
    "above_debounce": Case(lambda s: [(s("a").where(s("b") > 4) > 3).debounce(2.0)]),
    "above_merge_filter": Case(
        lambda s: [(s("a").where(s("b") > 4) >= 3).merge_intervals(2.0).filter(2.0)]
    ),
    "above_map": Case(
        lambda s: [s("a").where(s("b") > 4) * 2 + 1, (s("a").where(s("b") > 4) * 2) > 9]
    ),
    "two_nodes_shared": Case(lambda s: [s("a").where(s("c") > 4), s("b").where(s("c") > 4)]),
    "mixed_with_single": Case(lambda s: [s("a").where(s("b") > 4), s("b") > 4, s("c") > 4]),
    "absorb_debounce_map": Case(
        lambda s: [
            s("a").where(s("b") > 4),
            (s("b") > 4).debounce(2.0),
            (s("b") < 2).filter(1.0),
            s("a") * 2 > 5,
        ]
    ),
    "raw_elsewhere": Case(
        lambda s: [s("a").where(s("b") > 4), s("a").max(), s("c").where(s("b") < 3)]
    ),
    "alias": Case(_where_alias, factors={"a": 2.5, "b": 0.1, "c": 1.7}),
    "and": Case(lambda s: [(s("a") > 4) & (s("b") > 3)]),
    # A window gate on one channel: each sample feeds both comparisons, as two leaves.
    "and_same_channel": Case(
        lambda s: [(s("b") > 2) & (s("b") < 7), (s("b") >= 3) & (s("b") <= 3)]
    ),
    "and3": Case(lambda s: [((s("a") > 4) & (s("b") > 3)) & (s("c") > 2)], inner_points=False),
    "or": Case(lambda s: [(s("a") > 4) | (s("b") > 3)]),
    # Long intervals of one operand around short ones of the other.
    "or_nested": Case(lambda s: [(s("a") > 1) | (s("b") > 7), (s("a") >= 8) | (s("b") < 9)]),
    "or_of_and": Case(
        lambda s: [((s("a") > 4) & (s("b") > 3)) | (s("c") > 2)], inner_points=False
    ),
    "add": Case(lambda s: [s("a") + s("b")]),
    # Divisors 0, -0.0 and NaN: numpy's division.
    "sub_div": Case(lambda s: [s("a") - s("b"), s("a") / s("b"), s("a") / (s("b") * -1.0)]),
    "mul4": Case(lambda s: [((s("a") * s("b")) * s("c")) * s("d")], inner_points=False),
    "nested_right": Case(
        lambda s: [s("a") + (s("b") * s("c"))], inner_points=False, inner_nan_ends=False
    ),
    "compare": Case(lambda s: [s("a") > s("b"), s("a") <= s("b"), s("a") != s("b")]),
    "above_arith": Case(lambda s: [(s("a") + s("b")) > 8, (s("a") + s("b")) * 0.5]),
    "where_and": Case(
        lambda s: [s("a").where((s("b") > 3) & (s("c") > 5))],
        inner_points=False,
        inner_nan_ends=False,
    ),
    "where_and_same_channel": Case(
        lambda s: [
            s("a").where((s("b") > 2) & (s("b") < 8)),
            s("b").where((s("b") > 1) & (s("b") < 9)),
        ],
        inner_points=False,
        inner_nan_ends=False,
    ),
    "where_of_arith": Case(lambda s: [(s("a") + s("b")).where(s("c") > 4)], inner_points=False),
    "arith_of_where": Case(lambda s: [s("a").where(s("c") > 4) + s("b")], inner_points=False),
    "nested_map": Case(
        lambda s: [((s("a") + s("b")) / 2) * s("c"), (s("a") * s("b") / 4).where(s("c") > 3)],
        inner_points=False,
    ),
}


@dataclass(frozen=True)
class DataConfig:
    """How the random series of a run are drawn and typed."""

    time_type: T.DataType
    p_point: float = 0.25
    p_nan_end: float = 0.0
    #: NaN ends inside a series (double times only).
    p_inner_nan_end: float = 0.0
    unit: float = 1.0
    #: Zero-duration samples inside a series (outside the input contract), each before a gap.
    p_inner_point: float = 0.0
    ns_epoch: bool = False
    p_missing: float = 0.0


CONFIGS: dict[str, DataConfig] = {
    "double": DataConfig(T.DoubleType(), p_nan_end=0.1, p_inner_nan_end=0.1),
    "long": DataConfig(T.LongType(), unit=1000.0),
    "nslong": DataConfig(T.LongType(), ns_epoch=True),
    "missing": DataConfig(T.DoubleType(), p_nan_end=0.05, p_missing=0.15),
    "inner_points": DataConfig(T.DoubleType(), p_inner_point=0.15),
}


def random_series(rng, n: int, config: DataConfig) -> tuple[list, list, list]:
    """*n* samples in series order: gaps, integer values with NaN, and per *config* a
    zero-duration last sample, NaN ends (last and inside) and zero-duration samples inside."""
    ts, te, vals = [], [], []
    t = float(rng.choice([0, 1, 3])) * config.unit
    inner_point = False
    for i in range(n):
        if ts and (inner_point or rng.random() < 0.3):
            t += float(rng.choice([1, 2])) * config.unit
        last = i == n - 1
        inner_point = not last and rng.random() < config.p_inner_point
        point = inner_point or (last and rng.random() < config.p_point)
        d = 0.0 if point else float(rng.choice([1, 2, 3])) * config.unit
        ts.append(t)
        te.append(t + d)
        t += d
        vals.append(math.nan if rng.random() < 0.05 else float(rng.integers(0, 10)))
    for i in range(n - 1):
        if rng.random() < config.p_inner_nan_end:
            te[i] = math.nan
    if n and rng.random() < config.p_nan_end:
        te[-1] = math.nan
    if isinstance(config.time_type, T.IntegralType):
        # Integral times have no NaN: a NaN end becomes a zero-duration last sample.
        te = [ts[i] if math.isnan(x) else x for i, x in enumerate(te)]
    if config.ns_epoch:
        ts = [_NS_BASE + int(round(x * 1_000_000)) for x in ts]
        te = [_NS_BASE + int(round(x * 1_000_000)) for x in te]
    return ts, te, vals


def make_data(case: str, config: str, containers: int, seed: int = 0) -> dict:
    """``(container_id, name) -> series`` for *case* and *config*, seeded by their names; without
    NaN ends inside a series for a case that is not exact on them."""
    rng = np.random.default_rng([seed, zlib.crc32(f"{case}|{config}".encode())])
    data_config = CONFIGS[config]
    if case in CASES and not CASES[case].inner_nan_ends:
        data_config = dataclasses.replace(data_config, p_inner_nan_end=0.0)
    data = {
        (cid, name): random_series(rng, int(rng.integers(0, 13)), data_config)
        for cid in range(1, containers + 1)
        for name in NAMES
    }
    return {k: v for k, v in data.items() if rng.random() >= data_config.p_missing}


def same(got, expected) -> bool:
    """Whether *got* equals *expected* bit for bit (NaN equal to NaN)."""
    if isinstance(expected, SampleSeries | Intervals):
        if type(got) is not type(expected):
            return False
        arrays = ["tstarts", "tends", *(["values"] if isinstance(expected, SampleSeries) else [])]
        return all(
            np.array_equal(getattr(got, n), getattr(expected, n), equal_nan=True) for n in arrays
        )
    return got == expected or (
        isinstance(expected, float) and math.isnan(expected) and math.isnan(got)
    )


def show(x):
    """*x* as a list of its elements, for messages."""
    if isinstance(x, SampleSeries):
        return list(zip(x.tstarts.tolist(), x.tends.tolist(), x.values.tolist(), strict=True))
    if isinstance(x, Intervals):
        return list(zip(x.tstarts.tolist(), x.tends.tolist(), strict=True))
    return x


@dataclass
class Result:
    """What :func:`run` found: the mismatches ``(expr, container, pandas, spark)``, the plan."""

    mismatches: list
    plan: PushdownPlan
    shipped_rows: int


@dataclass
class Shipped:
    """The pipeline of a solve: its plan, channel data, channel matches, the rows the passes
    ship and the finished rows."""

    plan: PushdownPlan
    rows: DataFrame
    channels: DataFrame
    shipped: DataFrame
    finished: DataFrame


def ship(
    spark,
    data: dict,
    exprs: list,
    time_type: T.DataType,
    chunk_rows: int,
    factors: Mapping[str, float] | None = None,
) -> Shipped:
    """The finished rows of *exprs* on *data* (``(container_id, name) -> series``), with the
    channel matches, variants and feeds built as the solver builds them."""
    plan = QueryOptimizer().optimize(exprs, PushdownContext(time_type, time_type))
    channel_of = {name: i + 1 for i, name in enumerate(sorted({n for _, n in data}))}
    integral = isinstance(time_type, T.IntegralType)
    rows = [
        (cid, channel_of[name], *((int(t), int(e)) if integral else (t, e)), v)
        for (cid, name), series in data.items()
        for t, e, v in zip(*series, strict=True)
    ]
    df = spark.createDataFrame(
        rows,
        T.StructType(
            [
                T.StructField("container_id", T.LongType()),
                T.StructField("channel_id", T.LongType()),
                T.StructField("tstart", time_type),
                T.StructField("tend", time_type),
                T.StructField("value", T.DoubleType()),
            ]
        ),
    )
    matches = [
        (
            cid,
            channel_of[name],
            sorted(selector_ids(exprs).get(name, ())),
            (factors or {}).get(name),
        )
        for (cid, name) in sorted(data)
    ]
    channels = spark.createDataFrame(
        matches,
        "container_id long, channel_id long, selector_ids array<long>, conversion_factor double",
    )
    factor = F.col("conversion_factor") if factors else None
    variants = plan.variants_frame(channels, "container_id", "channel_id", factor)
    shipped = apply_pushdowns(
        df, variants, plan, CONFIG, include_raw=bool(plan.raw_selector_ids), chunk_rows=chunk_rows
    )
    finished = finish_rows(shipped.repartition(3, "container_id"), plan, CONFIG)
    return Shipped(plan, df, channels, shipped, finished)


def selector_ids(exprs: list) -> dict[str, set[int]]:
    """By channel name, the ids of the selectors of *exprs* that select it."""
    ids: dict[str, set[int]] = {}
    for expr in exprs:
        for selector in expr.get_selectors():
            ids.setdefault(selector._expr.args[1], set()).add(selector.selector_id)
    return ids


def run(spark, data: dict, case: Case, time_type: T.DataType, chunk_rows: int) -> Result:
    """Each expression of *case* on *data*, through the pipeline and in pandas, compared."""
    return compare(spark, data, case.exprs(), time_type, chunk_rows, case.factors)


def compare(
    spark,
    data: dict,
    exprs: list,
    time_type: T.DataType,
    chunk_rows: int,
    factors: Mapping[str, float] | None = None,
) -> Result:
    """Each of *exprs* on *data*, through the pipeline and in pandas, compared.

    Every container with samples of a matched channel is compared, as it reaches the solve.
    """
    shipped = ship(spark, data, exprs, time_type, chunk_rows, factors)
    finished = _local(shipped.finished.join(shipped.channels, ["container_id", "channel_id"]))
    raw = _local(shipped.rows.join(shipped.channels, ["container_id", "channel_id"]))
    pushed = {int(cid): rows for cid, rows in finished.groupby("container_id")}
    raws = {int(cid): rows for cid, rows in raw.groupby("container_id")}
    matched = selector_ids(exprs)
    solved = sorted(
        {cid for (cid, name), series in data.items() if matched.get(name) and series[0]}
    )
    mismatches = []
    for cid in solved:
        # One cache per container for all expressions, as in the UDF.
        reference = TimeSeriesCache(raws.get(cid, raw.iloc[0:0]).copy(), CONFIG.col_map)
        rows_in = pushed.get(cid)
        derived = (
            None
            if rows_in is None
            else TimeSeriesCache(rows_in.copy(), CONFIG.col_map, pushed=shipped.plan.pushed_nodes)
        )
        for i, expr in enumerate(exprs):
            expected = expr.build(reference)
            got = None if derived is None else expr.build(derived)
            if got is None or not same(got, expected):
                mismatches.append((i, cid, show(expected), show(got)))
            elif isinstance(expected, Intervals) and rows_in is not None:
                native = _native_rows(shipped.plan, expr, rows_in)
                if native is not None and not all(
                    np.array_equal(n, e, equal_nan=True)
                    for n, e in zip(native, (expected.tstarts, expected.tends), strict=True)
                ):
                    mismatches.append(
                        (i, cid, show(expected), ("native", list(zip(*native, strict=True))))
                    )
    return Result(mismatches, shipped.plan, len(finished))


def _native_rows(plan: PushdownPlan, expr, rows) -> tuple[np.ndarray, np.ndarray] | None:
    """The starts and ends of *expr*'s pushed interval rows as a native solve reads them: in
    series order, none dropped (decoding drops empty ones); ``None`` if it is not pushed.

    The rows are those the decoding reads: on the first of the node's selectors whose channel
    has rows of its variant.
    """
    node = next((n for n in plan.pushed_nodes if n.node is expr), None)
    if node is None:
        return None
    variant = rows[rows[VARIANT_COL] == node.variant]
    mine = variant.iloc[0:0]
    for selector in node.selectors:
        on = variant[[selector.selector_id in set(ids) for ids in variant["selector_ids"]]]
        if len(on):
            mine = on
            break
    ts, te = (mine[c].to_numpy(dtype=np.float64) for c in ("tstart", "tend"))
    order = np.lexsort((te, ts))
    return ts[order], te[order]


def _local(df: DataFrame):
    """*df* as pandas, with ``selector_ids`` as numpy arrays, as the UDF receives them."""
    pdf = df.toPandas()
    pdf["selector_ids"] = [
        None if ids is None else np.asarray(list(ids), dtype=np.int64)
        for ids in pdf["selector_ids"]
    ]
    return pdf


def sweep(spark, time_type: T.DataType, chunk_rows: int, containers: int) -> list[tuple]:
    """Every case on every data configuration of *time_type*, in one solve.

    Each case reads channels of its own (``a0``, ``b0``, ...), so the every-use policy decides
    per case; each configuration fills containers of its own.  Returns the mismatches as
    ``(case, config, expression, container, pandas, spark)``.
    """
    configs = [n for n, c in CONFIGS.items() if type(c.time_type) is type(time_type)]
    exprs, origin, factors, data = [], [], {}, {}
    for k, name in enumerate(CASES):
        case = CASES[name]
        built = case.exprs(lambda n, alias=False, k=k: sel(f"{n}{k}", alias))
        exprs += built
        origin += [(name, i) for i in range(len(built))]
        factors.update({f"{n}{k}": f for n, f in case.factors.items()})
        for j, config in enumerate(configs):
            if config == "inner_points" and not case.inner_points:
                continue
            for (cid, channel), series in make_data(name, config, containers).items():
                data[(j * containers + cid, f"{channel}{k}")] = series
    result = compare(spark, data, exprs, time_type, chunk_rows, factors)
    return [
        (origin[i][0], configs[(cid - 1) // containers], origin[i][1], cid, expected, got)
        for i, cid, expected, got in result.mismatches
    ]
