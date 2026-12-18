"""Fingerprints of gold tables (row counts, column sums, an exact row hash), to compare results
without storing rows. Used by the benchmark and the fleet tests."""

import pyspark.sql.functions as F
from pyspark.sql import types as T

# Gold tables whose values Spark aggregates in no fixed order, so they aren't bit-identical
# between runs: no `rows_hash`.
NONDETERMINISTIC_TABLES = {"calculated_channel_metrics"}
# `rows_hash` is a sum modulo 2^52, so that it's exact as a double.
ROWS_HASH_MODULUS = 2**52
# Relative tolerance of the column sums: Spark sums in no fixed order, which moves a sum of many
# rows by up to ~1e-9 relative (more with cancellation); `rows_hash` is exact.
SUM_RTOL = 1e-6


def _hashable(field):
    if isinstance(field.dataType, T.MapType):  # Maps can't be hashed; their entries can.
        return F.array_sort(F.map_entries(F.col(field.name)))
    return F.col(field.name)


def fingerprint(spark, catalog, schema, prefix):
    """Row count, numeric column sums and `rows_hash` of each gold table `<prefix>_*`, keyed
    `<table>.<metric>`.

    Sums skip ids, hashes and bookkeeping columns and are in double (epoch-µs sums overflow a
    long). `rows_hash` sums the xxHash64 of every row, ids included: equal only for
    bit-identical rows.
    """
    result = {}
    tables = spark.sql(f"SHOW TABLES IN {catalog}.{schema}").collect()
    for name in sorted(t.tableName for t in tables if t.tableName.startswith(f"{prefix}_")):
        df = spark.read.table(f"{catalog}.{schema}.{name}")
        table = name.removeprefix(f"{prefix}_")
        numeric = [
            f.name
            for f in df.schema.fields
            if isinstance(f.dataType, T.NumericType)
            and not f.name.startswith("_")
            and not f.name.endswith(("_id", "_hash"))
        ]
        aggs = [F.count(F.lit(1)).alias("count")] + [
            F.sum(F.when(~F.isnan(c), F.col(c).cast("double"))).alias(c) for c in numeric
        ]
        if table not in NONDETERMINISTIC_TABLES:
            hashed = [
                _hashable(f)
                for f in df.schema.fields
                if not f.name.startswith("_") and not f.name.endswith("_hash")
            ]
            row_hash = F.xxhash64(*hashed).cast("decimal(20,0)")
            aggs.append(F.pmod(F.sum(row_hash), F.lit(ROWS_HASH_MODULUS)).alias("rows_hash"))
        row = df.agg(*aggs).first().asDict()
        result.update({f"{table}.{k}": float(v) for k, v in row.items() if v is not None})
    return result


def fingerprint_diff(actual, expected, rtol, exact_hashes=False):
    """Differing keys: missing on one side, sums more than `rtol` apart (relative, or absolute
    below 1), or with `exact_hashes` different `rows_hash`es."""
    actual, expected = actual or {}, expected or {}
    keys = sorted(
        k
        for k in set(actual) | set(expected)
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


def describe_diff(actual, expected, keys):
    """One line per key: `<key>: <actual> (expected <expected>)`."""
    fmt = lambda fp, k: repr(fp[k]) if k in fp else "missing"
    return [f"{k}: {fmt(actual, k)} (expected {fmt(expected, k)})" for k in keys]
