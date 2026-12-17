# Databricks notebook source
# MAGIC %md
# MAGIC # e2e: sync parity
# MAGIC The sync pass against pandas on random series: every case of `sync_parity.py` (next to the
# MAGIC optimizer's unit tests, which run a pinned subset case by case) on every data configuration,
# MAGIC 10 containers each, with chunk sizes 1, 4 and 1000. One solve per time type and chunk size,
# MAGIC each case on channels of its own. Results must be bit-identical.

# COMMAND ----------

import os
import sys
import time

import pyspark.sql.types as T
from e2e_utils import spark

# The cases live next to the unit tests that run a subset of them.
sys.path.append(os.path.abspath("../impulse_query_engine/unit/analyze/query/optimizer"))
from sync_parity import sweep  # noqa: E402

failures = []
for time_type in (T.DoubleType(), T.LongType()):
    for chunk_rows in (1, 4, 1000):
        start = time.monotonic()
        mismatches = sweep(spark, time_type, chunk_rows, containers=10)
        print(
            f"{time_type.simpleString():6s} chunk={chunk_rows:<5d} mismatches={len(mismatches)} "
            f"({time.monotonic() - start:.0f} s)",
            flush=True,
        )
        for case, config, expr, container, expected, got in mismatches[:3]:
            print(f"  {case} {config} expr {expr} container {container}")
            print(f"    pandas {expected}\n    spark  {got}")
        failures += [f"{m[0]} {m[1]} chunk={chunk_rows}" for m in mismatches]
assert not failures, "the sync pass differs from pandas:\n" + "\n".join(sorted(set(failures)))
