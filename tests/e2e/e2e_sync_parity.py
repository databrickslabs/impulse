# Databricks notebook source
# MAGIC %md
# MAGIC # e2e: sync parity
# MAGIC The sync pass against pandas on random series: every case of `sync_parity.py` (next to the
# MAGIC optimizer's unit tests, which run a pinned subset) on every data configuration, with chunk
# MAGIC sizes 1, 4 and 1000, on 30 containers. Results must be bit-identical.

# COMMAND ----------

import os
import sys

from e2e_utils import spark

# The cases live next to the unit tests that run a subset of them.
sys.path.append(os.path.abspath("../impulse_query_engine/unit/analyze/query/optimizer"))
from sync_parity import CASES, CONFIGS, make_data, run  # noqa: E402

CONTAINERS = 30
CHUNK_ROWS = (1, 4, 1000)

failures = []
for case_name, case in CASES.items():
    for config_name, config in CONFIGS.items():
        data = make_data(case_name, config_name, CONTAINERS)
        for chunk_rows in CHUNK_ROWS:
            result = run(spark, data, case, config.time_type, chunk_rows)
            print(
                f"{case_name:22s} {config_name:12s} chunk={chunk_rows:<5d} "
                f"rows={result.shipped_rows:<6d} mismatches={len(result.mismatches)}"
            )
            if result.mismatches:
                expr, container, expected, got = result.mismatches[0]
                print(f"  expr {expr}, container {container}\n  pandas {expected}\n  spark  {got}")
                failures.append(f"{case_name} {config_name} chunk={chunk_rows}")
assert not failures, "the sync pass differs from pandas:\n" + "\n".join(failures)
