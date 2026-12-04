# Databricks notebook source
# MAGIC %md
# MAGIC # e2e: fleet limits with pushdown
# MAGIC Both limit variants with Spark pushdown; the same checks and expected files.

# COMMAND ----------

from e2e_utils import params
from fleet_limits import run_limits

p = params()
run_limits(p, {v: f"{p.prefix}_{v}" for v in ["raw", "debounced"]}, pushdown=True)
