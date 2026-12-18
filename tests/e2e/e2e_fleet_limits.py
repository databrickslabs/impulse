# Databricks notebook source
# MAGIC %md
# MAGIC # e2e: fleet limits
# MAGIC The benchmark's limit detection without pushdown; the task name picks `raw`, `debounced`,
# MAGIC `aliased`, `mapped`, `gated` or `combined`. Raw, aliased and mapped limits are checked
# MAGIC against plain Spark, all against `expected/fleet/fleet_limits_<variant>.json`.

# COMMAND ----------

from e2e_utils import params
from fleet_limits import run_limits

p = params()
variant = p.prefix.removeprefix("fleet_limits_")
run_limits(p, {variant: p.prefix}, pushdown=False)
