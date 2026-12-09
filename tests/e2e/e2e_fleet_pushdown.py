# Databricks notebook source
# MAGIC %md
# MAGIC # e2e: fleet report with pushdown
# MAGIC `fleet_report` with Spark pushdown and default batching; must match
# MAGIC `expected/fleet/fleet_report.json`.

# COMMAND ----------

from e2e_utils import check_fingerprint, params
from fleet_utils import add_oracle_page, build_report, fleet_report

p = params()
report = fleet_report(p, p.prefix, pushdown=True)
build_report(report)
add_oracle_page(report)
report.run()

# COMMAND ----------

check_fingerprint(p, p.prefix, "fleet_report")
