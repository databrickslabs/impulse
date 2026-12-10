# Databricks notebook source
# MAGIC %md
# MAGIC # e2e: fleet setup
# MAGIC Checks that the fleet data is the benchmark's dataset.

# COMMAND ----------

from e2e_utils import params, spark
from fleet_utils import check_alias_source, check_fleet_source

check_fleet_source(spark, params().fleet_source)
check_alias_source(spark, params().fleet_source)
