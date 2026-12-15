# Databricks notebook source
# MAGIC %md
# MAGIC ### Channel mapping and unit conversion of the dataset
# MAGIC * `channel_mapping`: one alias per signal of `dim_signal_info` (its name in lower case,
# MAGIC   e.g. `vhcl_poi_vx`), with the signal's unit and a target unit (`utils/units.py`); a
# MAGIC   signal's twin in frame Fr1 (`Vhcl.PoI.vx_1`) is its alias's fallback source (priority 2)
# MAGIC * `unit_conversion`: the unit families and their factors
# MAGIC * Dataset-level, independent of the batch: both tables are rewritten as a whole on every run

# COMMAND ----------

# MAGIC %run ./bundle_bootstrap

# COMMAND ----------

from utils.constants import CHANNEL_MAPPING_TABLE, DIM_SIGNAL_INFO_DIR, UNIT_CONVERSION_TABLE
from utils.notebook_helpers import read_catalog_schema_widgets, read_dim, read_source_path_widget
from utils.transforms import channel_mapping_df, unit_conversion_df

catalog, schema = read_catalog_schema_widgets(dbutils)
source_path = read_source_path_widget(dbutils)

# COMMAND ----------

tables = {
    CHANNEL_MAPPING_TABLE: channel_mapping_df(read_dim(spark, source_path, DIM_SIGNAL_INFO_DIR)),
    UNIT_CONVERSION_TABLE: unit_conversion_df(spark),
}
for name, df in tables.items():
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        f"{catalog}.{schema}.{name}"
    )
    print(f"{name}: {spark.read.table(f'{catalog}.{schema}.{name}').count()} rows")
