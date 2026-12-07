# Databricks notebook source
# MAGIC %md
# MAGIC # 3. Bronze to silver, with DQX
# MAGIC 1. Read bronze.
# MAGIC 2. One transform: `total_amount = quantity * unit_price`.
# MAGIC 3. Load the rules (made from the contract) and apply them.
# MAGIC 4. Rows with no **error** go to `orders_silver`.
# MAGIC    Rows with an error **or** a warning go to `orders_quarantine`, with the reasons in `_errors` / `_warnings`.
# MAGIC    So a row with only a warning is in both tables: it is loaded, and it is also kept for review.

# COMMAND ----------

# MAGIC %pip install "databricks-labs-dqx==0.17.2"
# MAGIC %restart_python

# COMMAND ----------

from pyspark.sql import functions as F
from databricks.sdk import WorkspaceClient
from databricks.labs.dqx.engine import DQEngine
from databricks.labs.dqx.config import TableChecksStorageConfig

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
db = f"{catalog}.{schema}"

dq = DQEngine(WorkspaceClient(), spark)

# COMMAND ----------

# The single transform
silver_df = spark.table(f"{db}.orders_bronze").withColumn(
    "total_amount", F.col("quantity") * F.col("unit_price")
)

# Load the rules that were generated from the contract
rules = dq.load_checks(
    config=TableChecksStorageConfig(location=f"{db}.dq_rules", run_config_name="orders_silver")
)
print(rules)

# COMMAND ----------

good_df, bad_df = dq.apply_checks_by_metadata_and_split(silver_df, rules)

good_df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{db}.orders_silver")
bad_df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{db}.orders_quarantine")

print(f"silver: {good_df.count()} rows, quarantine: {bad_df.count()} rows")

# COMMAND ----------

display(spark.table(f"{db}.orders_quarantine"))
