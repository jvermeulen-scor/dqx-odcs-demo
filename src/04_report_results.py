# Databricks notebook source
# MAGIC %md
# MAGIC # 4. Report the check results
# MAGIC Two tables for dashboards and drill-down:
# MAGIC
# MAGIC | Table | One row per | Shows |
# MAGIC |---|---|---|
# MAGIC | `dq_check_results` | rule | PASS / FAIL, number of failing rows, dimension, contract id + version |
# MAGIC | `dq_issue_details` | failing row + rule | which order broke which rule, and why |
# MAGIC
# MAGIC Every rule gets a row in `dq_check_results`, also the rules that passed.
# MAGIC The `dimension` (completeness, uniqueness, validity, ...) comes from DQX and the contract.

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

rules = DQEngine(WorkspaceClient(), spark).load_checks(
    config=TableChecksStorageConfig(location=f"{db}.dq_rules", run_config_name="orders_silver")
)
quarantine = spark.table(f"{db}.orders_quarantine")

# COMMAND ----------

# One row per (failing row, rule), from the _errors and _warnings columns that DQX added
def issues(col, criticality):
    return quarantine.select("order_id", F.explode(col).alias("i")).select(
        "order_id",
        F.col("i.name").alias("rule_name"),
        F.lit(criticality).alias("criticality"),
        F.col("i.user_metadata")["dimension"].alias("dimension"),
        F.col("i.message").alias("message"),
    )

issue_details = issues("_errors", "error").unionByName(issues("_warnings", "warn")).withColumn(
    "run_ts", F.current_timestamp()
)
issue_details.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{db}.dq_issue_details")

# COMMAND ----------

# One row per rule that is defined, so rules without failures show as PASS
defined = spark.createDataFrame(
    [
        (
            r["name"],
            r["check"]["function"],
            r.get("criticality", "error"),
            r.get("user_metadata", {}).get("dimension"),
            r.get("user_metadata", {}).get("rule_type"),
            r.get("user_metadata", {}).get("contract_id"),
            r.get("user_metadata", {}).get("contract_version"),
        )
        for r in rules
    ],
    "rule_name string, function string, criticality string, dimension string, "
    "rule_type string, contract_id string, contract_version string",
)
counts = spark.table(f"{db}.dq_issue_details").groupBy("rule_name").agg(F.count("*").alias("failed_rows"))

check_results = (
    defined.join(counts, "rule_name", "left")
    .withColumn("failed_rows", F.coalesce("failed_rows", F.lit(0)))
    .withColumn("status", F.when(F.col("failed_rows") == 0, "PASS").otherwise("FAIL"))
    .withColumn("run_ts", F.current_timestamp())
)
check_results.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{db}.dq_check_results")

# COMMAND ----------

display(spark.table(f"{db}.dq_check_results").orderBy("dimension", "rule_name"))

# COMMAND ----------

display(spark.table(f"{db}.dq_issue_details").orderBy("order_id", "rule_name"))
