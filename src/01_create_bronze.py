# Databricks notebook source
# MAGIC %md
# MAGIC # 1. Create the bronze table
# MAGIC A small, static table of raw orders. Two rows have a negative quantity (bad data).

# COMMAND ----------

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
bronze = f"{catalog}.{schema}.orders_bronze"

spark.sql(f"""
CREATE OR REPLACE TABLE {bronze} AS
SELECT * FROM VALUES
  ('O-001', 'alice', 2,  CAST(10.00 AS DECIMAL(10,2))),
  ('O-002', 'bob',   1,  CAST(25.50 AS DECIMAL(10,2))),
  ('O-003', 'carol', -3, CAST(12.00 AS DECIMAL(10,2))),
  ('O-004', 'dave',  5,  CAST(4.20  AS DECIMAL(10,2))),
  ('O-005', 'erin',  -1, CAST(99.99 AS DECIMAL(10,2))),
  ('O-006', 'frank', 4,  CAST(7.75  AS DECIMAL(10,2)))
AS t(order_id, customer, quantity, unit_price)
""")

display(spark.table(bronze))
