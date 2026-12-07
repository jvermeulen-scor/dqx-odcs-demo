# Databricks notebook source
# MAGIC %md
# MAGIC # 1. Create the bronze tables
# MAGIC Two small, static tables:
# MAGIC * `customers_bronze`: the customers that exist (used by the `foreign_key` rule).
# MAGIC * `orders_bronze`: 9 raw orders. Most bad rows break exactly one rule (see the comments).

# COMMAND ----------

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
db = f"{catalog}.{schema}"

spark.sql(f"""
CREATE OR REPLACE TABLE {db}.customers_bronze AS
SELECT * FROM VALUES ('C-01', 'alice'), ('C-02', 'bob'), ('C-03', 'carol'), ('C-04', 'dave')
AS t(customer_id, name)
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {db}.orders_bronze AS
SELECT order_id, customer_id, status, quantity,
       CAST(unit_price AS DECIMAL(10,2)) AS unit_price, CAST(order_date AS DATE) AS order_date
FROM VALUES
  ('O-001', 'C-01', 'SHIPPED',   2,  10.00, '2026-11-01'),  -- good
  ('O-002', 'C-02', 'DELIVERED', 1,  25.50, '2026-11-02'),  -- good
  ('O-003', 'C-03', 'SHIPPED',   -3, 12.00, '2026-11-03'),  -- bad: total_amount < 0       (is_in_range)
  ('O-004', NULL,   'PENDING',   5,  4.20,  '2026-11-04'),  -- bad: no customer_id         (is_not_null)
  ('O-005', 'C-99', 'PENDING',   1,  9.99,  '2026-11-05'),  -- bad: customer does not exist (foreign_key)
  ('O-006', 'C-04', 'LOST',      4,  7.75,  '2026-11-06'),  -- bad: unknown status          (regex_match)
  ('O-007', 'C-01', 'SHIPPED',   2,  5.00,  '2026-11-07'),  -- bad: order_id used twice     (is_unique)
  ('O-007', 'C-02', 'PENDING',   1,  6.00,  '2026-11-07'),  -- bad: order_id used twice     (is_unique)
  ('O-009', 'C-03', 'PENDING',   1,  15.00, '2099-01-01')   -- warn: date in the future     (sql_expression)
AS t(order_id, customer_id, status, quantity, unit_price, order_date)
""")

display(spark.table(f"{db}.orders_bronze"))
