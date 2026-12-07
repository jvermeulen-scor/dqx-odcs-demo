# Databricks notebook source
# MAGIC %md
# MAGIC # 2. Generate DQX rules from the ODCS contract
# MAGIC DQX reads the contract and turns its constraints into DQX checks.
# MAGIC The rules are saved in a Delta table, so the pipeline can load them.
# MAGIC
# MAGIC The contract holds `{{ catalog }}` / `{{ schema }}` placeholders (for the `foreign_key`
# MAGIC rule). DQX does not fill them in, so we replace them first and pass the text to DQX.
# MAGIC
# MAGIC Turned off on purpose:
# MAGIC * schema check (`generate_schema_validation=False`)
# MAGIC * AI-generated rules from text (`process_text_rules=False`)

# COMMAND ----------

# MAGIC %pip install "databricks-labs-dqx[datacontract]==0.17.2"
# MAGIC %restart_python

# COMMAND ----------

import json
from databricks.sdk import WorkspaceClient
from databricks.labs.dqx.engine import DQEngine
from databricks.labs.dqx.profiler.generator import DQGenerator
from databricks.labs.dqx.config import TableChecksStorageConfig
from datacontract.data_contract import DataContract

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
contract_file = dbutils.widgets.get("contract_file")
rules_table = f"{catalog}.{schema}.dq_rules"

ws = WorkspaceClient()

# COMMAND ----------

with open(contract_file) as f:
    contract_text = f.read().replace("{{ catalog }}", catalog).replace("{{ schema }}", schema)

rules = DQGenerator(workspace_client=ws, spark=spark).generate_rules_from_contract(
    contract=DataContract(data_contract_str=contract_text),
    generate_schema_validation=False,  # schema check: off
    process_text_rules=False,          # AI rules: off
    default_criticality="error",       # failing rows go to quarantine
)
print(json.dumps(rules, indent=2))
for r in rules:
    print(f"{r['criticality']:5}  {r['check']['function']:15}  {r['name']}")

# COMMAND ----------

status = DQEngine.validate_checks(rules)
assert not status.has_errors, status.errors

DQEngine(ws, spark).save_checks(
    rules,
    config=TableChecksStorageConfig(location=rules_table, run_config_name="orders_silver", mode="overwrite"),
)
print(f"Saved {len(rules)} rule(s) to {rules_table}")
