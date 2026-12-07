# DQX + ODCS demo

A small demo that shows how a **data contract (ODCS)** and **DQX** work together on Databricks.

- **ODCS** (Open Data Contract Standard) is a YAML file. It says what good data looks like.
- **DQX** (Databricks Labs) checks data in Spark. It can **read an ODCS contract and turn it into DQX rules**.

You write the rule once, in the contract. DQX makes the check from it.

## What the demo does

```
orders_bronze ──(1 transform)──> DQX check ──┬──> orders_silver      (good rows)
                                   ▲         └──> orders_quarantine  (bad rows + reason)
                                   │
contracts/orders_silver.odcs.yaml ─┴─(ODCS → DQX)──> dq_rules  (rule table)
```

| Step | Notebook | What happens |
|---|---|---|
| 1 | `src/01_create_bronze.py` | Creates a static bronze table with 6 orders. 2 orders have a negative quantity. |
| 2 | `src/02_generate_rules.py` | DQX reads the contract and makes the rules. It saves them to the table `dq_rules`. |
| 3 | `src/03_bronze_to_silver.py` | **One transform:** `total_amount = quantity * unit_price`. Then DQX loads the rules and applies them. |

**One rule.** The contract has one constraint:

```yaml
- name: total_amount
  logicalTypeOptions:
    minimum: 0
    maximum: 100000
```

DQX turns it into one row-level rule: `is_in_range(total_amount, 0, 100000)`, with criticality `error`.

**Result:** `orders_silver` gets 4 rows. `orders_quarantine` gets 2 rows (O-003, O-005). Each one has an `_errors` column that says why it failed.

**Turned off on purpose** (in `02_generate_rules.py`):

| Option | Value | Why |
|---|---|---|
| `generate_schema_validation` | `False` | No schema check. We keep the demo to one rule. |
| `process_text_rules` | `False` | No AI-generated rules from text, so the result is the same on every run. |

## Where things are

- Workspace: `<profile>` (https://<workspace-host>)
- Tables: `impulse_demo_catalog.dqx_odcs_demo.*` (`orders_bronze`, `dq_rules`, `orders_silver`, `orders_quarantine`)
- Job: `dqx-odcs-demo` (serverless, 3 tasks)

## Run the demo (deploy to Databricks)

You need the Databricks CLI (v0.250+).

```bash
databricks bundle validate -p <profile>
databricks bundle deploy   -p <profile>   # uploads the notebooks + contract, creates the schema + job
databricks bundle run dqx_odcs_demo -p <profile>
```

> **Note for this machine:** the `<profile>` profile in `~/.databrickscfg` has an old `workspace_id`, so `bundle deploy` refuses it.
> Use the fixed copy first: `export DATABRICKS_CONFIG_FILE=<your-config-file>`

### How the rules get to Databricks

1. `bundle deploy` uploads the contract to the workspace (`.../files/contracts/orders_silver.odcs.yaml`).
2. The `generate_rules` task turns the contract into DQX rules and saves them to the Delta table `dq_rules`.
3. The `bronze_to_silver` task loads the rules from `dq_rules`. It does not read the contract.

To change a rule: edit the contract, then run `bundle deploy` and `bundle run` again. Nothing else changes.

## Use the ODCS CLI (`datacontract`)

The Data Contract CLI (https://cli.datacontract.com) works with the same contract file. You can run it on your laptop or in CI.

**Install** (needs Python 3.10+; [uv](https://docs.astral.sh/uv/) is the easiest way):

```bash
uv tool install --python 3.11 'datacontract-cli[databricks]'
# or run it once without installing: uvx --python 3.11 --from 'datacontract-cli[databricks]' datacontract ...
```

**1. Lint:** is the YAML a valid ODCS contract?

```bash
datacontract lint contracts/orders_silver.odcs.yaml
# 🟢 Data contract is valid against ODCS v3.0.2
```

**2. Test:** does the real table match the contract? The CLI reads `servers:` in the contract to find the catalog and schema. It runs SQL on a SQL warehouse.

```bash
export DATACONTRACT_DATABRICKS_SERVER_HOSTNAME=<workspace-host>
export DATACONTRACT_DATABRICKS_HTTP_PATH=/sql/1.0/warehouses/<warehouse-id>
export DATACONTRACT_DATABRICKS_PROFILE=<profile>   # uses your CLI login, no token needed

datacontract test contracts/orders_silver.odcs.yaml
# 🟢 Data contract is valid. Ran 12 checks.   (columns, types, and the min/max rule)
```

Silver passes because DQX has already moved the bad rows to quarantine.

**3. Export (optional):**

```bash
datacontract export html contracts/orders_silver.odcs.yaml --output orders_silver.html   # a readable page
datacontract export sql  contracts/orders_silver.odcs.yaml                               # CREATE TABLE DDL
```

> **Note on `datacontract export dqx`:** the CLI exports only rules written as `type: custom, engine: dqx` in the contract.
> This demo uses a normal ODCS constraint (`minimum`/`maximum`), so the CLI export returns `[]`.
> The conversion from ODCS constraints to DQX rules is done by **DQX's** `DQGenerator.generate_rules_from_contract` (step 2).

### Who does what

| | ODCS CLI (`datacontract test`) | DQX |
|---|---|---|
| Runs | Laptop or CI, on a SQL warehouse | Inside the Spark pipeline |
| Checks | The whole table: pass or fail | Each row: good or quarantine |
| Use it for | A gate in CI/CD, checking a table after it is written | Stopping bad rows before they reach silver |

## Good to know

- DQX version `0.17.2` is pinned. In this version, a **single** bound (only `minimum`) becomes a check on the whole dataset, so all rows go to quarantine. Set **both** `minimum` and `maximum` to get a row-level check. (Newer DQX versions make a single bound row-level too.)
- The notebooks install DQX with `%pip` because serverless notebook tasks do not take job environments.
- The rule keeps a link to the contract in `user_metadata` (`contract_id`, `contract_version`, `field`), so you can trace each check back to the contract.

## Clean up

```bash
databricks bundle destroy -p <profile>   # deletes the job and the schema (with its tables)
```

## Links

- DQX docs: https://databrickslabs.github.io/dqx/ (guide: *Data Contract Quality Rules Generation*)
- DQX ODCS example: https://github.com/databrickslabs/dqx/blob/main/demos/dqx_demo_datacontract_odcs.py
- Data Contract CLI: https://cli.datacontract.com and https://github.com/datacontract/datacontract-cli
- ODCS standard: https://bitol-io.github.io/open-data-contract-standard/
