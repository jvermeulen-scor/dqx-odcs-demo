# DQX + ODCS demo

A small demo that shows how a **data contract (ODCS)** and **DQX** work together on Databricks.

- **ODCS** (Open Data Contract Standard) is a YAML file. It says what good data looks like.
- **DQX** (Databricks Labs) checks data in Spark. It can **read an ODCS contract and turn it into DQX rules**.

You write the rule once, in the contract. DQX makes the check from it.

## What the demo does

```
orders_bronze ──(1 transform)──> DQX checks ──┬──> orders_silver      (rows with no error)
                                   ▲          └──> orders_quarantine  (rows with an error or warning + reasons)
                                   │                      │
contracts volume (ODCS file) ──────┴─(ODCS → DQX)──> dq_rules         ▼
                                                     dq_check_results  (PASS/FAIL per rule)
                                                     dq_issue_details  (one row per failing row + rule)
```

| Step | Notebook | What happens |
|---|---|---|
| 1 | `src/01_create_bronze.py` | Creates two static bronze tables: `customers_bronze` (4 customers) and `orders_bronze` (9 orders). Most bad orders break exactly one rule. |
| 2 | `src/02_generate_rules.py` | DQX reads the contract from the volume and makes the rules. It saves them to the table `dq_rules`. |
| 3 | `src/03_bronze_to_silver.py` | **One transform:** `total_amount = quantity * unit_price`. Then DQX loads the rules and applies them. |
| 4 | `src/04_report_results.py` | Writes `dq_check_results` and `dq_issue_details` for dashboards and drill-down. |

### The rules

The contract has 7 rules. 5 are normal ODCS constraints that DQX converts. 2 are written out in DQX format (`type: custom, engine: dqx`), for checks that ODCS has no constraint for.

| In the contract | DQX check | Dimension | Criticality |
|---|---|---|---|
| `order_id: required: true` | `is_not_null` | completeness | error |
| `customer_id: required: true` | `is_not_null` | completeness | error |
| `order_id: unique: true` | `is_unique` | uniqueness | error |
| `status: pattern: '^(PENDING\|SHIPPED\|DELIVERED\|CANCELLED)$'` | `regex_match` | validity | error |
| `total_amount: minimum: 0, maximum: 100000` | `is_in_range` | validity | error |
| DQX rule: customer must exist in `customers_bronze` | `foreign_key` | consistency | error |
| DQX rule: `order_date <= current_date()` | `sql_expression` | timeliness | **warn** |

- **error:** the row goes to quarantine, not to silver.
- **warn:** the row goes to silver **and** to quarantine. It is loaded, and it is also kept for review.

### Result

| Table | Rows | What is in it |
|---|---|---|
| `orders_silver` | 3 | O-001, O-002, and O-009 (only a warning) |
| `orders_quarantine` | 7 | O-003 to O-007 (errors, including both O-007 rows) and O-009 (warning). The reasons are in `_errors` / `_warnings`. |
| `dq_check_results` | 7 | One per rule: 1 PASS (`order_id_is_null`), 6 FAIL, with the number of failing rows |
| `dq_issue_details` | 7 | One per failing row and rule, for example `O-005, customer_id_exists_in_customers, "Value 'C-99' ... not found"` |

Every rule keeps a link to the contract (`contract_id`, `contract_version`, `rule_type`). So in `dq_check_results` you can see which contract version each check came from.

## Where things are

- Workspace: the one your CLI profile points to (`$PROFILE` below)
- Catalog: `$CATALOG` (default `dqx_odcs_demo_catalog`, set in `databricks.yml`). The `servers:` block in `contracts/orders_silver.odcs.yaml` must use the same catalog, because `datacontract test` reads it from there.
- Contract: volume `$CATALOG.dqx_odcs_demo.contracts`, file `orders_silver.odcs.yaml` (path `/Volumes/$CATALOG/dqx_odcs_demo/contracts/orders_silver.odcs.yaml`)
- Tables: `$CATALOG.dqx_odcs_demo.*` (`customers_bronze`, `orders_bronze`, `dq_rules`, `orders_silver`, `orders_quarantine`, `dq_check_results`, `dq_issue_details`)
- Job: `dqx-odcs-demo` (serverless, 4 tasks)

## Run the demo

You need the Databricks CLI (v0.250+) and the `datacontract` CLI (see [Install the datacontract CLI](#install-the-datacontract-cli)).

Set these once in your shell. Every command below uses them:

```bash
export PROFILE=<profile>              # your Databricks CLI profile (see databricks auth login)
export CATALOG=dqx_odcs_demo_catalog  # catalog for this run; overrides the default in databricks.yml
```

If you set `DATABRICKS_HOST` and auth env vars instead of a profile, you can leave out `-p "$PROFILE"`.

The run has three steps: **deploy → CLI → run**.

### 1. Deploy

```bash
databricks bundle validate -p "$PROFILE" --var="catalog=$CATALOG"
databricks bundle deploy   -p "$PROFILE" --var="catalog=$CATALOG"   # creates the schema, the contracts volume, the job and uploads the notebooks
```

`bundle deploy` does **not** upload the contract. `databricks.yml` excludes `contracts/**` from the sync.

### 2. CLI: lint and upload the contract

```bash
# Check that the contract is valid ODCS before it ships
datacontract lint contracts/orders_silver.odcs.yaml

# Upload it to the contracts volume (--overwrite replaces the old copy)
databricks fs cp contracts/orders_silver.odcs.yaml \
  dbfs:/Volumes/$CATALOG/dqx_odcs_demo/contracts/ \
  --overwrite -p "$PROFILE"
```

### 3. Run

```bash
databricks bundle run dqx_odcs_demo -p "$PROFILE" --var="catalog=$CATALOG"
```

The job reads the contract from the volume, builds the rules, writes silver and quarantine, and then writes the two result tables.

### How the rules get to Databricks

1. The CLI step uploads the contract to the volume (`/Volumes/$CATALOG/dqx_odcs_demo/contracts/`).
2. The `generate_rules` task reads the contract from the volume, turns it into DQX rules, and saves them to the Delta table `dq_rules`.
3. The `bronze_to_silver` task loads the rules from `dq_rules`. It does not read the contract.

To change a rule: edit the contract, run `datacontract lint`, run the `databricks fs cp` upload again, then run `bundle run`. Nothing needs a redeploy.

## Install the datacontract CLI

The Data Contract CLI (https://cli.datacontract.com) works with the same contract file. You can run it on your laptop or in CI.

**Install** (needs Python 3.10+; [uv](https://docs.astral.sh/uv/) is the easiest way):

```bash
uv tool install --python 3.11 'datacontract-cli[databricks]'
# or run it once without installing: uvx --python 3.11 --from 'datacontract-cli[databricks]' datacontract ...
```

**Lint** is the check used in step 2. It answers: is the YAML a valid ODCS contract?

```bash
datacontract lint contracts/orders_silver.odcs.yaml
# 🟢 Data contract is valid against ODCS v3.0.2
```

## After the run

These commands need the silver table to exist, so run them after step 3.

**Test:** does the real table match the contract? The CLI reads `servers:` in the contract to find the catalog and schema. It runs SQL on a SQL warehouse.

```bash
export DATACONTRACT_DATABRICKS_SERVER_HOSTNAME=<workspace-host>          # hostname only, without https://
export DATACONTRACT_DATABRICKS_HTTP_PATH=/sql/1.0/warehouses/<warehouse-id>
export DATACONTRACT_DATABRICKS_PROFILE="$PROFILE"   # uses your CLI login, no token needed

export DATACONTRACT_DATABRICKS_CATALOG="$CATALOG"  # overrides servers.catalog in the contract

datacontract test contracts/orders_silver.odcs.yaml
# 🟢 Data contract is valid. Ran 20 checks.   (columns, types, required, unique, pattern, min/max)
```

Without `DATACONTRACT_DATABRICKS_CATALOG`, `test` uses the contract's `servers.catalog` (`dqx_odcs_demo_catalog`). If that is not your `$CATALOG`, it checks the wrong tables.

Silver passes because DQX has already moved the bad rows to quarantine.
The CLI checks only the ODCS constraints. It skips the two `engine: dqx` rules (`foreign_key`, `sql_expression`), which DQX runs in the job.

**Export (optional):**

```bash
datacontract export html contracts/orders_silver.odcs.yaml --output orders_silver.html   # a readable page
datacontract export sql  contracts/orders_silver.odcs.yaml                               # CREATE TABLE DDL
```

> **Note on** `datacontract export dqx`**:** the CLI exports only rules written as `type: custom, engine: dqx` in the contract.
> Here that gives 2 rules (`foreign_key`, `sql_expression`), with `{{ catalog }}` still in them. It does not give the 5 ODCS constraints.
> The conversion of all 7 rules is done by **DQX's** `DQGenerator.generate_rules_from_contract` (step 2 of the job).

## Good to know

- DQX version `0.17.2` is pinned. Use **both** `minimum` and `maximum`: in this version a single bound becomes a check on the whole table, not on each row.
- The `foreign_key` rule needs the full table name. The contract uses `{{ catalog }}.{{ schema }}.customers_bronze`. DQX does not fill in placeholders, so notebook 02 replaces them before it gives the contract to DQX (`DataContract(data_contract_str=...)`).
- `dimension` on the written-out rules is the standard ODCS field. DQX copies it into the rule, next to the dimension it sets on the converted rules.
- `is_unique` flags **every** copy of a duplicate, so both O-007 rows go to quarantine.
- The notebooks install DQX with `%pip` because serverless notebook tasks do not take job environments.
- Each rule keeps a link to the contract in `user_metadata` (`contract_id`, `contract_version`, `field`), so you can trace each check back to the contract.

## Clean up

```bash
databricks bundle destroy -p "$PROFILE" --var="catalog=$CATALOG"   # deletes the job, the schema (with its tables) and the contracts volume (with the uploaded file)
```

## Links

- DQX docs: https://databrickslabs.github.io/dqx/ (guide: *Data Contract Quality Rules Generation*)
- DQX ODCS example: https://github.com/databrickslabs/dqx/blob/main/demos/dqx_demo_datacontract_odcs.py
- Data Contract CLI: https://cli.datacontract.com and https://github.com/datacontract/datacontract-cli
- ODCS standard: https://bitol-io.github.io/open-data-contract-standard/
