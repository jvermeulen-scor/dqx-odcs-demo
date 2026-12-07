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
contracts volume (ODCS file) ──────┴─(ODCS → DQX)──> dq_rules  (rule table)
```

| Step | Notebook | What happens |
|---|---|---|
| 1 | `src/01_create_bronze.py` | Creates a static bronze table with 6 orders. 2 orders have a negative quantity. |
| 2 | `src/02_generate_rules.py` | DQX reads the contract from the volume and makes the rules. It saves them to the table `dq_rules`. |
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

## Where things are

- Workspace: the one your CLI profile points to (`$PROFILE` below)
- Catalog: `$CATALOG` (default `dqx_odcs_demo_catalog`, set in `databricks.yml`). The `servers:` block in `contracts/orders_silver.odcs.yaml` must use the same catalog, because `datacontract test` reads it from there.
- Contract: volume `$CATALOG.dqx_odcs_demo.contracts`, file `orders_silver.odcs.yaml` (path `/Volumes/$CATALOG/dqx_odcs_demo/contracts/orders_silver.odcs.yaml`)
- Tables: `$CATALOG.dqx_odcs_demo.*` (`orders_bronze`, `dq_rules`, `orders_silver`, `orders_quarantine`)
- Job: `dqx-odcs-demo` (serverless, 3 tasks)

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

The job reads the contract from the volume, builds the rules, and writes silver and quarantine.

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

datacontract test contracts/orders_silver.odcs.yaml
# 🟢 Data contract is valid. Ran 12 checks.   (columns, types, and the min/max rule)
```

If `$CATALOG` differs from the contract's `servers.catalog`, `test` checks the wrong tables. Update the contract to match before you run it.

Silver passes because DQX has already moved the bad rows to quarantine.

**Export (optional):**

```bash
datacontract export html contracts/orders_silver.odcs.yaml --output orders_silver.html   # a readable page
datacontract export sql  contracts/orders_silver.odcs.yaml                               # CREATE TABLE DDL
```

> **Note on** `datacontract export dqx`**:** the CLI exports only rules written as `type: custom, engine: dqx` in the contract.
> This demo uses a normal ODCS constraint (`minimum`/`maximum`), so the CLI export returns `[]`.
> The conversion from ODCS constraints to DQX rules is done by **DQX's** `DQGenerator.generate_rules_from_contract` (step 2 of the job).

## Good to know

- DQX version `0.17.2` is pinned.
- The notebooks install DQX with `%pip` because serverless notebook tasks do not take job environments.
- The rule keeps a link to the contract in `user_metadata` (`contract_id`, `contract_version`, `field`), so you can trace each check back to the contract.

## Clean up

```bash
databricks bundle destroy -p "$PROFILE" --var="catalog=$CATALOG"   # deletes the job, the schema (with its tables) and the contracts volume (with the uploaded file)
```

## Links

- DQX docs: https://databrickslabs.github.io/dqx/ (guide: *Data Contract Quality Rules Generation*)
- DQX ODCS example: https://github.com/databrickslabs/dqx/blob/main/demos/dqx_demo_datacontract_odcs.py
- Data Contract CLI: https://cli.datacontract.com and https://github.com/datacontract/datacontract-cli
- ODCS standard: https://bitol-io.github.io/open-data-contract-standard/
