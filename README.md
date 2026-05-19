# DBSQL Workshop — NYC Taxi Analytics

A hands-on intro to Databricks SQL using the public `samples.nyctaxi.trips` dataset.

## What's covered

| Module | Topic |
|---|---|
| 1 | Basic queries — `SELECT`, `WHERE`, `GROUP BY` |
| 2 | Joins |
| 3 | Window functions |
| 4 | Delta Lake — `DESCRIBE DETAIL`, `DESCRIBE HISTORY`, time travel |
| 5 | AI Functions — `ai_query`, `ai_classify`, `ai_extract`, `ai_analyze_sentiment`, `ai_summarize` |
| 6 | MLflow basics — train a model and log it |
| 7 | System Tables — operational monitoring via `system.query.history` |

## Prerequisites

- Databricks workspace with Unity Catalog
- A **Serverless SQL Warehouse** (required for AI Functions)
- For Module 6's Python cell: a small compute cluster (any DBR works; mlflow-skinny is installed by the notebook itself)

## Importing into Databricks

**Option 1 — Git folders (recommended):**
1. In your Databricks workspace, click **Workspace → Create → Git folder**
2. Paste the URL: `https://github.com/srikar-pasumarthy/dbsql_notebook`
3. Open `DBSQL_Workshop_NYC_Taxi.sql` and attach a Serverless SQL Warehouse

**Option 2 — CLI:**
```bash
databricks workspace import \
  /Users/<you>/DBSQL_Workshop_NYC_Taxi \
  --file DBSQL_Workshop_NYC_Taxi.sql \
  --format SOURCE \
  --language SQL \
  --overwrite
```

**Option 3 — UI:**
Download `DBSQL_Workshop_NYC_Taxi.sql`, then in Databricks: **Workspace → Import → Drop file**.

## Configuring

The notebook writes assets into `srikar_demo_workspace_catalog.dbsql_workshop`. Change the catalog name in Module 0 (`USE CATALOG ...`) and the cleanup cell in Module 8 to match a catalog you have `CREATE SCHEMA` on.

## Cleanup

Module 8 drops everything created during the workshop (schema, table, materialized view). Run it at the end to leave your workspace as you found it.
