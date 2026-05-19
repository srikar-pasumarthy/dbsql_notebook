-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Databricks SQL (DBSQL) Workshop — Introduction
-- MAGIC
-- MAGIC A hands-on intro to writing queries in Databricks SQL using the public **`samples.nyctaxi.trips`** dataset (~21M NYC yellow-taxi trips from 2016).
-- MAGIC
-- MAGIC ### What you'll learn
-- MAGIC | Module | Topic |
-- MAGIC |---|---|
-- MAGIC | 1 | Basic queries: `SELECT`, `WHERE`, `GROUP BY` |
-- MAGIC | 2 | Joins |
-- MAGIC | 3 | Window functions |
-- MAGIC | 4 | **Delta Lake** — `DESCRIBE DETAIL`, `DESCRIBE HISTORY`, time travel |
-- MAGIC | 5 | **AI Functions** in pure SQL |
-- MAGIC | 6 | **MLflow basics** — training a small model and logging it |
-- MAGIC | 7 | **System Tables** — operational monitoring via `system.query.history` |
-- MAGIC | 8 | Cleanup |
-- MAGIC
-- MAGIC ### Prerequisites
-- MAGIC - Attach this notebook to a **Serverless SQL Warehouse** (required for AI Functions).
-- MAGIC - For Module 5's Python cell you'll need a small **all-purpose / serverless compute** cluster.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Module 0 — Setup
-- MAGIC
-- MAGIC Create a workshop schema and set it as the default. Everything we create lives here so cleanup is easy.

-- COMMAND ----------

-- DBTITLE 1,Create a workshop schema
CREATE SCHEMA IF NOT EXISTS srikar_demo_workspace_catalog.dbsql_workshop;

USE CATALOG srikar_demo_workspace_catalog;
USE SCHEMA dbsql_workshop;

-- COMMAND ----------

-- DBTITLE 1,Peek at the data
SELECT * FROM samples.nyctaxi.trips LIMIT 5;

-- COMMAND ----------

-- DBTITLE 1,How big is the dataset?
SELECT
  COUNT(*)                          AS total_trips,
  MIN(tpep_pickup_datetime)::DATE   AS earliest,
  MAX(tpep_pickup_datetime)::DATE   AS latest
FROM samples.nyctaxi.trips;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Module 1 — Basic Queries
-- MAGIC
-- MAGIC The fundamentals: filter, sort, aggregate, group.

-- COMMAND ----------

-- DBTITLE 1,Filter and sort
SELECT
  tpep_pickup_datetime,
  trip_distance,
  fare_amount,
  pickup_zip
FROM samples.nyctaxi.trips
WHERE fare_amount > 50
ORDER BY fare_amount DESC
LIMIT 10;

-- COMMAND ----------

-- DBTITLE 1,Aggregations
SELECT
  COUNT(*)                       AS trips,
  ROUND(AVG(fare_amount), 2)     AS avg_fare,
  ROUND(AVG(trip_distance), 2)   AS avg_distance_mi,
  ROUND(SUM(fare_amount), 0)     AS total_revenue
FROM samples.nyctaxi.trips
WHERE fare_amount BETWEEN 0 AND 200;

-- COMMAND ----------

-- DBTITLE 1,Group by pickup zip — top 10 busiest
SELECT
  pickup_zip,
  COUNT(*)                       AS trips,
  ROUND(AVG(fare_amount), 2)     AS avg_fare
FROM samples.nyctaxi.trips
WHERE fare_amount BETWEEN 0 AND 200
GROUP BY pickup_zip
ORDER BY trips DESC
LIMIT 10;

-- COMMAND ----------

-- DBTITLE 1,Daily trip counts using date functions
SELECT
  tpep_pickup_datetime::DATE     AS pickup_date,
  COUNT(*)                       AS trips,
  ROUND(SUM(fare_amount), 0)     AS revenue
FROM samples.nyctaxi.trips
WHERE tpep_pickup_datetime BETWEEN '2016-02-01' AND '2016-02-15'
GROUP BY tpep_pickup_datetime::DATE
ORDER BY pickup_date;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Module 2 — Joins
-- MAGIC
-- MAGIC We'll create a tiny reference table mapping NYC zip codes to neighborhoods, then join it to the trips data.

-- COMMAND ----------

-- DBTITLE 1,Build a small zip → neighborhood reference table
CREATE OR REPLACE TABLE nyc_zip_lookup (
  zip          INT,
  neighborhood STRING
);

INSERT INTO nyc_zip_lookup VALUES
  (10001, 'Chelsea / Midtown West'),
  (10003, 'East Village'),
  (10011, 'Chelsea'),
  (10018, 'Garment District'),
  (10019, 'Midtown West'),
  (10022, 'Midtown East'),
  (10023, 'Upper West Side'),
  (10036, 'Times Square'),
  (10128, 'Upper East Side'),
  (11371, 'LaGuardia Airport'),
  (11422, 'JFK Area');

SELECT * FROM nyc_zip_lookup;

-- COMMAND ----------

-- DBTITLE 1,INNER JOIN — only trips from zips we know about
SELECT
  z.neighborhood,
  COUNT(*)                     AS trips,
  ROUND(AVG(t.fare_amount), 2) AS avg_fare
FROM samples.nyctaxi.trips t
INNER JOIN nyc_zip_lookup z ON t.pickup_zip = z.zip
GROUP BY z.neighborhood
ORDER BY trips DESC;

-- COMMAND ----------

-- DBTITLE 1,Multi-join — pickup AND dropoff neighborhood
SELECT
  p.neighborhood              AS pickup_area,
  d.neighborhood              AS dropoff_area,
  COUNT(*)                    AS trips,
  ROUND(AVG(t.fare_amount), 2) AS avg_fare,
  ROUND(AVG(t.trip_distance), 2) AS avg_miles
FROM samples.nyctaxi.trips t
JOIN nyc_zip_lookup p ON t.pickup_zip  = p.zip
JOIN nyc_zip_lookup d ON t.dropoff_zip = d.zip
GROUP BY p.neighborhood, d.neighborhood
ORDER BY trips DESC
LIMIT 15;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Module 3 — Window Functions
-- MAGIC
-- MAGIC Window functions compute values across a "window" of related rows without collapsing them into a group. Great for **ranks**, **running totals**, and **moving averages**.

-- COMMAND ----------

-- DBTITLE 1,Rank zip codes by daily trips
SELECT
  pickup_zip,
  tpep_pickup_datetime::DATE AS pickup_date,
  COUNT(*)                   AS trips,
  RANK() OVER (
    PARTITION BY tpep_pickup_datetime::DATE
    ORDER BY COUNT(*) DESC
  ) AS daily_rank
FROM samples.nyctaxi.trips
WHERE tpep_pickup_datetime BETWEEN '2016-02-01' AND '2016-02-03'
GROUP BY pickup_zip, tpep_pickup_datetime::DATE
QUALIFY daily_rank <= 5
ORDER BY pickup_date, daily_rank;

-- COMMAND ----------

-- DBTITLE 1,7-day rolling average of daily trips
WITH daily AS (
  SELECT
    tpep_pickup_datetime::DATE AS pickup_date,
    COUNT(*)                   AS trips
  FROM samples.nyctaxi.trips
  GROUP BY tpep_pickup_datetime::DATE
)
SELECT
  pickup_date,
  trips,
  ROUND(AVG(trips) OVER (
    ORDER BY pickup_date
    ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
  ), 0) AS trips_7d_moving_avg
FROM daily
ORDER BY pickup_date;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Module 4 — Delta Lake Features
-- MAGIC
-- MAGIC Every table you create in Databricks is a **Delta Lake** table by default. Delta gives you ACID transactions, schema evolution, and — most useful for analytics — **versioning and time travel**.
-- MAGIC
-- MAGIC We'll use the `nyc_zip_lookup` table you created in Module 2 to demonstrate:
-- MAGIC - `DESCRIBE DETAIL` — table metadata (format, location, size, properties)
-- MAGIC - `DESCRIBE HISTORY` — full commit log
-- MAGIC - `VERSION AS OF` — time travel to a previous state

-- COMMAND ----------

-- DBTITLE 1,DESCRIBE DETAIL — confirm it's Delta + see metadata
DESCRIBE DETAIL nyc_zip_lookup;

-- COMMAND ----------

-- DBTITLE 1,Make a change — add two new zips
INSERT INTO nyc_zip_lookup VALUES
  (10010, 'Flatiron'),
  (10016, 'Murray Hill');

-- COMMAND ----------

-- DBTITLE 1,Make another change — correct a neighborhood name
UPDATE nyc_zip_lookup
SET neighborhood = 'JFK Airport Area'
WHERE zip = 11422;

-- COMMAND ----------

-- DBTITLE 1,DESCRIBE HISTORY — every change is a versioned commit
DESCRIBE HISTORY nyc_zip_lookup;

-- COMMAND ----------

-- DBTITLE 1,Time travel — what did the table look like at version 1 (the original INSERT)?
SELECT * FROM nyc_zip_lookup VERSION AS OF 1
ORDER BY zip;

-- COMMAND ----------

-- DBTITLE 1,Compare to the current state
SELECT * FROM nyc_zip_lookup
ORDER BY zip;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC You can also time-travel by timestamp: `SELECT * FROM tbl TIMESTAMP AS OF '2026-05-18 12:00:00'`. By default, Delta keeps versions for 7 days (configurable per table).

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Module 5 — AI Functions
-- MAGIC
-- MAGIC **AI Functions** call Foundation Models (Llama, etc.) and built-in ML directly from SQL — no Python required.
-- MAGIC
-- MAGIC | Function | Purpose |
-- MAGIC |---|---|
-- MAGIC | `ai_query()` | General-purpose: call any model serving endpoint |
-- MAGIC | `ai_classify()` | Single-label classification |
-- MAGIC | `ai_analyze_sentiment()` | positive / negative / neutral / mixed |
-- MAGIC | `ai_extract()` | Named-entity extraction |
-- MAGIC | `ai_summarize()` | Summarize text |

-- COMMAND ----------

-- DBTITLE 1,ai_query — call Llama 3.3 70B with a plain prompt
SELECT ai_query(
  'databricks-meta-llama-3-3-70b-instruct',
  'In one sentence, explain why NYC taxi fares typically increase during rush hour.'
) AS answer;

-- COMMAND ----------

-- DBTITLE 1,ai_query on real data — generate descriptions per zip
WITH top_zips AS (
  SELECT
    pickup_zip,
    COUNT(*)                       AS trips,
    ROUND(AVG(fare_amount), 2)     AS avg_fare
  FROM samples.nyctaxi.trips
  GROUP BY pickup_zip
  ORDER BY trips DESC
  LIMIT 5
)
SELECT
  pickup_zip,
  trips,
  avg_fare,
  ai_query(
    'databricks-meta-llama-3-3-70b-instruct',
    CONCAT(
      'In one short sentence, suggest a likely rider profile for NYC zip ',
      pickup_zip, ' with ', trips, ' daily-equivalent trips and an average fare of $', avg_fare, '.'
    )
  ) AS rider_profile
FROM top_zips;

-- COMMAND ----------

-- DBTITLE 1,ai_classify — bucket trips into business categories
SELECT
  pickup_zip,
  dropoff_zip,
  trip_distance,
  fare_amount,
  ai_classify(
    CONCAT('Trip of ', trip_distance, ' miles for $', fare_amount),
    ARRAY('short_local', 'mid_range', 'long_haul', 'airport_run', 'suspicious_outlier')
  ) AS trip_category
FROM samples.nyctaxi.trips
WHERE fare_amount BETWEEN 0 AND 200
LIMIT 20;

-- COMMAND ----------

-- DBTITLE 1,ai_extract — pull entities from a text column
WITH sample_reviews(review_id, review_text) AS (VALUES
  (1, 'Driver John was fast and friendly. Picked me up at JFK Terminal 4 around 9pm. Fare was $65.'),
  (2, 'Cab from Times Square to Brooklyn took an hour. Got dropped off near 5th Ave. Tipped $10.'),
  (3, 'Late-night ride home from Chelsea, driver Maria was great. Cost about $25.')
)
SELECT
  review_id,
  review_text,
  ai_extract(review_text, ARRAY('driver_name', 'location', 'price')) AS entities
FROM sample_reviews;

-- COMMAND ----------

-- DBTITLE 1,ai_analyze_sentiment — quick sentiment classification
WITH sample_reviews(review_id, review_text) AS (VALUES
  (1, 'The driver was rude and the cab smelled awful.'),
  (2, 'Smooth ride, great driver, would book again.'),
  (3, 'Fine — got me there on time but nothing special.')
)
SELECT
  review_id,
  review_text,
  ai_analyze_sentiment(review_text) AS sentiment
FROM sample_reviews;

-- COMMAND ----------

-- DBTITLE 1,ai_summarize — condense long text in SQL
SELECT ai_summarize(
  'The Metropolitan Transportation Authority (MTA) is a public benefit corporation responsible '
  || 'for public transportation in the New York metropolitan area. The MTA is the largest public '
  || 'transit authority in the United States, serving over 15 million people across a 5,000-square-mile '
  || 'travel area. It operates subways, buses, and commuter rail systems for New York City and surrounding counties.',
  25
) AS short_summary;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Module 6 — MLflow Basics
-- MAGIC
-- MAGIC **MLflow** is Databricks' open-source platform for the ML lifecycle: tracking experiments, packaging models, and managing deployment. The most useful touch-point for a DBSQL workshop is **logging your own trained models** — once registered, you can deploy them to Model Serving and call them from SQL with `ai_query()`.
-- MAGIC
-- MAGIC ### What about my `ai_query` calls?
-- MAGIC
-- MAGIC `ai_query()` calls **don't automatically appear in the Experiments tab** — they're SQL function invocations against Foundation Model endpoints, not Python ML runs. To inspect them you'd look at:
-- MAGIC
-- MAGIC - **Query History** (left nav) — every SQL statement, including `ai_query` duration
-- MAGIC - **`system.serving.served_entities`** — usage metrics by endpoint
-- MAGIC - **AI Gateway / Inference Tables** — opt-in request/response logging configured on a Foundation Model endpoint
-- MAGIC
-- MAGIC For end-to-end *traced* AI applications (prompts + outputs visible in the Experiments → Traces tab), you'd use the **MLflow Tracing SDK** from Python — not in scope for this intro.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Train and log your own model
-- MAGIC
-- MAGIC The cell below switches to **Python** (using `%python`) and:
-- MAGIC
-- MAGIC 1. Pulls a sample of `samples.nyctaxi.trips` into a Pandas DataFrame.
-- MAGIC 2. Trains a small **fare prediction** model with scikit-learn.
-- MAGIC 3. Logs the model, parameters, and metrics to MLflow with `mlflow.sklearn.autolog()`.
-- MAGIC
-- MAGIC > Switch to an **all-purpose / serverless compute** cluster for this cell — SQL warehouses don't run Python.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC # Install MLflow (skinny build avoids runtime conflicts)
-- MAGIC %pip install --quiet mlflow-skinny[databricks] scikit-learn
-- MAGIC dbutils.library.restartPython()

-- COMMAND ----------

-- MAGIC %python
-- MAGIC import numpy as np
-- MAGIC import mlflow
-- MAGIC from sklearn.ensemble import RandomForestRegressor
-- MAGIC from sklearn.model_selection import train_test_split
-- MAGIC from sklearn.metrics import mean_squared_error, r2_score
-- MAGIC
-- MAGIC # 1. Pull a sample of the data into Pandas. Cast ints to float so MLflow
-- MAGIC #    can record a schema that handles missing values cleanly.
-- MAGIC df = spark.sql("""
-- MAGIC   SELECT
-- MAGIC     CAST(trip_distance AS DOUBLE) AS trip_distance,
-- MAGIC     CAST(pickup_zip    AS DOUBLE) AS pickup_zip,
-- MAGIC     CAST(dropoff_zip   AS DOUBLE) AS dropoff_zip,
-- MAGIC     CAST(fare_amount   AS DOUBLE) AS fare_amount
-- MAGIC   FROM samples.nyctaxi.trips
-- MAGIC   WHERE fare_amount BETWEEN 0 AND 200
-- MAGIC     AND trip_distance BETWEEN 0 AND 50
-- MAGIC   LIMIT 50000
-- MAGIC """).toPandas()
-- MAGIC
-- MAGIC X = df[["trip_distance", "pickup_zip", "dropoff_zip"]]
-- MAGIC y = df["fare_amount"]
-- MAGIC X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42)
-- MAGIC
-- MAGIC # 2. Autolog: MLflow records params, metrics, and the trained model automatically
-- MAGIC mlflow.sklearn.autolog()
-- MAGIC
-- MAGIC # 3. Train and log
-- MAGIC with mlflow.start_run(run_name="fare_predictor_intro") as run:
-- MAGIC     model = RandomForestRegressor(n_estimators=50, max_depth=10, random_state=42)
-- MAGIC     model.fit(X_train, y_train)
-- MAGIC
-- MAGIC     preds = model.predict(X_test)
-- MAGIC     rmse  = float(np.sqrt(mean_squared_error(y_test, preds)))
-- MAGIC     r2    = float(r2_score(y_test, preds))
-- MAGIC
-- MAGIC     mlflow.log_metric("rmse", rmse)
-- MAGIC     mlflow.log_metric("r2", r2)
-- MAGIC
-- MAGIC     print(f"Run ID: {run.info.run_id}")
-- MAGIC     print(f"RMSE: ${rmse:.2f}")
-- MAGIC     print(f"R^2:  {r2:.3f}")
-- MAGIC     print("\nOpen Experiments in the sidebar to view this run.")

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### What just happened?
-- MAGIC
-- MAGIC - `mlflow.sklearn.autolog()` captured the model, parameters (`n_estimators`, `max_depth`), and built-in metrics — no manual logging needed.
-- MAGIC - The trained model is now in the **MLflow Model Registry**. You could promote it, version it, and deploy it to Model Serving.
-- MAGIC - Once deployed, you could call it from SQL with:
-- MAGIC
-- MAGIC ```sql
-- MAGIC SELECT
-- MAGIC   trip_distance,
-- MAGIC   pickup_zip,
-- MAGIC   ai_query(
-- MAGIC     'my_fare_predictor_endpoint',
-- MAGIC     named_struct(
-- MAGIC       'trip_distance', trip_distance,
-- MAGIC       'pickup_zip',    pickup_zip,
-- MAGIC       'dropoff_zip',   dropoff_zip
-- MAGIC     ),
-- MAGIC     returnType => 'DOUBLE'
-- MAGIC   ) AS predicted_fare
-- MAGIC FROM samples.nyctaxi.trips
-- MAGIC LIMIT 10;
-- MAGIC ```

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Module 7 — System Tables: Operational Monitoring
-- MAGIC
-- MAGIC Databricks publishes **system tables** under the `system.*` catalog with audit, billing, lineage, and query history data. The most useful one for SQL workshops is **`system.query.history`** — every query run in the workspace, with timing, user, and statement text.
-- MAGIC
-- MAGIC Common use cases:
-- MAGIC - Spot the slowest queries
-- MAGIC - Understand who is running what
-- MAGIC - Track warehouse utilization

-- COMMAND ----------

-- DBTITLE 1,Recent queries on this workspace
SELECT
  start_time,
  executed_by,
  statement_type,
  total_duration_ms,
  LEFT(statement_text, 100) AS statement_preview
FROM system.query.history
WHERE start_time >= current_timestamp() - INTERVAL 1 HOUR
ORDER BY start_time DESC
LIMIT 10;

-- COMMAND ----------

-- DBTITLE 1,Slowest queries today (by duration)
SELECT
  start_time,
  executed_by,
  statement_type,
  ROUND(total_duration_ms / 1000.0, 2) AS duration_sec,
  LEFT(statement_text, 120) AS statement_preview
FROM system.query.history
WHERE start_time >= current_date()
  AND statement_type = 'SELECT'
ORDER BY total_duration_ms DESC
LIMIT 10;

-- COMMAND ----------

-- DBTITLE 1,Query volume by user — last 24 hours
SELECT
  executed_by,
  COUNT(*)                          AS query_count,
  ROUND(AVG(total_duration_ms), 0)  AS avg_duration_ms,
  ROUND(SUM(total_duration_ms) / 1000.0 / 60.0, 1) AS total_compute_minutes
FROM system.query.history
WHERE start_time >= current_timestamp() - INTERVAL 1 DAY
GROUP BY executed_by
ORDER BY query_count DESC
LIMIT 10;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Other system tables worth exploring:
-- MAGIC - **`system.billing.usage`** — DBU consumption by workspace, user, SKU
-- MAGIC - **`system.access.audit`** — every workspace action (logins, table access, etc.)
-- MAGIC - **`system.access.table_lineage`** — which tables read from / write to which
-- MAGIC - **`system.compute.warehouses`** — SQL warehouse configuration history

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Module 8 — Cleanup
-- MAGIC
-- MAGIC Drop everything created during the workshop.

-- COMMAND ----------

DROP TABLE IF EXISTS nyc_zip_lookup;
DROP SCHEMA IF EXISTS srikar_demo_workspace_catalog.dbsql_workshop CASCADE;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Recap
-- MAGIC
-- MAGIC You wrote:
-- MAGIC
-- MAGIC - **Basic queries** with `SELECT`, `WHERE`, `GROUP BY`
-- MAGIC - **Joins** between trips and a zip-code reference table
-- MAGIC - **Window functions** for ranks and rolling averages
-- MAGIC - **Delta Lake** time travel using `DESCRIBE HISTORY` and `VERSION AS OF`
-- MAGIC - **AI Functions** that call LLMs directly from SQL
-- MAGIC - A **scikit-learn model** logged to MLflow from a single Python cell
-- MAGIC - **System tables** for operational query monitoring
-- MAGIC
-- MAGIC ### Next steps
-- MAGIC - Build an **AI/BI Dashboard** on these tables
-- MAGIC - Try **Genie Spaces** for natural-language Q&A over your data
-- MAGIC - Deploy your fare predictor with **Model Serving** and call it from SQL
