# Databricks notebook source
# MAGIC %md
# MAGIC # 00 Setup
# MAGIC Creates the schema, volumes, the review table used by the app, and the shared MLflow folder.
# MAGIC Publishes the list of quarters as a task value so the ingest task can loop over it.

# COMMAND ----------
dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "signalscope")
dbutils.widgets.text("first_quarter", "2024q1")
dbutils.widgets.text("last_quarter", "2025q4")

CAT = dbutils.widgets.get("catalog")
SCH = dbutils.widgets.get("schema")


def quarters(first, last):
    y, q = int(first[:4]), int(first[-1])
    ly, lq = int(last[:4]), int(last[-1])
    out = []
    while (y, q) <= (ly, lq):
        out.append(f"{y}q{q}")
        y, q = (y + 1, 1) if q == 4 else (y, q + 1)
    return out


QUARTERS = quarters(dbutils.widgets.get("first_quarter"), dbutils.widgets.get("last_quarter"))

# COMMAND ----------
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CAT}.{SCH} COMMENT 'SignalScope: drug safety signal detection on FDA FAERS'")
for vol, note in [("landing", "Raw FAERS quarterly files and openFDA label files, as downloaded"),
                  ("evidence", "Run evidence exported for the report")]:
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {CAT}.{SCH}.{vol} COMMENT '{note}'")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CAT}.{SCH}.app_reviews (
  review_id STRING,
  ingredient STRING,
  pt STRING,
  decision STRING,
  note STRING,
  reviewer STRING,
  reviewed_at TIMESTAMP
)
CLUSTER BY (ingredient)
COMMENT 'Reviewer decisions on signals, written by the SignalScope app'
TBLPROPERTIES (delta.enableChangeDataFeed = true)
""")

# COMMAND ----------
import os

os.makedirs("/Workspace/Shared/signalscope", exist_ok=True)
dbutils.jobs.taskValues.set("quarters", QUARTERS)
print("catalog", CAT, "schema", SCH)
print("quarters", QUARTERS)
display(spark.sql(f"SHOW VOLUMES IN {CAT}.{SCH}"))
