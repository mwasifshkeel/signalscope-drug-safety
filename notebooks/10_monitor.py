# Databricks notebook source
# MAGIC %md
# MAGIC # 10 Scoring and drift monitoring
# MAGIC Scheduled every two days by `signalscope_monitoring`, and run at the end of the main job.
# MAGIC
# MAGIC 1. The champion model scores the test quarters through the feature store. Each scoring day adds one set of rows
# MAGIC    to `prd_case_triage`; `v_case_triage_current` holds the latest score of every case.
# MAGIC 2. Drift is measured with the population stability index (PSI) against a sample of the training period, in two
# MAGIC    day windows of FDA receipt date, so a change in incoming reports shows up within days.
# MAGIC 3. Every run is logged, with the shift of the score distribution since the previous run.
# MAGIC 4. The Data Quality Monitoring inference profile is refreshed against the same training baseline.
# MAGIC
# MAGIC PSI below 0.1 is stable, 0.1 to 0.25 is worth watching, above 0.25 is a shift.

# COMMAND ----------
# MAGIC %pip install -q databricks-feature-engineering
# MAGIC %restart_python

# COMMAND ----------
import logging
from datetime import date

import mlflow
import numpy as np
import pandas as pd
from databricks.feature_engineering import FeatureEngineeringClient
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.catalog import MonitorInferenceLog, MonitorInferenceLogProblemType
from mlflow import MlflowClient
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "signalscope")
CAT = dbutils.widgets.get("catalog")
SCH = dbutils.widgets.get("schema")
T = lambda name: f"{CAT}.{SCH}.{name}"

mlflow.set_registry_uri("databricks-uc")
logging.getLogger("mlflow.data").setLevel(logging.ERROR)
mlflow.set_experiment("/Shared/signalscope/triage")
fe = FeatureEngineeringClient()
MODEL_FE = T("triage_model_fe")
FEATURES = ["age_years", "wt_kg", "n_drugs", "n_suspect", "n_concomitant", "reporter_us", "reporter_hcp",
            "is_followup", "from_manufacturer"]

champion = MlflowClient().get_model_version_by_alias(MODEL_FE, "champion")
THRESHOLD = float(champion.tags["alert_threshold"])
TEST_Q = champion.tags["test_quarters"].split(",")
quarters = sorted(r[0] for r in spark.table(T("gld_case")).select("quarter").distinct().collect())
TRAIN_Q = quarters[:quarters.index(TEST_Q[0])]
print("champion version", champion.version, "| training period", TRAIN_Q, "| scored quarters", TEST_Q)

# COMMAND ----------
# MAGIC %md ## Batch scoring

# COMMAND ----------
cases = (spark.table(T("gld_case")).where("primaryid IS NOT NULL")
         .select("primaryid", "quarter", F.col("fda_dt").cast("timestamp").alias("report_ts"), F.col("died").alias("label")))


def score(df):
    return (fe.score_batch(model_uri=f"models:/{MODEL_FE}@champion", df=df, result_type="double")
            .select("primaryid", "quarter", "report_ts", "label", F.col("prediction").alias("score"))
            .withColumn("alert", (F.col("score") >= THRESHOLD).cast("int"))
            .withColumn("model_version", F.lit(str(champion.version)))
            .withColumn("scored_at", F.current_timestamp()))


spark.sql(f"""
CREATE TABLE IF NOT EXISTS {T('prd_case_triage')} (
  primaryid BIGINT, quarter STRING, report_ts TIMESTAMP, label INT, score DOUBLE, alert INT,
  model_version STRING, scored_at TIMESTAMP)
CLUSTER BY (quarter)
COMMENT 'Inference log of the champion model: one row per case and scoring day, with the true outcome'
TBLPROPERTIES (delta.enableChangeDataFeed = true)
""")
score(cases.where(F.col("quarter").isin(TEST_Q))).createOrReplaceTempView("new_scores")
spark.sql(f"""
MERGE INTO {T('prd_case_triage')} t USING new_scores s
ON t.primaryid = s.primaryid AND to_date(t.scored_at) = to_date(s.scored_at)
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")
spark.sql(f"""
CREATE OR REPLACE VIEW {T('v_case_triage_current')}
COMMENT 'Latest triage score of every scored case'
AS SELECT * FROM {T('prd_case_triage')}
QUALIFY row_number() OVER (PARTITION BY primaryid ORDER BY scored_at DESC) = 1
""")

total = cases.where(F.col("quarter").isin(TRAIN_Q)).count()
sample = cases.where(F.col("quarter").isin(TRAIN_Q)).sample(fraction=min(1.0, 100_000 / total), seed=5)
score(sample).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(T("mon_baseline"))

# COMMAND ----------
# MAGIC %md ## Drift against the training period, in two day windows

# COMMAND ----------
def with_features(table):
    return (spark.table(T(table)).select("primaryid", "report_ts", "score", "alert", "label")
            .join(spark.table(T("ftr_case")).select("primaryid", *FEATURES), "primaryid")).toPandas()


def shares(values, edges=None, categories=None):
    if categories is not None:
        out = np.array([(values == c).mean() for c in categories])
    else:
        out = np.histogram(values, edges)[0] / len(values)
    return np.clip(out, 1e-4, None)


def psi(expected, actual):
    expected = expected[~np.isnan(expected)]
    actual = actual[~np.isnan(actual)]
    if not len(expected) or not len(actual):
        return 0.0
    values = np.unique(expected)
    if len(values) <= 10:
        categories = np.union1d(values, np.unique(actual))
        e, a = shares(expected, categories=categories), shares(actual, categories=categories)
    else:
        edges = np.unique(np.quantile(expected, np.linspace(0, 1, 11)))
        edges[0], edges[-1] = -np.inf, np.inf
        e, a = shares(expected, edges), shares(actual, edges)
    return float(((a - e) * np.log(a / e)).sum())


def status(value):
    return "shift" if value >= 0.25 else "watch" if value >= 0.1 else "stable"


def quarter_range(q):
    year, number = int(q[:4]), int(q[-1])
    first = date(year, 3 * number - 2, 1)
    after = date(year + (number == 4), 1 if number == 4 else 3 * number + 1, 1)
    return first, after


baseline = with_features("mon_baseline")
current = with_features("v_case_triage_current")
measured = ["score", *FEATURES]

overall = pd.DataFrame([{"feature": c, "psi": psi(baseline[c].to_numpy(float), current[c].to_numpy(float))}
                        for c in measured])
overall["status"] = overall.psi.map(status)
overall["train_quarters"], overall["test_quarters"] = ",".join(TRAIN_Q), ",".join(TEST_Q)
(spark.createDataFrame(overall).withColumn("computed_at", F.current_timestamp())
 .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(T("mon_feature_drift")))

first, after = quarter_range(TEST_Q[0])[0], quarter_range(TEST_Q[-1])[1]
current["day"] = current.report_ts.dt.date
inside = current[(current.day >= first) & (current.day < after)].copy()
inside["window_start"] = [first + pd.Timedelta(days=(d - first).days // 2 * 2) for d in inside.day]
rows = []
for start, part in inside.groupby("window_start"):
    for c in measured:
        value = psi(baseline[c].to_numpy(float), part[c].to_numpy(float))
        rows.append({"window_start": start, "feature": c, "psi": value, "status": status(value), "cases": len(part),
                     "alert_rate_pct": float(part.alert.mean() * 100), "death_pct": float(part.label.mean() * 100)})
windows = pd.DataFrame(rows)
(spark.createDataFrame(windows).write.mode("overwrite").option("overwriteSchema", "true")
 .saveAsTable(T("mon_drift_windows")))
spark.sql(f"COMMENT ON TABLE {T('mon_drift_windows')} IS "
          "'PSI against the training period for every two day window of FDA receipt date'")
print(windows.window_start.nunique(), "two day windows")
display(overall.sort_values("psi", ascending=False))

# COMMAND ----------
# MAGIC %md ## Run log: change since the previous run

# COMMAND ----------
BINS = np.linspace(0, 1, 11)
histogram = [float(x) for x in shares(current.score.to_numpy(float), BINS)]
previous = None
if spark.catalog.tableExists(T("mon_run_log")):
    last = spark.table(T("mon_run_log")).orderBy(F.desc("run_at")).limit(1).collect()
    if last:
        previous = np.array(last[0]["score_histogram"])
since_previous = None if previous is None else float(((np.array(histogram) - previous) *
                                                      np.log(np.array(histogram) / previous)).sum())
score_psi = float(overall.loc[overall.feature == "score", "psi"].iloc[0])
entry = [(str(champion.version), int(len(current)), float(current.alert.mean() * 100), score_psi, since_previous,
          histogram)]
(spark.createDataFrame(entry, "model_version string, cases_scored long, alert_rate_pct double, "
                       "score_psi_vs_training double, score_psi_vs_previous_run double, score_histogram array<double>")
 .withColumn("run_at", F.current_timestamp())
 .write.mode("append").saveAsTable(T("mon_run_log")))
with mlflow.start_run(run_name="monitoring"):
    mlflow.log_param("model_version", champion.version)
    mlflow.log_metrics({f"psi_{r.feature}": r.psi for r in overall.itertuples()})
    mlflow.log_metrics({"cases_scored": len(current), "windows": int(windows.window_start.nunique())})
    mlflow.log_table(windows, "drift_windows.json")
print("score PSI vs training", round(score_psi, 4), "| vs previous run", since_previous)

# COMMAND ----------
# MAGIC %md ## Data Quality Monitoring inference profile

# COMMAND ----------
w = WorkspaceClient()
inference = MonitorInferenceLog(
    problem_type=MonitorInferenceLogProblemType.PROBLEM_TYPE_CLASSIFICATION, prediction_col="alert",
    label_col="label", model_id_col="model_version", timestamp_col="scored_at", granularities=["1 day"])
try:
    try:
        monitor = w.quality_monitors.get(table_name=T("prd_case_triage"))
    except Exception:
        monitor = None
    if monitor is None:
        w.quality_monitors.create(
            table_name=T("prd_case_triage"), assets_dir="/Workspace/Shared/signalscope/monitoring",
            output_schema_name=f"{CAT}.{SCH}", inference_log=inference, baseline_table_name=T("mon_baseline"))
        state = "created"
    elif monitor.baseline_table_name != T("mon_baseline") or monitor.inference_log.granularities != ["1 day"]:
        w.quality_monitors.update(table_name=T("prd_case_triage"), output_schema_name=f"{CAT}.{SCH}",
                                  inference_log=inference, baseline_table_name=T("mon_baseline"))
        state = "updated"
    else:
        state = "unchanged"
    w.quality_monitors.run_refresh(table_name=T("prd_case_triage"))
    print("monitor", state, "and refresh started")
except Exception as e:
    print("monitor refresh not started:", str(e)[:300])
