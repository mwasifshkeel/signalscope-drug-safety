# Databricks notebook source
# MAGIC %md
# MAGIC # 06 Case triage model
# MAGIC Safety teams cannot read every report on the day it arrives. This model ranks incoming reports by the
# MAGIC probability that the patient died, using only what is known when the report is filed: patient age, sex and
# MAGIC weight, who reported it, the type of report, and which drugs and indications are listed. Reported reactions are
# MAGIC left out on purpose because "Death" is itself a reaction term, which would leak the answer.
# MAGIC
# MAGIC - Features live in the Unity Catalog feature table `ftr_case` (primary key `primaryid`).
# MAGIC - The split is by quarter: older quarters train, the third last validates, the last two test.
# MAGIC - Candidates (logistic regression, gradient boosting) are nested MLflow runs; the best on validation is refit and
# MAGIC   tested once. Metrics that matter for triage: PR AUC, and precision and recall in the top 5 percent.
# MAGIC - Two registered models from the same run: `triage_model_fe` (logged with the feature store client, carries
# MAGIC   lineage to the feature table and is used for batch scoring) and `triage_model` (plain MLflow model for the
# MAGIC   serving endpoint, because Free Edition has no online feature store).
# MAGIC - The new version becomes `challenger`; it becomes `champion` only if it beats the current champion on test PR AUC.

# COMMAND ----------
# MAGIC %pip install -q databricks-feature-engineering
# MAGIC %restart_python

# COMMAND ----------
import matplotlib.pyplot as plt
import mlflow
import numpy as np
import pandas as pd
from databricks.feature_engineering import FeatureEngineeringClient, FeatureLookup
from mlflow import MlflowClient
from mlflow.models import infer_signature
from pyspark.sql import functions as F
from sklearn.base import BaseEstimator
from sklearn.compose import ColumnTransformer
from sklearn.dummy import DummyClassifier
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.feature_extraction.text import CountVectorizer
from sklearn.impute import SimpleImputer
from sklearn.inspection import permutation_importance
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import average_precision_score, brier_score_loss, precision_recall_curve, roc_auc_score
from sklearn.calibration import calibration_curve
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import FunctionTransformer, OneHotEncoder, StandardScaler

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "signalscope")
CAT = dbutils.widgets.get("catalog")
SCH = dbutils.widgets.get("schema")
T = lambda name: f"{CAT}.{SCH}.{name}"

mlflow.set_registry_uri("databricks-uc")
mlflow.set_experiment("/Shared/signalscope/triage")
fe = FeatureEngineeringClient()
client = MlflowClient()
MODEL, MODEL_FE = T("triage_model"), T("triage_model_fe")
TOP = 0.05

NUM = ["age_years", "wt_kg", "n_drugs", "n_suspect", "n_concomitant", "reporter_us", "reporter_hcp",
       "is_followup", "from_manufacturer"]
CATS = ["sex", "occp_cod", "rept_cod", "age_grp"]
TEXT = ["suspect_ingredients", "indications"]
FEATURES = NUM + CATS + TEXT

# COMMAND ----------
# MAGIC %md ## Feature table in Unity Catalog

# COMMAND ----------
features = (spark.table(T("gld_case")).where("primaryid IS NOT NULL")
            .select("primaryid", "age_years", "wt_kg", "n_drugs", "n_suspect", "n_concomitant", "reporter_us",
                    "reporter_hcp", (F.col("i_f_code") == "F").cast("int").alias("is_followup"),
                    F.col("mfr_sndr").isNotNull().cast("int").alias("from_manufacturer"),
                    "sex", "occp_cod", "rept_cod", "age_grp", "suspect_ingredients", "indications"))

if spark.catalog.tableExists(T("ftr_case")):
    fe.write_table(name=T("ftr_case"), df=features, mode="merge")
else:
    fe.create_table(name=T("ftr_case"), primary_keys=["primaryid"], df=features,
                    description="Case level features known at intake, for the triage model. Source: gld_case.")
print("feature rows", spark.table(T("ftr_case")).count())

labels = spark.table(T("gld_case")).where("primaryid IS NOT NULL").select("primaryid", "quarter", F.col("died").alias("label"))
training_set = fe.create_training_set(
    df=labels, feature_lookups=[FeatureLookup(table_name=T("ftr_case"), lookup_key="primaryid", feature_names=FEATURES)],
    label="label", exclude_columns=[])
data = training_set.load_df()

quarters = sorted(r[0] for r in labels.select("quarter").distinct().collect())
TRAIN_Q, VALID_Q, TEST_Q = quarters[:-3], quarters[-3:-2], quarters[-2:]
print("train", TRAIN_Q, "valid", VALID_Q, "test", TEST_Q)


def sample(qs, n, balance):
    part = data.where(F.col("quarter").isin(qs))
    pos = part.where("label = 1").count()
    neg = part.where("label = 0").count()
    if balance:
        frac = {1: 1.0, 0: min(1.0, max(n - pos, 1) / neg)}
    else:
        f = min(1.0, n / max(pos + neg, 1))
        frac = {1: f, 0: f}
    pdf = part.sampleBy("label", frac, seed=42).toPandas()
    pdf[TEXT] = pdf[TEXT].fillna("")
    pdf[CATS] = pdf[CATS].fillna("UNK")
    weight = np.where(pdf.label == 0, 1 / frac[0], 1 / frac[1])
    return pdf, weight


train, w_train = sample(TRAIN_Q, 150_000, balance=True)
valid, _ = sample(VALID_Q, 100_000, balance=False)
test, _ = sample(TEST_Q, 300_000, balance=False)
print(f"train {len(train)} (death share {train.label.mean():.3f}), valid {len(valid)} ({valid.label.mean():.3f}), "
      f"test {len(test)} ({test.label.mean():.3f})")

# COMMAND ----------
# MAGIC %md ## Candidates as nested MLflow runs

# COMMAND ----------
def to_dense(x):
    return x.toarray().astype(np.float32) if hasattr(x, "toarray") else x


class DeathProbability(BaseEstimator):
    """Wraps a fitted classifier so predict returns the probability of death, for pyfunc and serving."""

    def __init__(self, model=None):
        self.model = model

    def fit(self, X, y=None):
        return self

    def predict(self, X):
        X = X.copy()
        X[TEXT] = X[TEXT].fillna("")
        X[CATS] = X[CATS].fillna("UNK")
        return self.model.predict_proba(X[FEATURES])[:, 1]


def preprocessor():
    vec = dict(tokenizer=str.split, token_pattern=None, lowercase=False, binary=True)
    return ColumnTransformer([
        ("num", Pipeline([("imp", SimpleImputer(strategy="median", add_indicator=True)), ("sc", StandardScaler())]), NUM),
        ("cat", OneHotEncoder(handle_unknown="infrequent_if_exist", min_frequency=50), CATS),
        ("ing", CountVectorizer(min_df=100, max_features=300, **vec), "suspect_ingredients"),
        ("ind", CountVectorizer(min_df=100, max_features=100, **vec), "indications"),
    ])


CANDIDATES = {
    "logreg_c0.1": lambda: Pipeline([("pre", preprocessor()), ("clf", LogisticRegression(C=0.1, max_iter=3000))]),
    "logreg_c1": lambda: Pipeline([("pre", preprocessor()), ("clf", LogisticRegression(C=1.0, max_iter=3000))]),
    "hgb_lr0.1_l31": lambda: Pipeline([("pre", preprocessor()), ("dense", FunctionTransformer(to_dense, accept_sparse=True)),
                                       ("clf", HistGradientBoostingClassifier(learning_rate=0.1, max_leaf_nodes=31, max_iter=300,
                                                                              early_stopping=True, random_state=0))]),
    "hgb_lr0.05_l63": lambda: Pipeline([("pre", preprocessor()), ("dense", FunctionTransformer(to_dense, accept_sparse=True)),
                                        ("clf", HistGradientBoostingClassifier(learning_rate=0.05, max_leaf_nodes=63, max_iter=400,
                                                                               l2_regularization=1.0, early_stopping=True,
                                                                               random_state=0))]),
}


def triage_metrics(y, p, prefix):
    cut = np.quantile(p, 1 - TOP)
    top = p >= cut
    return {f"{prefix}_pr_auc": average_precision_score(y, p), f"{prefix}_roc_auc": roc_auc_score(y, p),
            f"{prefix}_brier": brier_score_loss(y, p),
            f"{prefix}_precision_top5": y[top].mean(), f"{prefix}_recall_top5": y[top].sum() / max(y.sum(), 1),
            f"{prefix}_lift_top5": y[top].mean() / max(y.mean(), 1e-9)}


mlflow.autolog(disable=True)
parent = mlflow.start_run(run_name="triage_training")
mlflow.log_input(mlflow.data.load_delta(table_name=T("ftr_case"), name="ftr_case"), context="features")
mlflow.log_input(mlflow.data.load_delta(table_name=T("gld_case"), name="gld_case"), context="labels")
mlflow.log_params({"train_quarters": ",".join(TRAIN_Q), "valid_quarter": VALID_Q[0], "test_quarters": ",".join(TEST_Q),
                   "train_rows": len(train), "features": ",".join(FEATURES), "top_share": TOP})

prior = DummyClassifier(strategy="prior").fit(train[FEATURES], train.label, sample_weight=w_train)
with mlflow.start_run(run_name="baseline_prior", nested=True):
    mlflow.log_metrics(triage_metrics(valid.label.to_numpy(), prior.predict_proba(valid[FEATURES])[:, 1], "valid"))

scores = {}
for name, make in CANDIDATES.items():
    with mlflow.start_run(run_name=name, nested=True):
        model = make()
        model.fit(train[FEATURES], train.label, clf__sample_weight=w_train)
        m = triage_metrics(valid.label.to_numpy(), model.predict_proba(valid[FEATURES])[:, 1], "valid")
        mlflow.log_params({k: v for k, v in model.named_steps["clf"].get_params().items()
                           if k in ("C", "learning_rate", "max_leaf_nodes", "max_iter", "l2_regularization")})
        mlflow.log_metrics(m)
        scores[name] = m["valid_pr_auc"]
        print(f"{name:<16} valid PR AUC {m['valid_pr_auc']:.4f}  top5 precision {m['valid_precision_top5']:.3f}")

BEST = max(scores, key=scores.get)
print("best on validation:", BEST)

# COMMAND ----------
# MAGIC %md ## Refit the best candidate, test once, register

# COMMAND ----------
full = pd.concat([train, valid], ignore_index=True)
w_full = np.r_[w_train, np.ones(len(valid))]
best = CANDIDATES[BEST]().fit(full[FEATURES], full.label, clf__sample_weight=w_full)
p_test = best.predict_proba(test[FEATURES])[:, 1]
y_test = test.label.to_numpy()
test_m = triage_metrics(y_test, p_test, "test")
threshold = float(np.quantile(best.predict_proba(valid[FEATURES])[:, 1], 1 - TOP))
mlflow.log_params({"best_candidate": BEST, "alert_threshold": threshold})
mlflow.log_metrics(test_m)

fig, ax = plt.subplots(1, 3, figsize=(15, 4))
prec, rec, _ = precision_recall_curve(y_test, p_test)
ax[0].plot(rec, prec)
ax[0].axhline(y_test.mean(), color="grey", ls="--", label="prevalence")
ax[0].set(xlabel="recall", ylabel="precision", title=f"Test PR curve, AUC {test_m['test_pr_auc']:.3f}")
ax[0].legend()
frac_pos, mean_pred = calibration_curve(y_test, p_test, n_bins=15, strategy="quantile")
ax[1].plot(mean_pred, frac_pos, marker="o")
ax[1].plot([0, 1], [0, 1], color="grey", ls="--")
ax[1].set(xlabel="predicted", ylabel="observed", title="Calibration (train was rebalanced, weights restore scale)")
sub = test.sample(min(len(test), 15000), random_state=1)
imp = permutation_importance(best, sub[FEATURES], sub.label, scoring="average_precision", n_repeats=3, random_state=0)
order = np.argsort(imp.importances_mean)
ax[2].barh(np.array(FEATURES)[order], imp.importances_mean[order])
ax[2].set(title="Permutation importance (drop in PR AUC)")
fig.tight_layout()
mlflow.log_figure(fig, "test_diagnostics.png")
plt.show()

wrapped = DeathProbability(best)
example = test[FEATURES].head(5)
signature = infer_signature(example, wrapped.predict(example))
info = mlflow.sklearn.log_model(wrapped, "model", signature=signature, input_example=example,
                                registered_model_name=MODEL)
fe.log_model(model=wrapped, artifact_path="model_fe", flavor=mlflow.sklearn, training_set=training_set,
             registered_model_name=MODEL_FE)
RUN_ID = parent.info.run_id
mlflow.end_run()
print("test metrics", {k: round(v, 4) for k, v in test_m.items()})

# COMMAND ----------
# MAGIC %md ## Champion and challenger aliases

# COMMAND ----------
def latest_version(name):
    return max(int(v.version) for v in client.search_model_versions(f"name = '{name}'"))


new_v, new_fe_v = latest_version(MODEL), latest_version(MODEL_FE)
for name, v in ((MODEL, new_v), (MODEL_FE, new_fe_v)):
    client.set_registered_model_alias(name, "challenger", v)
    client.set_model_version_tag(name, str(v), "test_pr_auc", f"{test_m['test_pr_auc']:.5f}")
    client.set_model_version_tag(name, str(v), "alert_threshold", f"{threshold:.6f}")
    client.set_model_version_tag(name, str(v), "candidate", BEST)

try:
    champ = client.get_model_version_by_alias(MODEL, "champion")
    champ_auc = float(champ.tags.get("test_pr_auc", 0))
except Exception:
    champ, champ_auc = None, -1.0

promoted = test_m["test_pr_auc"] > champ_auc
if promoted:
    client.set_registered_model_alias(MODEL, "champion", new_v)
    client.set_registered_model_alias(MODEL_FE, "champion", new_fe_v)
print(f"new version {new_v}: test PR AUC {test_m['test_pr_auc']:.4f}, champion {champ_auc:.4f}, promoted {promoted}")
dbutils.jobs.taskValues.set("promoted", "true" if promoted else "false")
dbutils.jobs.taskValues.set("model_version", str(new_v))

# COMMAND ----------
# MAGIC %md ## Batch scoring of the test quarters through the feature store

# COMMAND ----------
champ_fe = client.get_model_version_by_alias(MODEL_FE, "champion")
thr = float(champ_fe.tags.get("alert_threshold", threshold))
to_score = (spark.table(T("gld_case")).where(F.col("quarter").isin(TEST_Q))
            .select("primaryid", "quarter", F.col("fda_dt").cast("timestamp").alias("report_ts"), F.col("died").alias("label")))
scored = (fe.score_batch(model_uri=f"models:/{MODEL_FE}@champion", df=to_score, result_type="double")
          .select("primaryid", "quarter", "report_ts", "label", F.col("prediction").alias("score"))
          .withColumn("alert", (F.col("score") >= thr).cast("int"))
          .withColumn("model_version", F.lit(str(champ_fe.version)))
          .withColumn("scored_at", F.current_timestamp()))
scored.createOrReplaceTempView("new_scores")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {T('prd_case_triage')} (
  primaryid BIGINT, quarter STRING, report_ts TIMESTAMP, label INT, score DOUBLE, alert INT,
  model_version STRING, scored_at TIMESTAMP)
CLUSTER BY (quarter)
COMMENT 'Triage scores of the champion model for test quarter cases, with the true outcome for monitoring'
TBLPROPERTIES (delta.enableChangeDataFeed = true)
""")
spark.sql(f"""
MERGE INTO {T('prd_case_triage')} t USING new_scores s ON t.primaryid = s.primaryid
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")
display(spark.sql(f"""
SELECT quarter, count(*) AS cases, sum(alert) AS alerts, round(avg(label) * 100, 2) AS death_pct,
       round(sum(alert * label) / sum(alert) * 100, 1) AS alert_precision_pct,
       round(sum(alert * label) / sum(label) * 100, 1) AS alert_recall_pct
FROM {T('prd_case_triage')} GROUP BY quarter ORDER BY quarter"""))

# COMMAND ----------
# MAGIC %md ## Monitoring: feature drift (PSI) and a Data Quality Monitoring inference profile

# COMMAND ----------
def psi(expected, actual, bins=10):
    edges = np.unique(np.nanquantile(expected, np.linspace(0, 1, bins + 1)))
    if len(edges) < 3:
        return 0.0
    e = np.histogram(np.clip(expected, edges[0], edges[-1]), edges)[0] / max(np.isfinite(expected).sum(), 1)
    a = np.histogram(np.clip(actual, edges[0], edges[-1]), edges)[0] / max(np.isfinite(actual).sum(), 1)
    e, a = np.clip(e, 1e-4, None), np.clip(a, 1e-4, None)
    return float(((a - e) * np.log(a / e)).sum())


drift = [{"feature": c, "psi": psi(train[c].to_numpy(float), test[c].to_numpy(float))} for c in NUM]
drift.append({"feature": "score", "psi": psi(best.predict_proba(valid[FEATURES])[:, 1], p_test)})
drift = pd.DataFrame(drift).assign(status=lambda d: np.select([d.psi >= 0.25, d.psi >= 0.1], ["shift", "watch"], "stable"),
                                   train_quarters=",".join(TRAIN_Q), test_quarters=",".join(TEST_Q))
spark.createDataFrame(drift).withColumn("computed_at", F.current_timestamp()) \
    .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(T("mon_feature_drift"))
display(drift.sort_values("psi", ascending=False))
with mlflow.start_run(run_id=RUN_ID):
    mlflow.log_metrics({f"psi_{r.feature}": r.psi for r in drift.itertuples()})

monitor_status = "not attempted"
try:
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.catalog import MonitorInferenceLog, MonitorInferenceLogProblemType
    w = WorkspaceClient()
    try:
        w.quality_monitors.get(table_name=T("prd_case_triage"))
        monitor_status = "exists"
    except Exception:
        w.quality_monitors.create(
            table_name=T("prd_case_triage"), assets_dir="/Workspace/Shared/signalscope/monitoring",
            output_schema_name=f"{CAT}.{SCH}",
            inference_log=MonitorInferenceLog(
                problem_type=MonitorInferenceLogProblemType.PROBLEM_TYPE_CLASSIFICATION, prediction_col="alert",
                label_col="label", model_id_col="model_version", timestamp_col="report_ts", granularities=["1 week"]))
        monitor_status = "created"
    w.quality_monitors.run_refresh(table_name=T("prd_case_triage"))
    monitor_status += ", refresh started"
except Exception as e:
    monitor_status = f"unavailable: {str(e)[:200]}"
print("data quality monitor:", monitor_status)
with mlflow.start_run(run_id=RUN_ID):
    mlflow.set_tag("data_quality_monitor", monitor_status)
