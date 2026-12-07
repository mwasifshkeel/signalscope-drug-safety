# Databricks notebook source
# MAGIC %md
# MAGIC Fallback for 04_ml if MLlib is not available on serverless compute.
# MAGIC Same features, same time split, same baseline, using scikit-learn on the small gold table.

# COMMAND ----------
import pandas as pd
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import precision_score, recall_score, roc_auc_score
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

CAT = "workspace"
SCH = "smogwatch"
SPLIT_DATE = "2025-07-01"
FEATURES = ["pm25_mean", "wind_mean", "rh_mean", "t_min", "rain_sum", "unhealthy_yday"]

# COMMAND ----------
df = spark.table(f"{CAT}.{SCH}.gld_daily_city").toPandas().sort_values(["city", "d"])
df["unhealthy_yday"] = df.groupby("city")["unhealthy"].shift(1)
df = df.dropna(subset=FEATURES + ["unhealthy_next"])
df["d"] = pd.to_datetime(df["d"])

train, test = df[df["d"] < SPLIT_DATE], df[df["d"] >= SPLIT_DATE]
print("train", len(train), "test", len(test))

model = make_pipeline(StandardScaler(), LogisticRegression(max_iter=1000))
model.fit(train[FEATURES], train["unhealthy_next"].astype(int))
y = test["unhealthy_next"].astype(int)
pred = model.predict(test[FEATURES])
prob = model.predict_proba(test[FEATURES])[:, 1]
base = test["unhealthy"].astype(int)

print(f"logistic regression  precision={precision_score(y, pred):.3f} recall={recall_score(y, pred):.3f} auc={roc_auc_score(y, prob):.3f}")
print(f"tomorrow = today     precision={precision_score(y, base):.3f} recall={recall_score(y, base):.3f}")
