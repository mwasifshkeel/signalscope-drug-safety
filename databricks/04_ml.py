# Databricks notebook source
# MAGIC %md
# MAGIC Next-day unhealthy air model. Time-based split, compared with a persistence baseline.

# COMMAND ----------
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.sql import functions as F, Window

CAT = "workspace"
SCH = "smogwatch"
SPLIT_DATE = "2025-07-01"
FEATURES = ["pm25_mean", "wind_mean", "rh_mean", "t_min", "rain_sum", "unhealthy_yday"]

# COMMAND ----------
w = Window.partitionBy("city").orderBy("d")
df = (spark.table(f"{CAT}.{SCH}.gld_daily_city")
      .withColumn("unhealthy_yday", F.lag("unhealthy").over(w))
      .dropna(subset=FEATURES + ["unhealthy_next"])
      .withColumn("label", F.col("unhealthy_next").cast("double")))

train = df.where(F.col("d") < SPLIT_DATE)
test = df.where(F.col("d") >= SPLIT_DATE)
print("train", train.count(), "test", test.count())

# COMMAND ----------
pipe = Pipeline(stages=[
    VectorAssembler(inputCols=FEATURES, outputCol="raw_features"),
    StandardScaler(inputCol="raw_features", outputCol="features"),
    LogisticRegression(labelCol="label", featuresCol="features", maxIter=100),
])
model = pipe.fit(train)
pred = model.transform(test)

auc = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderROC").evaluate(pred)


def prf(frame, pred_col):
    tp = frame.where(f"{pred_col} = 1 and label = 1").count()
    fp = frame.where(f"{pred_col} = 1 and label = 0").count()
    fn = frame.where(f"{pred_col} = 0 and label = 1").count()
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    return precision, recall


model_pr = prf(pred, "prediction")
base_pr = prf(test.withColumn("baseline", F.col("unhealthy").cast("double")), "baseline")

print(f"logistic regression  precision={model_pr[0]:.3f} recall={model_pr[1]:.3f} auc={auc:.3f}")
print(f"tomorrow = today     precision={base_pr[0]:.3f} recall={base_pr[1]:.3f}")
