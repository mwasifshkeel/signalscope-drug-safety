# Databricks notebook source
# MAGIC %md
# MAGIC # Streaming replay: Lahore, November 2025
# MAGIC Hourly readings land as JSON files, three days per round. A Structured Streaming query reads only new files
# MAGIC and keeps a rolling 24 hour PM2.5 mean with an alert flag.

# COMMAND ----------
import json
import os
import shutil

from pyspark.sql import functions as F, Window
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

CAT = "workspace"
SCH = "smogwatch"
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CAT}.{SCH}.stream")
root = f"/Volumes/{CAT}/{SCH}/stream"
landing, checkpoint = f"{root}/landing", f"{root}/checkpoint"
EVENTS, ROLLING = f"{CAT}.{SCH}.stm_lahore_events", f"{CAT}.{SCH}.stm_lahore_rolling"
THRESHOLD = 150.0  # ug/m3, rolling 24 h mean
SCHEMA = StructType([StructField("city", StringType()), StructField("ts", TimestampType()),
                     StructField("pm2_5", DoubleType())])

# COMMAND ----------
# Reset tables, landing folder and checkpoint.
spark.sql(f"DROP TABLE IF EXISTS {EVENTS}")
spark.sql(f"DROP TABLE IF EXISTS {ROLLING}")
shutil.rmtree(landing, ignore_errors=True)
shutil.rmtree(checkpoint, ignore_errors=True)
os.makedirs(landing, exist_ok=True)

source = (spark.table(f"{CAT}.{SCH}.slv_hourly")
          .where("city = 'lahore' and ts >= '2025-11-01' and ts < '2025-12-01'")
          .select("city", "ts", "pm2_5").orderBy("ts").toPandas())
source["ts"] = source["ts"].dt.strftime("%Y-%m-%dT%H:%M:%S")
days = sorted(source["ts"].str[:10].unique())
print(len(source), "hourly readings over", len(days), "days")
state = {"next_day": 0}


def produce(n_days):
    """Write the next n days as one JSON lines file per day."""
    for day in days[state["next_day"]:state["next_day"] + n_days]:
        rows = source[source["ts"].str.startswith(day)]
        with open(f"{landing}/{day}.json", "w") as f:
            f.write("\n".join(json.dumps(r) for r in rows.to_dict("records")))
    state["next_day"] += n_days


def rolling_batch(batch_df, batch_id):
    session = batch_df.sparkSession
    batch_df.write.mode("append").format("delta").saveAsTable(EVENTS)
    w = Window.partitionBy("city").orderBy("ts").rowsBetween(-23, 0)
    new_ts = [r["ts"] for r in batch_df.select("ts").collect()]
    out = (session.table(EVENTS)
           .withColumn("rolling24", F.avg("pm2_5").over(w))
           .withColumn("n_hours", F.count("pm2_5").over(w))
           .where(F.col("ts").isin(new_ts))
           .withColumn("alert", ((F.col("n_hours") == 24) & (F.col("rolling24") > THRESHOLD)).cast("int"))
           .withColumn("batch_id", F.lit(batch_id)))
    out.write.mode("append").format("delta").saveAsTable(ROLLING)


def consume():
    q = (spark.readStream.schema(SCHEMA).option("maxFilesPerTrigger", 1).json(landing)
         .writeStream.foreachBatch(rolling_batch)
         .option("checkpointLocation", checkpoint)
         .trigger(availableNow=True).start())
    q.awaitTermination()


# COMMAND ----------
# MAGIC %md Replay in rounds of three days

# COMMAND ----------
round_no = 0
while state["next_day"] < len(days):
    round_no += 1
    produce(3)
    consume()
    r = spark.table(ROLLING)
    last = r.orderBy(F.desc("ts")).first()
    print(f"round {round_no:2d}  files={len(os.listdir(landing)):2d}  rows={r.count():3d}  "
          f"latest={last['ts']}  pm2.5={last['pm2_5']:6.1f}  rolling24={last['rolling24']:6.1f}  "
          f"alert_hours_so_far={r.agg(F.sum('alert')).first()[0]}")

# COMMAND ----------
# MAGIC %md Result

# COMMAND ----------
r = spark.table(ROLLING)
print("events", spark.table(EVENTS).count(), "| rolling rows", r.count(),
      "| distinct hours", r.select("ts").distinct().count(), "| source", len(source))
print("micro-batches", r.select("batch_id").distinct().count())
alerts = (r.where("alert = 1").groupBy(F.to_date("ts").alias("day"))
          .agg(F.count("*").alias("alert_hours"), F.round(F.max("rolling24"), 1).alias("peak_rolling24"))
          .orderBy("day"))
display(alerts)
display(r.select("ts", "pm2_5", F.round("rolling24", 1).alias("rolling24"), "alert").orderBy("ts"))
