# Databricks notebook source
# MAGIC %md
# MAGIC Bronze: raw CSV files loaded as they are. Every column stays a string.

# COMMAND ----------
from pyspark.sql import functions as F

CAT = "workspace"
SCH = "smogwatch"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CAT}.{SCH}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CAT}.{SCH}.raw")
base = f"/Volumes/{CAT}/{SCH}/raw"

# COMMAND ----------
for tag in ("aq", "wx"):
    df = (spark.read.option("header", True).csv(f"{base}/{tag}_*.csv")
          .withColumn("load_ts", F.current_timestamp())
          .withColumn("source_file", F.col("_metadata.file_path")))
    df.write.mode("overwrite").format("delta").saveAsTable(f"{CAT}.{SCH}.brz_{tag}")
    print(tag, spark.table(f"{CAT}.{SCH}.brz_{tag}").count())
