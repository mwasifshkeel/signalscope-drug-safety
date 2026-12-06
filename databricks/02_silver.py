# Databricks notebook source
# MAGIC %md
# MAGIC Silver: typed, deduplicated, air quality joined to weather on city and hour.

# COMMAND ----------
from pyspark.sql import functions as F

CAT = "workspace"
SCH = "smogwatch"

AQ_COLS = ["pm2_5", "pm10", "nitrogen_dioxide", "ozone", "dust", "aerosol_optical_depth", "us_aqi"]
WX_COLS = ["temperature_2m", "relative_humidity_2m", "precipitation", "wind_speed_10m", "wind_direction_10m"]


def typed(df, cols):
    return (df.select("city", F.to_timestamp("time").alias("ts"),
                      *[F.col(c).cast("double").alias(c) for c in cols])
            .dropDuplicates(["city", "ts"]))


# COMMAND ----------
aq = typed(spark.table(f"{CAT}.{SCH}.brz_aq"), AQ_COLS)
wx = typed(spark.table(f"{CAT}.{SCH}.brz_wx"), WX_COLS)

slv = (aq.join(wx, ["city", "ts"], "inner")
       .withColumn("pm2_5", F.when(F.col("pm2_5") < 0, None).otherwise(F.col("pm2_5"))))

(slv.write.mode("overwrite").partitionBy("city").format("delta")
 .saveAsTable(f"{CAT}.{SCH}.slv_hourly"))
print(spark.table(f"{CAT}.{SCH}.slv_hourly").count())
