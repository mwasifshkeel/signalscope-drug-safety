# Databricks notebook source
# MAGIC %md
# MAGIC Gold: one row per city and day, with the unhealthy flag and next-day label.
# MAGIC US AQI 151 is where the US EPA "Unhealthy" band starts.

# COMMAND ----------
from pyspark.sql import functions as F, Window

CAT = "workspace"
SCH = "smogwatch"
UNHEALTHY_AQI = 151

# COMMAND ----------
s = spark.table(f"{CAT}.{SCH}.slv_hourly")

daily = (s.withColumn("d", F.to_date("ts"))
         .groupBy("city", "d")
         .agg(F.avg("pm2_5").alias("pm25_mean"),
              F.max("pm2_5").alias("pm25_max"),
              F.max("us_aqi").alias("aqi_max"),
              F.avg("wind_speed_10m").alias("wind_mean"),
              F.avg("relative_humidity_2m").alias("rh_mean"),
              F.min("temperature_2m").alias("t_min"),
              F.sum("precipitation").alias("rain_sum"),
              F.count("*").alias("n_hours"))
         .withColumn("unhealthy", (F.col("aqi_max") >= UNHEALTHY_AQI).cast("int")))

w = Window.partitionBy("city").orderBy("d")
daily = daily.withColumn("unhealthy_next", F.lead("unhealthy").over(w))

daily.write.mode("overwrite").format("delta").saveAsTable(f"{CAT}.{SCH}.gld_daily_city")
print(spark.table(f"{CAT}.{SCH}.gld_daily_city").count())

# COMMAND ----------
# MAGIC %sql
# MAGIC SELECT city, CASE WHEN month(d) >= 10 THEN year(d) ELSE year(d) - 1 END AS season,
# MAGIC        SUM(unhealthy) AS unhealthy_days, ROUND(AVG(pm25_mean), 1) AS avg_pm25
# MAGIC FROM workspace.smogwatch.gld_daily_city
# MAGIC WHERE month(d) IN (10, 11, 12, 1)
# MAGIC GROUP BY 1, 2
# MAGIC ORDER BY season, unhealthy_days DESC
