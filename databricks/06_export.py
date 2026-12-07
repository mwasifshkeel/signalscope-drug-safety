# Databricks notebook source
# MAGIC %md
# MAGIC Export gold to CSV in the exports volume, for Snowflake, Postgres and Power BI.
# MAGIC The last 30 days go to a separate file for the incremental Snowflake demo.
# MAGIC Download the files from Catalog > workspace > smogwatch > exports.

# COMMAND ----------
import os

import pandas as pd

CAT = "workspace"
SCH = "smogwatch"
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CAT}.{SCH}.exports")
out = f"/Volumes/{CAT}/{SCH}/exports"

COLS = ["city", "d", "pm25_mean", "pm25_max", "aqi_max", "wind_mean", "rh_mean",
        "t_min", "rain_sum", "n_hours", "unhealthy", "unhealthy_next"]

# COMMAND ----------
df = spark.table(f"{CAT}.{SCH}.gld_daily_city").select(*COLS).toPandas().sort_values(["city", "d"])
df["d"] = pd.to_datetime(df["d"])
for c in ("n_hours", "unhealthy", "unhealthy_next"):
    df[c] = df[c].astype("Int64")
cut = df["d"].max() - pd.Timedelta(days=29)
df["d"] = df["d"].dt.strftime("%Y-%m-%d")
df = df.round(4)

os.makedirs(out, exist_ok=True)
files = {
    "gld_daily_city.csv": df[df["d"] < str(cut.date())],
    "gld_daily_city_increment.csv": df[df["d"] >= str(cut.date())],
    "gld_daily_city_full.csv": df,
}
for name, part in files.items():
    part.to_csv(f"{out}/{name}", index=False)
    print(name, len(part))
print("increment starts", cut.date())
