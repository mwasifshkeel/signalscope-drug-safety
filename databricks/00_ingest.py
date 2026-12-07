# Databricks notebook source
# MAGIC %md
# MAGIC Download hourly air quality and weather for eight cities from Open-Meteo straight into the raw volume.
# MAGIC One CSV per source, city and year. Existing files are skipped, so a rerun continues where it stopped.
# MAGIC If the workspace blocks outbound internet, run src/ingest.py on a laptop and upload the files instead.

# COMMAND ----------
import os
import time

import pandas as pd
import requests

CAT = "workspace"
SCH = "smogwatch"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CAT}.{SCH}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CAT}.{SCH}.raw")
base = f"/Volumes/{CAT}/{SCH}/raw"

CITIES = {
    "lahore": (31.5497, 74.3436),
    "faisalabad": (31.4504, 73.1350),
    "multan": (30.1575, 71.5249),
    "islamabad": (33.6844, 73.0479),
    "rawalpindi": (33.5651, 73.0169),
    "peshawar": (34.0151, 71.5249),
    "karachi": (24.8607, 67.0011),
    "quetta": (30.1798, 66.9750),
}
SOURCES = {
    "aq": ("https://air-quality-api.open-meteo.com/v1/air-quality",
           "pm2_5,pm10,nitrogen_dioxide,ozone,dust,aerosol_optical_depth,us_aqi"),
    "wx": ("https://archive-api.open-meteo.com/v1/archive",
           "temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m,wind_direction_10m"),
}
YEARS = range(2022, 2027)
LAST_DAY = "2026-11-30"


def fetch(url, params, retries=4):
    for attempt in range(retries):
        r = requests.get(url, params=params, timeout=90)
        if r.status_code == 200:
            return r.json()
        time.sleep(5 * (attempt + 1))
    r.raise_for_status()


# COMMAND ----------
log = []
for tag, (url, hourly) in SOURCES.items():
    for city, (lat, lon) in CITIES.items():
        for year in YEARS:
            path = f"{base}/{tag}_{city}_{year}.csv"
            if os.path.exists(path):
                continue
            start = f"{year}-08-01" if (tag == "aq" and year == 2022) else f"{year}-01-01"
            end = LAST_DAY if year == 2026 else f"{year}-12-31"
            params = dict(latitude=lat, longitude=lon, start_date=start, end_date=end,
                          hourly=hourly, timezone="Asia/Karachi")
            df = pd.DataFrame(fetch(url, params)["hourly"])
            df.insert(0, "city", city)
            df.to_csv(path, index=False)
            log.append((os.path.basename(path), len(df)))
            print(os.path.basename(path), len(df))
            time.sleep(1)

# COMMAND ----------
files = sorted(f for f in os.listdir(base) if f.endswith(".csv"))
rows = {tag: sum(len(pd.read_csv(f"{base}/{f}", usecols=["city"])) for f in files if f.startswith(tag)) for tag in SOURCES}
size_mb = sum(os.path.getsize(f"{base}/{f}") for f in files) / 1e6
print(f"{len(files)} files in {base}, {size_mb:.1f} MB")
print("data rows:", rows)
