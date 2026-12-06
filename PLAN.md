# Smog & Heat Watch Pakistan: Detailed Implementation Plan (v3)

Written 6 Dec 2026. Replaces v1 and v2. Everything here is free: no card, no AWS, no Azure.

## 1. Decisions

| Question | Answer |
| --- | --- |
| Primary platform (the one the project is centred on) | Databricks Free Edition, with PySpark and Delta Lake. It is on the guide's approved list |
| Is Snowflake used? | Yes, as the supporting warehouse for course Project 2 (serving layer, Streams and Tasks). Its trial uses free credits ($400, 30 days) and needs no card, so it cannot bill you. Sign up at the start of Week 16, not earlier |
| AWS / Azure | Not used. AWS S3 and Azure SQL appear only as "production equivalents" on the architecture slide. PostgreSQL in Docker covers the Project 3 database step |
| Dashboards | Power BI Desktop (Windows) or Plotly/Streamlit |
| Streaming (Week 12 topic) | Optional local Kafka replay demo |

If you want zero credit use of any kind, delete the Snowflake steps (section 6.5). The project still meets the guide.

## 2. Criteria checklist (from your Project Guide)

I only have the guide you uploaded. Your LMS Project page (the link in your lesson plan) may have a marking rubric I cannot see: compare this table with it.

| Requirement in guide | How this plan meets it | Evidence to keep |
| --- | --- | --- |
| Individual work, unique platform + idea | Databricks + Pakistan smog/weather question. Confirm with instructor that nobody else has it | Email/message from instructor |
| Free tier only, stay inside limits | Databricks Free Edition, local Spark, Docker, Snowflake no-card trial | Cost table showing $0 |
| Public or synthetic data only | Open-Meteo public APIs, no personal data | Source and licence in README |
| Centred on one platform | Databricks does ingest-to-gold processing, jobs and dashboard | Architecture diagram |
| All four stages: ingest, store, process, serve | Ingest script, Delta tables, PySpark transforms, SQL dashboard + Snowflake + Power BI | Section 6 outputs |
| Phase 1 learn: getting-started note, billing safety, one official tutorial, comparison note | Databricks Free Edition quick start; no card so no billing; 1-page comparison vs Snowflake/AWS/Azure | notes/phase1.md |
| Phase 2 design: diagram, exact services, formats, schedule, security, naming | Section 4 | docs/architecture.png |
| Phase 3 ingest/store: raw copy, layered storage, row counts | data/raw plus Bronze Delta | count check output |
| Phase 4 transform: clean, business logic, platform features, automation | Silver, Gold, Delta, Databricks Job, Snowflake Task | job run history screenshot |
| Phase 5 serve/validate: 3 or more queries, quality checks, clean end-to-end run | Section 7 | tests table with pass/fail |
| Phase 6 optimise, secure, shut down, lessons | Section 8 | cost table, secrets scan, lessons.md |
| Docs: naming, repeatable README, no secrets, cite datasets/tutorials | Section 9 | README checked by a classmate |
| Presentation 12 to 15 min + 5 min Q&A + live demo | Section 10 | Slides and script |

## 3. Repo layout (commit at the end of every phase)

```
smogwatch/
  README.md  LICENSE-DATA.md  .gitignore  requirements.txt
  notes/phase1.md  notes/lessons.md
  docs/architecture.png  docs/costs.md
  src/ingest.py  src/quality_checks.py  src/eda.ipynb
  databricks/01_bronze.py  02_silver.py  03_gold.py  04_ml.py
  snowflake/01_setup.sql  02_load.sql  03_stream_task.sql  04_validate.sql
  streaming/producer.py  streaming/consumer.py   (optional)
  data/raw/   (CSV, untouched; git-ignored if large)
  data/gold/  (gld_daily_city.csv, small)
```

## 4. Architecture

Open-Meteo APIs -> src/ingest.py (laptop) -> data/raw CSVs (untouched) -> Databricks volume -> Bronze Delta -> Silver Delta -> Gold Delta -> (a) Databricks SQL dashboard, (b) gold CSV -> Snowflake staging table -> Stream + Task -> curated table -> Power BI.

| Layer | Service / feature | Format | Schedule |
| --- | --- | --- | --- |
| Source | Open-Meteo Air Quality + Historical Weather | JSON | Batch, once, plus a monthly top-up |
| Raw store | Local folder + Databricks volume | CSV | - |
| Bronze | Delta tables brz\_aq, brz\_wx (all strings, plus load\_ts, source\_file) | Delta | Job task 1 |
| Silver | slv\_hourly: typed, deduplicated, joined | Delta, partitioned by city | Job task 2 |
| Gold | gld\_daily\_city, gld\_next\_day | Delta | Job task 3 |
| Serve | Databricks SQL dashboard; Snowflake CUR\_DAILY; Power BI | Delta / SQL | Snowflake Task every 5 min when stream has data |

Security: no API keys exist (Open-Meteo needs none). Snowflake password goes in a local .env file that is in .gitignore, never in code or screenshots. Naming: snake\_case; prefixes brz\_, slv\_, gld\_ in Databricks; STG\_, CUR\_ in Snowflake.

## 5. Week-by-week plan

| Course week | Tasks (hours) | Done when |
| --- | --- | --- |
| 10 | Create Git repo and folder layout (1). Run smoke test (0.5). Write ingest.py for one city, one year (2) | One CSV per source exists |
| 11 | Extend ingest to 8 cities x 2022-2026, retries and 1 s delay (2). Run local PySpark to read all CSVs (2) | 16 city-source groups downloaded, row counts logged |
| 12 | Optional Kafka replay: producer sends Nov 2025 Lahore rows hour by hour, consumer computes a rolling 24 h PM2.5 mean (4) | Live numbers on screen |
| 13 | Phase 1 note (2). Architecture diagram (2). Fix research questions and thresholds (1) | docs/architecture.png committed |
| 14 | quality\_checks.py with the 6 rules in section 7 (3). Security and secrets check (1) | Script prints PASS/FAIL |
| 15 (Project 1) | EDA and statistics in notebook (6): describe, missing values, distributions, outliers (IQR), correlation matrix PM2.5 vs wind/humidity/temperature, Welch t-test or Mann-Whitney for Lahore vs Karachi November, month-by-city heatmap | 4 charts plus written findings |
| 16 (Project 2) start | Sign up Databricks (0.5). Upload CSVs to a volume (1). Bronze, Silver, Gold notebooks (5). Job with 3 tasks (1). Then Snowflake sign-up, setup, load, Stream + Task (4). Power BI report, 3 pages (3) | Job runs green; Snowflake task merges a test file |
| 17 (Project 3) | PostgreSQL in Docker; load gold; rerun validation queries and compare counts with Databricks and Snowflake (4). Optional MLlib model (3). Dashboard polish (2) | Same numbers in three systems |
| 18 | Clean end-to-end rerun from empty schemas (2). README test by a classmate (1). Slides, rehearsal x2 (4). Cost table and teardown (1) | Ready to present |

## 6. Implementation details

### 6.1 Ingest (src/ingest.py)

```python
import requests, time, pandas as pd, pathlib
CITIES={"lahore":(31.5497,74.3436),"faisalabad":(31.4504,73.1350),"multan":(30.1575,71.5249),"islamabad":(33.6844,73.0479),"rawalpindi":(33.5651,73.0169),"peshawar":(34.0151,71.5249),"karachi":(24.8607,67.0011),"quetta":(30.1798,66.9750)}
AQ=("https://air-quality-api.open-meteo.com/v1/air-quality","pm2_5,pm10,nitrogen_dioxide,ozone,dust,aerosol_optical_depth,us_aqi","aq")
WX=("https://archive-api.open-meteo.com/v1/archive","temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m,wind_direction_10m","wx")
out=pathlib.Path("data/raw"); out.mkdir(parents=True,exist_ok=True)
for url,hourly,tag in (AQ,WX):
  for city,(lat,lon) in CITIES.items():
    for y in range(2022,2027):
      s=f"{y}-08-01" if (tag=="aq" and y==2022) else f"{y}-01-01"
      e="2026-11-30" if y==2026 else f"{y}-12-31"
      f=out/f"{tag}_{city}_{y}.csv"
      if f.exists(): continue
      for attempt in range(4):
        r=requests.get(url,params=dict(latitude=lat,longitude=lon,start_date=s,end_date=e,hourly=hourly,timezone="Asia/Karachi"),timeout=90)
        if r.status_code==200: break
        time.sleep(5*(attempt+1))
      r.raise_for_status()
      df=pd.DataFrame(r.json()["hourly"]); df.insert(0,"city",city); df.to_csv(f,index=False); time.sleep(1)
```

This makes 80 calls, far under the 10,000 per day limit. Times come back as local Karachi time because of the timezone parameter, so no conversion is needed later. Weather starts 2022-01-01 and the join will keep only the overlap with air quality.

### 6.2 Bronze (databricks/01\_bronze.py)

Check your catalog name in the Catalog explorer first (it may differ from "workspace"). Upload data/raw files into a volume through the UI.

```python
from pyspark.sql import functions as F
CAT="workspace"; SCH="smogwatch"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CAT}.{SCH}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CAT}.{SCH}.raw")
base=f"/Volumes/{CAT}/{SCH}/raw"
for tag in ("aq","wx"):
  df=(spark.read.option("header",True).csv(f"{base}/{tag}_*.csv")
      .withColumn("load_ts",F.current_timestamp()).withColumn("source_file",F.col("_metadata.file_path")))
  df.write.mode("overwrite").format("delta").saveAsTable(f"{CAT}.{SCH}.brz_{tag}")
  print(tag, df.count())
```

No inferSchema on purpose: Bronze keeps everything as strings, exactly as received.

### 6.3 Silver and Gold (02\_silver.py, 03\_gold.py)

```python
from pyspark.sql import functions as F, Window
aq=spark.table(f"{CAT}.{SCH}.brz_aq"); wx=spark.table(f"{CAT}.{SCH}.brz_wx")
def typed(df,cols): 
  return df.select("city",F.to_timestamp("time").alias("ts"),*[F.col(c).cast("double").alias(c) for c in cols])
aqc=typed(aq,["pm2_5","pm10","nitrogen_dioxide","ozone","dust","aerosol_optical_depth","us_aqi"]).dropDuplicates(["city","ts"])
wxc=typed(wx,["temperature_2m","relative_humidity_2m","precipitation","wind_speed_10m","wind_direction_10m"]).dropDuplicates(["city","ts"])
s=(aqc.join(wxc,["city","ts"],"inner")
   .withColumn("pm2_5",F.when(F.col("pm2_5")<0,None).otherwise(F.col("pm2_5"))))
s.write.mode("overwrite").partitionBy("city").format("delta").saveAsTable(f"{CAT}.{SCH}.slv_hourly")

d=(s.withColumn("d",F.to_date("ts")).groupBy("city","d").agg(
  F.avg("pm2_5").alias("pm25_mean"),F.max("pm2_5").alias("pm25_max"),F.max("us_aqi").alias("aqi_max"),
  F.avg("wind_speed_10m").alias("wind_mean"),F.avg("relative_humidity_2m").alias("rh_mean"),
  F.min("temperature_2m").alias("t_min"),F.sum("precipitation").alias("rain_sum"),F.count("*").alias("n_hours"))
  .withColumn("unhealthy",(F.col("aqi_max")>=151).cast("int")))
w=Window.partitionBy("city").orderBy("d")
d=d.withColumn("unhealthy_next",F.lead("unhealthy").over(w))
d.write.mode("overwrite").format("delta").saveAsTable(f"{CAT}.{SCH}.gld_daily_city")
```

US AQI 151 is the start of the "Unhealthy" band in the US scale; cite the US EPA AQI document in your README and confirm the number there. The final lead() row of each city is null: drop it before training.

Gold query for the winter story (also the dashboard tile):

```sql
SELECT city, CASE WHEN month(d)>=10 THEN year(d) ELSE year(d)-1 END AS season,
       SUM(unhealthy) AS unhealthy_days, ROUND(AVG(pm25_mean),1) AS avg_pm25
FROM workspace.smogwatch.gld_daily_city WHERE month(d) IN (10,11,12,1)
GROUP BY 1,2 ORDER BY season, unhealthy_days DESC;
```

### 6.4 Job automation and optional ML

- Create a Databricks Job with three notebook tasks (bronze -> silver -> gold), run it manually and once on a schedule, screenshot the run history. Keep to the 5 concurrent task limit (you only use 1 at a time).
- ML (04\_ml.py): features pm25\_mean, wind\_mean, rh\_mean, t\_min, rain\_sum plus yesterday's unhealthy flag; label unhealthy\_next. Time-based split: train before 2025-07-01, test after. Compare MLlib LogisticRegression with a baseline that predicts tomorrow = today. Report precision, recall and AUC. Do not random-split: that leaks the future.

### 6.5 Snowflake (supporting; start of Week 16)

Export gld\_daily\_city from Databricks (about 12,000 rows, small enough to download from the UI) as data/gold/gld\_daily\_city.csv. Split the last month into a second file for the incremental demo.

```sql
CREATE DATABASE SMOGWATCH_DB; CREATE SCHEMA SMOGWATCH_DB.CORE;
CREATE WAREHOUSE SMOGWATCH_WH WAREHOUSE_SIZE='XSMALL' AUTO_SUSPEND=60 AUTO_RESUME=TRUE INITIALLY_SUSPENDED=TRUE;
USE SCHEMA SMOGWATCH_DB.CORE;
CREATE TABLE STG_DAILY (city STRING, d DATE, pm25_mean FLOAT, pm25_max FLOAT, aqi_max FLOAT, wind_mean FLOAT, rh_mean FLOAT, t_min FLOAT, rain_sum FLOAT, n_hours INT, unhealthy INT, unhealthy_next INT);
CREATE TABLE CUR_DAILY LIKE STG_DAILY;
CREATE STREAM STG_DAILY_STRM ON TABLE STG_DAILY;
CREATE TASK T_MERGE_DAILY WAREHOUSE=SMOGWATCH_WH SCHEDULE='5 MINUTE' WHEN SYSTEM$STREAM_HAS_DATA('STG_DAILY_STRM') AS
 MERGE INTO CUR_DAILY t USING (SELECT * EXCLUDE (METADATA$ACTION,METADATA$ISUPDATE,METADATA$ROW_ID) FROM STG_DAILY_STRM WHERE METADATA$ACTION='INSERT') s
 ON t.city=s.city AND t.d=s.d
 WHEN MATCHED THEN UPDATE SET pm25_mean=s.pm25_mean, pm25_max=s.pm25_max, aqi_max=s.aqi_max, wind_mean=s.wind_mean, rh_mean=s.rh_mean, t_min=s.t_min, rain_sum=s.rain_sum, n_hours=s.n_hours, unhealthy=s.unhealthy, unhealthy_next=s.unhealthy_next
 WHEN NOT MATCHED THEN INSERT VALUES (s.city,s.d,s.pm25_mean,s.pm25_max,s.aqi_max,s.wind_mean,s.rh_mean,s.t_min,s.rain_sum,s.n_hours,s.unhealthy,s.unhealthy_next);
ALTER TASK T_MERGE_DAILY RESUME;
```

Load the first file into STG\_DAILY through Snowsight (Data > Add data > Load data into a table). Check CUR\_DAILY after 5 minutes. For the demo, load the second file and show the stream and task picking it up. The Snowflake SQL above is untested here; if a statement errors, check the current docs for CREATE STREAM and CREATE TASK syntax. When finished: ALTER TASK T\_MERGE\_DAILY SUSPEND; ALTER WAREHOUSE SMOGWATCH\_WH SUSPEND. Official tutorial for Phase 1: https://docs.snowflake.com/en/user-guide/data-load-internal-tutorial

### 6.6 Project 3: database step (no Azure)

```bash
docker run -d --name pg -e POSTGRES_PASSWORD=localonly -p 5432:5432 postgres:16
```

Create the table, load gld\_daily\_city.csv with COPY or psql \\copy, and rerun the same validation queries. Show identical counts in Databricks, Snowflake and Postgres. In the report, say Postgres is a local stand-in for a managed cloud database such as Azure SQL.

### 6.7 Optional Kafka demo

Use Docker for Kafka. producer.py reads the Nov 2025 Lahore rows from slv\_hourly CSV and publishes one JSON message per second to topic aq\_lahore. consumer.py (PySpark Structured Streaming or kafka-python) keeps a rolling 24-hour mean and prints an alert when it exceeds a threshold. Skip if Docker is heavy for your laptop.

## 7. Validation and quality checks

| ID | Check | Expected |
| --- | --- | --- |
| T1 | Bronze rows per source = total rows in CSV files | Equal |
| T2 | Silver duplicate count on (city, ts) | 0 |
| T3 | Lahore November 2025 mean PM2.5 in gold = same value computed in pandas from raw CSV | Equal to 2 decimals |
| T4 | Gold has 24 hours per day per city (n\_hours = 24) except the last partial day | Over 99 percent of rows |
| T5 | Null rate of pm25\_mean, wind\_mean under 1 percent | Pass |
| T6 | Day count per city identical across cities | Equal |
| T7 | Row count of gld\_daily\_city equals Snowflake CUR\_DAILY equals Postgres table | Equal |
| T8 | Full clean run: drop schema, rerun Job from scratch, T1 to T7 pass | Pass, screenshot |

The guide asks for at least 3 queries or checks; this gives 8.

## 8. Phase 6: optimise, secure, shut down

- Compare CSV vs Delta/Parquet file size and a daily query on silver vs gold; note timings.
- Run a secrets scan: grep -rniE "password|token|secret|apikey" . and review every screenshot before submitting.
- Pause the Databricks schedule, suspend the Snowflake task and warehouse, stop Docker containers.
- docs/costs.md: Databricks $0, Snowflake trial credits used (read the balance from Snowsight and record it), everything else $0.
- notes/lessons.md: at least 3 things that broke and how you fixed them (likely: volume path, task privileges, timestamp parsing). You present this.

## 9. Documentation standards

README sections: question, architecture diagram, prerequisites, step-by-step run order, expected outputs per step, tests table, costs, limitations, licences and citations. Cite: Open-Meteo (Zippenfenig, 2023, Zenodo) under CC BY 4.0; Copernicus CAMS for air quality; Copernicus Climate Change Service ERA5 for weather; every tutorial used. State clearly that air-quality values are modelled estimates on roughly a 45 km grid, not sensor readings. Ask a classmate to follow the README cold and fix what confuses them.

## 10. Presentation and demo (12 to 15 min + 5 min Q&A)

| Minutes | Content |
| --- | --- |
| 0 to 2 | Problem: smog season and the question |
| 2 to 4 | Why Databricks (lakehouse, Delta) vs Snowflake vs AWS/Azure, and why Snowflake is supporting |
| 4 to 6 | Architecture and design decisions |
| 6 to 11 | Live demo: run Job, show bronze/silver/gold, run one validation, dashboard, load second file into Snowflake and show the task merging it |
| 11 to 13 | Results: top cities, drivers, model precision/recall vs baseline |
| 13 to 15 | What went wrong, costs ($0), lessons |

Backup plan: record the demo as a video the day before and keep screenshots, in case Wi-Fi or a free-tier quota fails. Likely questions: why Delta over CSV; what a stream is; why a time-based split; what the data's limitations are; how this would change on AWS or Azure.

## 11. Risks

| Risk | Fallback |
| --- | --- |
| Databricks quota or account issue | Same notebooks run on local PySpark + Delta; present that |
| Databricks path or catalog names differ | Check Catalog explorer, edit CAT and paths |
| Snowflake trial clock | Sign up at Week 16 only; keep gold CSV |
| Snowflake task not running | Check role privileges (use the admin role) and that the task is resumed |
| API throttling | Cache; never call the API in the demo |
| Another student picks the same idea | Confirm with instructor early |

## 12. Not verified

Live Open-Meteo calls, Databricks Free Edition screens (volumes, jobs, dashboards), Snowflake SQL as written, Docker images, and your LMS rubric. Run the smoke test and the first notebook early; fix any syntax drift before the deadline.
