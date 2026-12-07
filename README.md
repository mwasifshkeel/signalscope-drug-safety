# Smog and Heat Watch Pakistan

Which Pakistani cities get the worst winter smog, what weather goes with it, and can tomorrow's unhealthy air be predicted from today's numbers? Hourly air quality and weather for eight cities, 2022 to 2026, ingested, processed and analysed on Databricks Free Edition (PySpark, Delta Lake), served through a Databricks dashboard, Snowflake (stream and task) and Power BI, with a local Postgres copy for cross-checking.

![architecture](docs/architecture.png)

The full step-by-step runbook is [PLAN.md](PLAN.md).

## Layout
```
databricks/00_ingest.py    download raw CSVs from Open-Meteo into the raw volume
databricks/01_bronze.py    raw CSV to Delta, all strings
databricks/02_silver.py    typed, deduplicated, joined hourly table
databricks/03_gold.py      daily table per city with unhealthy flags
databricks/04_ml.py        next-day model (MLlib), 04_ml_sklearn.py is the fallback
databricks/05_checks.py    quality checks T1 to T6
databricks/06_export.py    gold to CSV for Snowflake, Postgres and Power BI
databricks/07_eda.py       statistics and charts
snowflake/01..04           setup, load, stream and task, validation
postgres/                  local Postgres load and validation
sql/validate.sql           validation queries shared by all three systems
streaming/                 optional Kafka replay demo
src/ingest.py              laptop fallback if the workspace cannot reach Open-Meteo
src/local_pipeline.py      runs the notebooks on local Spark + Delta if Databricks is unavailable
src/make_diagram.py        draws docs/architecture.png
```

## Prerequisites
- Databricks Free Edition and Snowflake trial accounts, no card needed
- Power BI Desktop on Windows
- On the laptop: Python 3.12 or newer, `pip install -r requirements.txt`, and podman or docker for Postgres and Kafka
- Only for the local fallback: `pip install -r requirements-fallback.txt` and JDK 17 or 21

## Run order
1. Databricks: import `databricks/`, run 00_ingest, then 01 to 06 (or the Job), then 04_ml and 07_eda
2. Download the three CSVs from the `exports` volume into data/gold
3. Snowflake: scripts 01, 02 part A, 03, then 02 parts B and C, then 04
4. Laptop: `postgres/setup.sh` then `python postgres/validate.py`
5. Windows: Power BI Desktop connected to Snowflake CUR_DAILY

## Tests
| ID | Check | Result |
| --- | --- | --- |
| T1 | Bronze rows equal CSV rows, per source | |
| T2 | No duplicate (city, ts) in silver | |
| T3 | Lahore Nov 2025 mean PM2.5, gold equals pandas from raw | |
| T4 | Gold days with 24 hours above 99 percent | |
| T5 | Null rate of pm25_mean and wind_mean under 1 percent | |
| T6 | Same day count for every city | |
| T7 | Gold row count equal in Databricks, Snowflake and Postgres | |
| T8 | Clean rerun from empty tables passes T1 to T6 | |

## Costs
See [docs/costs.md](docs/costs.md). No payment method is attached to any account.

## Limitations
Air quality values are modelled estimates from CAMS on a grid of roughly 45 km, not sensor readings. Nearby cities can share a grid cell.

## Licences and citations
See [LICENSE-DATA.md](LICENSE-DATA.md). US AQI bands: US EPA, Technical Assistance Document for the Reporting of Daily Air Quality (AQI 151 starts "Unhealthy"). Tutorials: Databricks Free Edition getting started, Snowflake "Load data from a local file" tutorial.
