# Smog and Heat Watch Pakistan

Which Pakistani cities get the worst winter smog, what weather goes with it, and can tomorrow's unhealthy air be predicted from today's numbers? Hourly air quality and weather for eight cities, 2022 to 2026, processed on Databricks (PySpark, Delta Lake) with Snowflake as the serving layer.

![architecture](docs/architecture.png)

Results and statistics are in [docs/FINDINGS.md](docs/FINDINGS.md). Plan: [PLAN.md](PLAN.md).

## Prerequisites
- Python 3.12+ and a JDK 17 or 21 (Spark 4 does not start on Java 25)
- `python -m venv .venv && .venv/bin/pip install -r requirements.txt`
- Optional: Docker (Postgres, Kafka), Databricks Free Edition account, Snowflake trial account

## Run order
| Step | Command | Expect |
| --- | --- | --- |
| 1 Ingest | `python src/ingest.py` | 80 CSVs in data/raw, 303,936 air rows and 344,640 weather rows |
| 2 Bronze, silver, gold, model (local) | `python src/local_pipeline.py --fresh` | tables in data/local_delta, model metrics printed |
| 3 Checks | `python src/quality_checks.py` | 7 of 7 PASS |
| 4 Export gold | `python src/export_gold.py` | 12,664 rows split into base and 30 day increment |
| 5 EDA | `python src/build_eda.py` | src/eda.ipynb, figures in docs/figures |
| 6 Postgres | `postgres/setup.sh` then `python postgres/validate.py` | 12,664 rows |
| 7 Databricks | upload data/raw to volume `workspace.smogwatch.raw`, run databricks/01 to 04 as a Job | same counts as step 2 |
| 8 Snowflake | snowflake/01 to 04 in order, load the two gold CSVs one at a time | CUR_DAILY 12,664 rows |
| 9 Streaming (optional) | `docker compose -f streaming/docker-compose.yml up -d`, then producer.py and consumer.py | rolling 24 h numbers |

The databricks/*.py files are Databricks notebook exports. `src/local_pipeline.py` runs the same files on local Spark and Delta by swapping the catalog and volume path.

## Tests
| ID | Check | Result |
| --- | --- | --- |
| T1 | Bronze rows equal CSV rows (aq, wx) | PASS 303,936 and 344,640 |
| T2 | No duplicate (city, ts) in silver | PASS 0 |
| T3 | Lahore Nov 2025 PM2.5, gold equals pandas | PASS 100.54 |
| T4 | Gold days with 24 hours above 99 percent | PASS 100 percent |
| T5 | Null rate under 1 percent | PASS 0.19 percent |
| T6 | Same day count in every city | PASS 1,583 |
| T7 | Gold rows equal across systems | Databricks (local) and Postgres PASS at 12,664; Snowflake pending |
| T8 | Clean rerun from empty schema | PASS locally (`--fresh`) |

## Costs
All free, see [docs/costs.md](docs/costs.md).

## Limitations
- Air quality values are modelled estimates (CAMS) on a grid of roughly 45 km, not sensor readings. Islamabad and Rawalpindi fall in the same cell and have identical values.
- Only the Spark, Delta, Postgres and local checks have been executed. Databricks Free Edition and Snowflake steps are written but not yet run, so T7 for Snowflake is open.
- The Kafka demo has not been run (no Docker on the build machine).

## Licences and citations
See [LICENSE-DATA.md](LICENSE-DATA.md). US AQI bands: US EPA, Technical Assistance Document for the Reporting of Daily Air Quality (AQI of 151 starts "Unhealthy"). Tutorials: Databricks Free Edition quick start, Snowflake local file loading tutorial.
