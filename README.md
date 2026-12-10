# SignalScope

Finds drug side effects that are reported to the FDA far more often than chance explains, and checks whether the
official label already warns about them. Built entirely on Databricks Free Edition.

## Team

| Name                   | GitHub                                         |
| ---------------------- | ---------------------------------------------- |
| Muhammad Muntazar      | [@Muntazar](https://github.com/Muntazar)       |
| Muhammad Wasif Shakeel | [@Overproness](https://github.com/Overproness) |
| Adyaan Ahmed           | [@Adyaan](https://github.com/Adyaan)           |

## What it does

1. Loads eight quarters of FDA adverse event reports (FAERS) through a Lakeflow pipeline.
2. Detects signals with four standard methods: PRR, ROR, information component and MGPS.
3. Checks each signal against the drug label using text search, Vector Search and an LLM judge.
4. Ranks incoming reports by risk of death with a model that is served and monitored for drift.
5. Shows results in a review app, an AI/BI dashboard and Genie, governed by Unity Catalog.

## Run it

```bash
databricks bundle deploy
databricks bundle run signalscope_job          # data, signals, label check, model, monitoring
databricks bundle run signalscope_app          # review app
databricks bundle run signalscope_finish_job   # governance and evidence export
```

The `signalscope_monitoring` job runs on its own every two days.

## Layout

| Path | Contents |
| --- | --- |
| databricks.yml | Pipeline, jobs and app |
| notebooks/00_setup | Schema, volumes, review table |
| notebooks/01_ingest | One FAERS quarter into the landing volume |
| notebooks/02_pipeline | Bronze, silver and gold tables |
| notebooks/03_enrich | Drug names, label text, vector index |
| notebooks/04_signals | Signal statistics |
| notebooks/05_judge | Label check |
| notebooks/06_triage | Feature table, model training and registry |
| notebooks/07_serve | Model serving endpoint |
| notebooks/08_govern | Permissions, row filter, column mask, Delta operations |
| notebooks/09_evidence | Run evidence exported as files |
| notebooks/10_monitor | Batch scoring and drift |
| app/ | Streamlit review app |

## Data

- [FDA Adverse Event Reporting System](https://fis.fda.gov/extensions/FPD-QDE-FAERS/FPD-QDE-FAERS.html), quarterly files
- [openFDA drug label API](https://open.fda.gov/apis/drug/label/)

Reports are voluntary and unverified. A signal is a reason to investigate, not proof that a drug caused harm.
