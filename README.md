# SignalScope

SignalScope flags drug–reaction pairs that appear more often than expected in FDA reports. Reviewers check label excerpts and record decisions in a [Streamlit app](app/) on **Databricks Free Edition**.

Reports alone cannot establish whether a drug caused a reaction.

## Results (2024 Q1–2025 Q4)

| Measure | Result |
| --- | ---: |
| Raw reports received | 3,237,109 |
| Current cases after updates and withdrawals | 2,818,517 |
| Drug–reaction pairs with at least 3 cases | 752,299 |
| Pairs flagged by all four methods | 388,344 |
| Known drug–reaction pairs detected | 15 of 15 |
| Selected signals reviewed by the LLM | 300 |

## How it works

- **[Data pipeline](notebooks/02_pipeline.py)** — Lakeflow builds Bronze, Silver and Gold Delta tables. AUTO CDC tracks corrections and withdrawals.
- **[Signal detection](notebooks/04_signals.py)** — PRR, ROR, IC and MGPS must all flag the pair. After an exact text search of available labels, [Vector Search and an LLM](notebooks/05_judge.py) review selected unmatched pairs.
- **[Triage](notebooks/06_triage.py)** — The model prioritizes reports likely to involve a fatal outcome. MLflow tracks versions. Monitoring checks for drift every two days.

## Run on Databricks

Install Git and the [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/tutorial). As a workspace admin, create the groups `ss_engineers`, `ss_scientists` and `ss_analysts`.

Replace the workspace URL below. Before validation, check that [databricks.yml](databricks.yml) names your SQL warehouse (default `Serverless Starter Warehouse`).

```bash
git clone https://github.com/mwasifshkeel/signalscope-drug-safety.git
cd signalscope-drug-safety
databricks auth login --host https://YOUR-WORKSPACE-URL --profile signalscope
databricks bundle validate -p signalscope
databricks bundle deploy -p signalscope
databricks bundle run signalscope_job -p signalscope
databricks bundle run signalscope_app -p signalscope
databricks bundle run signalscope_finish_job -p signalscope
```

Open the **signalscope** app after the final job grants access. The AI/BI dashboard and Genie space are configured separately.

## Verify the run

In the SQL editor, compare the output with the 2024–2025 run (8 quarters, 2,818,517 cases).

```sql
SELECT quarter, cases
FROM workspace.signalscope.gld_quarter_summary
ORDER BY quarter;
```

Check the governance task for failed or skipped grants. Run summaries are under `/Volumes/workspace/signalscope/evidence/`.

## Data sources

- [FDA FAERS quarterly files](https://www.fda.gov/drugs/fda-adverse-event-monitoring-system-aems/fda-adverse-event-monitoring-system-aems-latest-quarterly-data-files) · [FDA reuse policy](https://www.fda.gov/about-fda/about-website/website-policies)
- [openFDA drug labels](https://open.fda.gov/apis/drug/label/) · [CC0 unless otherwise noted](https://open.fda.gov/license/)

## Team

| Contributor | Main work |
| --- | --- |
| [Muhammad Wasif Shakeel](https://github.com/mwasifshkeel) | Ingestion, data quality, case history and deployment |
| [Muhammad Muntazar](https://github.com/Overproness) | Signal detection, model training, serving and monitoring |
| [Adyaan Ahmed](https://github.com/Adyaanismyname) | Label review, app, dashboard, Genie and governance |
