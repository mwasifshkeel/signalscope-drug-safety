# SignalScope

SignalScope screens FDA adverse event reports for drug–reaction pairs that appear more often than expected. Across eight quarters, the pipeline processed **3.24 million reports** and retained **2.82 million current cases** after corrections and withdrawals. A flagged pair warrants investigation, but these reports alone cannot establish causation.

[Dashboards](#dashboards) · [Results](#results-2024-q12025-q4) · [How it works](#how-it-works) · [Run on Databricks](#run-on-databricks) · [Team](#team)

## Dashboards

### Which signals appear in drug labels?

[![Databricks dashboard comparing four detection methods, exact label matches and the LLM review of 300 signals](screenshots/label-coverage.png)](screenshots/label-coverage.png)

An exact wording search matched **13,101** signals to drug labels. For **300** selected pairs without an exact match, the language model found supporting wording in **44** cases. For the other **256**, reviewers need to check whether the retrieved excerpts missed relevant wording.

| Safety review queue | Report prioritization |
|:---|:---|
| [![Review queue with observed and expected counts, signal strength and review status](screenshots/review-queue.png)](screenshots/review-queue.png) | [![Model health dashboard showing quarterly alert quality and the share of reports prioritized for review](screenshots/model-health.png)](screenshots/model-health.png) |
| Reviewers compare observed and expected counts for each flagged pair. | The model prioritized **43,130 of 796,815 reports** (5.4%) in the last two quarters of 2025. |

<details>
<summary><strong>Follow one signal from the queue to the review app</strong></summary>

The first row shows 96 reports for a drug–reaction pair, compared with 0.10 expected if the two occurred independently. The [Streamlit app](app/) shows the same counts alongside the model's explanation. A reviewer can check the evidence, record a decision and explain why.

[![Streamlit evidence panel with observed and expected counts, a model-generated explanation and three reviewer choices](screenshots/evidence-review.png)](screenshots/evidence-review.png)

</details>

### Did the report mix change?

The latest batch had **zero missing or invalid scores** and a stable overall Population Stability Index (PSI) of **0.0108**. Two-day windows reveal spikes in August and November 2025 that the overall figure hides.

[![Score quality checks and a time series of two-day PSI values with peaks in August and November 2025](screenshots/score-drift.png)](screenshots/score-drift.png)

## Results (2024 Q1–2025 Q4)

| Measure | Result |
|:---|---:|
| Raw reports received | 3,237,109 |
| Current cases after updates and withdrawals | 2,818,517 |
| Drug–reaction pairs with at least 3 cases | 752,299 |
| Pairs flagged by all four methods | 388,344 |
| Known drug–reaction pairs detected | 15 of 15 |
| Selected signals reviewed by the LLM | 300 |

## How it works

1. **[Prepare the data](notebooks/02_pipeline.py).** Lakeflow builds Bronze, Silver and Gold Delta tables on Databricks Free Edition. AUTO CDC tracks corrections and withdrawals so that updated cases retain their history.
2. **[Detect signals](notebooks/04_signals.py).** A pair passes the screening step when all four methods (PRR, ROR, IC and MGPS) flag it.
3. **[Check the labels](notebooks/05_judge.py).** After an exact text search, Vector Search retrieves label excerpts for selected unmatched pairs. A language model reviews the excerpts and a human reviewer records the decision in the [app](app/).
4. **[Prioritize reports](notebooks/06_triage.py).** A separate model prioritizes reports likely to involve a fatal outcome. MLflow tracks model versions. Monitoring checks for changes in the score distribution every two days.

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

Open the `signalscope` app after the final job grants access. Configure the AI/BI dashboard and Genie space separately.

## Verify the run

Run this query in the SQL editor. For the 2024–2025 data, the eight quarterly counts should total **2,818,517** current cases.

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
|:---|:---|
| [Muhammad Wasif Shakeel](https://github.com/mwasifshkeel) | Ingestion, data quality, case history and deployment |
| [Muhammad Muntazar](https://github.com/Overproness) | Signal detection, model training, serving and monitoring |
| [Adyaan Ahmed](https://github.com/Adyaanismyname) | Label review, app, dashboard, Genie and governance |
