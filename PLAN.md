# SignalScope: project plan

**Title:** SignalScope: Detecting Unlabeled Drug Safety Signals in FDA Adverse Event Reports with a Governed Databricks Lakehouse, Disproportionality Mining and LLM Label Verification

Everything runs on Databricks Free Edition. No card, no paid service, no cloud account outside Databricks.

## 1. Problem

The FDA collects adverse event reports from patients, doctors and drug makers (the FAERS database, about 350k to 450k new cases a quarter). A drug safety team wants to know which drug and side effect pairs are reported more often than chance explains, because those pairs may be real, unknown risks. That is called signal detection. Three things make it hard, and each one is a piece of this project:

1. **The data is messy and versioned.** Seven linked tables per quarter. A case can be sent many times as new versions, and the FDA publishes lists of deleted cases. Counting rows instead of distinct current cases gives wrong numbers. Drug names are free text; many rows have no active ingredient at all.
2. **Counting is not enough.** A raw count favours popular drugs. Four standard statistics (PRR, ROR, the Bayesian information component, and the MGPS empirical Bayes score) handle that differently. A pair counts as a signal only when all four agree and there are at least three cases. The MGPS prior has to be fitted to the data.
3. **A signal is only news if the label does not already say it.** Checking this by hand for thousands of pairs is the real bottleneck. We check each signal against the official US label text, first by exact match and then with vector search plus an LLM judge, and measure how good that judge is.

A second, separate question: **which incoming reports should a reviewer read first?** A model ranks reports by the chance the patient died, using only what is known at intake (no reaction terms, which would leak the answer).

### Research questions

| # | Question | Where answered |
| --- | --- | --- |
| RQ1 | How many drug and reaction pairs are signals, and how much do the four methods agree? | 04_signals, MLflow |
| RQ2 | How many signals are not on the current label, and how many of those are emerging (new in the later quarters)? | 05_judge |
| RQ3 | Can an LLM judge decide "already on the label" reliably? Measured as recall on pairs the text match proved to be labeled. | 05_judge, MLflow |
| RQ4 | Can intake information rank reports by death risk well enough to be useful, and does it hold up in later quarters? | 06_triage, drift |
| RQ5 | Do the well known drug and reaction pairs (clozapine and agranulocytosis and so on) show up as signals? | 04_signals positive controls |

### Data (all free, public)

| Source | What | Size |
| --- | --- | --- |
| FDA FAERS quarterly ASCII files | DEMO, DRUG, REAC, OUTC, RPSR, THER, INDI and the deleted case list, `$` delimited | 62 to 67 MB zip per quarter, 370 MB or so unzipped |
| openFDA drug label API | Official label sections (warnings, adverse reactions, boxed warning and others) as text | fetched for the 400 most reported ingredients |

Default range is 2024q1 to 2025q4 (8 quarters, about 3 GB unzipped, about 3 million cases). The range is a job parameter. The data is public domain; label text comes from the FDA and carries no license limits. FAERS is spontaneous reporting: it shows reporting patterns, not incidence, and a signal is a reason to look, never proof of harm. The report must say this.

## 2. Architecture

```
FDA FAERS zips ---> 01_ingest (for-each task, one per quarter) ---> volume landing/faers/<table>/<quarter>.txt
                                                                         |
                                                              Auto Loader (cloudFiles)
                                                                         v
 Lakeflow pipeline 02   brz_*  (8 tables, text)                         expectations
                        slv_case (AUTO CDC, SCD1: latest version, deletes applied)
                        slv_case_history (AUTO CDC, SCD2: every version)
                        slv_drug / reac / outc / indi / ther (current versions only)
                        gld_case, gld_drug_event, gld_quarter_summary
                                   |                         |
        03_enrich: ai_query maps free text names             06_triage: feature table ftr_case
        -> ref_drug_map, view v_drug_event                   -> MLflow runs, UC model registry
        openFDA labels -> ref_label_chunks                   -> champion/challenger aliases
        -> Vector Search index                               -> batch scoring prd_case_triage
                                   |                         -> drift table, Data Quality Monitoring
        04_signals: PRR, ROR, IC, MGPS (MLflow run)          -> 07_serve: Model Serving endpoint
        -> gld_signals                                          (scale to zero), REST and ai_query
                                   |
        05_judge: text match, vector search, LLM judge (MLflow traces)
        -> gld_signal_label, v_signal_review
                                   |
   Databricks App (review screen) <--- app_reviews (change data feed, row filter, column mask)
   AI/BI dashboard, Genie space  <--- gold tables and views
   08_govern: grants, dynamic view, tags, clone and restore.  09_evidence: lineage, expectations, runs
```

Orchestration: one Declarative Automation Bundle (`databricks.yml`) defines the pipeline, the main job, a finish job and the app, so the whole project deploys with one command and is rebuilt the same way on any workspace.

## 3. Databricks features and the job each one does

Every feature has a task that needs it. Nothing is there for show.

| Feature | Where | Why it is needed |
| --- | --- | --- |
| Unity Catalog (catalog, schema, volumes, tags, comments, constraints) | all | One governed namespace. Landing and evidence are volumes. |
| Volumes | 01, 09 | Raw files and exported evidence |
| Auto Loader | 02 | Incremental file ingest per quarter; adding a quarter only reads the new file |
| Lakeflow Declarative Pipelines | 02 | Bronze, silver, gold as one dependency graph |
| Expectations (warn, drop) | 02 | Data quality rules with counts kept in the event log |
| AUTO CDC (SCD 1 and 2) | 02 | Case versioning and deletes, the core data problem |
| Materialized views | 02 | Silver children and gold, recomputed from current cases |
| Liquid clustering | tables | Replaces partitioning; keys chosen by query pattern (caseid, ingredient and reaction) |
| Delta: change data feed, time travel, DEEP CLONE, RESTORE, OPTIMIZE, ANALYZE | 00, 08 | Audit trail of reviews, a restore drill, maintenance |
| Jobs: for-each, condition task, task values, parameters, run_if, schedule | yml | Per quarter ingest, promote only if the model improved |
| AI Functions (`ai_query`) | 03, 05, 07 | Drug name normalisation, reviewer notes, scoring from SQL |
| Foundation Model APIs | 03, 05 | Llama based endpoint, no hosting cost |
| Vector Search (managed embeddings, delta sync) | 03, 05 | Retrieve label text for a drug and a reaction |
| MLflow tracking, datasets, tables, figures | 04, 05, 06 | Every number in the report traces to a run |
| MLflow tracing | 05 | Retriever and LLM spans per judged signal |
| UC model registry, aliases | 06 | `champion` and `challenger`, version tags |
| Feature engineering in UC | 06 | `ftr_case` feature table, training set with lookups, `score_batch` |
| Model Serving (CPU, scale to zero) | 07 | Live endpoint, queried by REST and by SQL |
| Data Quality Monitoring (inference profile) | 06 | Monitors the triage predictions; plus a PSI drift table |
| Data lineage (table and column) | 09 and UI | From raw file to signal to app. Lineage includes the model. |
| Dynamic view, row filter, column mask, grants | 08 | Analysts see age bands; reviewers see their own rows |
| Databricks Apps | app/ | Review screen that writes decisions back |
| AI/BI dashboard | GUIDE | Signals, quarters, triage results |
| Genie | GUIDE | Plain English questions on the gold tables |
| SQL warehouse (2X-Small) | dashboard, app, Genie | The one warehouse Free Edition gives |
| Declarative Automation Bundles | yml | Deploy everything from code |
| Git folders | optional | Edit notebooks in the workspace |

Not used, on purpose: Kafka and streaming (the data arrives quarterly, so batch and Auto Loader is the honest design), online tables and Lakeflow Connect CDC (not available in Free Edition), GPU, R, Scala.

## 4. Staying free

Free Edition has no card and no overage billing. When a quota is used up, compute stops for the rest of the day, and nothing is deleted. The limits that matter, checked against the Databricks documentation on 2026-12-09:

| Limit | How the project stays inside it |
| --- | --- |
| Serverless compute only, limited size | No clusters anywhere. Spark does the heavy work; only small aggregates go to pandas. |
| One SQL warehouse, 2X-Small | Dashboard, Genie and the app share it. The app caches queries for 60 seconds. |
| 5 concurrent job tasks | The main job never has more than 3 running at once. The for-each task uses concurrency 2. |
| One active pipeline per type | One pipeline. |
| One Vector Search endpoint, one unit | One endpoint, one index, about 20 thousand chunks. |
| Model serving: CPU only, endpoint count limited | One small endpoint, scale to zero. |
| 3 apps, 24 hour run time | One app. Restart it when needed. |
| Outbound internet limited to trusted domains | If fis.fda.gov or api.fda.gov is blocked, `scripts/get_data.py` downloads on the laptop and uploads. The label fetch is the one step with no upload fallback; the guide explains the manual route. |
| Daily compute quota | Every task is safe to rerun. Ingest skips landed files, the pipeline is incremental, the LLM tasks cache and only send new work. Run the job over two days if needed. |
| Non-commercial use | This is a course project. |
| Inactive accounts may be deleted | Log in at least every few weeks and keep a copy of the repo and the evidence folder. |

Things I could not confirm from the documentation and that the first run will settle: the exact size of the daily quota, whether serverless can reach fis.fda.gov and api.fda.gov, whether the foundation model endpoints have a call limit that the 300 name mappings and 150 judgements exceed, and whether the `system.access` lineage tables are readable. Each has a fallback or a parameter (`map_limit`, `judge_limit`, quarter range) and the evidence export records what was skipped.

## 5. Why three people

The work splits into three streams that need different skills, share few files, and meet at three agreed tables. Each person owns notebooks, a part of the pipeline and a part of the report, and each has at least one task that cannot be done by the others without learning that area.

| | Member A: Data engineer | Member B: Data scientist | Member C: AI and analytics engineer |
| --- | --- | --- | --- |
| Owns | Ingest, Lakeflow pipeline, data quality, case versioning, bundle | Signal statistics, triage model, MLflow, registry, serving, monitoring | Drug name mapping, label retrieval, LLM judge, app, dashboard, Genie, governance |
| Notebooks | 00, 01, 02, 09 | 04, 06, 07 | 03, 05, 08, app/ |
| Hard problem | SCD2 case history, deletes, expectations, liquid clustering choice | Fitting the MGPS prior, positive controls, time split, calibration | Retrieval quality, measuring the judge, row filters and masks |
| Hands over | `gld_case`, `gld_drug_event` | `gld_signals`, champion model | `gld_signal_label`, `v_signal_review`, app |
| Report chapters | Data and pipeline, quality results, lineage | Methods, results, model evaluation, drift | LLM evaluation, governance, app and dashboard, limits |
| Workspace role | Workspace admin, group `ss_engineers` | `ss_scientists` | `ss_analysts` for dashboard and Genie, plus admin for 08 |

The interfaces are the point: A cannot start B's signal work until `gld_drug_event` exists, B's output feeds C's judge, and C's app writes into a table A created. That dependency chain is real, so the split is not three people doing the same thing in parallel. The grants in `08_govern` enforce it: analysts cannot write to the gold tables, scientists cannot change the pipeline.

### Who does what, week by week

| Week | A | B | C |
| --- | --- | --- | --- |
| 1 | Workspace, bundle deploy, ingest 8 quarters | Read the statistics papers, prototype PRR and ROR on one quarter | Check the openFDA label API, write the chunking, create groups |
| 2 | Pipeline, expectations, AUTO CDC, quality report | MGPS fit, positive controls | Drug name mapping, vector index |
| 3 | Lineage, history, clustering experiments | Triage model, registry, feature table | LLM judge and calibration, traces |
| 4 | Finish job, evidence export | Serving, monitoring, drift | App, dashboard, Genie, governance |
| 5 | Report: data and pipeline | Report: methods and results | Report: AI, governance, limits. All: rehearsal |

## 6. Evaluation: what the report can claim

| Claim | Evidence file (in `evidence/run_*/`) |
| --- | --- |
| Pipeline processed N cases in N quarters, rows per layer | `tables.csv`, `pipeline_flow_metrics.csv` |
| Data quality rules and how many rows broke each | `pipeline_expectations.csv` |
| Latest version rule and deletes applied correctly | `tables.csv` (slv_case versus slv_case_history rows), `pipeline_updates.csv` |
| Lineage from raw file to app | `lineage_tables.csv`, `lineage_columns.csv`, `lineage_api.csv` |
| Signals found, method agreement, emerging signals | MLflow `signals_mgps` run in `mlflow_runs.csv`, `signals_top.csv` |
| Method validity on known pairs | `positive_controls` table in the MLflow run, metric `positive_control_recall` |
| LLM judge quality and cost | `mlflow_runs.csv` (label_judge: recall on exact matches, seconds per judgement), `mlflow_traces.csv`, `label_status.csv` |
| Triage model: PR AUC, precision and recall in the top 5 percent, baseline | `mlflow_runs.csv` (triage), `triage_by_quarter.csv`, `drift.csv` |
| Model versions, aliases and promotion rule | `model_registry.csv` |
| Live serving | `serving_endpoint.csv`, `serving_logs.csv` if enabled |
| Governance works | `grants.csv`, `row_filters_masks.csv`, `view_masking_demo.csv`, `tags.csv` |
| Jobs ran and how long each task took | `job_runs.csv` |

Honest limits to state in the report: FAERS counts reports, not people or incidence; duplicates and stimulated reporting exist; the LLM judge is checked only on pairs that the text match already proved, which is an easier set than the pairs it decides; the death label comes from the report and may be missing; the triage model uses intake data only, so it ranks, it does not diagnose; Free Edition quotas limited the quarter range and the number of LLM calls.

## 7. Report outline

1. Introduction and research questions
2. Data: FAERS structure, versions and deletes, openFDA labels
3. Architecture and the Databricks feature map (table 3, the diagram)
4. Pipeline and data quality (expectations, AUTO CDC, lineage)
5. Signal detection methods and results (RQ1, RQ5)
6. Label verification with retrieval and an LLM (RQ2, RQ3)
7. Triage model, registry, serving, monitoring (RQ4)
8. Governance and the review app
9. Team contributions (table 5)
10. Limits, ethics, and what stays free

## 8. Files

```
databricks.yml            pipeline, two jobs, app
notebooks/00 to 09        the work
app/                      Streamlit review screen
scripts/get_data.py       laptop download and upload, only if Databricks cannot reach the FDA
scripts/collect_evidence.py   laptop download of the evidence folder
GUIDE.md                  step by step
PLAN.md                   this file
```
