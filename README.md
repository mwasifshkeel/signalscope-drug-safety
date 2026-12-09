# SignalScope

Detecting Unlabeled Drug Safety Signals in FDA Adverse Event Reports with a Governed Databricks Lakehouse, Disproportionality Mining and LLM Label Verification.

Runs entirely on Databricks Free Edition. Start with GUIDE.md; the design and the team split are in PLAN.md.

| Path | Contents |
| --- | --- |
| databricks.yml | Bundle: Lakeflow pipeline, main job, finish job, app |
| notebooks/00_setup | Schema, volumes, review table |
| notebooks/01_ingest | One FAERS quarter into the landing volume |
| notebooks/02_pipeline | Lakeflow pipeline: Auto Loader, AUTO CDC, expectations, gold |
| notebooks/03_enrich | ai_query drug name mapping, openFDA labels, Vector Search index |
| notebooks/04_signals | PRR, ROR, IC, MGPS, MLflow run |
| notebooks/05_judge | Label check: text match, retrieval, LLM judge, traces |
| notebooks/06_triage | Feature table, candidates, registry, batch scoring, drift, monitor |
| notebooks/07_serve | Model Serving endpoint |
| notebooks/08_govern | Grants, dynamic view, row filter, column mask, Delta operations |
| notebooks/09_evidence | Lineage, expectations, runs and more, exported as files |
| app/ | Streamlit review app for Databricks Apps |
| scripts/ | Laptop helpers: data download fallback, evidence download |

## Data

- FDA Adverse Event Reporting System (FAERS) quarterly files, https://fis.fda.gov/extensions/FPD-QDE-FAERS/FPD-QDE-FAERS.html
- openFDA drug label API, https://open.fda.gov/apis/drug/label/

FAERS is spontaneous reporting. A signal is a reason to investigate, not evidence that a drug caused harm.
