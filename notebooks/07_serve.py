# Databricks notebook source
# MAGIC %md
# MAGIC # 07 Model Serving endpoint
# MAGIC Runs only when `06_triage` promoted a new champion (condition task in the job).
# MAGIC Creates or updates the CPU endpoint `signalscope-triage` with the champion version, scale to zero on, so it
# MAGIC costs nothing while idle and stays inside Free Edition limits. Then queries it two ways: the REST API through
# MAGIC the SDK, and SQL through `ai_query` on a custom model.

# COMMAND ----------
import time
from datetime import timedelta

import mlflow
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.serving import EndpointCoreConfigInput, ServedEntityInput
from mlflow import MlflowClient

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "signalscope")
CAT = dbutils.widgets.get("catalog")
SCH = dbutils.widgets.get("schema")
MODEL = f"{CAT}.{SCH}.triage_model"
ENDPOINT = "signalscope-triage"

mlflow.set_registry_uri("databricks-uc")
w = WorkspaceClient()
version = MlflowClient().get_model_version_by_alias(MODEL, "champion").version
entity = ServedEntityInput(entity_name=MODEL, entity_version=str(version), workload_size="Small",
                           scale_to_zero_enabled=True)

# COMMAND ----------
existing = {e.name for e in w.serving_endpoints.list()}
t0 = time.time()
if ENDPOINT in existing:
    w.serving_endpoints.update_config_and_wait(name=ENDPOINT, served_entities=[entity], timeout=timedelta(minutes=45))
else:
    w.serving_endpoints.create_and_wait(name=ENDPOINT, config=EndpointCoreConfigInput(name=ENDPOINT, served_entities=[entity]),
                                        timeout=timedelta(minutes=45))
ep = w.serving_endpoints.get(ENDPOINT)
print(f"{ENDPOINT} serving {MODEL} v{version}: {ep.state.ready.value}, config {ep.state.config_update.value}, "
      f"{time.time() - t0:.0f}s")

# COMMAND ----------
cases = [
    {"age_years": 78.0, "wt_kg": 61.0, "n_drugs": 9, "n_suspect": 2, "n_concomitant": 7, "reporter_us": 1, "reporter_hcp": 1,
     "is_followup": 0, "from_manufacturer": 1, "sex": "M", "occp_cod": "MD", "rept_cod": "EXP", "age_grp": "E",
     "suspect_ingredients": "NIVOLUMAB IPILIMUMAB", "indications": "NON_SMALL_CELL_LUNG_CANCER"},
    {"age_years": 34.0, "wt_kg": 70.0, "n_drugs": 1, "n_suspect": 1, "n_concomitant": 0, "reporter_us": 1, "reporter_hcp": 0,
     "is_followup": 0, "from_manufacturer": 1, "sex": "F", "occp_cod": "CN", "rept_cod": "EXP", "age_grp": "A",
     "suspect_ingredients": "DUPILUMAB", "indications": "DERMATITIS_ATOPIC"},
    {"age_years": None, "wt_kg": None, "n_drugs": 3, "n_suspect": 1, "n_concomitant": 2, "reporter_us": 0, "reporter_hcp": 1,
     "is_followup": 1, "from_manufacturer": 1, "sex": "UNK", "occp_cod": "HP", "rept_cod": "EXP", "age_grp": "UNK",
     "suspect_ingredients": "SEMAGLUTIDE", "indications": "TYPE_2_DIABETES_MELLITUS"},
]
t0 = time.time()
res = w.serving_endpoints.query(name=ENDPOINT, dataframe_records=cases)
print(f"REST query, {len(cases)} cases, {1000 * (time.time() - t0):.0f} ms (includes wake up from zero if idle)")
for c, p in zip(cases, res.predictions):
    print(f"  {c['suspect_ingredients']:<22} age {c['age_years']}  death probability {p:.3f}")

# COMMAND ----------
try:
    # Rows are picked first: ai_query beside ORDER BY and LIMIT would score all cases before limiting
    display(spark.sql(f"""
    SELECT primaryid, died,
           ai_query('{ENDPOINT}', named_struct(
             'age_years', age_years, 'wt_kg', wt_kg, 'n_drugs', n_drugs, 'n_suspect', n_suspect,
             'n_concomitant', n_concomitant, 'reporter_us', reporter_us, 'reporter_hcp', reporter_hcp,
             'is_followup', is_followup, 'from_manufacturer', from_manufacturer, 'sex', sex,
             'occp_cod', occp_cod, 'rept_cod', rept_cod, 'age_grp', age_grp,
             'suspect_ingredients', suspect_ingredients, 'indications', indications),
             returnType => 'DOUBLE') AS death_probability
    FROM (SELECT f.*, c.died FROM {CAT}.{SCH}.ftr_case f JOIN {CAT}.{SCH}.gld_case c USING (primaryid)
          ORDER BY c.died DESC, f.primaryid LIMIT 20)"""))
except Exception as e:
    print("ai_query on the custom endpoint is not available here:", str(e)[:300])
