# Databricks notebook source
# MAGIC %md
# MAGIC # 08 Governance and Delta operations
# MAGIC Unity Catalog:
# MAGIC - Grants per team group: `ss_engineers` (owns the pipeline), `ss_scientists` (models and features),
# MAGIC   `ss_analysts` (gold layer, dashboard, Genie). The app's service principal gets only what the app needs.
# MAGIC - A dynamic view hides exact age and weight from analysts.
# MAGIC - A row filter and a column mask on `app_reviews`: reviewers see their own decisions, engineers and
# MAGIC   scientists see all, and only engineers see who reviewed.
# MAGIC - Tags, column comments and a CHECK constraint.
# MAGIC
# MAGIC Delta: change data feed, a clone and restore drill, time travel, OPTIMIZE and statistics.
# MAGIC
# MAGIC Run it as the workspace admin, after the three groups exist. Grants to a group that does not
# MAGIC exist are listed as skipped; nothing else depends on them.

# COMMAND ----------
import time

from databricks.sdk import WorkspaceClient

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "signalscope")
CAT = dbutils.widgets.get("catalog")
SCH = dbutils.widgets.get("schema")
S = f"{CAT}.{SCH}"
w = WorkspaceClient()
log = []


def run(sql):
    try:
        spark.sql(sql)
        log.append(("ok", sql.strip().splitlines()[0][:110]))
    except Exception as e:
        if "PRINCIPAL_DOES_NOT_EXIST" in str(e):
            log.append(("skipped", sql.strip().splitlines()[0][:110] + " (group not created)"))
        else:
            log.append(("FAILED", sql.strip().splitlines()[0][:110] + " :: " + str(e).splitlines()[0][:160]))


# COMMAND ----------
# MAGIC %md ## Grants per group

# COMMAND ----------
GOLD = ["gld_case", "gld_drug_event", "gld_quarter_summary", "gld_signals", "gld_signal_label", "v_signal_review",
        "v_case_public", "prd_case_triage", "v_case_triage_current", "mon_feature_drift", "mon_drift_windows",
        "mon_run_log"]
TEAM = ("ss_engineers", "ss_scientists", "ss_analysts")


def grant(statement, group):
    run(f"{statement} TO `{group}`")


for g in TEAM:
    grant(f"GRANT USE CATALOG ON CATALOG {CAT}", g)
grant(f"GRANT ALL PRIVILEGES ON SCHEMA {S}", "ss_engineers")
grant(f"GRANT USE SCHEMA, SELECT, EXECUTE, READ VOLUME, CREATE TABLE, CREATE MODEL, CREATE FUNCTION ON SCHEMA {S}", "ss_scientists")
grant(f"GRANT MODIFY ON TABLE {S}.ftr_case", "ss_scientists")
grant(f"GRANT USE SCHEMA ON SCHEMA {S}", "ss_analysts")

# COMMAND ----------
# MAGIC %md ## Dynamic view, row filter, column mask, constraint

# COMMAND ----------
def member(group):
    return f"(is_account_group_member('{group}') OR is_member('{group}'))"


PRIVILEGED = f"({member('ss_engineers')} OR {member('ss_scientists')})"
run(f"""
CREATE OR REPLACE VIEW {S}.v_case_public
COMMENT 'Cases for analysts: exact age and weight only for engineers and scientists, others see 10 year bands'
AS SELECT primaryid, caseid, quarter, fda_dt, sex,
          CASE WHEN {PRIVILEGED} THEN age_years ELSE floor(age_years / 10) * 10 END AS age_years,
          CASE WHEN {PRIVILEGED} THEN wt_kg END AS wt_kg,
          reporter_country, occp_cod, rept_cod, serious, died, hospitalised, life_threatening,
          n_drugs, n_suspect, suspect_ingredients, indications
   FROM {S}.gld_case""")
for t in GOLD:
    grant(f"GRANT SELECT ON TABLE {S}.{t}", "ss_analysts")

# A table cannot have both a CHECK constraint and a row filter or mask, so app_reviews keeps the filter and mask
# (the app limits the decision values) and the constraint guards the triage scores instead
run(f"ALTER TABLE {S}.app_reviews DROP CONSTRAINT IF EXISTS valid_decision")
properties = {r["key"] for r in spark.sql(f"SHOW TBLPROPERTIES {S}.prd_case_triage").collect()}
if "delta.constraints.valid_score" not in properties:
    run(f"ALTER TABLE {S}.prd_case_triage ADD CONSTRAINT valid_score CHECK (score BETWEEN 0 AND 1 AND alert IN (0, 1))")

run(f"""
CREATE OR REPLACE FUNCTION {S}.rf_own_reviews(reviewer STRING) RETURNS BOOLEAN
COMMENT 'Row filter: people see their own reviews; engineers, scientists and service principals (no @ in the name) see all'
RETURN {PRIVILEGED} OR reviewer = current_user() OR current_user() NOT LIKE '%@%'""")
run(f"""
CREATE OR REPLACE FUNCTION {S}.mask_reviewer(reviewer STRING) RETURNS STRING
COMMENT 'Column mask: only engineers and the reviewer see the reviewer name'
RETURN CASE WHEN {member('ss_engineers')} OR reviewer = current_user() OR current_user() NOT LIKE '%@%'
            THEN reviewer ELSE 'hidden' END""")
run(f"ALTER TABLE {S}.app_reviews SET ROW FILTER {S}.rf_own_reviews ON (reviewer)")
run(f"ALTER TABLE {S}.app_reviews ALTER COLUMN reviewer SET MASK {S}.mask_reviewer")
grant(f"GRANT SELECT, MODIFY ON TABLE {S}.app_reviews", "ss_analysts")
grant(f"GRANT EXECUTE ON FUNCTION {S}.rf_own_reviews", "ss_analysts")
grant(f"GRANT EXECUTE ON FUNCTION {S}.mask_reviewer", "ss_analysts")

# COMMAND ----------
# MAGIC %md ## Tags and comments (Genie and Catalog Explorer use them)

# COMMAND ----------
LAYERS = {"bronze": ["brz_demo", "brz_drug", "brz_reac", "brz_outc", "brz_rpsr", "brz_ther", "brz_indi", "brz_deleted"],
          "silver": ["slv_case", "slv_case_history", "slv_drug", "slv_reac", "slv_outc", "slv_indi", "slv_ther"],
          "gold": ["gld_case", "gld_drug_event", "gld_quarter_summary", "gld_signals", "gld_signal_label"],
          "ml": ["ftr_case", "prd_case_triage", "mon_feature_drift", "mon_drift_windows", "mon_run_log", "mon_baseline"],
          "reference": ["ref_drug_map", "ref_label_chunks"], "app": ["app_reviews"]}
for layer, tables in LAYERS.items():
    for t in tables:
        run(f"ALTER TABLE {S}.{t} SET TAGS ('layer' = '{layer}', 'domain' = 'pharmacovigilance', 'source' = 'FDA FAERS')")
run(f"ALTER TABLE {S}.ftr_case ALTER COLUMN age_years SET TAGS ('sensitivity' = 'quasi_identifier')")
run(f"ALTER TABLE {S}.ftr_case ALTER COLUMN wt_kg SET TAGS ('sensitivity' = 'quasi_identifier')")

COMMENTS = {
    "ingredient": "Active ingredient as reported in prod_ai, or mapped by the LLM from the free text drug name",
    "pt": "Adverse reaction as a MedDRA preferred term",
    "n11": "Distinct cases reporting this ingredient as suspect together with this reaction",
    "expected": "Cases expected if ingredient and reaction were independent",
    "ror025": "Lower 95 percent bound of the reporting odds ratio",
    "ic025": "Lower credibility bound of the BCPNN information component",
    "ebgm": "MGPS empirical Bayes geometric mean, a shrunk observed to expected ratio",
    "eb05": "Lower 5 percent bound of the EBGM posterior. 2 or more is the usual signal threshold",
    "is_signal": "True when PRR, ROR, IC and EBGM all flag the pair and there are at least 3 cases",
    "emerging": "Signal in the later half of the quarters but not in the earlier half",
    "onset_median_days": "Median days from therapy start to event, where both dates were reported",
}
for col, text in COMMENTS.items():
    run(f"ALTER TABLE {S}.gld_signals ALTER COLUMN {col} COMMENT '{text}'")

# COMMAND ----------
# MAGIC %md ## App service principal

# COMMAND ----------
try:
    app = w.apps.get("signalscope")
    sp = app.service_principal_client_id
    run(f"GRANT USE CATALOG ON CATALOG {CAT} TO `{sp}`")
    run(f"GRANT USE SCHEMA ON SCHEMA {S} TO `{sp}`")
    for t in ["v_signal_review", "gld_signals", "gld_signal_label", "gld_quarter_summary", "prd_case_triage",
              "v_case_triage_current", "mon_drift_windows"]:
        run(f"GRANT SELECT ON TABLE {S}.{t} TO `{sp}`")
    run(f"GRANT SELECT, MODIFY ON TABLE {S}.app_reviews TO `{sp}`")
    run(f"GRANT EXECUTE ON FUNCTION {S}.rf_own_reviews TO `{sp}`")
    run(f"GRANT EXECUTE ON FUNCTION {S}.mask_reviewer TO `{sp}`")
    print("app service principal", sp)
except Exception as e:
    print("app not deployed yet, rerun this notebook after deploying it:", str(e)[:120])

# COMMAND ----------
# MAGIC %md ## Delta: change data feed, restore drill, time travel, maintenance

# COMMAND ----------
me = spark.sql("SELECT current_user()").first()[0]
run(f"""INSERT INTO {S}.app_reviews VALUES
       ('governance-test', 'TEST', 'Test', 'monitor', 'inserted and removed by 08_govern', '{me}', current_timestamp())""")
run(f"DELETE FROM {S}.app_reviews WHERE review_id = 'governance-test'")
v = spark.sql(f"DESCRIBE HISTORY {S}.app_reviews").agg({"version": "max"}).first()[0]
display(spark.sql(f"SELECT _change_type, _commit_version, review_id, decision FROM table_changes('{S}.app_reviews', {max(v - 1, 0)}) WHERE review_id = 'governance-test'"))

DRILL = f"{S}.tmp_restore_drill"
spark.sql(f"DROP TABLE IF EXISTS {DRILL}")
run(f"CREATE TABLE {DRILL} DEEP CLONE {S}.gld_signals")
before = spark.table(DRILL).count()
cloned_version = spark.sql(f"DESCRIBE HISTORY {DRILL}").agg({"version": "max"}).first()[0]
run(f"DELETE FROM {DRILL} WHERE is_signal")
after_delete = spark.table(DRILL).count()
# Databricks compacts the table in the background just after the DELETE; wait so RESTORE does not collide with it
time.sleep(30)
for attempt in range(1, 4):
    try:
        spark.sql(f"RESTORE TABLE {DRILL} TO VERSION AS OF {cloned_version}")
        log.append(("ok", f"RESTORE TABLE {DRILL} TO VERSION AS OF {cloned_version}"))
        break
    except Exception as e:
        if attempt == 3:
            raise
        print("restore conflicted, retrying:", str(e).splitlines()[0][:200])
        time.sleep(60)
restored = spark.table(DRILL).count()
print(f"restore drill: {before} rows, {after_delete} after deleting signals, {restored} after RESTORE")
assert before == restored, "restore drill failed"
display(spark.sql(f"DESCRIBE HISTORY {S}.tmp_restore_drill").select("version", "operation", "operationMetrics"))
run(f"DROP TABLE {S}.tmp_restore_drill")

hist = spark.sql(f"DESCRIBE HISTORY {S}.gld_signals")
first_v = hist.agg({"version": "min"}).first()[0]
print("gld_signals versions:", hist.count(), "| signals at first version:",
      spark.sql(f"SELECT sum(int(is_signal)) FROM {S}.gld_signals VERSION AS OF {first_v}").first()[0],
      "| now:", spark.sql(f"SELECT sum(int(is_signal)) FROM {S}.gld_signals").first()[0])

for t in ("gld_signals", "gld_signal_label", "prd_case_triage", "ref_label_chunks"):
    run(f"OPTIMIZE {S}.{t}")
    run(f"ANALYZE TABLE {S}.{t} COMPUTE STATISTICS FOR ALL COLUMNS")

# COMMAND ----------
for status, stmt in log:
    print(f"{status:<7} {stmt}")
display(spark.sql(f"SHOW GRANTS ON SCHEMA {S}"))
failed = [s for s in log if s[0] == "FAILED"]
skipped = [s for s in log if s[0] == "skipped"]
print(f"{len(log) - len(failed) - len(skipped)} statements succeeded, {len(failed)} failed, {len(skipped)} skipped")
