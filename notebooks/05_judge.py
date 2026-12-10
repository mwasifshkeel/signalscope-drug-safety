# Databricks notebook source
# MAGIC %md
# MAGIC # 05 Is the signal already on the label?
# MAGIC A signal only matters if the label does not already warn about it. Each signal is checked in three steps:
# MAGIC
# MAGIC 1. **Exact text match** of the MedDRA term in the label chunks of that ingredient. British and US spellings
# MAGIC    are aligned first (MedDRA writes haemorrhage and oedema, US labels hemorrhage and edema).
# MAGIC 2. **Retrieval**: for the rest, Vector Search returns the four closest label chunks for that ingredient.
# MAGIC 3. **LLM judge**: a foundation model reads the chunks and answers LABELED, NOT_LABELED or UNCLEAR with a quote.
# MAGIC
# MAGIC Every retrieval and model call is an MLflow trace. The judge is calibrated on pairs that step 1 already proved
# MAGIC to be labeled: the share it also calls LABELED is its recall on known positives.
# MAGIC Unlabeled signals then get a short reviewer note written with `ai_query`.

# COMMAND ----------
# MAGIC %pip install -q databricks-ai-search
# MAGIC %restart_python

# COMMAND ----------
import logging
import re
import time

import mlflow
import pandas as pd
from databricks.ai_search.client import AISearchClient
from mlflow.deployments import get_deploy_client
from mlflow.entities import SpanType
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "signalscope")
dbutils.widgets.text("llm_endpoint", "databricks-meta-llama-3-3-70b-instruct")
dbutils.widgets.text("judge_limit", "300")
dbutils.widgets.text("judge_min_cases", "50")
dbutils.widgets.text("judge_per_drug", "5")
CAT = dbutils.widgets.get("catalog")
SCH = dbutils.widgets.get("schema")
LLM = dbutils.widgets.get("llm_endpoint")
LIMIT = int(dbutils.widgets.get("judge_limit"))
MIN_CASES = int(dbutils.widgets.get("judge_min_cases"))
PER_DRUG = int(dbutils.widgets.get("judge_per_drug"))
# MedDRA terms about how a product was used or whether it worked, which are not candidate adverse reactions
NOT_REACTIONS = ["Off label use", "Product use in unapproved indication", "Drug ineffective",
                 "Drug effective for unapproved indication", "Drug intolerance", "Condition aggravated",
                 "Therapeutic product effect incomplete", "Therapy non-responder", "Treatment failure",
                 "Therapy interrupted", "Therapy cessation", "Product use issue", "Product quality issue",
                 "Incorrect dose administered", "Inappropriate schedule of product administration",
                 "Product dose omission issue", "Wrong technique in product usage process", "No adverse event"]
T = lambda name: f"{CAT}.{SCH}.{name}"

logging.getLogger("mlflow.data").setLevel(logging.ERROR)
mlflow.set_experiment("/Shared/signalscope/label_judge")
index = AISearchClient(disable_notice=True).get_index("signalscope-vs", T("ref_label_chunks_idx"))
llm = get_deploy_client("databricks")

# COMMAND ----------
# MAGIC %md ## Step 1: exact match in Spark

# COMMAND ----------
spark.sql(f"""
CREATE OR REPLACE TEMP VIEW candidates AS
SELECT s.ingredient, s.pt, s.n11, s.eb05, s.emerging,
       s.ingredient IN (SELECT DISTINCT ingredient FROM {T('ref_label_chunks')}) AS has_label
FROM {T('gld_signals')} s WHERE s.is_signal
""")
spark.sql(f"""
CREATE OR REPLACE TEMP VIEW exact AS
SELECT ingredient, pt, section, set_id, evidence FROM (
  SELECT s.ingredient, s.pt, c.section, c.set_id,
         substring(c.chunk_text, greatest(instr(norm_text, norm_pt) - 150, 1), 400) AS evidence,
         row_number() OVER (PARTITION BY s.ingredient, s.pt ORDER BY c.section) AS rn
  FROM (SELECT *, regexp_replace(lower(pt), 'ae|oe', 'e') AS norm_pt FROM candidates WHERE has_label) s
  JOIN (SELECT *, regexp_replace(lower(chunk_text), 'ae|oe', 'e') AS norm_text FROM {T('ref_label_chunks')}) c
    ON c.ingredient = s.ingredient AND instr(c.norm_text, s.norm_pt) > 0)
WHERE rn = 1
""")
counts = spark.sql("""SELECT count(*) AS signals, sum(int(has_label)) AS with_label,
                      (SELECT count(*) FROM exact) AS exact_matches FROM candidates""").first().asDict()
print(counts)

# COMMAND ----------
# MAGIC %md ## Steps 2 and 3: retrieval and LLM judge, traced

# COMMAND ----------
PROMPT = """You are a drug safety reviewer. Decide whether the adverse reaction below is already described in the
excerpts of the official US drug label. Count it as described if the label names the same condition, a medical
synonym, or a broader term that clearly covers it. Answer in exactly two lines:
STATUS: LABELED or NOT_LABELED or UNCLEAR
EVIDENCE: a short quote from the excerpts, or none

Drug: {ingredient}
Adverse reaction (MedDRA preferred term): {pt}

Label excerpts:
{context}"""


@mlflow.trace(span_type=SpanType.RETRIEVER)
def retrieve(ingredient, pt, k=4):
    res = index.similarity_search(query_text=pt, columns=["chunk_id", "section", "set_id", "chunk_text"],
                                  filters={"ingredient": ingredient}, num_results=k)
    return [dict(zip(["chunk_id", "section", "set_id", "chunk_text", "score"], row))
            for row in res.get("result", {}).get("data_array", [])]


@mlflow.trace(span_type=SpanType.LLM)
def ask(prompt):
    out = llm.predict(endpoint=LLM, inputs={"messages": [{"role": "user", "content": prompt}],
                                            "max_tokens": 200, "temperature": 0.0})
    return out["choices"][0]["message"]["content"]


@mlflow.trace(span_type=SpanType.CHAIN, name="judge_signal")
def judge(ingredient, pt):
    chunks = retrieve(ingredient, pt)
    if not chunks:
        return {"label_status": "UNCLEAR", "evidence": None, "section": None, "set_id": None}
    context = "\n---\n".join(f"[{c['section']}] {c['chunk_text']}" for c in chunks)
    answer = ask(PROMPT.format(ingredient=ingredient, pt=pt, context=context))
    status = re.search(r"STATUS:\s*(LABELED|NOT_LABELED|UNCLEAR)", answer.upper())
    evidence = re.search(r"EVIDENCE:\s*(.+)", answer, re.S)
    return {"label_status": status.group(1) if status else "UNCLEAR",
            "evidence": evidence.group(1).strip()[:500] if evidence else None,
            "section": chunks[0]["section"], "set_id": chunks[0]["set_id"]}


# The judge budget goes to unmatched signals with enough cases to review, a few per drug so that one
# reporting cluster does not take all of it, strongest first
skip = ", ".join(f"'{t}'" for t in NOT_REACTIONS)
todo = spark.sql(f"""
SELECT ingredient, pt FROM (
  SELECT c.ingredient, c.pt, c.eb05,
         row_number() OVER (PARTITION BY c.ingredient ORDER BY c.eb05 DESC, c.pt) AS rank_in_drug
  FROM candidates c LEFT ANTI JOIN exact e USING (ingredient, pt)
  WHERE c.has_label AND c.n11 >= {MIN_CASES} AND c.pt NOT IN ({skip}))
WHERE rank_in_drug <= {PER_DRUG} ORDER BY eb05 DESC LIMIT {LIMIT}""").toPandas()
calib = spark.sql("SELECT ingredient, pt FROM exact ORDER BY rand(7) LIMIT 40").toPandas()

with mlflow.start_run(run_name="label_judge") as run:
    mlflow.log_params({"llm_endpoint": LLM, "judge_limit": LIMIT, "judge_min_cases": MIN_CASES,
                       "judge_per_drug": PER_DRUG, "retrieval_k": 4,
                       "vector_index": T("ref_label_chunks_idx")})
    mlflow.log_text(PROMPT, "prompt.txt")
    mlflow.log_input(mlflow.data.load_delta(table_name=T("gld_signals"), name="gld_signals"), context="signals")
    mlflow.log_input(mlflow.data.load_delta(table_name=T("ref_label_chunks"), name="ref_label_chunks"), context="labels")

    rows, t0 = [], time.time()
    for r in todo.itertuples():
        try:
            rows.append({"ingredient": r.ingredient, "pt": r.pt, **judge(r.ingredient, r.pt)})
        except Exception as e:
            print("judge failed", r.ingredient, r.pt, str(e)[:200])
            rows.append({"ingredient": r.ingredient, "pt": r.pt, "label_status": "UNCLEAR",
                         "evidence": None, "section": None, "set_id": None})
        time.sleep(0.2)
    calls = len(rows)

    hits = []
    for r in calib.itertuples():
        try:
            hits.append(judge(r.ingredient, r.pt)["label_status"] == "LABELED")
        except Exception:
            pass
    judged = pd.DataFrame(rows, columns=["ingredient", "pt", "label_status", "evidence", "section", "set_id"])
    status_counts = judged.label_status.value_counts().to_dict()
    mlflow.log_metrics({"signals": counts["signals"], "signals_with_label": counts["with_label"] or 0,
                        "exact_matches": counts["exact_matches"], "llm_judged": calls,
                        **{f"llm_{k.lower()}": v for k, v in status_counts.items()},
                        "judge_recall_on_exact": sum(hits) / len(hits) if hits else 0.0,
                        "calibration_pairs": len(hits),
                        "seconds_per_judgement": (time.time() - t0) / max(calls + len(hits), 1)})
    mlflow.log_table(judged, "llm_judgements.json")
    RUN_ID = run.info.run_id

print(status_counts, "calibration recall", sum(hits), "/", len(hits))

# COMMAND ----------
# MAGIC %md ## Write gld_signal_label and the review view

# COMMAND ----------
spark.createDataFrame(judged.astype(object).where(judged.notna(), None),
                      "ingredient string, pt string, label_status string, evidence string, section string, set_id string"
                      ).createOrReplaceTempView("llm_judged")
spark.sql(f"""
CREATE OR REPLACE TABLE {T('gld_signal_label')}
CLUSTER BY (ingredient)
COMMENT 'Gold: label status of every signal. LABELED_EXACT by text match, LABELED or NOT_LABELED or UNCLEAR by the LLM judge, NO_LABEL when no openFDA label was fetched, NOT_JUDGED when outside the judge selection'
TBLPROPERTIES (delta.enableChangeDataFeed = true)
AS
SELECT c.ingredient, c.pt,
       CASE WHEN e.pt IS NOT NULL THEN 'LABELED_EXACT'
            WHEN j.pt IS NOT NULL THEN j.label_status
            WHEN NOT c.has_label THEN 'NO_LABEL'
            ELSE 'NOT_JUDGED' END AS label_status,
       coalesce(e.evidence, j.evidence) AS evidence,
       coalesce(e.section, j.section) AS section,
       coalesce(e.set_id, j.set_id) AS set_id,
       CASE WHEN e.pt IS NOT NULL THEN 'text_match' WHEN j.pt IS NOT NULL THEN 'llm_judge' END AS method,
       '{LLM}' AS model, '{RUN_ID}' AS run_id, current_timestamp() AS judged_at,
       CAST(NULL AS STRING) AS ai_note
FROM candidates c
LEFT JOIN exact e USING (ingredient, pt)
LEFT JOIN llm_judged j USING (ingredient, pt)
""")

# The limit sits in the inner query, so the model is only called for the rows that are kept
spark.sql(f"""
MERGE INTO {T('gld_signal_label')} t
USING (
  SELECT ingredient, pt,
         ai_query('{LLM}', concat(
           'Write two plain sentences for a drug safety reviewer. Drug: ', ingredient,
           '. Reaction: ', pt, '. Cases: ', n11, '. Expected by chance: ', round(expected, 1),
           '. EB05: ', round(eb05, 2), '. Median days from therapy start: ', coalesce(cast(onset_median_days AS STRING), 'unknown'),
           '. The reaction was not found on the current US label. Say what should be checked next. No preamble.'),
           failOnError => false).result AS note
  FROM (SELECT l.ingredient, l.pt, s.n11, s.expected, s.eb05, s.onset_median_days
        FROM {T('gld_signal_label')} l JOIN {T('gld_signals')} s USING (ingredient, pt)
        WHERE l.label_status = 'NOT_LABELED'
        ORDER BY s.eb05 DESC LIMIT 25)) n
ON t.ingredient = n.ingredient AND t.pt = n.pt
WHEN MATCHED THEN UPDATE SET t.ai_note = n.note
""")

spark.sql(f"""
CREATE OR REPLACE VIEW {T('v_signal_review')}
COMMENT 'Signals with statistics, label status and the latest reviewer decision. Used by the app, the dashboard and Genie.'
AS
SELECT s.ingredient, s.pt, s.n11 AS cases, round(s.expected, 2) AS expected_cases, round(s.ror, 2) AS ror,
       round(s.ror025, 2) AS ror_lower95, round(s.ic025, 2) AS ic025, round(s.ebgm, 2) AS ebgm, round(s.eb05, 2) AS eb05,
       s.onset_median_days, s.emerging, l.label_status, l.evidence, l.section, l.ai_note,
       r.decision AS review_decision, r.reviewer, r.reviewed_at
FROM {T('gld_signals')} s
JOIN {T('gld_signal_label')} l USING (ingredient, pt)
LEFT JOIN (SELECT * FROM {T('app_reviews')}
           QUALIFY row_number() OVER (PARTITION BY ingredient, pt ORDER BY reviewed_at DESC) = 1) r USING (ingredient, pt)
WHERE s.is_signal
""")
display(spark.sql(f"SELECT label_status, count(*) n FROM {T('gld_signal_label')} GROUP BY 1 ORDER BY n DESC"))
display(spark.sql(f"SELECT * FROM {T('v_signal_review')} WHERE label_status = 'NOT_LABELED' ORDER BY eb05 DESC LIMIT 25"))
