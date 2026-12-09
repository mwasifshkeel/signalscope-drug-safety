# Databricks notebook source
# MAGIC %md
# MAGIC # 03 Enrich: drug name mapping, label text, vector index
# MAGIC 1. Reports where FAERS left `prod_ai` empty only carry the free text drug name. The most frequent of these
# MAGIC    are mapped to an active ingredient with the `ai_query` AI Function. Results are cached in `ref_drug_map`,
# MAGIC    so a rerun only sends new names to the model.
# MAGIC 2. Official US labels for the most reported ingredients are fetched from the openFDA label API and
# MAGIC    stored as text chunks in `ref_label_chunks` (one row per chunk of a label section).
# MAGIC 3. A Vector Search delta sync index over the chunks is created or synced. `05_judge` uses it.

# COMMAND ----------
# MAGIC %pip install -q databricks-vectorsearch
# MAGIC %restart_python

# COMMAND ----------
import json
import os
import time
import urllib.parse

import requests
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "signalscope")
dbutils.widgets.text("llm_endpoint", "databricks-meta-llama-3-3-70b-instruct")
dbutils.widgets.text("embedding_endpoint", "databricks-gte-large-en")
dbutils.widgets.text("map_limit", "300")
dbutils.widgets.text("label_limit", "400")

CAT = dbutils.widgets.get("catalog")
SCH = dbutils.widgets.get("schema")
LLM = dbutils.widgets.get("llm_endpoint")
EMB = dbutils.widgets.get("embedding_endpoint")
MAP_LIMIT = int(dbutils.widgets.get("map_limit"))
LABEL_LIMIT = int(dbutils.widgets.get("label_limit"))
T = lambda name: f"{CAT}.{SCH}.{name}"
LABEL_FILE = f"/Volumes/{CAT}/{SCH}/landing/labels/labels.jsonl"
VS_ENDPOINT = "signalscope-vs"
VS_INDEX = T("ref_label_chunks_idx")

# COMMAND ----------
# MAGIC %md ## 1. Map free text drug names to ingredients with ai_query

# COMMAND ----------
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {T('ref_drug_map')} (
  raw_name STRING, ingredient STRING, n_cases BIGINT, known_ingredient BOOLEAN, model STRING, mapped_at TIMESTAMP)
COMMENT 'Free text FAERS drug names mapped to an active ingredient by an LLM (ai_query). UNKNOWN when not a drug.'
""")

todo = (spark.table(T("gld_drug_event")).where("NOT from_prod_ai")
        .groupBy(F.col("ingredient_raw").alias("raw_name")).agg(F.countDistinct("primaryid").alias("n_cases"))
        .where("n_cases >= 20")
        .join(spark.table(T("ref_drug_map")).select("raw_name"), "raw_name", "left_anti")
        .orderBy(F.desc("n_cases")).limit(MAP_LIMIT))
todo.createOrReplaceTempView("todo_names")
print("names to map this run:", todo.count())

PROMPT = ("You normalise drug names from FDA adverse event reports. Reply with only the active ingredient name(s) "
          "in upper case using the US adopted name and salt if stated, separated by a backslash when there are "
          "several. Reply UNKNOWN if it is not a medicinal product or cannot be identified. Reported name: ")

spark.sql(f"""
INSERT INTO {T('ref_drug_map')}
SELECT raw_name,
       upper(trim(regexp_replace(r.result, '[\\r\\n\\.]+', ''))) AS ingredient,
       n_cases,
       NULL AS known_ingredient,
       '{LLM}' AS model,
       current_timestamp() AS mapped_at
FROM (SELECT raw_name, n_cases,
             ai_query('{LLM}', concat('{PROMPT}', raw_name), failOnError => false) AS r
      FROM todo_names)
WHERE r.result IS NOT NULL
""")

spark.sql(f"""
MERGE INTO {T('ref_drug_map')} m
USING (SELECT DISTINCT prod_ai FROM {T('slv_drug')} WHERE prod_ai IS NOT NULL) k
ON m.ingredient = k.prod_ai
WHEN MATCHED THEN UPDATE SET known_ingredient = true
""")
spark.sql(f"UPDATE {T('ref_drug_map')} SET known_ingredient = false WHERE known_ingredient IS NULL")

stats = spark.sql(f"""
SELECT count(*) AS names, sum(n_cases) AS cases_covered,
       round(avg(CASE WHEN ingredient = 'UNKNOWN' THEN 1 ELSE 0 END) * 100, 1) AS unknown_pct,
       round(avg(CASE WHEN known_ingredient THEN 1 ELSE 0 END) * 100, 1) AS matches_known_ingredient_pct
FROM {T('ref_drug_map')}""")
display(stats)
display(spark.table(T("ref_drug_map")).orderBy(F.desc("n_cases")).limit(25))

# COMMAND ----------
# MAGIC %md ## 2. Fetch label text from openFDA for the most reported ingredients

# COMMAND ----------
spark.sql(f"""
CREATE OR REPLACE VIEW {T('v_drug_event')}
COMMENT 'gld_drug_event with the LLM ingredient mapping applied: ingredient is the analysis key for signals'
AS SELECT e.primaryid, e.quarter, e.pt, e.onset_days, e.ingredient_raw,
          CASE WHEN e.from_prod_ai THEN e.ingredient_raw
               WHEN m.ingredient IS NOT NULL AND m.ingredient <> 'UNKNOWN' THEN m.ingredient
               ELSE e.ingredient_raw END AS ingredient,
          e.from_prod_ai, m.ingredient IS NOT NULL AS llm_mapped
   FROM {T('gld_drug_event')} e
   LEFT JOIN {T('ref_drug_map')} m ON NOT e.from_prod_ai AND e.ingredient_raw = m.raw_name
""")

top = [r["ingredient"] for r in spark.sql(f"""
    SELECT ingredient, count(DISTINCT primaryid) AS n FROM {T('v_drug_event')}
    WHERE instr(ingredient, chr(92)) = 0 GROUP BY ingredient ORDER BY n DESC LIMIT {LABEL_LIMIT}""").collect()]

os.makedirs(os.path.dirname(LABEL_FILE), exist_ok=True)
have = set()
if os.path.exists(LABEL_FILE):
    with open(LABEL_FILE) as f:
        have = {json.loads(line)["ingredient"] for line in f}

try:
    API_KEY = dbutils.secrets.get("signalscope", "openfda_key")
except Exception:
    API_KEY = None
print("openFDA key from secret scope:", bool(API_KEY))

SECTIONS = ["boxed_warning", "warnings_and_cautions", "warnings", "precautions", "adverse_reactions",
            "contraindications", "drug_interactions", "overdosage"]


def fetch_label(ingredient):
    for field in ("openfda.substance_name", "openfda.generic_name"):
        params = {"search": f'{field}:"{ingredient}"', "limit": 10}
        if API_KEY:
            params["api_key"] = API_KEY
        r = requests.get("https://api.fda.gov/drug/label.json?" + urllib.parse.urlencode(params), timeout=60)
        if r.status_code == 404:
            continue
        r.raise_for_status()
        best = max(r.json()["results"], key=lambda x: sum(len(" ".join(x.get(s, []))) for s in SECTIONS))
        return {"ingredient": ingredient, "set_id": best.get("set_id"), "effective_time": best.get("effective_time"),
                "brand": (best.get("openfda", {}).get("brand_name") or [None])[0],
                "sections": {s: " ".join(best[s]) for s in SECTIONS if s in best}}
    return {"ingredient": ingredient, "set_id": None, "sections": {}}


new = [i for i in top if i not in have]
print(f"{len(top)} ingredients wanted, {len(have)} already fetched, {len(new)} to fetch")
fetched = 0
with open(LABEL_FILE, "a") as f:
    for ing in new:
        try:
            f.write(json.dumps(fetch_label(ing)) + "\n")
            fetched += 1
        except requests.RequestException as e:
            print("stopped at", ing, e)
            break
        time.sleep(0.3)
print("fetched", fetched)

# COMMAND ----------
# MAGIC %md ## 3. Chunk label sections into a Delta table with change data feed

# COMMAND ----------
labels = spark.read.json(LABEL_FILE).where("set_id IS NOT NULL").dropDuplicates(["ingredient"])
sections = labels.select("ingredient", "set_id", "effective_time", "brand",
                         F.explode(F.map_filter(F.from_json(F.to_json("sections"), "map<string,string>"),
                                                lambda k, v: v.isNotNull())).alias("section", "text"))

CHUNK, STEP = 1500, 1200
chunks = (sections
          .withColumn("starts", F.sequence(F.lit(0), F.greatest(F.length("text") - 1, F.lit(0)), F.lit(STEP)))
          .withColumn("start", F.explode("starts"))
          .withColumn("chunk_text", F.substring("text", F.col("start") + 1, CHUNK))
          .withColumn("chunk_id", F.concat_ws(":", "set_id", "section", F.col("start").cast("string")))
          .select("chunk_id", "ingredient", "set_id", "brand", "effective_time", "section", "start", "chunk_text"))

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {T('ref_label_chunks')} (
  chunk_id STRING NOT NULL, ingredient STRING, set_id STRING, brand STRING, effective_time STRING,
  section STRING, start INT, chunk_text STRING,
  CONSTRAINT ref_label_chunks_pk PRIMARY KEY (chunk_id))
CLUSTER BY (ingredient)
COMMENT 'openFDA label sections split into overlapping 1500 character chunks, source of the vector index'
TBLPROPERTIES (delta.enableChangeDataFeed = true)
""")
chunks.createOrReplaceTempView("new_chunks")
spark.sql(f"""
MERGE INTO {T('ref_label_chunks')} t USING new_chunks s ON t.chunk_id = s.chunk_id
WHEN NOT MATCHED THEN INSERT *
""")
display(spark.sql(f"""SELECT count(DISTINCT ingredient) AS ingredients, count(*) AS chunks,
                      round(avg(length(chunk_text))) AS avg_chars FROM {T('ref_label_chunks')}"""))

# COMMAND ----------
# MAGIC %md ## 4. Vector Search endpoint and delta sync index (Databricks managed embeddings)

# COMMAND ----------
from databricks.vector_search.client import VectorSearchClient

vsc = VectorSearchClient(disable_notice=True)
endpoints = [e["name"] for e in vsc.list_endpoints().get("endpoints", [])]
if VS_ENDPOINT not in endpoints:
    vsc.create_endpoint_and_wait(name=VS_ENDPOINT, endpoint_type="STANDARD")
print("endpoint ready:", VS_ENDPOINT)

try:
    index = vsc.get_index(VS_ENDPOINT, VS_INDEX)
    index.sync()
    print("sync started for", VS_INDEX)
except Exception:
    index = vsc.create_delta_sync_index(
        endpoint_name=VS_ENDPOINT, index_name=VS_INDEX, source_table_name=T("ref_label_chunks"),
        pipeline_type="TRIGGERED", primary_key="chunk_id", embedding_source_column="chunk_text",
        embedding_model_endpoint_name=EMB, columns_to_sync=["chunk_id", "ingredient", "section", "set_id", "chunk_text"])
    print("index created:", VS_INDEX)

for _ in range(120):
    status = index.describe().get("status", {})
    if status.get("detailed_state") in ("ONLINE", "ONLINE_NO_PENDING_UPDATE"):
        break
    time.sleep(30)
print(json.dumps({k: status.get(k) for k in ("detailed_state", "indexed_row_count", "ready")}, indent=1))

hits = index.similarity_search(query_text="rhabdomyolysis muscle breakdown", columns=["ingredient", "section", "chunk_text"],
                               filters={"ingredient": top[0]}, num_results=3)
for row in hits.get("result", {}).get("data_array", []):
    print(row[0], row[1], row[2][:160].replace("\n", " "), "...")
