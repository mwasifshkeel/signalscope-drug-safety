# Databricks notebook source
# MAGIC %md
# MAGIC # 09 Evidence export
# MAGIC Writes everything the report needs into `/Volumes/<catalog>/<schema>/evidence/run_<timestamp>/` as CSV, JSON and
# MAGIC one Markdown summary: table sizes and history, pipeline expectations from the event log, Unity Catalog lineage,
# MAGIC MLflow runs and registry, the serving endpoint, grants, job runs, and the Genie space.
# MAGIC Download the newest folder with `databricks fs cp -r`.
# MAGIC A section that fails (a system table that is not enabled, for example) is recorded and skipped.

# COMMAND ----------
import json
import os
from datetime import datetime, timezone

import mlflow
import pandas as pd
from databricks.sdk import WorkspaceClient
from mlflow import MlflowClient

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "signalscope")
CAT = dbutils.widgets.get("catalog")
SCH = dbutils.widgets.get("schema")
S = f"{CAT}.{SCH}"
w = WorkspaceClient()
mlflow.set_registry_uri("databricks-uc")
client = MlflowClient()

OUT = f"/Volumes/{CAT}/{SCH}/evidence/run_{datetime.now(timezone.utc):%Y%m%d_%H%M%S}"
os.makedirs(OUT, exist_ok=True)
summary, problems = [], []


def save(name, df, note=None):
    df = df if isinstance(df, pd.DataFrame) else df.toPandas()
    df.to_csv(f"{OUT}/{name}.csv", index=False)
    summary.append((name, len(df), note or ""))
    print(f"{name}: {len(df)} rows")


def section(name):
    def wrap(fn):
        try:
            fn()
        except Exception as e:
            problems.append((name, str(e).splitlines()[0][:300]))
            print(f"SKIPPED {name}: {str(e).splitlines()[0][:200]}")
    return wrap


# The vector index (FOREIGN) and internal tables cannot be queried; views have no history or file details
KINDS = {r.table_name: r.table_type for r in spark.sql(f"""
    SELECT table_name, table_type FROM {CAT}.information_schema.tables
    WHERE table_schema = '{SCH}' AND table_type <> 'FOREIGN'
      AND NOT startswith(table_name, '__') AND NOT startswith(table_name, 'event_log_')""").collect()}

# COMMAND ----------
@section("tables")
def _():
    rows = []
    for t, kind in sorted(KINDS.items()):
        c = spark.sql(f"DESCRIBE EXTENDED {S}.{t}").where("col_name = 'Comment'").select("data_type").first()
        row = {"table": t, "type": kind, "rows": spark.table(f"{S}.{t}").count(), "comment": c[0] if c else ""}
        if kind in ("MANAGED", "STREAMING_TABLE"):
            d = spark.sql(f"DESCRIBE DETAIL {S}.{t}").first().asDict()
            h = spark.sql(f"DESCRIBE HISTORY {S}.{t}")
            row.update({"files": d["numFiles"], "size_mb": round(d["sizeInBytes"] / 1e6, 2),
                        "clustering": ",".join(d["clusteringColumns"] or []), "versions": h.count(),
                        "last_operation": h.first()["operation"]})
        rows.append(row)
    save("tables", pd.DataFrame(rows))


@section("columns")
def _():
    save("columns", spark.sql(f"""SELECT table_name, column_name, data_type, comment
                               FROM {CAT}.information_schema.columns WHERE table_schema = '{SCH}'
                               ORDER BY table_name, ordinal_position"""))


@section("tags")
def _():
    save("tags", spark.sql(f"""SELECT table_name, tag_name, tag_value FROM {CAT}.information_schema.table_tags
                           WHERE schema_name = '{SCH}' ORDER BY 1, 2"""))
    save("column_tags", spark.sql(f"""SELECT table_name, column_name, tag_name, tag_value
                                   FROM {CAT}.information_schema.column_tags WHERE schema_name = '{SCH}'"""))


@section("table_history")
def _():
    frames = []
    for t in ("gld_signals", "gld_signal_label", "app_reviews", "ftr_case", "prd_case_triage", "slv_case"):
        frames.append(spark.sql(f"DESCRIBE HISTORY {S}.{t}").selectExpr(f"'{t}' AS table", "version", "timestamp", "operation",
                                                                       "cast(operationMetrics AS string) AS metrics").toPandas())
    save("table_history", pd.concat(frames))


# COMMAND ----------
# MAGIC %md ## Pipeline: event log, expectations, update times

# COMMAND ----------
@section("pipeline")
def _():
    p = next(x for x in w.pipelines.list_pipelines() if x.name and x.name.startswith("signalscope"))
    ev = f"event_log('{p.pipeline_id}')"
    save("pipeline_updates", spark.sql(f"""
        SELECT origin.update_id, min(timestamp) AS started, max(timestamp) AS ended,
               max(CASE WHEN event_type = 'update_progress' THEN details:update_progress.state END) AS last_state
        FROM {ev} WHERE event_type = 'update_progress' GROUP BY origin.update_id ORDER BY started"""))
    save("pipeline_expectations", spark.sql(f"""
        SELECT dataset, name AS expectation, sum(passed_records) AS passed, sum(failed_records) AS failed,
               round(sum(failed_records) * 100.0 / nullif(sum(passed_records) + sum(failed_records), 0), 4) AS failed_pct
        FROM (SELECT origin.flow_name AS dataset, e.name, e.dataset AS ds, e.passed_records, e.failed_records
              FROM (SELECT origin, explode(from_json(details:flow_progress.data_quality.expectations,
                    'array<struct<name:string,dataset:string,passed_records:bigint,failed_records:bigint>>')) AS e
                    FROM {ev} WHERE event_type = 'flow_progress' AND details:flow_progress.data_quality IS NOT NULL))
        GROUP BY dataset, name ORDER BY failed DESC, dataset"""))
    save("pipeline_flow_metrics", spark.sql(f"""
        SELECT origin.flow_name AS flow, sum(details:flow_progress.metrics.num_output_rows::bigint) AS output_rows,
               sum(details:flow_progress.metrics.backlog_bytes::bigint) AS backlog_bytes
        FROM {ev} WHERE event_type = 'flow_progress' AND details:flow_progress.status = 'COMPLETED' GROUP BY 1 ORDER BY 2 DESC"""))
    save("pipeline_graph", pd.DataFrame([{"pipeline": p.name, "id": p.pipeline_id, "state": str(p.state)}]))


# COMMAND ----------
# MAGIC %md ## Lineage from Unity Catalog system tables

# COMMAND ----------
@section("lineage")
def _():
    save("lineage_tables", spark.sql(f"""
        SELECT source_table_full_name AS source, target_table_full_name AS target,
               entity_type AS written_by, count(*) AS events, max(event_time) AS last_seen
        FROM system.access.table_lineage
        WHERE (target_table_catalog = '{CAT}' AND target_table_schema = '{SCH}')
           OR (source_table_catalog = '{CAT}' AND source_table_schema = '{SCH}')
        GROUP BY 1, 2, 3 ORDER BY target, source"""), "table to table lineage, including models and jobs as writers")
    save("lineage_columns", spark.sql(f"""
        SELECT source_table_full_name AS source, source_column_name AS source_column,
               target_table_full_name AS target, target_column_name AS target_column, max(event_time) AS last_seen
        FROM system.access.column_lineage
        WHERE target_table_catalog = '{CAT}' AND target_table_schema = '{SCH}'
          AND source_table_full_name IS NOT NULL AND target_table_full_name IS NOT NULL
        GROUP BY ALL ORDER BY target, target_column"""))


@section("lineage_api")
def _():
    rows = []
    for t in ("gld_signal_label", "gld_signals", "gld_case", "ftr_case", "prd_case_triage", "v_signal_review"):
        r = w.api_client.do("GET", "/api/2.0/lineage-tracking/table-lineage",
                            query={"table_name": f"{S}.{t}", "include_entity_lineage": True})
        for d in r.get("upstreams", []):
            ti = d.get("tableInfo") or {}
            rows.append({"table": t, "direction": "upstream", "other": f"{ti.get('catalog_name')}.{ti.get('schema_name')}.{ti.get('name')}"})
        for d in r.get("downstreams", []):
            ti = d.get("tableInfo") or {}
            rows.append({"table": t, "direction": "downstream", "other": f"{ti.get('catalog_name')}.{ti.get('schema_name')}.{ti.get('name')}"
                         if ti else str([k for k in d if k != 'tableInfo'])})
    save("lineage_api", pd.DataFrame(rows), "direct upstream and downstream objects per table, from the lineage REST API")


# COMMAND ----------
# MAGIC %md ## MLflow experiments and the model registry

# COMMAND ----------
@section("mlflow_runs")
def _():
    frames = []
    for exp in ("signals", "label_judge", "triage"):
        runs = mlflow.search_runs(experiment_names=[f"/Shared/signalscope/{exp}"], max_results=500)
        runs.insert(0, "experiment", exp)
        frames.append(runs.loc[:, ~runs.columns.str.startswith("tags.mlflow.log-model")])
    allruns = pd.concat(frames, ignore_index=True)
    save("mlflow_runs", allruns.astype({c: str for c in allruns.columns if allruns[c].dtype == object}))


@section("mlflow_traces")
def _():
    frames = []
    for exp in ("label_judge",):
        e = mlflow.get_experiment_by_name(f"/Shared/signalscope/{exp}")
        tr = mlflow.search_traces(locations=[e.experiment_id], max_results=300)
        wanted = ("trace_id", "request_id", "timestamp_ms", "request_time", "execution_time_ms", "execution_duration",
                  "status", "state")
        frames.append(tr[[c for c in wanted if c in tr.columns]])
    save("mlflow_traces", pd.concat(frames), "one row per judged signal, each with retrieval and LLM spans")


@section("model_registry")
def _():
    rows = []
    for name in (f"{S}.triage_model", f"{S}.triage_model_fe"):
        for found in client.search_model_versions(f"name = '{name}'"):
            v = client.get_model_version(name, found.version)  # search results leave out aliases and tags
            rows.append({"model": name, "version": v.version, "aliases": ",".join(v.aliases), "run_id": v.run_id,
                         "created": datetime.fromtimestamp(v.creation_timestamp / 1000), **{f"tag_{k}": t for k, t in v.tags.items()}})
    save("model_registry", pd.DataFrame(rows))


@section("endpoint")
def _():
    ep = w.serving_endpoints.get("signalscope-triage")
    cfg = ep.config.served_entities[0]
    save("serving_endpoint", pd.DataFrame([{"name": ep.name, "ready": ep.state.ready.value, "model": cfg.entity_name,
                                            "version": cfg.entity_version, "workload": cfg.workload_size,
                                            "scale_to_zero": cfg.scale_to_zero_enabled}]))
    if "signalscope-triage_request_response" in KINDS:
        save("serving_logs", spark.sql(f"SELECT * FROM {S}.`signalscope-triage_request_response` LIMIT 1000"))


# COMMAND ----------
# MAGIC %md ## Governance, jobs, quality, Genie

# COMMAND ----------
@section("grants")
def _():
    frames = [spark.sql(f"SHOW GRANTS ON SCHEMA {S}").toPandas().assign(object=S)]
    for t in ("app_reviews", "gld_signals", "v_case_public", "v_signal_review"):
        frames.append(spark.sql(f"SHOW GRANTS ON TABLE {S}.{t}").toPandas().assign(object=t))
    save("grants", pd.concat(frames))
    save("row_filters_masks", spark.sql(f"""SELECT table_name, filter_name AS function, 'row_filter' AS kind
                                        FROM {CAT}.information_schema.row_filters WHERE table_schema = '{SCH}'
                                        UNION ALL SELECT table_name, mask_name, concat('column_mask:', column_name)
                                        FROM {CAT}.information_schema.column_masks WHERE table_schema = '{SCH}'"""))


@section("view_masking_demo")
def _():
    save("view_masking_demo", spark.sql(f"""SELECT current_user() AS me, is_account_group_member('ss_analysts') AS analyst,
                                          age_years, wt_kg FROM {S}.v_case_public LIMIT 5"""))


@section("jobs")
def _():
    rows = []
    for j in w.jobs.list(name="signalscope_job"):
        for r in w.jobs.list_runs(job_id=j.job_id, limit=25, expand_tasks=True):
            for t in r.tasks or []:
                rows.append({"run_id": r.run_id, "task": t.task_key, "result": str(t.state.result_state) if t.state else None,
                             "start": datetime.fromtimestamp(t.start_time / 1000) if t.start_time else None,
                             "seconds": (t.execution_duration or 0) / 1000, "trigger": str(r.trigger)})
    save("job_runs", pd.DataFrame(rows))


@section("data_quality_monitor")
def _():
    m = w.quality_monitors.get(f"{S}.prd_case_triage")
    save("monitor", pd.DataFrame([{"table": m.table_name, "status": str(m.status), "profile_table": m.profile_metrics_table_name,
                                   "drift_table": m.drift_metrics_table_name, "dashboard": m.dashboard_id}]))
    save("monitor_profile", spark.sql(f"SELECT * FROM {m.profile_metrics_table_name} WHERE column_name = ':table' LIMIT 100"))


@section("genie")
def _():
    spaces = w.api_client.do("GET", "/api/2.0/genie/spaces").get("spaces", [])
    save("genie_spaces", pd.DataFrame([{"id": s.get("space_id"), "title": s.get("title")} for s in spaces]))


@section("signal_results")
def _():
    save("signals_top", spark.sql(f"SELECT * FROM {S}.v_signal_review ORDER BY eb05 DESC LIMIT 100"))
    save("label_status", spark.sql(f"SELECT label_status, method, count(*) n FROM {S}.gld_signal_label GROUP BY ALL ORDER BY n DESC"))
    save("quarter_summary", spark.table(f"{S}.gld_quarter_summary").orderBy("quarter"))
    save("drug_map_sample", spark.table(f"{S}.ref_drug_map").orderBy("n_cases", ascending=False).limit(60))
    save("drift", spark.table(f"{S}.mon_feature_drift"))
    save("triage_by_quarter", spark.sql(f"""SELECT quarter, count(*) cases, sum(alert) alerts,
        round(sum(alert * label) / sum(alert) * 100, 1) precision_pct, round(sum(alert * label) / sum(label) * 100, 1) recall_pct
        FROM {S}.v_case_triage_current GROUP BY quarter ORDER BY quarter"""))
    save("drift_windows", spark.table(f"{S}.mon_drift_windows").orderBy("window_start", "feature"))
    save("monitor_runs", spark.table(f"{S}.mon_run_log").drop("score_histogram").orderBy("run_at"))
    save("app_reviews", spark.table(f"{S}.app_reviews"))

# COMMAND ----------
md = [f"# SignalScope evidence {datetime.now(timezone.utc):%Y-%m-%d %H:%M} UTC", "", f"Catalog and schema: `{S}`", "",
      "| File | Rows | Note |", "| --- | --- | --- |"]
md += [f"| {n}.csv | {r} | {note} |" for n, r, note in summary]
if problems:
    md += ["", "## Sections that were skipped", ""] + [f"- {n}: {e}" for n, e in problems]
with open(f"{OUT}/SUMMARY.md", "w") as f:
    f.write("\n".join(md))
print("\n".join(md))
print("\nfolder:", OUT)
