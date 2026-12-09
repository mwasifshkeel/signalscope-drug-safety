import os

import pandas as pd
import streamlit as st
from databricks import sql
from databricks.sdk.core import Config

CAT = os.environ.get("CATALOG", "workspace")
SCH = os.environ.get("SCHEMA", "signalscope")
S = f"{CAT}.{SCH}"
cfg = Config()

st.set_page_config(page_title="SignalScope", layout="wide")


def reviewer():
    headers = getattr(st.context, "headers", {})
    return headers.get("X-Forwarded-Email") or headers.get("X-Forwarded-Preferred-Username") or "unknown"


@st.cache_resource
def connection():
    return sql.connect(server_hostname=cfg.host.replace("https://", ""),
                       http_path=f"/sql/1.0/warehouses/{os.environ['WAREHOUSE_ID']}",
                       credentials_provider=lambda: cfg.authenticate)


def query(text, params=None):
    with connection().cursor() as cur:
        cur.execute(text, params)
        return cur.fetchall_arrow().to_pandas()


def execute(text, params):
    with connection().cursor() as cur:
        cur.execute(text, params)


@st.cache_data(ttl=60)
def signals(status, only_new, search):
    where, params = ["1 = 1"], {}
    if status != "all":
        where.append("label_status = :status")
        params["status"] = status
    if only_new:
        where.append("emerging")
    if search:
        where.append("(ingredient ILIKE :q OR pt ILIKE :q)")
        params["q"] = f"%{search}%"
    return query(f"SELECT * FROM {S}.v_signal_review WHERE {' AND '.join(where)} ORDER BY eb05 DESC LIMIT 300", params)


st.title("SignalScope")
st.caption("Drug safety signals from FDA FAERS, checked against the current label. Signed in as " + reviewer())

tab_review, tab_quarters, tab_triage = st.tabs(["Review signals", "Quarters", "Triage model"])

with tab_review:
    c1, c2, c3 = st.columns([2, 1, 2])
    status = c1.selectbox("Label status", ["NOT_LABELED", "UNCLEAR", "LABELED", "LABELED_EXACT", "NO_LABEL", "all"])
    only_new = c2.checkbox("Emerging only")
    search = c3.text_input("Search drug or reaction")
    df = signals(status, only_new, search)
    st.write(f"{len(df)} signals")
    event = st.dataframe(df[["ingredient", "pt", "cases", "expected_cases", "ror_lower95", "eb05", "emerging",
                             "label_status", "review_decision"]],
                         on_select="rerun", selection_mode="single-row", use_container_width=True, hide_index=True)
    rows = event.selection.rows
    if rows:
        r = df.iloc[rows[0]]
        st.subheader(f"{r.ingredient}: {r.pt}")
        a, b = st.columns(2)
        a.metric("Cases", int(r.cases), f"{r.expected_cases} expected")
        b.metric("EB05", r.eb05, f"ROR lower bound {r.ror_lower95}")
        st.write("**Label check:**", r.label_status, f"({r.section})" if r.section else "")
        if r.evidence:
            st.info(r.evidence)
        if r.ai_note:
            st.write("**Suggested next step (model written):**", r.ai_note)
        with st.form("decide", clear_on_submit=True):
            decision = st.radio("Decision", ["confirmed", "refuted", "monitor"], horizontal=True)
            note = st.text_area("Note")
            if st.form_submit_button("Save decision"):
                execute(f"INSERT INTO {S}.app_reviews VALUES (uuid(), :i, :p, :d, :n, :r, current_timestamp())",
                        {"i": r.ingredient, "p": r.pt, "d": decision, "n": note, "r": reviewer()})
                st.cache_data.clear()
                st.success("Saved")
                st.rerun()

with tab_quarters:
    q = query(f"SELECT * FROM {S}.gld_quarter_summary ORDER BY quarter")
    st.dataframe(q, use_container_width=True, hide_index=True)
    st.line_chart(q.set_index("quarter")[["serious_pct", "death_pct", "hcp_reported_pct"]])

with tab_triage:
    t = query(f"""SELECT quarter, count(*) AS cases, sum(alert) AS alerts,
                  round(sum(alert * label) / sum(alert) * 100, 1) AS precision_pct,
                  round(sum(alert * label) / sum(label) * 100, 1) AS recall_pct
                  FROM {S}.prd_case_triage GROUP BY quarter ORDER BY quarter""")
    st.dataframe(t, use_container_width=True, hide_index=True)
    st.caption("Alerts are the top 5 percent of cases by predicted probability of death.")
