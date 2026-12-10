import os

import streamlit as st
from databricks import sql
from databricks.sdk.core import Config

CAT = os.environ.get("CATALOG", "workspace")
SCH = os.environ.get("SCHEMA", "signalscope")
S = f"{CAT}.{SCH}"
cfg = Config()

STATUS = {
    "NOT_LABELED": "Not found on the label (needs review)",
    "UNCLEAR": "Unclear from the label",
    "LABELED": "Already on the label (found by the LLM)",
    "LABELED_EXACT": "Already on the label (exact wording)",
    "NOT_JUDGED": "Not checked yet",
    "NO_LABEL": "No label available",
}
DECISIONS = {
    "confirmed": ("Confirm", "The pattern looks real and unlisted. Send it for a full safety assessment."),
    "monitor": ("Keep watching", "Not enough to decide. Look again when the next quarter arrives."),
    "refuted": ("Reject", "Explained by something else, such as the illness being treated or duplicate reports."),
}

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
def signals(status, only_new, open_only, search):
    where, params = ["label_status = :status"], {"status": status}
    if only_new:
        where.append("emerging")
    if open_only:
        where.append("review_decision IS NULL")
    if search:
        where.append("(ingredient ILIKE :q OR pt ILIKE :q)")
        params["q"] = f"%{search}%"
    return query(f"SELECT * FROM {S}.v_signal_review WHERE {' AND '.join(where)} ORDER BY eb05 DESC LIMIT 300", params)


st.title("SignalScope")
st.write("**Drug safety review desk.** Each row is a drug and a side effect that patients and doctors report to the "
         "FDA far more often than chance would explain. Your job as reviewer: decide what should happen next.")
st.caption(f"Signed in as {reviewer()}. A signal is a reason to investigate, not proof that the drug caused harm.")

tab_review, tab_done, tab_quarters, tab_triage = st.tabs(
    ["Review signals", "Decisions made", "Reports by quarter", "Triage model and drift"])

with tab_review:
    c1, c2, c3 = st.columns([2, 2, 1])
    status = c1.selectbox("Show signals that are", list(STATUS), format_func=STATUS.get)
    search = c2.text_input("Search a drug or side effect")
    only_new = c3.checkbox("New this year only")
    open_only = c3.checkbox("Without a decision", value=True)
    df = signals(status, only_new, open_only, search)

    if df.empty:
        st.info("No signals match these filters.")
    else:
        st.subheader("1. Pick a signal")
        choice = st.selectbox(f"{len(df)} signals, strongest first", range(len(df)),
                              format_func=lambda i: f"{df.ingredient[i]}  |  {df.pt[i]}  ({int(df.cases[i])} reports)")
        r = df.iloc[choice]

        st.subheader("2. Look at the evidence")
        a, b, c = st.columns(3)
        a.metric("Reports", f"{int(r.cases):,}")
        b.metric("Expected by chance", f"{r.expected_cases:,.2f}")
        c.metric("Strength (EB05)", f"{r.eb05:,.1f}")
        c.caption("2 or more counts as strong")
        st.write(f"**Label check:** {STATUS.get(r.label_status, r.label_status)}")
        if r.evidence:
            st.info(r.evidence)
        if r.ai_note:
            st.write("**Suggested next step (written by the model):**", r.ai_note)

        st.subheader("3. Record your decision")
        with st.form("decide", clear_on_submit=True):
            decision = st.radio("Decision", list(DECISIONS), format_func=lambda d: DECISIONS[d][0],
                                captions=[text for _, text in DECISIONS.values()])
            note = st.text_area("Reason (kept with the decision)")
            if st.form_submit_button("Save decision", type="primary"):
                execute(f"INSERT INTO {S}.app_reviews VALUES (uuid(), :i, :p, :d, :n, :r, current_timestamp())",
                        {"i": r.ingredient, "p": r.pt, "d": decision, "n": note, "r": reviewer()})
                st.cache_data.clear()
                st.success(f"Saved: {r.ingredient}, {r.pt}")
                st.rerun()

        with st.expander("See the whole list"):
            st.dataframe(df[["ingredient", "pt", "cases", "expected_cases", "ror_lower95", "eb05", "emerging"]].rename(
                columns={"ingredient": "Drug", "pt": "Side effect", "cases": "Reports",
                         "expected_cases": "Expected by chance", "ror_lower95": "ROR lower bound", "eb05": "EB05",
                         "emerging": "New this year"}), use_container_width=True, hide_index=True)

with tab_done:
    done = query(f"""SELECT ingredient AS Drug, pt AS `Side effect`, decision AS Decision, note AS Reason,
                     reviewer AS Reviewer, reviewed_at AS `Reviewed at`
                     FROM {S}.app_reviews ORDER BY reviewed_at DESC LIMIT 200""")
    if done.empty:
        st.info("No decisions yet. Save one on the Review signals tab and it appears here.")
    else:
        st.dataframe(done, use_container_width=True, hide_index=True)

with tab_quarters:
    q = query(f"SELECT * FROM {S}.gld_quarter_summary ORDER BY quarter")
    st.line_chart(q.set_index("quarter")[["serious_pct", "death_pct", "hcp_reported_pct"]])
    st.dataframe(q, use_container_width=True, hide_index=True)

with tab_triage:
    st.write("A model ranks incoming reports by the chance the patient died, so the most urgent are read first. "
             "Alerts are the highest scoring cases.")
    t = query(f"""SELECT quarter, count(*) AS cases, sum(alert) AS alerts,
                  round(sum(alert * label) / sum(alert) * 100, 1) AS precision_pct,
                  round(sum(alert * label) / sum(label) * 100, 1) AS recall_pct
                  FROM {S}.v_case_triage_current GROUP BY quarter ORDER BY quarter""")
    st.dataframe(t, use_container_width=True, hide_index=True)
    st.subheader("Drift: how far incoming reports are from the training period, every two days")
    d = query(f"""SELECT window_start, max(CASE WHEN feature = 'score' THEN psi END) AS model_score,
                  max(CASE WHEN feature = 'age_years' THEN psi END) AS patient_age,
                  max(CASE WHEN feature = 'n_drugs' THEN psi END) AS drugs_per_report
                  FROM {S}.mon_drift_windows GROUP BY window_start ORDER BY window_start""")
    st.line_chart(d.set_index("window_start"))
    st.caption("Population stability index. Below 0.1 is stable, 0.1 to 0.25 is worth watching, above 0.25 is a shift.")
