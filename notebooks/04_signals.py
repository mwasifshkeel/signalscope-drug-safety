# Databricks notebook source
# MAGIC %md
# MAGIC # 04 Signal detection
# MAGIC For every suspect ingredient and reaction pair, four disproportionality measures are computed on distinct cases:
# MAGIC
# MAGIC | Measure | Signal when | Reference |
# MAGIC | --- | --- | --- |
# MAGIC | PRR with chi square | PRR >= 2, chi2 >= 4, n >= 3 | Evans et al. 2001 |
# MAGIC | ROR | lower 95% bound > 1 | van Puijenbroek et al. 2002 |
# MAGIC | Information component (BCPNN) | IC025 > 0 | Bate et al. 1998, Noren et al. 2006 |
# MAGIC | MGPS empirical Bayes geometric mean | EB05 >= 2 | DuMouchel 1999 |
# MAGIC
# MAGIC A pair is a **signal** when it has at least 3 cases and all four agree. The MGPS prior (a mixture of two gamma
# MAGIC distributions) is fitted by maximum likelihood. The same is done separately for the earlier and the later half
# MAGIC of the quarters, so signals that only appear recently are marked as emerging.
# MAGIC Everything is logged to MLflow, including the input tables as datasets, which links the run to its sources.

# COMMAND ----------
import logging
import time

import matplotlib.pyplot as plt
import mlflow
import numpy as np
import pandas as pd
from pyspark.sql import functions as F
from scipy import optimize, special, stats

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "signalscope")
CAT = dbutils.widgets.get("catalog")
SCH = dbutils.widgets.get("schema")
T = lambda name: f"{CAT}.{SCH}.{name}"

# Dataset profiling is not available on serverless and only logs noise
logging.getLogger("mlflow.data").setLevel(logging.ERROR)
mlflow.set_experiment("/Shared/signalscope/signals")
MIN_N = 3
POSITIVE_CONTROLS = [
    ("CLOZAPINE", "Agranulocytosis"), ("CLOZAPINE", "Neutropenia"), ("METFORMIN", "Lactic acidosis"),
    ("ATORVASTATIN", "Rhabdomyolysis"), ("LISINOPRIL", "Angioedema"), ("AMIODARONE", "Hypothyroidism"),
    ("CARBAMAZEPINE", "Stevens-Johnson syndrome"), ("LEVOFLOXACIN", "Tendon rupture"),
    ("SEMAGLUTIDE", "Pancreatitis"), ("DUPILUMAB", "Conjunctivitis"), ("OLANZAPINE", "Weight increased"),
    ("WARFARIN", "International normalised ratio increased"), ("NIVOLUMAB", "Hypothyroidism"),
    ("LAMOTRIGINE", "Rash"), ("ALLOPURINOL", "Drug reaction with eosinophilia and systemic symptoms"),
]

events = (spark.table(T("v_drug_event")).select("primaryid", "ingredient", "pt", "quarter", "onset_days")
          .dropDuplicates(["primaryid", "ingredient", "pt"]))
quarters = sorted(r[0] for r in events.select("quarter").distinct().collect())
half = len(quarters) // 2
WINDOWS = {"all": quarters, "prior": quarters[:half], "recent": quarters[half:]}
print("quarters", quarters)


# COMMAND ----------
# MAGIC %md ## Frequentist measures in Spark

# COMMAND ----------
def frequentist(df):
    n_total = df.select("primaryid").distinct().count()
    pairs = df.groupBy("ingredient", "pt").agg(
        F.countDistinct("primaryid").alias("n11"),
        F.percentile_approx(F.when(F.col("onset_days") >= 0, F.col("onset_days")), 0.5).alias("onset_median_days"))
    drug = df.groupBy("ingredient").agg(F.countDistinct("primaryid").alias("n1"))
    reac = df.groupBy("pt").agg(F.countDistinct("primaryid").alias("n_1"))
    # Doubles, because the chi square products overflow 64 bit integers
    a = F.col("n11").cast("double")
    b = F.col("n1").cast("double") - a
    c = F.col("n_1").cast("double") - a
    d = F.lit(float(n_total)) - a - b - c
    se = F.sqrt(1 / a + 1 / F.greatest(b, F.lit(0.5)) + 1 / F.greatest(c, F.lit(0.5)) + 1 / d)
    ror = (a * d) / (F.greatest(b, F.lit(0.5)) * F.greatest(c, F.lit(0.5)))
    expected = F.col("n1").cast("double") * F.col("n_1").cast("double") / F.lit(float(n_total))
    prr = (a / (a + b)) / (F.greatest(c, F.lit(0.5)) / (c + d))
    chi2 = (F.lit(n_total) * F.pow(F.abs(a * d - b * c) - F.lit(n_total) / 2, 2)) / ((a + b) * (c + d) * (a + c) * (b + d))
    ic = F.log2((a + 0.5) / (expected + 0.5))
    ic025 = ic - 3.3 * F.pow(a + 0.5, -0.5) - 2 * F.pow(a + 0.5, -1.5)
    out = (pairs.join(drug, "ingredient").join(reac, "pt")
           .withColumn("n_total", F.lit(n_total)).withColumn("expected", expected)
           .withColumn("prr", prr).withColumn("prr_chi2", chi2)
           .withColumn("ror", ror).withColumn("ror025", F.exp(F.log(ror) - 1.96 * se))
           .withColumn("ror975", F.exp(F.log(ror) + 1.96 * se))
           .withColumn("ic", ic).withColumn("ic025", ic025))
    return out, n_total


# COMMAND ----------
# MAGIC %md ## MGPS: fit the gamma mixture prior and compute EBGM and EB05

# COMMAND ----------
def nb_logpmf(n, alpha, beta, e):
    return stats.nbinom.logpmf(n, alpha, beta / (beta + e))


def fit_prior(n, e):
    def nll(theta):
        a1, b1, a2, b2 = np.exp(theta[:4])
        p = special.expit(theta[4])
        l1, l2 = nb_logpmf(n, a1, b1, e), nb_logpmf(n, a2, b2, e)
        mix = np.logaddexp(np.log(p) + l1, np.log1p(-p) + l2)
        p0 = p * (b1 / (b1 + e)) ** a1 + (1 - p) * (b2 / (b2 + e)) ** a2
        return -(mix - np.log1p(-np.minimum(p0, 1 - 1e-12))).sum()
    x0 = np.r_[np.log([0.2, 0.1, 2.0, 4.0]), special.logit(1 / 3)]
    res = optimize.minimize(nll, x0, method="Nelder-Mead", options={"maxiter": 4000, "xatol": 1e-6, "fatol": 1e-3})
    a1, b1, a2, b2 = np.exp(res.x[:4])
    return {"alpha1": a1, "beta1": b1, "alpha2": a2, "beta2": b2, "p": special.expit(res.x[4]),
            "neg_log_lik": res.fun, "converged": bool(res.success)}


def posterior(n, e, pr):
    l1 = nb_logpmf(n, pr["alpha1"], pr["beta1"], e)
    l2 = nb_logpmf(n, pr["alpha2"], pr["beta2"], e)
    q = special.expit(np.log(pr["p"]) + l1 - np.log1p(-pr["p"]) - l2)
    s1, r1 = pr["alpha1"] + n, pr["beta1"] + e
    s2, r2 = pr["alpha2"] + n, pr["beta2"] + e
    ebgm = np.exp(q * (special.digamma(s1) - np.log(r1)) + (1 - q) * (special.digamma(s2) - np.log(r2)))
    lo, hi = np.full(n.shape, 1e-6), np.full(n.shape, 1e4)
    for _ in range(60):
        mid = np.sqrt(lo * hi)
        cdf = q * special.gammainc(s1, mid * r1) + (1 - q) * special.gammainc(s2, mid * r2)
        below = cdf < 0.05
        lo, hi = np.where(below, mid, lo), np.where(below, hi, mid)
    return ebgm, np.sqrt(lo * hi)


def score_window(name, qs):
    df = events.where(F.col("quarter").isin(qs))
    freq, n_total = frequentist(df)
    sample = freq.select("n11", "expected").sample(fraction=min(1.0, 300000 / max(freq.count(), 1)), seed=11).toPandas()
    prior = fit_prior(sample.n11.to_numpy(float), sample.expected.to_numpy(float))
    pdf = freq.where(F.col("n11") >= MIN_N).toPandas()
    pdf["ebgm"], pdf["eb05"] = posterior(pdf.n11.to_numpy(float), pdf.expected.to_numpy(float), prior)
    pdf["flag_prr"] = (pdf.prr >= 2) & (pdf.prr_chi2 >= 4)
    pdf["flag_ror"] = pdf.ror025 > 1
    pdf["flag_ic"] = pdf.ic025 > 0
    pdf["flag_ebgm"] = pdf.eb05 >= 2
    pdf["methods_flagged"] = pdf[["flag_prr", "flag_ror", "flag_ic", "flag_ebgm"]].sum(axis=1)
    pdf["is_signal"] = pdf.methods_flagged == 4
    print(f"{name}: {len(qs)} quarters, {n_total} cases, {len(pdf)} pairs with n >= {MIN_N}, "
          f"{int(pdf.is_signal.sum())} signals, prior {({k: round(v, 4) for k, v in prior.items() if k != 'converged'})}")
    return pdf, prior, n_total


# COMMAND ----------
# MAGIC %md ## Run all windows, compare, log to MLflow

# COMMAND ----------
mlflow.autolog(disable=True)
with mlflow.start_run(run_name="signals_mgps") as run:
    t0 = time.time()
    for tbl in ("gld_drug_event", "ref_drug_map"):
        mlflow.log_input(mlflow.data.load_delta(table_name=T(tbl), name=tbl), context="source")
    mlflow.log_params({"quarters": ",".join(quarters), "min_cases": MIN_N,
                       "rule": "PRR>=2&chi2>=4, ROR025>1, IC025>0, EB05>=2, all four"})

    results = {}
    for name, qs in WINDOWS.items():
        pdf, prior, n_total = score_window(name, qs)
        results[name] = pdf
        mlflow.log_metrics({f"{name}_cases": n_total, f"{name}_pairs_n3": len(pdf),
                            f"{name}_signals": int(pdf.is_signal.sum()),
                            **{f"{name}_prior_{k}": float(v) for k, v in prior.items()}})

    sig = results["all"].copy()
    for name in ("prior", "recent"):
        part = results[name][["ingredient", "pt", "n11", "ror025", "eb05", "is_signal"]].rename(
            columns={"n11": f"{name}_n11", "ror025": f"{name}_ror025", "eb05": f"{name}_eb05", "is_signal": f"{name}_signal"})
        sig = sig.merge(part, on=["ingredient", "pt"], how="left")
    for col in ("prior_signal", "recent_signal"):
        sig[col] = sig[col].eq(True)
    sig["emerging"] = sig.recent_signal & ~sig.prior_signal
    sig["run_id"] = run.info.run_id

    overlap = {m: int(sig[f"flag_{m}"].sum()) for m in ("prr", "ror", "ic", "ebgm")}
    controls = []
    for base, pt in POSITIVE_CONTROLS:
        hit = sig[sig.ingredient.str.startswith(base) & (sig.pt.str.lower() == pt.lower())]
        controls.append({"ingredient": base, "pt": pt, "found": len(hit) > 0,
                         "n11": int(hit.n11.max()) if len(hit) else 0,
                         "eb05": float(hit.eb05.max()) if len(hit) else None,
                         "is_signal": bool(hit.is_signal.any())})
    controls = pd.DataFrame(controls)
    found = controls[controls.found]
    mlflow.log_metrics({**{f"flagged_{m}": v for m, v in overlap.items()},
                        "signals": int(sig.is_signal.sum()), "emerging": int(sig.emerging.sum()),
                        "positive_controls_found": len(found),
                        "positive_control_recall": float(found.is_signal.mean()) if len(found) else 0.0,
                        "jaccard_ror_ebgm": float((sig.flag_ror & sig.flag_ebgm).sum() / max((sig.flag_ror | sig.flag_ebgm).sum(), 1)),
                        "runtime_s": time.time() - t0})
    mlflow.log_table(controls, "positive_controls.json")
    mlflow.log_table(sig[sig.is_signal].nlargest(200, "eb05")[["ingredient", "pt", "n11", "ror", "ror025", "ic025", "ebgm", "eb05", "emerging"]],
                     "top_signals.json")

    fig, ax = plt.subplots(1, 2, figsize=(11, 4))
    ax[0].scatter(np.log2(sig.ror.clip(lower=1e-3)), np.log2(sig.ebgm), s=2, alpha=0.3, c=sig.is_signal, cmap="coolwarm")
    ax[0].set(xlabel="log2 ROR", ylabel="log2 EBGM", title="Shrinkage: EBGM against ROR")
    ax[1].bar(list(overlap), list(overlap.values()), color="#3b6ea5")
    ax[1].axhline(sig.is_signal.sum(), color="k", ls="--", label="all four")
    ax[1].set(title="Pairs flagged per method", ylabel="pairs")
    ax[1].legend()
    fig.tight_layout()
    mlflow.log_figure(fig, "shrinkage_and_methods.png")
    plt.show()
    RUN_ID = run.info.run_id

display(controls)
print("run", RUN_ID, overlap, "signals", int(sig.is_signal.sum()), "emerging", int(sig.emerging.sum()))

# COMMAND ----------
# MAGIC %md ## Write gld_signals

# COMMAND ----------
cols = ["ingredient", "pt", "n11", "n1", "n_1", "n_total", "expected", "prr", "prr_chi2", "ror", "ror025", "ror975",
        "ic", "ic025", "ebgm", "eb05", "flag_prr", "flag_ror", "flag_ic", "flag_ebgm", "methods_flagged", "is_signal",
        "onset_median_days", "prior_n11", "prior_ror025", "prior_eb05", "prior_signal", "recent_n11", "recent_ror025",
        "recent_eb05", "recent_signal", "emerging", "run_id"]
# Serverless limits the size of a DataFrame built from local data, so rows are staged in batches and
# then published in one write, which keeps the table history at one version per run
BATCH = 100_000
STAGE = T("tmp_signals_stage")
schema = spark.createDataFrame(sig[cols].head(1000)).schema
spark.sql(f"DROP TABLE IF EXISTS {STAGE}")
for start in range(0, len(sig), BATCH):
    spark.createDataFrame(sig[cols].iloc[start:start + BATCH], schema).write.mode("append").saveAsTable(STAGE)
(spark.table(STAGE).withColumn("computed_at", F.current_timestamp())
 .write.mode("overwrite").option("overwriteSchema", "true").clusterBy("ingredient").saveAsTable(T("gld_signals")))
spark.sql(f"DROP TABLE {STAGE}")
spark.sql(f"ALTER TABLE {T('gld_signals')} SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")
spark.sql(f"COMMENT ON TABLE {T('gld_signals')} IS 'Gold: disproportionality statistics for every ingredient and reaction pair with at least 3 cases. is_signal when PRR, ROR, IC and EBGM all flag it. emerging when a signal in the later quarters but not the earlier ones.'")
display(spark.sql(f"""SELECT count(*) pairs, sum(int(is_signal)) signals, sum(int(emerging)) emerging,
                     count(DISTINCT ingredient) ingredients FROM {T('gld_signals')}"""))
display(spark.table(T("gld_signals")).where("is_signal").orderBy(F.desc("eb05")).limit(30))
