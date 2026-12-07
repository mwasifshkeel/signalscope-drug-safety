# Databricks notebook source
# MAGIC %md
# MAGIC Quality checks T1 to T6. Prints PASS or FAIL per check and fails the run if any check fails.
# MAGIC T7 (same row count in Databricks, Snowflake and Postgres) is compared by hand from the printed gold count.

# COMMAND ----------
import glob

import pandas as pd

CAT = "workspace"
SCH = "smogwatch"
base = f"/Volumes/{CAT}/{SCH}/raw"
t = lambda name: f"{CAT}.{SCH}.{name}"

results = []


def check(cid, name, ok, detail):
    results.append((cid, "PASS" if ok else "FAIL", name, detail))


# COMMAND ----------
for tag in ("aq", "wx"):
    csv_rows = sum(len(pd.read_csv(f, usecols=["city"])) for f in glob.glob(f"{base}/{tag}_*.csv"))
    brz_rows = spark.table(t(f"brz_{tag}")).count()
    check(f"T1_{tag}", f"bronze {tag} rows = csv rows", csv_rows == brz_rows, f"{brz_rows} vs {csv_rows}")

slv = spark.table(t("slv_hourly"))
dups = slv.count() - slv.dropDuplicates(["city", "ts"]).count()
check("T2", "silver duplicates on (city, ts)", dups == 0, str(dups))

gold = spark.table(t("gld_daily_city"))
n_gold = gold.count()

g = gold.where("city = 'lahore' and d >= '2025-11-01' and d < '2025-12-01'").agg({"pm25_mean": "avg"}).first()[0]
raw = pd.concat(pd.read_csv(f) for f in glob.glob(f"{base}/aq_lahore_*.csv"))
raw["time"] = pd.to_datetime(raw["time"])
p = raw.loc[(raw.time >= "2025-11-01") & (raw.time < "2025-12-01"), "pm2_5"].mean()
check("T3", "lahore nov 2025 mean pm2.5, gold vs pandas", round(g, 2) == round(p, 2), f"{g:.2f} vs {p:.2f}")

full = gold.where("n_hours = 24").count() / n_gold
check("T4", "gold days with 24 hours above 99 percent", full > 0.99, f"{full:.4f}")

counts = gold.agg({"pm25_mean": "count", "wind_mean": "count"}).first().asDict()
rate = max(1 - v / n_gold for v in counts.values())
check("T5", "null rate of pm25_mean, wind_mean under 1 percent", rate < 0.01, f"{rate:.4%}")

days = [r["count"] for r in gold.groupBy("city").count().collect()]
check("T6", "day count identical across cities", len(set(days)) == 1, str(sorted(set(days))))

# COMMAND ----------
width = max(len(r[2]) for r in results)
for cid, status, name, detail in results:
    print(f"{cid:<6} {status:<4} {name:<{width}}  {detail}")
print(f"\ngold rows (for T7): {n_gold}")
failed = [r for r in results if r[1] == "FAIL"]
print(f"{len(results) - len(failed)}/{len(results)} passed")
assert not failed, "quality checks failed"
