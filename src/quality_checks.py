"""Quality checks T1 to T7 from the plan. Prints PASS/FAIL per check, exits 1 on any failure.

Works against the local Delta warehouse by default. T7 compares the gold row count
with Snowflake and Postgres counts when they are passed in.
"""
import argparse
import glob
import pathlib
import sys

import pandas as pd

ROOT = pathlib.Path(__file__).resolve().parents[1]


def csv_rows(raw_dir, tag):
    return sum(len(pd.read_csv(f, usecols=["city"])) for f in glob.glob(f"{raw_dir}/{tag}_*.csv"))


def lahore_nov_pandas(raw_dir):
    aq = pd.concat(pd.read_csv(f) for f in glob.glob(f"{raw_dir}/aq_lahore_*.csv"))
    aq["time"] = pd.to_datetime(aq["time"])
    m = aq[(aq.time >= "2025-11-01") & (aq.time < "2025-12-01")]
    return m["pm2_5"].mean()


def run(spark, cat, sch, raw_dir, snowflake_rows=None, postgres_rows=None):
    t = lambda name: f"{cat}.{sch}.{name}"
    gold = spark.table(t("gld_daily_city"))
    n_gold = gold.count()
    results = []

    def check(cid, name, ok, detail):
        results.append((cid, name, "PASS" if ok else "FAIL", detail))

    for i, tag in enumerate(("aq", "wx")):
        b, c = spark.table(t(f"brz_{tag}")).count(), csv_rows(raw_dir, tag)
        check(f"T1{'ab'[i]}", f"bronze {tag} rows = csv rows", b == c, f"{b} vs {c}")

    slv = spark.table(t("slv_hourly"))
    dups = slv.count() - slv.dropDuplicates(["city", "ts"]).count()
    check("T2", "silver duplicates on (city, ts)", dups == 0, str(dups))

    g = gold.where("city = 'lahore' and d >= '2025-11-01' and d < '2025-12-01'").agg({"pm25_mean": "avg"}).first()[0]
    p = lahore_nov_pandas(raw_dir)
    check("T3", "lahore nov 2025 mean pm2.5, gold vs pandas", round(g, 2) == round(p, 2), f"{g:.2f} vs {p:.2f}")

    full = gold.where("n_hours = 24").count() / n_gold
    check("T4", "gold days with 24 hours above 99 percent", full > 0.99, f"{full:.4f}")

    nulls = gold.agg({"pm25_mean": "count", "wind_mean": "count"}).first().asDict()
    rate = max(1 - v / n_gold for v in nulls.values())
    check("T5", "null rate of pm25_mean, wind_mean under 1 percent", rate < 0.01, f"{rate:.4%}")

    days = {r["city"]: r["n"] for r in gold.groupBy("city").count().withColumnRenamed("count", "n").collect()}
    check("T6", "day count identical across cities", len(set(days.values())) == 1, str(sorted(set(days.values()))))

    if snowflake_rows is not None or postgres_rows is not None:
        counts = {"databricks": n_gold, "snowflake": snowflake_rows, "postgres": postgres_rows}
        counts = {k: v for k, v in counts.items() if v is not None}
        check("T7", "gold rows equal across systems", len(set(counts.values())) == 1, str(counts))
    return results


def report(results):
    width = max(len(r[1]) for r in results)
    for cid, name, status, detail in results:
        print(f"{cid:<4} {status:<4} {name:<{width}}  {detail}")
    failed = [r for r in results if r[2] == "FAIL"]
    print(f"\n{len(results) - len(failed)}/{len(results)} passed")
    return not failed


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--raw", default=str(ROOT / "data/raw"))
    p.add_argument("--warehouse", default=str(ROOT / "data/local_delta"))
    p.add_argument("--snowflake-rows", type=int)
    p.add_argument("--postgres-rows", type=int)
    a = p.parse_args()
    sys.path.insert(0, str(ROOT / "src"))
    from local_pipeline import get_spark
    spark = get_spark(a.warehouse)
    spark.sparkContext.setLogLevel("ERROR")
    ok = report(run(spark, "spark_catalog", "smogwatch", a.raw, a.snowflake_rows, a.postgres_rows))
    spark.stop()
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
