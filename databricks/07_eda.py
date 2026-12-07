# Databricks notebook source
# MAGIC %md
# MAGIC # Exploratory analysis
# MAGIC Summary statistics, missing values, distributions, IQR outliers, correlation with weather,
# MAGIC Lahore against Karachi in November, and month by city patterns. Heavy aggregation runs in Spark;
# MAGIC only small results come back to pandas for plotting and tests.
# MAGIC Figures are also written to the exports volume under figures/.

# COMMAND ----------
import io
import os

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from pyspark.sql import functions as F
from scipy import stats

CAT = "workspace"
SCH = "smogwatch"
out = f"/Volumes/{CAT}/{SCH}/exports"
fig_dir = f"{out}/figures"
os.makedirs(fig_dir, exist_ok=True)

slv = spark.table(f"{CAT}.{SCH}.slv_hourly").withColumn("month", F.month("ts"))
gold = spark.table(f"{CAT}.{SCH}.gld_daily_city")
COLS = ["pm2_5", "pm10", "nitrogen_dioxide", "ozone", "us_aqi", "temperature_2m",
        "relative_humidity_2m", "wind_speed_10m", "precipitation"]
CITY_ORDER = [r["city"] for r in slv.groupBy("city").agg(F.avg("pm2_5").alias("m")).orderBy(F.desc("m")).collect()]
plt.rcParams.update({"figure.dpi": 110, "axes.spines.top": False, "axes.spines.right": False})


def save(fig, name):
    buf = io.BytesIO()
    fig.savefig(buf, format="png", bbox_inches="tight")
    with open(f"{fig_dir}/{name}.png", "wb") as f:
        f.write(buf.getvalue())
    plt.show()


# COMMAND ----------
# MAGIC %md ## Summary statistics and missing values

# COMMAND ----------
print("hourly rows", slv.count(), "| city-days", gold.count())
display(slv.select(COLS).summary("count", "mean", "stddev", "min", "25%", "50%", "75%", "max"))

n = slv.count()
missing = slv.select([(F.sum(F.col(c).isNull().cast("int")) / n * 100).alias(c) for c in COLS]).toPandas().T
missing.columns = ["missing_pct"]
display(missing.round(3).reset_index().rename(columns={"index": "column"}))

# COMMAND ----------
# MAGIC %md ## Distribution of hourly PM2.5

# COMMAND ----------
pm = slv.select("pm2_5").dropna().sample(fraction=0.25, seed=7).toPandas()["pm2_5"]
fig, ax = plt.subplots(1, 2, figsize=(11, 3.6))
ax[0].hist(pm, bins=80, color="#3b6ea5")
ax[0].set(title="Hourly PM2.5, all cities (25% sample)", xlabel="ug/m3")
ax[1].hist(np.log1p(pm), bins=80, color="#3b6ea5")
ax[1].set(title="Same, log scale", xlabel="log(1 + ug/m3)")
fig.tight_layout()
save(fig, "pm25_distribution")
print("skew", round(stats.skew(pm), 2))

# COMMAND ----------
# MAGIC %md ## Outliers by the IQR rule, per city

# COMMAND ----------
q = (slv.groupBy("city")
     .agg(F.percentile_approx("pm2_5", [0.25, 0.5, 0.75], 10000).alias("q"),
          F.min("pm2_5").alias("min"), F.max("pm2_5").alias("max"))
     .select("city", F.col("q")[0].alias("q1"), F.col("q")[1].alias("median"), F.col("q")[2].alias("q3"), "min", "max")
     .withColumn("upper_fence", F.col("q3") + 1.5 * (F.col("q3") - F.col("q1"))))
iqr = (slv.join(q.select("city", "upper_fence"), "city")
       .groupBy("city").agg((F.avg((F.col("pm2_5") > F.col("upper_fence")).cast("int")) * 100).alias("pct_above_fence"))
       .join(q, "city").toPandas().set_index("city").loc[CITY_ORDER].round(2))
display(iqr.reset_index())

fig, ax = plt.subplots(figsize=(9, 4))
ax.bxp([{"label": c, "whislo": r["min"], "q1": r["q1"], "med": r["median"], "q3": r["q3"],
         "whishi": min(r["upper_fence"], r["max"]), "fliers": []} for c, r in iqr.iterrows()], showfliers=False)
ax.set(title="Hourly PM2.5 by city (whiskers at the IQR fence)", ylabel="ug/m3")
fig.tight_layout()
save(fig, "pm25_boxplot")

# COMMAND ----------
# MAGIC %md ## Correlation of PM2.5 with weather (Spearman)

# COMMAND ----------
WX = ["pm2_5", "wind_speed_10m", "relative_humidity_2m", "temperature_2m", "precipitation"]
hourly = slv.select("city", "month", *WX).dropna().toPandas()
all_corr = hourly[WX].corr(method="spearman")
winter_corr = hourly[hourly.month.isin([11, 12, 1])][WX].corr(method="spearman")

fig, axes = plt.subplots(1, 2, figsize=(12, 4.6))
for ax, (title, c) in zip(axes, [("All months", all_corr), ("November to January", winter_corr)]):
    im = ax.imshow(c, cmap="RdBu_r", vmin=-1, vmax=1)
    ax.set_xticks(range(len(WX)), WX, rotation=40, ha="right")
    ax.set_yticks(range(len(WX)), WX)
    for i in range(len(WX)):
        for j in range(len(WX)):
            ax.text(j, i, f"{c.iloc[i, j]:.2f}", ha="center", va="center", fontsize=8)
    ax.set_title(f"Spearman, hourly, {title}")
fig.colorbar(im, ax=axes, shrink=0.8)
save(fig, "correlation")
display(winter_corr[["pm2_5"]].round(2).reset_index().rename(columns={"index": "variable", "pm2_5": "spearman_with_pm2_5_winter"}))

# COMMAND ----------
# MAGIC %md ## Lahore against Karachi, November

# COMMAND ----------
nov = hourly[hourly.month == 11]
lhr = nov.loc[nov.city == "lahore", "pm2_5"]
khi = nov.loc[nov.city == "karachi", "pm2_5"]
u = stats.mannwhitneyu(lhr, khi, alternative="two-sided")
w = stats.ttest_ind(lhr, khi, equal_var=False)
cliff = 2 * u.statistic / (len(lhr) * len(khi)) - 1
print(f"n Lahore {len(lhr)}, n Karachi {len(khi)}")
print(f"median Lahore {lhr.median():.1f}, Karachi {khi.median():.1f} ug/m3")
print(f"mean   Lahore {lhr.mean():.1f}, Karachi {khi.mean():.1f} ug/m3")
print(f"Mann-Whitney U={u.statistic:.4g}, p={u.pvalue:.3g}")
print(f"Welch t={w.statistic:.2f}, p={w.pvalue:.3g}")
print(f"Cliff's delta {cliff:.3f}")

# COMMAND ----------
# MAGIC %md ## Month by city heatmap

# COMMAND ----------
m = (slv.groupBy("city", "month").agg(F.avg("pm2_5").alias("pm25")).toPandas()
     .pivot(index="city", columns="month", values="pm25").loc[CITY_ORDER])
fig, ax = plt.subplots(figsize=(10, 4))
im = ax.imshow(m, cmap="YlOrRd", aspect="auto")
ax.set_xticks(range(12), range(1, 13))
ax.set_yticks(range(len(m)), m.index)
for i in range(m.shape[0]):
    for j in range(m.shape[1]):
        ax.text(j, i, f"{m.iloc[i, j]:.0f}", ha="center", va="center", fontsize=8)
ax.set(title="Mean PM2.5 by city and calendar month", xlabel="month")
fig.colorbar(im, ax=ax, label="ug/m3")
save(fig, "month_city_heatmap")
display(m.round(1).reset_index())

# COMMAND ----------
# MAGIC %md ## Unhealthy days per smog season (October to January)

# COMMAND ----------
season = F.when(F.month("d") >= 10, F.year("d")).otherwise(F.year("d") - 1)
t = (gold.where(F.month("d").isin(10, 11, 12, 1)).withColumn("season", season)
     .groupBy("city", "season").agg(F.sum("unhealthy").alias("days")).toPandas()
     .pivot(index="city", columns="season", values="days").fillna(0).astype(int).loc[CITY_ORDER])
display(t.reset_index())
fig, ax = plt.subplots(figsize=(10, 4))
width = 0.8 / t.shape[1]
for k, s in enumerate(t.columns):
    ax.bar(np.arange(len(t)) + k * width, t[s], width, label=str(s))
ax.set_xticks(np.arange(len(t)) + 0.4 - width / 2, t.index)
ax.set(title="Days with US AQI at or above 151, Oct to Jan, by season start year", ylabel="days")
ax.legend(title="season", ncols=t.shape[1])
fig.tight_layout()
save(fig, "unhealthy_days")

# COMMAND ----------
print("figures written to", fig_dir, sorted(os.listdir(fig_dir)))
