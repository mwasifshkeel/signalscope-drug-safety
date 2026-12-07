"""Build src/eda.ipynb from the cell list below. Pass --run to execute it as well.

Expects data/raw (from src/ingest.py) and data/gold/gld_daily_city_full.csv
(downloaded from the Databricks exports volume). Figures go to docs/figures.
"""
import pathlib
import sys

import nbformat as nbf
from nbconvert.preprocessors import ExecutePreprocessor

ROOT = pathlib.Path(__file__).resolve().parents[1]

CELLS = [
("md", "# Exploratory analysis: smog and heat in eight Pakistani cities\n\nHourly air quality (CAMS) and weather (ERA5) from Open-Meteo, 2022 to 2026."),
("code", '''import glob
import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns
from scipy import stats

plt.rcParams.update({"figure.dpi": 110, "axes.spines.top": False, "axes.spines.right": False})
FIG = "../docs/figures"
read = lambda tag: pd.concat(pd.read_csv(f) for f in sorted(glob.glob(f"../data/raw/{tag}_*.csv")))
aq, wx = read("aq"), read("wx")
h = aq.merge(wx, on=["city", "time"], how="inner")
h["time"] = pd.to_datetime(h["time"])
h["month"] = h["time"].dt.month
h["year"] = h["time"].dt.year
print(aq.shape, wx.shape, h.shape)'''),
("md", "## Summary statistics and missing values"),
("code", '''cols = ["pm2_5", "pm10", "nitrogen_dioxide", "ozone", "us_aqi", "temperature_2m", "relative_humidity_2m", "wind_speed_10m", "precipitation"]
display(h[cols].describe().T.round(2))
miss = h[cols].isna().mean().mul(100).round(3).rename("missing_pct")
display(miss.to_frame())'''),
("md", "## Distribution of PM2.5"),
("code", '''fig, ax = plt.subplots(1, 2, figsize=(11, 3.6))
sns.histplot(h["pm2_5"].dropna(), bins=80, ax=ax[0], color="#3b6ea5")
ax[0].set(title="Hourly PM2.5, all cities", xlabel="ug/m3")
sns.histplot(np.log1p(h["pm2_5"].dropna()), bins=80, ax=ax[1], color="#3b6ea5")
ax[1].set(title="Same, log scale", xlabel="log(1 + ug/m3)")
fig.tight_layout(); fig.savefig(f"{FIG}/pm25_distribution.png"); plt.show()
print("skew", round(h["pm2_5"].skew(), 2))'''),
("md", "## Outliers by the IQR rule"),
("code", '''def iqr_outliers(s):
    q1, q3 = s.quantile([.25, .75])
    hi = q3 + 1.5 * (q3 - q1)
    return (s > hi).mean() * 100, hi

rows = []
for city, g in h.groupby("city"):
    pct, hi = iqr_outliers(g["pm2_5"].dropna())
    rows.append((city, round(hi, 1), round(pct, 2)))
display(pd.DataFrame(rows, columns=["city", "upper_fence", "pct_above"]).set_index("city"))
fig, ax = plt.subplots(figsize=(9, 4))
sns.boxplot(data=h, x="city", y="pm2_5", ax=ax, color="#9db8d6", fliersize=1)
ax.set(title="Hourly PM2.5 by city", xlabel="", ylabel="ug/m3")
fig.tight_layout(); fig.savefig(f"{FIG}/pm25_boxplot.png"); plt.show()'''),
("md", "## Correlation of PM2.5 with weather"),
("code", '''c = h[["pm2_5", "wind_speed_10m", "relative_humidity_2m", "temperature_2m", "precipitation"]].corr(method="spearman")
fig, ax = plt.subplots(figsize=(5.5, 4.4))
sns.heatmap(c, annot=True, fmt=".2f", cmap="RdBu_r", center=0, vmin=-1, vmax=1, ax=ax)
ax.set_title("Spearman correlation, hourly")
fig.tight_layout(); fig.savefig(f"{FIG}/correlation.png"); plt.show()
winter = h[h["month"].isin([11, 12, 1])]
print("winter only, Spearman with PM2.5")
print(winter[["pm2_5", "wind_speed_10m", "relative_humidity_2m", "temperature_2m"]].corr(method="spearman")["pm2_5"].round(2))'''),
("md", "## Lahore against Karachi, November"),
("code", '''nov = h[h["month"] == 11]
lhr = nov.loc[nov.city == "lahore", "pm2_5"].dropna()
khi = nov.loc[nov.city == "karachi", "pm2_5"].dropna()
u = stats.mannwhitneyu(lhr, khi, alternative="two-sided")
w = stats.ttest_ind(lhr, khi, equal_var=False)
print(f"median Lahore {lhr.median():.1f}, Karachi {khi.median():.1f}")
print(f"Mann-Whitney U={u.statistic:.3g}, p={u.pvalue:.3g}")
print(f"Welch t={w.statistic:.1f}, p={w.pvalue:.3g}")
cliff = 2 * u.statistic / (len(lhr) * len(khi)) - 1
print(f"Cliff's delta {cliff:.2f}")'''),
("md", "## Month by city heatmap"),
("code", '''m = h.pivot_table(index="city", columns="month", values="pm2_5", aggfunc="mean")
m = m.loc[m.mean(axis=1).sort_values(ascending=False).index]
fig, ax = plt.subplots(figsize=(10, 4))
sns.heatmap(m, annot=True, fmt=".0f", cmap="YlOrRd", ax=ax, cbar_kws={"label": "mean PM2.5, ug/m3"})
ax.set(title="Mean PM2.5 by city and calendar month", xlabel="month", ylabel="")
fig.tight_layout(); fig.savefig(f"{FIG}/month_city_heatmap.png"); plt.show()'''),
("md", "## Unhealthy days per winter"),
("code", '''g = pd.read_csv("../data/gold/gld_daily_city_full.csv", parse_dates=["d"])
g["season"] = np.where(g["d"].dt.month >= 10, g["d"].dt.year, g["d"].dt.year - 1)
w = g[g["d"].dt.month.isin([10, 11, 12, 1])]
t = w.pivot_table(index="city", columns="season", values="unhealthy", aggfunc="sum")
display(t.loc[t.sum(axis=1).sort_values(ascending=False).index])
fig, ax = plt.subplots(figsize=(9, 4))
t.loc[t.sum(axis=1).sort_values(ascending=False).index].plot.bar(ax=ax, width=.8)
ax.set(title="Days with US AQI at or above 151, Oct to Jan", xlabel="", ylabel="days")
fig.tight_layout(); fig.savefig(f"{FIG}/unhealthy_days.png"); plt.show()'''),
]


def main():
    nb = nbf.v4.new_notebook()
    nb.cells = [nbf.v4.new_markdown_cell(s) if k == "md" else nbf.v4.new_code_cell(s) for k, s in CELLS]
    (ROOT / "docs/figures").mkdir(parents=True, exist_ok=True)
    if "--run" in sys.argv:
        ExecutePreprocessor(timeout=600, kernel_name="python3", resources={"metadata": {"path": str(ROOT / "src")}}).preprocess(
            nb, {"metadata": {"path": str(ROOT / "src")}})
    nbf.write(nb, ROOT / "src/eda.ipynb")


if __name__ == "__main__":
    main()
