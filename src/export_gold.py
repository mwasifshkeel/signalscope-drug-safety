"""Export gld_daily_city from the local Delta warehouse to data/gold CSV files.

The last 30 days go to a second file used for the incremental Snowflake demo.
"""
import pathlib
import sys

import pandas as pd

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from local_pipeline import get_spark  # noqa: E402

COLS = ["city", "d", "pm25_mean", "pm25_max", "aqi_max", "wind_mean", "rh_mean",
        "t_min", "rain_sum", "n_hours", "unhealthy", "unhealthy_next"]


def main():
    spark = get_spark(ROOT / "data/local_delta")
    spark.sparkContext.setLogLevel("ERROR")
    df = spark.table("spark_catalog.smogwatch.gld_daily_city").select(*COLS).toPandas()
    df = df.sort_values(["city", "d"])
    df["d"] = df["d"].astype(str)
    for c in ("n_hours", "unhealthy", "unhealthy_next"):
        df[c] = df[c].astype("Int64")
    cut = str((pd.to_datetime(df["d"].max()) - pd.Timedelta(days=29)).date())
    out = ROOT / "data/gold"
    out.mkdir(exist_ok=True)
    df[df["d"] < cut].round(4).to_csv(out / "gld_daily_city.csv", index=False)
    df[df["d"] >= cut].round(4).to_csv(out / "gld_daily_city_increment.csv", index=False)
    df.round(4).to_csv(out / "gld_daily_city_full.csv", index=False)
    print(len(df), "rows, increment from", cut)
    spark.stop()


if __name__ == "__main__":
    main()
