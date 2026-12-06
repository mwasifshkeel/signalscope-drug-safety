"""Download hourly air quality and weather for eight Pakistani cities from Open-Meteo.

One CSV per source, city and year goes to data/raw and is never edited afterwards.
Existing files are skipped, so the script can be rerun safely.
"""
import argparse
import logging
import pathlib
import time

import pandas as pd
import requests

CITIES = {
    "lahore": (31.5497, 74.3436),
    "faisalabad": (31.4504, 73.1350),
    "multan": (30.1575, 71.5249),
    "islamabad": (33.6844, 73.0479),
    "rawalpindi": (33.5651, 73.0169),
    "peshawar": (34.0151, 71.5249),
    "karachi": (24.8607, 67.0011),
    "quetta": (30.1798, 66.9750),
}

SOURCES = {
    "aq": (
        "https://air-quality-api.open-meteo.com/v1/air-quality",
        "pm2_5,pm10,nitrogen_dioxide,ozone,dust,aerosol_optical_depth,us_aqi",
    ),
    "wx": (
        "https://archive-api.open-meteo.com/v1/archive",
        "temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m,wind_direction_10m",
    ),
}

LAST_DAY = "2026-11-30"
log = logging.getLogger("ingest")


def date_range(tag, year):
    start = f"{year}-08-01" if (tag == "aq" and year == 2022) else f"{year}-01-01"
    end = LAST_DAY if year == 2026 else f"{year}-12-31"
    return start, end


def fetch(url, params, retries=4):
    for attempt in range(retries):
        r = requests.get(url, params=params, timeout=90)
        if r.status_code == 200:
            return r.json()
        log.warning("status %s, retry %s", r.status_code, attempt + 1)
        time.sleep(5 * (attempt + 1))
    r.raise_for_status()


def run(out_dir, cities, years, delay):
    out_dir.mkdir(parents=True, exist_ok=True)
    for tag, (url, hourly) in SOURCES.items():
        for city in cities:
            lat, lon = CITIES[city]
            for year in years:
                path = out_dir / f"{tag}_{city}_{year}.csv"
                if path.exists():
                    continue
                start, end = date_range(tag, year)
                params = dict(latitude=lat, longitude=lon, start_date=start, end_date=end,
                              hourly=hourly, timezone="Asia/Karachi")
                df = pd.DataFrame(fetch(url, params)["hourly"])
                df.insert(0, "city", city)
                df.to_csv(path, index=False)
                log.info("%s rows=%s", path.name, len(df))
                time.sleep(delay)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--out", default="data/raw", type=pathlib.Path)
    p.add_argument("--cities", nargs="+", default=list(CITIES), choices=list(CITIES))
    p.add_argument("--years", nargs="+", type=int, default=list(range(2022, 2027)))
    p.add_argument("--delay", type=float, default=1.0)
    a = p.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    run(a.out, a.cities, a.years, a.delay)


if __name__ == "__main__":
    main()
