# Databricks notebook source
# MAGIC %md
# MAGIC # 01 Ingest one FAERS quarter
# MAGIC Downloads the FDA FAERS quarterly ASCII zip for one quarter and lands each table as its own file:
# MAGIC `landing/faers/<table>/<quarter>.txt`. Auto Loader in the pipeline picks the files up from there.
# MAGIC
# MAGIC The job runs this notebook once per quarter through a for-each task. A quarter whose files are
# MAGIC already in the volume is skipped, so files uploaded from a laptop (scripts/get_data.py) are reused.

# COMMAND ----------
import os
import re
import shutil
import tempfile
import time
import zipfile

import requests

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "signalscope")
dbutils.widgets.text("quarter", "2026q3")

CAT = dbutils.widgets.get("catalog")
SCH = dbutils.widgets.get("schema")
QUARTER = dbutils.widgets.get("quarter").lower()
assert re.fullmatch(r"\d{4}q[1-4]", QUARTER), f"bad quarter {QUARTER}"

LANDING = f"/Volumes/{CAT}/{SCH}/landing/faers"
URL = f"https://fis.fda.gov/content/Exports/faers_ascii_{QUARTER}.zip"
TABLES = ["demo", "drug", "reac", "outc", "rpsr", "ther", "indi", "deleted"]


def target(table):
    return f"{LANDING}/{table}/{QUARTER}.txt"


# COMMAND ----------
present = [t for t in TABLES if os.path.exists(target(t))]
if len(present) == len(TABLES):
    print(f"{QUARTER}: all {len(TABLES)} files already landed, nothing to do")
    dbutils.notebook.exit("skipped")

# COMMAND ----------

tmp = tempfile.mkdtemp()
zpath = f"{tmp}/{QUARTER}.zip"
t0 = time.time()

try:
    with requests.get(URL, stream=True, timeout=120) as r:
        r.raise_for_status()

        with open(zpath, "wb") as f:
            for chunk in r.iter_content(chunk_size=1 << 20):
                if chunk:
                    f.write(chunk)

except requests.RequestException as e:
    raise RuntimeError(
        f"Could not download {URL}: {e}\n"
        "Serverless outbound access may not include fis.fda.gov. "
        "Run scripts/get_data.py on a laptop to download "
        "and upload the files, then rerun this task."
    )

size = os.path.getsize(zpath)

assert zipfile.is_zipfile(zpath), (
    f"{QUARTER}: downloaded file is not a valid ZIP"
)

print(f"downloaded {size / 1e6:.1f} MB in {time.time() - t0:.0f}s")
print("ZIP validation passed")


# COMMAND ----------
pattern = re.compile(r"(DEMO|DRUG|REAC|OUTC|RPSR|THER|INDI)\d{2}Q\d\.TXT$|DELETE.*\.TXT$", re.I)
landed = {}
with zipfile.ZipFile(zpath) as z:
    for info in z.infolist():
        base = os.path.basename(info.filename)
        m = pattern.search(base)
        if not m:
            continue
        table = (m.group(1) or "deleted").lower()
        os.makedirs(f"{LANDING}/{table}", exist_ok=True)
        with z.open(info) as src, open(target(table), "wb") as dst:
            shutil.copyfileobj(src, dst, length=1 << 20)
        landed[table] = info.file_size
shutil.rmtree(tmp)

missing = set(TABLES) - set(landed)
assert not missing, f"{QUARTER}: zip had no file for {sorted(missing)}"
for table, n in sorted(landed.items()):
    print(f"{QUARTER} {table:<8} {n / 1e6:8.1f} MB")
dbutils.notebook.exit("landed")
