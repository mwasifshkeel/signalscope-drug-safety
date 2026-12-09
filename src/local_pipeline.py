"""Run the Databricks notebooks on local Spark and Delta.

Rewrites the Databricks specific lines (catalog name, volume paths, CREATE VOLUME)
and executes the cells in order.
"""
import argparse
import os
import pathlib
import re
import shutil
import warnings

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

os.environ.setdefault("MPLBACKEND", "Agg")
warnings.filterwarnings("ignore", message="FigureCanvasAgg is non-interactive")
ROOT = pathlib.Path(__file__).resolve().parents[1]
NOTEBOOKS = ["00_ingest.py", "01_bronze.py", "02_silver.py", "03_gold.py", "04_ml.py", "05_checks.py", "06_export.py", "07_eda.py", "08_streaming.py"]


def get_spark(warehouse):
    builder = (SparkSession.builder.master("local[*]").appName("smogwatch")
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
               .config("spark.sql.warehouse.dir", str(warehouse))
               .config("spark.sql.session.timeZone", "Asia/Karachi")
               .config("spark.driver.memory", "4g")
               .config("spark.ui.showConsoleProgress", "false"))
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    register_existing(spark, pathlib.Path(warehouse))
    return spark


def register_existing(spark, warehouse):
    """Re-register Delta tables from an earlier run; the local catalog is in memory."""
    db = warehouse / "smogwatch.db"
    if not db.exists():
        return
    spark.sql("CREATE SCHEMA IF NOT EXISTS spark_catalog.smogwatch")
    for table in sorted(db.iterdir()):
        if (table / "_delta_log").exists():
            spark.sql(f"CREATE TABLE IF NOT EXISTS spark_catalog.smogwatch.{table.name} "
                      f"USING delta LOCATION '{table}'")


def localise(src, raw_dir, export_dir, stream_dir):
    src = src.replace('CAT = "workspace"', 'CAT = "spark_catalog"')
    src = src.replace('base = f"/Volumes/{CAT}/{SCH}/raw"', f'base = "{raw_dir}"')
    src = src.replace('out = f"/Volumes/{CAT}/{SCH}/exports"', f'out = "{export_dir}"')
    src = src.replace('root = f"/Volumes/{CAT}/{SCH}/stream"', f'root = "{stream_dir}"')
    src = re.sub(r'^spark\.sql\(f"CREATE VOLUME.*\n', "", src, flags=re.M)
    return src


def show(obj):
    """Stand-in for the Databricks display() function."""
    if hasattr(obj, "toPandas"):
        obj = obj.toPandas()
    print(obj.to_string(index=False) if hasattr(obj, "to_string") else obj)


def cells(src):
    for cell in src.split("# COMMAND ----------"):
        lines = cell.strip("\n").splitlines()
        if any(l.startswith("# MAGIC %sql") for l in lines):
            sql = "\n".join(l.replace("# MAGIC", "", 1).replace("%sql", "", 1)
                            for l in lines if l.startswith("# MAGIC")).replace("workspace.", "spark_catalog.")
            yield f'spark.sql("""{sql}""").show(40, False)'
        else:
            yield "\n".join(l for l in lines if not l.startswith("# MAGIC"))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--raw", default=str(ROOT / "data/raw"))
    p.add_argument("--exports", default=str(ROOT / "data/gold"))
    p.add_argument("--stream", default=str(ROOT / "data/stream"))
    p.add_argument("--warehouse", default=str(ROOT / "data/local_delta"))
    p.add_argument("--fresh", action="store_true", help="delete the local warehouse first")
    p.add_argument("--only", nargs="*", default=NOTEBOOKS)
    a = p.parse_args()
    if a.fresh:
        shutil.rmtree(a.warehouse, ignore_errors=True)
    spark = get_spark(a.warehouse)
    spark.sparkContext.setLogLevel("ERROR")
    for name in a.only:
        print(f"== {name}")
        src = localise((ROOT / "databricks" / name).read_text(), a.raw, a.exports, a.stream)
        scope = {"spark": spark, "display": show}
        for code in cells(src):
            exec(code, scope)
    spark.stop()


if __name__ == "__main__":
    main()
