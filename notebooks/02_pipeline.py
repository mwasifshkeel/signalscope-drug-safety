# Databricks notebook source
# MAGIC %md
# MAGIC # 02 Lakeflow declarative pipeline: bronze, silver, gold
# MAGIC Source code of the pipeline `signalscope_pipeline` (defined in databricks.yml). It does not run as a
# MAGIC normal notebook; the pipeline runs it.
# MAGIC
# MAGIC - Bronze: Auto Loader streams every `$` delimited FAERS file from the landing volume, as strings.
# MAGIC - Silver: AUTO CDC keeps the latest version of each case (FDA rule: latest caseversion wins) and applies
# MAGIC   the deleted case lists. A second AUTO CDC flow keeps the full version history as SCD type 2.
# MAGIC   Drug, reaction, outcome, indication and therapy rows are kept only for current case versions.
# MAGIC - Gold: one row per case, one row per case, suspect ingredient and reaction, and a quarterly summary.
# MAGIC
# MAGIC Expectations record data quality in the pipeline event log; `09_evidence` exports them.

# COMMAND ----------
from pyspark import pipelines as dp
from pyspark.sql import functions as F

LANDING = spark.conf.get("signalscope.landing")
FAERS_TABLES = {
    "demo": "Patient and report details, one row per case version",
    "drug": "Drugs reported per case version, with role (PS primary suspect, SS secondary suspect, C concomitant, I interacting)",
    "reac": "Reactions per case version as MedDRA preferred terms",
    "outc": "Outcomes per case version (DE death, LT life threatening, HO hospitalisation, DS disability, CA congenital anomaly, RI intervention, OT other serious)",
    "rpsr": "Report sources per case version",
    "ther": "Therapy start and end dates per drug",
    "indi": "Indications per drug as MedDRA preferred terms",
}


def tc(col, sql_type):
    return F.expr(f"try_cast(trim(`{col}`) AS {sql_type})")


def ymd(col):
    return F.expr(f"CAST(try_to_timestamp(CASE WHEN length(trim(`{col}`)) = 8 THEN trim(`{col}`) END, 'yyyyMMdd') AS DATE)")


def quarter_ord(col="quarter"):
    return (F.substring(col, 1, 4).cast("int") * 10 + F.substring(col, 6, 1).cast("int")).cast("long")


def with_source(df):
    return (df.withColumn("quarter", F.regexp_extract(F.col("_metadata.file_path"), r"(\d{4}q\d)", 1))
              .withColumn("source_file", F.col("_metadata.file_path"))
              .withColumn("ingested_at", F.current_timestamp()))


# COMMAND ----------
# MAGIC %md ## Bronze

# COMMAND ----------
def bronze(table, comment):
    @dp.table(name=f"brz_{table}", comment=f"Bronze FAERS {table.upper()}: {comment}. All columns as text.",
              table_properties={"quality": "bronze"})
    @dp.expect("has_primaryid", "primaryid IS NOT NULL")
    def _():
        df = (spark.readStream.format("cloudFiles")
              .option("cloudFiles.format", "csv")
              .option("cloudFiles.inferColumnTypes", "false")
              .option("cloudFiles.schemaEvolutionMode", "rescue")
              .option("sep", "$")
              .option("header", "true")
              .option("quote", "\u0000")
              .option("encoding", "ISO-8859-1")
              .load(f"{LANDING}/{table}"))
        df = with_source(df)
        return df.toDF(*[c.strip().lower() for c in df.columns])
    return _


for name, note in FAERS_TABLES.items():
    bronze(name, note)


@dp.table(name="brz_deleted", comment="Bronze FAERS deleted case ids, one file per quarter",
          table_properties={"quality": "bronze"})
@dp.expect_or_drop("numeric_caseid", "caseid RLIKE '^[0-9]+$'")
def brz_deleted():
    df = spark.readStream.format("cloudFiles").option("cloudFiles.format", "text").load(f"{LANDING}/deleted")
    return with_source(df.select(F.trim("value").alias("caseid")))


# COMMAND ----------
# MAGIC %md ## Silver: case versions with AUTO CDC

# COMMAND ----------
AGE_YEARS = (F.when(F.col("age_cod") == "YR", F.col("age_n"))
              .when(F.col("age_cod") == "DEC", F.col("age_n") * 10)
              .when(F.col("age_cod") == "MON", F.col("age_n") / 12)
              .when(F.col("age_cod") == "WK", F.col("age_n") / 52.18)
              .when(F.col("age_cod") == "DY", F.col("age_n") / 365.25)
              .when(F.col("age_cod") == "HR", F.col("age_n") / 8766))
WT_KG = (F.when(F.col("wt_cod") == "KG", F.col("wt_n"))
          .when(F.col("wt_cod") == "LBS", F.col("wt_n") * 0.4536))


@dp.temporary_view(name="case_feed", comment="Upserts from DEMO and deletes from the deleted lists, in one change feed")
@dp.expect_or_drop("valid_caseid", "caseid IS NOT NULL")
@dp.expect("plausible_age", "age_years IS NULL OR age_years BETWEEN 0 AND 120")
@dp.expect("plausible_weight", "wt_kg IS NULL OR wt_kg BETWEEN 0.2 AND 400")
@dp.expect("known_sex", "sex IS NULL OR sex IN ('M', 'F', 'UNK')")
@dp.expect("has_fda_date", "op = 'DELETE' OR fda_dt IS NOT NULL")
def case_feed():
    demo = (spark.readStream.table("brz_demo")
            .withColumn("age_n", tc("age", "double"))
            .withColumn("age_cod", F.upper(F.trim("age_cod")))
            .withColumn("wt_n", tc("wt", "double"))
            .withColumn("wt_cod", F.upper(F.trim("wt_cod")))
            .select(tc("caseid", "bigint").alias("caseid"),
                    tc("primaryid", "bigint").alias("primaryid"),
                    tc("caseversion", "int").alias("caseversion"),
                    F.trim("i_f_code").alias("i_f_code"),
                    ymd("event_dt").alias("event_dt"),
                    ymd("init_fda_dt").alias("init_fda_dt"),
                    ymd("fda_dt").alias("fda_dt"),
                    F.trim("rept_cod").alias("rept_cod"),
                    F.trim("mfr_sndr").alias("mfr_sndr"),
                    F.round(AGE_YEARS, 2).alias("age_years"),
                    F.trim("age_grp").alias("age_grp"),
                    F.upper(F.trim("sex")).alias("sex"),
                    F.round(WT_KG, 1).alias("wt_kg"),
                    F.trim("occp_cod").alias("occp_cod"),
                    F.trim("reporter_country").alias("reporter_country"),
                    F.trim("occr_country").alias("occr_country"),
                    "quarter",
                    (quarter_ord() * 1000 + F.least(tc("caseversion", "int"), F.lit(998))).alias("seq"),
                    F.lit("UPSERT").alias("op")))
    deletes = (spark.readStream.table("brz_deleted")
               .select(F.col("caseid").cast("bigint").alias("caseid"), "quarter",
                       (quarter_ord() * 1000 + 999).alias("seq"), F.lit("DELETE").alias("op")))
    return demo.unionByName(deletes, allowMissingColumns=True)


dp.create_streaming_table(
    name="slv_case",
    comment="Silver: current version of every FAERS case after applying newer versions and deletions (SCD type 1)",
    cluster_by=["caseid"],
    table_properties={"quality": "silver"},
)
dp.create_auto_cdc_flow(
    target="slv_case",
    source="case_feed",
    keys=["caseid"],
    sequence_by=F.col("seq"),
    apply_as_deletes=F.expr("op = 'DELETE'"),
    except_column_list=["op", "seq"],
    stored_as_scd_type=1,
)

dp.create_streaming_table(
    name="slv_case_history",
    comment="Silver: every version of every FAERS case with validity ranges (SCD type 2)",
    table_properties={"quality": "silver"},
)
dp.create_auto_cdc_flow(
    target="slv_case_history",
    source="case_feed",
    keys=["caseid"],
    sequence_by=F.col("seq"),
    apply_as_deletes=F.expr("op = 'DELETE'"),
    except_column_list=["op"],
    stored_as_scd_type=2,
    track_history_column_list=["primaryid", "caseversion", "quarter"],
)


# COMMAND ----------
# MAGIC %md ## Silver: child tables for current case versions only

# COMMAND ----------
def current(table):
    keep = spark.read.table("slv_case").select("primaryid")
    df = spark.read.table(table).withColumn("primaryid", tc("primaryid", "bigint"))
    return df.join(keep, "primaryid", "left_semi")


def clean_name(col):
    return F.upper(F.regexp_replace(F.trim(col), r"\s+", " "))


@dp.materialized_view(name="slv_drug", cluster_by=["ingredient_raw"],
                      comment="Silver drugs of current case versions. ingredient_raw is prod_ai, or the reported drug name when prod_ai is empty",
                      table_properties={"quality": "silver"})
@dp.expect_or_drop("known_role", "role_cod IN ('PS', 'SS', 'C', 'I')")
@dp.expect_or_drop("has_name", "ingredient_raw IS NOT NULL")
@dp.expect("has_prod_ai", "from_prod_ai")
def slv_drug():
    d = current("brz_drug")
    return d.select(
        "primaryid", tc("caseid", "bigint").alias("caseid"), tc("drug_seq", "int").alias("drug_seq"),
        F.trim("role_cod").alias("role_cod"), clean_name("drugname").alias("drugname"),
        clean_name("prod_ai").alias("prod_ai"),
        F.coalesce(clean_name("prod_ai"), clean_name("drugname")).alias("ingredient_raw"),
        clean_name("prod_ai").isNotNull().alias("from_prod_ai"),
        F.trim("route").alias("route"), F.trim("dose_form").alias("dose_form"),
        F.trim("dechal").alias("dechal"), F.trim("rechal").alias("rechal"), "quarter")


@dp.materialized_view(name="slv_reac", comment="Silver reactions (MedDRA preferred terms) of current case versions",
                      table_properties={"quality": "silver"})
@dp.expect_or_drop("has_pt", "pt IS NOT NULL AND pt <> ''")
def slv_reac():
    return current("brz_reac").select("primaryid", F.trim("pt").alias("pt"), "quarter").dropDuplicates(["primaryid", "pt"])


@dp.materialized_view(name="slv_outc", comment="Silver outcomes of current case versions",
                      table_properties={"quality": "silver"})
@dp.expect_or_drop("known_outcome", "outc_cod IN ('DE', 'LT', 'HO', 'DS', 'CA', 'RI', 'OT')")
def slv_outc():
    return current("brz_outc").select("primaryid", F.trim("outc_cod").alias("outc_cod")).dropDuplicates()


@dp.materialized_view(name="slv_indi", comment="Silver indications of current case versions",
                      table_properties={"quality": "silver"})
@dp.expect_or_drop("has_indication", "indi_pt IS NOT NULL")
def slv_indi():
    return current("brz_indi").select("primaryid", tc("indi_drug_seq", "int").alias("drug_seq"),
                                      F.trim("indi_pt").alias("indi_pt"))


@dp.materialized_view(name="slv_ther", comment="Silver therapy dates of current case versions",
                      table_properties={"quality": "silver"})
@dp.expect("start_before_end", "start_dt IS NULL OR end_dt IS NULL OR start_dt <= end_dt")
def slv_ther():
    return current("brz_ther").select("primaryid", tc("dsg_drug_seq", "int").alias("drug_seq"),
                                      ymd("start_dt").alias("start_dt"), ymd("end_dt").alias("end_dt"))


# COMMAND ----------
# MAGIC %md ## Gold

# COMMAND ----------
def token(col):
    return F.regexp_replace(F.upper(F.trim(col)), r"[^A-Z0-9]+", "_")


SUSPECT = F.col("role_cod").isin("PS", "SS")


@dp.materialized_view(name="gld_case", cluster_by=["quarter"],
                      comment="Gold: one row per current FAERS case with demographics, outcome flags and drug counts",
                      table_properties={"quality": "gold"})
@dp.expect("has_drugs", "n_drugs > 0")
@dp.expect("has_reactions", "n_reactions > 0")
def gld_case():
    case = spark.read.table("slv_case")
    outc = (spark.read.table("slv_outc").groupBy("primaryid").agg(
        *[F.max((F.col("outc_cod") == c).cast("int")).alias(n) for c, n in
          [("DE", "died"), ("LT", "life_threatening"), ("HO", "hospitalised"), ("DS", "disabled"),
           ("CA", "congenital_anomaly"), ("RI", "intervention"), ("OT", "other_serious")]]))
    drug = (spark.read.table("slv_drug").groupBy("primaryid").agg(
        F.count("*").alias("n_drugs"),
        F.sum(SUSPECT.cast("int")).alias("n_suspect"),
        F.sum((F.col("role_cod") == "C").cast("int")).alias("n_concomitant"),
        F.concat_ws(" ", F.array_sort(F.collect_set(F.when(SUSPECT, token("ingredient_raw"))))).alias("suspect_ingredients")))
    indi = (spark.read.table("slv_indi")
            .where(~F.lower("indi_pt").startswith("product used for unknown"))
            .groupBy("primaryid").agg(F.concat_ws(" ", F.array_sort(F.collect_set(token("indi_pt")))).alias("indications")))
    reac = spark.read.table("slv_reac").groupBy("primaryid").agg(F.count("*").alias("n_reactions"))
    df = (case.join(outc, "primaryid", "left").join(drug, "primaryid", "left")
          .join(indi, "primaryid", "left").join(reac, "primaryid", "left")
          .fillna(0, subset=["died", "life_threatening", "hospitalised", "disabled", "congenital_anomaly",
                             "intervention", "other_serious"]))
    serious = F.greatest(*[F.col(c) for c in ["died", "life_threatening", "hospitalised", "disabled",
                                               "congenital_anomaly", "intervention", "other_serious"]])
    return (df.withColumn("serious", serious)
              .withColumn("reporter_hcp", F.col("occp_cod").isin("MD", "PH", "OT", "HP").cast("int"))
              .withColumn("reporter_us", (F.col("reporter_country") == "US").cast("int")))


@dp.materialized_view(name="gld_drug_event", cluster_by=["ingredient_raw", "pt"],
                      comment="Gold: one row per case, suspect ingredient and reaction, with days from therapy start to event",
                      table_properties={"quality": "gold"})
@dp.expect("onset_not_negative", "onset_days IS NULL OR onset_days >= 0")
def gld_drug_event():
    case = spark.read.table("slv_case").select("primaryid", "event_dt", "quarter")
    drug = spark.read.table("slv_drug").where(SUSPECT).select("primaryid", "drug_seq", "ingredient_raw", "from_prod_ai")
    ther = spark.read.table("slv_ther").groupBy("primaryid", "drug_seq").agg(F.min("start_dt").alias("start_dt"))
    reac = spark.read.table("slv_reac").select("primaryid", "pt")
    d = (drug.join(ther, ["primaryid", "drug_seq"], "left").join(case, "primaryid")
         .withColumn("onset_days", F.datediff("event_dt", "start_dt"))
         .groupBy("primaryid", "ingredient_raw", "quarter")
         .agg(F.min("onset_days").alias("onset_days"), F.max("from_prod_ai").alias("from_prod_ai")))
    return d.join(reac, "primaryid")


@dp.materialized_view(name="gld_quarter_summary",
                      comment="Gold: reports, seriousness and reporter mix per FAERS quarter",
                      table_properties={"quality": "gold"})
def gld_quarter_summary():
    return (spark.read.table("gld_case").groupBy("quarter").agg(
        F.count("*").alias("cases"),
        F.round(F.avg("serious") * 100, 2).alias("serious_pct"),
        F.round(F.avg("died") * 100, 2).alias("death_pct"),
        F.round(F.avg("reporter_hcp") * 100, 2).alias("hcp_reported_pct"),
        F.round(F.avg("reporter_us") * 100, 2).alias("us_reported_pct"),
        F.round(F.avg("n_drugs"), 2).alias("avg_drugs_per_case"),
        F.round(F.expr("percentile_approx(age_years, 0.5)"), 1).alias("median_age")))
