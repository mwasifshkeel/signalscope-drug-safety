# Smog and Heat Watch Pakistan: Runbook

How to take this repo from code to a working project in one day, and what to save along the way so the final report can be written from your own results.

Almost all of the work runs on Databricks:
- ingest
- bronze, silver and gold
- checks and the model
- EDA and the charts
- the dashboard and the export

Only a few things stay off the platform:
- **Your laptop:** a browser, plus two small steps that are local by design (the Postgres cross-check and the optional Kafka demo).
- **Windows PC:** Power BI Desktop.
- **Snowflake:** the serving warehouse.

Nothing here needs a card. Databricks Free Edition has quotas instead of a bill. The Snowflake trial runs on free credits.

## 0. Today at a glance

| Block | Step | Where | Time |
| --- | --- | --- | --- |
| 1 | Repo and light local setup (section 2) | Laptop | 10 min |
| 2 | Databricks: import notebooks, ingest (section 3) | Databricks | 20 min |
| 3 | Databricks: pipeline, checks, model, Job, dashboard, export (section 4) | Databricks | 2 h |
| 4 | Databricks: EDA notebook (section 5) | Databricks | 20 min |
| 5 | Snowflake: setup, stream, task, two loads (section 6) | Snowflake | 1 h |
| 6 | Postgres cross-check (section 7) | Laptop | 15 min |
| 7 | Power BI (section 8) | Windows | 1.5 h |
| 8 | Kafka demo, optional (section 9) | Laptop | 30 min |
| 9 | Clean rerun, shutdown, secrets scan (sections 10 and 11) | Databricks, Snowflake | 30 min |
| 10 | Send me the results (section 12) | Laptop | 15 min |

Keep two folders in the repo for evidence as you go:

```bash
mkdir -p results docs/screenshots docs/figures
```

- Text output goes into `results/` with the file names given in each step (paste the output into a text file).
- Screenshots go into `docs/screenshots/` with the names given.

On Fedora, Shift+PrtScn lets you select an area and saves to ~/Pictures/Screenshots. On Windows, use Win+Shift+S, then paste into Paint and save as PNG.

Section 12 lists every file I need back.

---

## 1. Accounts to have open

| Account | Where | Notes |
| --- | --- | --- |
| Databricks Free Edition | https://www.databricks.com/learn/free-edition | Sign up with Google or email. No card |
| Snowflake trial | https://signup.snowflake.com | Edition: Standard. Cloud: AWS. Region: Asia Pacific (Mumbai) or the closest one listed. No card. The 30 day clock starts now, so sign up when you reach section 6 |
| Microsoft account | for the Microsoft Store on Windows | Only needed to install Power BI Desktop |

Keep your Snowflake username and password in a password manager or a local `.env` file (already in .gitignore). Never put them in code, commits or screenshots.

---

## 2. Local setup (laptop, light)

The laptop only needs the packages for the Postgres check, the Kafka demo and the ingest fallback:

```bash
cd ~/Music/pads-project
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
```

No Spark and no Java are needed unless you use the local fallback in 4.8.

---

## 3. Databricks: import the notebooks and ingest

### 3.1 Find your catalog name

1. Log in. In the left sidebar open **Catalog**.
2. You should see a catalog called `workspace`. If it has a different name, you need to change `CAT = "workspace"` at the top of every notebook in `databricks/`, and also `workspace.` in the SQL cell at the end of `03_gold.py`.

### 3.2 Import the notebooks

1. In the sidebar open **Workspace > Home** (your user folder).
2. Use the kebab menu (three dots) or right-click, then **Create > Folder**. Name it `smogwatch`.
3. Open the folder, then use the menu **Import > File**.
4. Select every file in the repo's `databricks/` folder:
   - `00_ingest.py`
   - `01_bronze.py`
   - `02_silver.py`
   - `03_gold.py`
   - `04_ml.py`
   - `04_ml_sklearn.py`
   - `05_checks.py`
   - `06_export.py`
   - `07_eda.py`

They start with `# Databricks notebook source`, so they import as notebooks with cells. If the dialog only takes one file at a time, repeat it for each file.

The alternative is a Git folder: push the repo to GitHub, then use **Workspace > Create > Git folder** with the repo URL. With a Git folder, edits you make in Databricks can be committed straight back to the repo.

### 3.3 Run the ingest notebook

1. Open **00_ingest**.
2. Click **Connect** at the top and pick **Serverless**.
3. Click **Run all**.

The notebook creates the schema `workspace.smogwatch` and the volume `raw`. It then makes 80 calls to Open-Meteo (8 cities x 5 years x 2 sources, 1 second apart) and writes one CSV per call into the volume. Expect 4 to 6 minutes. The last cell prints the file count and the data rows per source.

**Expect:** 80 files, and a row count for `aq` and for `wx`.

**Save:** the whole output to `results/R01_ingest.txt`.

**Screenshot:** `docs/screenshots/01_volume_raw.png`. Take it in **Catalog > workspace > smogwatch > Volumes > raw**, showing the files.

**If the notebook fails** with a connection error, timeout or `NameResolutionError`: Free Edition is blocking outbound internet to Open-Meteo. In that case:

1. On the laptop run `.venv/bin/python src/ingest.py`. It writes the same 80 files to data/raw in about 4 minutes.
2. In Databricks go to **Catalog > workspace > smogwatch > Volumes > raw > Upload to this volume** and drag in all 80 files.
3. Run 00_ingest again. It skips files that already exist and just prints the counts.
4. Write in R01 that you used the fallback. It is a good point for the lessons slide.

---

## 4. Databricks: pipeline, checks, model, Job, dashboard, export

### 4.1 Run the notebooks one by one

Open each notebook, attach **Serverless**, **Run all**, and copy the printed output into the results file listed below.

| Notebook | What it does | Expect | Save output to |
| --- | --- | --- | --- |
| 01_bronze | Reads all CSVs as strings, adds load_ts and source_file, writes brz_aq and brz_wx | Two counts, equal to R01 | results/R02_bronze.txt |
| 02_silver | Casts types, drops duplicates, inner join on city and hour, negative PM2.5 to null, writes slv_hourly partitioned by city | One count | results/R03_silver.txt |
| 03_gold | Daily aggregates per city, unhealthy flag (US AQI 151 or above), next-day label, writes gld_daily_city; last cell is the winter query | One count plus a table of city, season, unhealthy days, avg PM2.5 | results/R04_gold.txt (also download the table as CSV from the result's download icon, saved as results/R04_winter.csv) |
| 04_ml | MLlib logistic regression vs "tomorrow equals today" baseline, time split at 2025-07-01 | train and test counts, two lines with precision, recall, AUC | results/R05_ml.txt |
| 05_checks | Checks T1 to T6 | 7 lines PASS, "gold rows (for T7): N", "7/7 passed" | results/R06_checks.txt |
| 06_export | Writes three CSVs to a new `exports` volume | three file names with row counts, and the increment start date | results/R07_export.txt |

If **04_ml** fails with an error about MLlib or `pyspark.ml` not being supported on serverless, run **04_ml_sklearn** instead. It uses the same features, split and baseline with scikit-learn. Save its output as R05_ml.txt and write at the top which notebook you used.

**Screenshots:**
- `docs/screenshots/02_catalog_tables.png`: Catalog > workspace > smogwatch showing the five tables and two volumes.
- `docs/screenshots/03_checks.png`: the output of 05_checks.

### 4.2 Look at a table's Delta history (for the "platform features" slide)

In the SQL Editor run:

```sql
DESCRIBE HISTORY workspace.smogwatch.gld_daily_city;
DESCRIBE DETAIL workspace.smogwatch.slv_hourly;
```

DESCRIBE HISTORY lists every write as a version, so you can say time travel exists. DESCRIBE DETAIL shows the partition column (city), numFiles and sizeInBytes.

**Screenshot:** `docs/screenshots/04_delta_history.png`.

### 4.3 Create the Job

1. Sidebar: **Jobs & Pipelines > Create > Job**.
2. Name the job `smogwatch_pipeline`.
3. Add the first task:
   - Task name: `ingest`
   - Type: Notebook
   - Source: Workspace
   - Path: smogwatch/00_ingest
   - Compute: Serverless

   It skips files that already exist, so on a rerun it only checks the volume. If you used the laptop fallback in 3.3, leave this task out and start the Job at bronze.
4. Click **Add task > Notebook** and add `bronze` (01_bronze), with **Depends on** set to `ingest`.
5. Add `silver` (02_silver), depends on `bronze`.
6. Add `gold` (03_gold), depends on `silver`.
7. Add `checks` (05_checks), depends on `gold`. The checks notebook ends with an assert, so the Job turns red if any check fails.
8. Add `export` (06_export), depends on `checks`. The export only runs when the checks pass.

This gives six tasks in a chain. They run one at a time, which stays inside the Free Edition limit of 5 concurrent tasks. Keep ML and EDA out of the Job: they are analysis, not part of the refresh.

Then:

9. Click **Run now**. Wait for all six tasks to turn green, which takes a few minutes.
10. Add a schedule: in the right panel go to **Schedules & Triggers > Add trigger > Scheduled**. Switch to the advanced (cron) view and set a time about 10 minutes from now, time zone Asia/Karachi. Save.
11. After the scheduled run finishes, open the trigger and click **Pause**, so it does not keep running.

**Screenshots:**
- `docs/screenshots/05_job_graph.png`: the task graph.
- `docs/screenshots/06_job_runs.png`: the Runs tab showing the manual run and the scheduled run, both green.

### 4.4 Build the Databricks dashboard

1. Sidebar: **Dashboards > Create dashboard**. Name it `Smog Watch`.
2. Open the **Data** tab. Click **Create from SQL** for each dataset below and name it as shown.

`ds_winter`

```sql
SELECT city,
       CASE WHEN month(d) >= 10 THEN year(d) ELSE year(d) - 1 END AS season,
       SUM(unhealthy) AS unhealthy_days,
       ROUND(AVG(pm25_mean), 1) AS avg_pm25
FROM workspace.smogwatch.gld_daily_city
WHERE month(d) IN (10, 11, 12, 1)
GROUP BY ALL
```

`ds_monthly`

```sql
SELECT city, date_trunc('month', d) AS month,
       ROUND(AVG(pm25_mean), 1) AS avg_pm25, SUM(unhealthy) AS unhealthy_days
FROM workspace.smogwatch.gld_daily_city
GROUP BY ALL
```

`ds_kpi`

```sql
SELECT COUNT(DISTINCT city) AS cities, COUNT(*) AS city_days,
       SUM(unhealthy) AS unhealthy_days, ROUND(AVG(pm25_mean), 1) AS avg_pm25,
       MAX(d) AS last_day
FROM workspace.smogwatch.gld_daily_city
```

`ds_latest`

```sql
SELECT city, d, ROUND(pm25_mean, 1) AS pm25_mean, aqi_max, unhealthy
FROM workspace.smogwatch.gld_daily_city
WHERE d >= date_sub((SELECT MAX(d) FROM workspace.smogwatch.gld_daily_city), 6)
ORDER BY d DESC, aqi_max DESC
```

3. Open the **Canvas** tab and add these widgets with **Add a visualization**:

| Widget | Dataset | Type | Fields |
| --- | --- | --- | --- |
| Four counters across the top | ds_kpi | Counter | cities, city_days, unhealthy_days, avg_pm25 (one widget each) |
| Unhealthy days per winter | ds_winter | Bar | X: city; Y: unhealthy_days; Color: season |
| Monthly PM2.5 | ds_monthly | Line | X: month; Y: avg_pm25; Color: city |
| Last 7 days | ds_latest | Table | all columns |

Add a text widget with a title and one line saying the data is CAMS modelled estimates.

4. Click **Publish**.

**Screenshot:** `docs/screenshots/07_dashboard.png`, the whole dashboard. If there is an export to PDF option, save that too as `docs/screenshots/07_dashboard.pdf`.

### 4.5 Storage and timing comparison (Phase 6)

In the SQL Editor, run each pair and note the duration shown under the results.

```sql
-- size of each layer
DESCRIBE DETAIL workspace.smogwatch.brz_aq;
DESCRIBE DETAIL workspace.smogwatch.brz_wx;
DESCRIBE DETAIL workspace.smogwatch.slv_hourly;
DESCRIBE DETAIL workspace.smogwatch.gld_daily_city;

-- the same daily question asked of silver and of gold
SELECT city, to_date(ts) AS d, AVG(pm2_5) AS pm25_mean
FROM workspace.smogwatch.slv_hourly
GROUP BY ALL;

SELECT city, d, pm25_mean
FROM workspace.smogwatch.gld_daily_city;
```

Run each timing query twice and use the second run, because the first one warms up the warehouse.

Write `results/R10_storage.txt` with:
- sizeInBytes and numFiles for the four tables
- the raw CSV size printed at the end of 00_ingest (already in R01)
- the two query durations

### 4.6 Download the gold export

06_export already ran in 4.1 and in the Job. The CSVs have to leave the platform here, because Snowflake, Postgres and Power BI need them as files.

1. Go to **Catalog > workspace > smogwatch > Volumes > exports**.
2. Download all three files:
   - `gld_daily_city.csv`: everything except the last 30 days, for the first Snowflake load.
   - `gld_daily_city_increment.csv`: the last 30 days, for the stream and task demo.
   - `gld_daily_city_full.csv`: everything, for Postgres and the Power BI fallback.
3. Put them in `data/gold/` in the repo:

```bash
mkdir -p data/gold
mv ~/Downloads/gld_daily_city*.csv data/gold/
wc -l data/gold/*.csv >> results/R07_export.txt
```

4. Copy `gld_daily_city_full.csv` to the Windows PC too (USB, Google Drive, or download it there from the same volume page). It is the fallback if Power BI cannot connect to Snowflake.

### 4.7 Keep the winter result for the dashboard and report

If you did not already save it in 4.1, rerun the last cell of 03_gold and download the result as CSV to `results/R04_winter.csv`.

### 4.8 Fallback: run everything locally

Only use this if Databricks is down or a quota runs out. The same notebooks run on local Spark and Delta. This needs Java 17 or 21, because Fedora's Java 25 makes PySpark fail with `JAVA_GATEWAY_EXITED`. A JDK 21 is already at `~/.local/jdk21`; on a fresh machine run `conda create -y -p ~/.local/jdk21 -c conda-forge openjdk=21`.

```bash
.venv/bin/pip install -r requirements-fallback.txt
export JAVA_HOME=~/.local/jdk21 PATH=~/.local/jdk21/bin:$PATH
.venv/bin/python src/local_pipeline.py --fresh
```

This covers everything from ingest to EDA:
- Ingest writes to data/raw.
- Delta tables go to data/local_delta.
- The gold CSVs and figures go to data/gold.
- Every notebook's output prints to the terminal.

If you use this route, tell me, because the report has to say so.

---

## 5. EDA notebook (Databricks)

1. Open **07_eda**, attach Serverless and click **Run all**.

It reads slv_hourly and gld_daily_city. Spark does the heavy aggregation (summary statistics, missing values, IQR percentiles per city, month by city means, unhealthy days per season). Only small results and a sample come back to pandas for the charts and the tests.

**It shows:**
- the summary table and missing value percentages
- PM2.5 distribution (raw and log) and its skew
- IQR fence and percent of hours above it, per city, with a box plot
- Spearman correlation of PM2.5 with wind, humidity, temperature and rain, for all months and for November to January
- Lahore against Karachi in November: medians, means, Mann-Whitney U, Welch t-test, Cliff's delta
- month by city heatmap of mean PM2.5
- unhealthy days per smog season

The five charts are also written to **Volumes > exports > figures**.

2. Save the evidence:
   - Use **File > Export > HTML** on the notebook (this keeps all outputs) and save it as `results/R08_eda.html`.
   - Download the five PNGs from **exports > figures** into `docs/figures/`.
   - Do the same HTML export for 04_ml (or 04_ml_sklearn) and 05_checks, saved as `results/R05_ml.html` and `results/R06_checks.html`. Then I have the exact outputs as Databricks printed them.

---

## 6. Snowflake (supporting warehouse)

### 6.1 Sign up and find your account URL

1. Sign up at https://signup.snowflake.com:
   - Edition: Standard
   - Cloud: AWS
   - Region: the closest Asia region
2. Activate the account from the email and set a username and password. If it asks you to enrol in MFA, do it.
3. In Snowsight, click your name at the bottom left, then **Account > View account details** (or **Connect a tool to Snowflake**). Copy the **Account URL**. It looks like `abc12345.ap-south-1.aws.snowflakecomputing.com` or `orgname-accountname.snowflakecomputing.com`.
4. Write the URL down for Power BI. It is not a secret, but keep the password out of everything.

### 6.2 Run the setup scripts

1. In Snowsight open **Projects > Workspaces** (or **Worksheets**) and click **+** to create a **SQL File / SQL Worksheet**.
2. Set the role to **ACCOUNTADMIN** at the top.
3. Paste and run the scripts in this order. Use **Run All** (Ctrl+Shift+Enter) for a whole script.

| Order | Script | What happens |
| --- | --- | --- |
| 1 | snowflake/01_setup.sql | Database SMOGWATCH_DB, schema CORE, XSMALL warehouse that suspends after 60 s, tables STG_DAILY and CUR_DAILY |
| 2 | snowflake/02_load.sql, only Part A (down to `LIST @GOLD_STAGE;`) | File format and internal stage GOLD_STAGE |
| 3 | snowflake/03_stream_task.sql | Stream on STG_DAILY, task that merges stream rows into CUR_DAILY every 5 min when the stream has data, then resumes it |

The stream must exist **before** the first load, otherwise it will not see those rows. That is why script 03 runs before the COPY in Part B.

### 6.3 Upload the gold files to the stage

1. Go to **Data > Database Explorer** (or **Catalog**), then **SMOGWATCH_DB > CORE > Stages > GOLD_STAGE**.
2. Click **+ Files** and upload `gld_daily_city.csv` and `gld_daily_city_increment.csv` from data/gold.
3. Back in the worksheet, run `LIST @GOLD_STAGE;`. Both files should appear.

If the stage upload button is missing in your Snowsight version, use the table route instead:

1. Open **STG_DAILY > Load Data**.
2. Pick the file and set the file format to CSV with "skip first line" (header), fields optionally enclosed by double quotes.
3. Do this for file 1 now and file 2 in 6.5, then continue with the EXECUTE TASK steps.

### 6.4 First load (Part B of 02_load.sql)

```sql
COPY INTO STG_DAILY FROM @GOLD_STAGE FILES = ('gld_daily_city.csv');
EXECUTE TASK T_MERGE_DAILY;
```

EXECUTE TASK runs the task once now instead of waiting 5 minutes. Wait about a minute, then run:

```sql
SELECT COUNT(*) AS cur_rows FROM CUR_DAILY;
```

**Expect:** the same number of rows as gld_daily_city.csv has data lines.

**Save:** the COPY result (rows_loaded) and this count to `results/R11_snowflake.txt`.

### 6.5 Incremental load, the demo (Part C)

```sql
COPY INTO STG_DAILY FROM @GOLD_STAGE FILES = ('gld_daily_city_increment.csv');
SELECT SYSTEM$STREAM_HAS_DATA('STG_DAILY_STRM') AS stream_has_data;   -- TRUE
EXECUTE TASK T_MERGE_DAILY;
```

Wait about a minute, then run:

```sql
SELECT COUNT(*) AS cur_rows, MAX(d) AS last_day FROM CUR_DAILY;
SELECT SYSTEM$STREAM_HAS_DATA('STG_DAILY_STRM') AS stream_has_data;   -- FALSE, consumed
SELECT name, state, scheduled_time, completed_time, error_message
FROM TABLE(INFORMATION_SCHEMA.TASK_HISTORY(TASK_NAME => 'T_MERGE_DAILY'))
ORDER BY scheduled_time DESC LIMIT 10;
```

**Expect:**
- cur_rows equals the full gold count from 05_checks.
- last_day is the last day of data.
- The task history shows SUCCEEDED runs.

**Save:** append all outputs to `results/R11_snowflake.txt`.

**Screenshot:** `docs/screenshots/08_snowflake_task_history.png`.

For the live demo you repeat this part: truncate both tables, load file 1, then show file 2 arriving. See section 13.

### 6.6 Validation queries

Run `snowflake/04_validate.sql`. Copy all four results to `results/R12_validate_snowflake.txt`.

### 6.7 Credits used

**Admin > Cost Management** (or **Admin > Usage**) shows credits used. Note the number in `results/R11_snowflake.txt`. It should be a fraction of one credit.

### 6.8 Suspend when done for the day

```sql
ALTER TASK T_MERGE_DAILY SUSPEND;
ALTER WAREHOUSE SMOGWATCH_WH SUSPEND;
```

Resume the task (`ALTER TASK T_MERGE_DAILY RESUME;`) before the demo. Power BI resumes the warehouse by itself when it queries.

---

## 7. Postgres cross-check (laptop)

Postgres stands in for a managed cloud database (Azure SQL, Amazon RDS). Fedora has podman, and the script uses podman, docker, or a conda postgres, whichever it finds.

```bash
./postgres/setup.sh | tee results/R13_postgres.txt
PGHOST=localhost PGPASSWORD=localonly .venv/bin/python postgres/validate.py | tee -a results/R13_postgres.txt
```

`localonly` is a throwaway password for a container bound to your own machine. It is fine in the repo and should be described that way in the report.

If you use the conda postgres instead of a container, the second command is `PGHOST=/tmp .venv/bin/python postgres/validate.py`.

**T7:** the gold row count from 05_checks, `cur_rows` from Snowflake and the count here must be identical. The four validation queries must also match R12.

---

## 8. Power BI Desktop (Windows PC)

### 8.1 Install

1. Open the Microsoft Store and search for **Power BI Desktop**. Install it (free). Alternatively, download it from https://www.microsoft.com/power-bi/desktop.
2. Open it. You can close the sign-in prompt, because publishing to the Power BI service is not needed.

### 8.2 Connect to Snowflake

1. Make sure the task has run and CUR_DAILY is full.
2. **Home > Get data > More... > Database > Snowflake > Connect.**
3. Fill in:
   - Server: your account URL from 6.1, without `https://`
   - Warehouse: `SMOGWATCH_WH`
   - Under Advanced options, Role: `ACCOUNTADMIN`
   - Data connectivity mode: **Import**
4. Authentication: **Snowflake**, with your username and password. If MFA is on, approve the push on your phone when it asks.
5. In the Navigator, open **SMOGWATCH_DB > CORE**, tick **CUR_DAILY**, and click **Transform Data**.

If the connection fails (MFA, network, driver), use **Get data > Text/CSV** with `gld_daily_city_full.csv` instead. The column names will be lower case, so adjust the names below. Say in the report that Power BI read the export.

**Screenshot:** `docs/screenshots/09_pbi_navigator.png`, the Navigator showing CUR_DAILY.

### 8.3 Power Query (Transform Data window)

Snowflake returns upper-case column names: CITY, D, PM25_MEAN and so on.

1. Set the types:
   - D: Date
   - CITY: Text
   - PM25_MEAN, PM25_MAX, AQI_MAX, WIND_MEAN, RH_MEAN, T_MIN, RAIN_SUM: Decimal number
   - N_HOURS, UNHEALTHY, UNHEALTHY_NEXT: Whole number
2. Rename the query to `daily`.
3. **Close & Apply.**

### 8.4 Calculated columns

In **Data view**, select the `daily` table, then use **Table tools > New column** for each line:

```DAX
City = UPPER(LEFT(daily[CITY], 1)) & MID(daily[CITY], 2, 50)
Season = IF(MONTH(daily[D]) >= 10, YEAR(daily[D]), YEAR(daily[D]) - 1)
Season Label = FORMAT(daily[Season], "0") & "-" & RIGHT(FORMAT(daily[Season] + 1, "0"), 2)
Period = IF(MONTH(daily[D]) IN {10, 11, 12, 1}, "Smog season (Oct to Jan)", "Rest of year")
Month Start = DATE(YEAR(daily[D]), MONTH(daily[D]), 1)
Month Name = FORMAT(daily[D], "MMM")
Month Num = MONTH(daily[D])
```

Select **Month Name**, then **Column tools > Sort by column > Month Num**.

### 8.5 Measures

Use **Home > New measure** for each line:

```DAX
Days = COUNTROWS(daily)
Unhealthy Days = SUM(daily[UNHEALTHY])
Unhealthy Share = DIVIDE([Unhealthy Days], [Days])
Avg PM2.5 = AVERAGE(daily[PM25_MEAN])
Peak AQI = MAX(daily[AQI_MAX])
Avg Wind = AVERAGE(daily[WIND_MEAN])
Avg Humidity = AVERAGE(daily[RH_MEAN])
Last Day = MAX(daily[D])
WHO Multiple = DIVIDE([Avg PM2.5], 15)
```

Formatting:
- Unhealthy Share: Percentage, 0 decimals.
- Avg PM2.5, Avg Wind, Avg Humidity, WHO Multiple: 1 decimal.

The WHO 2021 guideline for 24-hour PM2.5 is 15 ug/m3. Cite it if you show WHO Multiple.

### 8.6 Page 1: Overview

Rename the page to **Overview**.

| Visual | Fields | Notes |
| --- | --- | --- |
| Slicer | City | Style: Dropdown, multi-select on |
| Slicer | Season Label | Dropdown |
| 4 Cards | Days, Unhealthy Days, Avg PM2.5, Last Day | One card each, across the top |
| Clustered bar chart | Y: City, X: Avg PM2.5 | Sort descending by Avg PM2.5 |
| Line chart | X: Month Start, Y: Avg PM2.5, Legend: City | Shows the winter peaks every year |

Add a text box title, "Smog and Heat Watch Pakistan, 2022 to 2026", and a footnote, "Source: Open-Meteo (CAMS, ERA5). Modelled values, about 45 km grid."

### 8.7 Page 2: Smog seasons

1. Add a page named **Smog seasons**.
2. Page filter: Period is "Smog season (Oct to Jan)".

| Visual | Fields | Notes |
| --- | --- | --- |
| Matrix | Rows: City, Columns: Season Label, Values: Unhealthy Days | Format > Cell elements > Background color on, gradient white to dark red. This is the heatmap |
| Clustered column chart | X: Season Label, Y: Unhealthy Days, Legend: City | Season on season comparison |
| Matrix | Rows: City, Columns: Month Name, Values: Avg PM2.5 | Remove the page filter for this visual (Filters pane > visual > clear Period), so all 12 months show. Same background colour scale |
| Card | Unhealthy Share | With the City slicer synced from page 1 (View > Sync slicers) |

### 8.8 Page 3: Weather and smog

1. Add a page named **Weather and smog**.
2. Page filter: Period is "Smog season (Oct to Jan)".

| Visual | Fields | Notes |
| --- | --- | --- |
| Scatter chart | X: Avg Humidity, Y: Avg PM2.5, Values (Details): D, Legend: City | One dot per city-day |
| Scatter chart | X: Avg Wind, Y: Avg PM2.5, Values: D, Legend: City | Same idea for wind |
| Key influencers | Analyze: UNHEALTHY (set to Don't summarize), Explain by: WIND_MEAN, RH_MEAN, T_MIN, RAIN_SUM, City | Shows which conditions raise the chance of an unhealthy day |
| Slicer | City | |

If Key influencers complains that UNHEALTHY is numeric, change UNHEALTHY to Text in Power Query and reapply.

### 8.9 Show the Snowflake refresh

This proves the serving chain works. Either do it now, or do it in the live demo:

1. In Snowflake, truncate CUR_DAILY and STG_DAILY.
2. Load file 1 and execute the task.
3. In Power BI click **Home > Refresh**. Last Day shows the end of October.
4. Load the increment in Snowflake and execute the task again.
5. **Refresh** again. Last Day moves to the last day of data and the November values appear.

### 8.10 Save and export

1. Save as `smogwatch.pbix`. Copy it into the repo at `powerbi/smogwatch.pbix` (it is small).
2. **File > Export > Export to PDF.** Save as `docs/screenshots/10_powerbi.pdf`.
3. Screenshot each page:
   - `docs/screenshots/11_pbi_overview.png`
   - `docs/screenshots/12_pbi_seasons.png`
   - `docs/screenshots/13_pbi_weather.png`

---

## 9. Kafka replay demo (optional, laptop)

1. The producer replays one raw file. Download `aq_lahore_2025.csv` from **Catalog > workspace > smogwatch > Volumes > raw** and put it in `data/raw/` on the laptop.

2. Start Kafka with podman (or docker with the same arguments):

```bash
podman run -d --name kafka -p 9092:9092 docker.io/apache/kafka:3.8.0
```

3. Terminal 1:

```bash
.venv/bin/python streaming/consumer.py
```

4. Terminal 2:

```bash
.venv/bin/python streaming/producer.py --interval 0.2
```

**What you should see:** the producer replays every hour of November 2025 for Lahore. The consumer prints each hour, the rolling 24 hour mean, and ALERT when that mean goes over 150 ug/m3. Stop both with Ctrl+C after a minute.

**Save:** about 40 lines of consumer output, including some ALERT lines, to `results/R15_kafka.txt`.

**Screenshot:** `docs/screenshots/14_kafka.png`, with both terminals side by side.

5. Stop Kafka when done:

```bash
podman stop kafka
```

---

## 10. Clean end-to-end rerun (T8)

Drop the **tables**, not the schema. `DROP SCHEMA ... CASCADE` would also delete the raw volume with your uploaded CSVs.

1. In the SQL Editor run:

```sql
DROP TABLE IF EXISTS workspace.smogwatch.brz_aq;
DROP TABLE IF EXISTS workspace.smogwatch.brz_wx;
DROP TABLE IF EXISTS workspace.smogwatch.slv_hourly;
DROP TABLE IF EXISTS workspace.smogwatch.gld_daily_city;
SHOW TABLES IN workspace.smogwatch;   -- empty
```

2. Open the Job and click **Run now**. All tasks must go green. The checks task must print 7/7 again.

**Screenshot:** `docs/screenshots/15_clean_rerun.png`, showing the run with the checks output.

**Save:** the checks task output to `results/R16_clean_rerun.txt`.

---

## 11. Shutdown and secrets scan

### 11.1 Secrets scan

```bash
grep -rniE "password|token|secret|apikey" . --exclude-dir=.venv --exclude-dir=.git --exclude-dir=data | tee results/R17_secrets.txt
```

The only hits should be:
- the throwaway `localonly` Postgres password in postgres/setup.sh and this file
- the word "Snowflake password" in docs and in the diagram

Look at every screenshot before you add it: no account URL with a password, no tokens, no email inbox.

### 11.2 Shut everything down

- **Databricks:** the Job schedule should already be paused (4.3). Nothing else runs on its own.
- **Snowflake:**

```sql
ALTER TASK T_MERGE_DAILY SUSPEND;
ALTER WAREHOUSE SMOGWATCH_WH SUSPEND;
```

- **Containers:**

```bash
podman stop pg kafka
```

**Screenshot:** `docs/screenshots/16_snowflake_suspended.png`, showing `SHOW TASKS;` with state suspended.

### 11.3 Costs

Fill in the Snowflake credits in `docs/costs.md`, or just send me the number.

### 11.4 Lessons

Write down at least three things that broke and how you fixed them, in plain words, in `results/R18_lessons.txt`. One you already know about: Java 25 did not work with Spark, and JDK 21 fixed it.

---

## 12. What to send me

When you are done, tell me "results are in". I will read these from the repo, write the report and findings, fill in the README test table and costs, and commit. If something was skipped or failed, write that in the file instead of leaving it out. The failures are useful for the lessons slide.

| ID | File | From step |
| --- | --- | --- |
| R01 | results/R01_ingest.txt (say if you used the laptop fallback) | 3.3 |
| R02 | results/R02_bronze.txt | 4.1 |
| R03 | results/R03_silver.txt | 4.1 |
| R04 | results/R04_gold.txt and R04_winter.csv | 4.1, 4.7 |
| R05 | results/R05_ml.txt (say which notebook) | 4.1 |
| R06 | results/R06_checks.txt | 4.1 |
| R07 | results/R07_export.txt | 4.1, 4.6 |
| R08 | results/R08_eda.html and docs/figures/*.png | 5 |
| R10 | results/R10_storage.txt | 4.5 |
| R11 | results/R11_snowflake.txt (counts, task history, credits) | 6.4 to 6.7 |
| R12 | results/R12_validate_snowflake.txt | 6.6 |
| R13 | results/R13_postgres.txt | 7 |
| R15 | results/R15_kafka.txt (optional) | 9 |
| R16 | results/R16_clean_rerun.txt | 10 |
| R17 | results/R17_secrets.txt | 11.1 |
| R18 | results/R18_lessons.txt | 11.4 |
| HTML | results/R05_ml.html, results/R06_checks.html | 5 |
| Screens | docs/screenshots/01 to 16 | throughout |
| PBIX | powerbi/smogwatch.pbix | 8.10 |

I also need a few facts from you:
- Your course name and code
- The instructor's name
- The submission date
- Whether the instructor confirmed the topic is unique
- Whether a classmate tested the README and what confused them

With those I will produce:

1. `docs/REPORT.md` (and a PDF if you want one). It covers the problem, data, architecture, each phase with evidence, the statistics and model results, validation tables, costs, limitations, lessons and citations.
2. An updated README with the real test results.
3. A slide outline and speaker script for the 12 to 15 minute presentation.

---

## 13. Live demo script (5 minutes inside the talk)

Prepare beforehand:
- Resume the Snowflake task.
- Truncate CUR_DAILY and STG_DAILY, load file 1 and execute the task, so CUR_DAILY stops at the end of October.
- Open these tabs: the Databricks Job, Catalog, Dashboard, a Snowflake worksheet with Part C ready, and Power BI with the .pbix open.

| Time | Action | What you say |
| --- | --- | --- |
| 0:00 | Databricks Job page, click Run now | Six notebook tasks, ingest to export, all on serverless |
| 0:45 | Catalog: brz_aq (strings), slv_hourly (typed), gld_daily_city | Bronze keeps the raw shape, silver is clean, gold is the business table |
| 1:30 | Open the checks task output | 7 of 7 checks pass; T3 compares Spark with pandas on the raw file |
| 2:15 | Dashboard | Faisalabad, Lahore, Multan lead every winter (or whatever your numbers say) |
| 3:00 | Snowflake: COPY increment, STREAM_HAS_DATA true, EXECUTE TASK, count | The stream only holds new rows; the task merges them |
| 4:00 | Power BI: Refresh, Last Day moves to end of November | Same data, served to a BI tool |

Backup: record the whole demo the day before with OBS or the Fedora screen recorder (Ctrl+Alt+Shift+R), and keep the screenshots in a slide at the end.

---

## 14. Troubleshooting

| Problem | Fix |
| --- | --- |
| `JAVA_GATEWAY_EXITED` locally | Set JAVA_HOME to JDK 21 (section 2) |
| `TABLE_OR_VIEW_NOT_FOUND` in Databricks | The catalog is not called `workspace`; change CAT in every notebook |
| `PATH_NOT_FOUND /Volumes/...` | Files are not in the `raw` volume, or the volume name differs; check Catalog |
| `_metadata.file_path` error in bronze | Replace it with `F.input_file_name()` |
| 04_ml fails on serverless | Use 04_ml_sklearn |
| Job task fails on checks | Open the task output; the failing check and its numbers are printed above the assert |
| Snowflake COPY says 0 rows loaded | File already loaded (COPY skips files it has loaded before). Use `FORCE = TRUE` only after truncating STG_DAILY |
| CUR_DAILY empty after EXECUTE TASK | Stream was created after the load. Recreate the stream with script 03, truncate STG_DAILY, COPY again |
| Task never runs | `SHOW TASKS;` state must be `started`; run `ALTER TASK T_MERGE_DAILY RESUME;` as ACCOUNTADMIN |
| Power BI Snowflake sign-in fails | Check the server has no https://, the warehouse name is right, and MFA was approved; otherwise use the CSV route and say so |
| Postgres port 5432 in use | `podman rm -f pg`, or stop the other Postgres |
| Kafka consumer prints nothing | Start the consumer first, check `podman ps`, wait 10 s after starting Kafka |

---

## 15. Reference

### Architecture

Open-Meteo APIs -> 00_ingest (Databricks) -> raw volume -> Bronze Delta -> Silver Delta -> Gold Delta -> (a) Databricks dashboard, (b) gold CSV -> Snowflake STG_DAILY -> stream + task -> CUR_DAILY -> Power BI, (c) gold CSV -> Postgres.

| Layer | Object | Format | Refresh |
| --- | --- | --- | --- |
| Source | Open-Meteo air quality (CAMS) and historical weather (ERA5) | JSON | Batch, rerun ingest to top up |
| Raw | volume workspace.smogwatch.raw, written by 00_ingest | CSV, untouched | Job task 1 |
| Bronze | brz_aq, brz_wx: strings plus load_ts, source_file | Delta | Job task 2 |
| Silver | slv_hourly: typed, deduplicated, joined, partitioned by city | Delta | Job task 3 |
| Gold | gld_daily_city: daily per city, unhealthy, unhealthy_next | Delta | Job task 4 |
| Export | three CSVs in volume exports | CSV | Job task 6 |
| Analysis | 04_ml, 07_eda | notebook | on demand |
| Checks | 05_checks, T1 to T6 | | Job task 5 |
| Serve | Databricks dashboard; Snowflake CUR_DAILY; Power BI; Postgres copy | SQL | Snowflake task every 5 min when the stream has data |

Naming: snake_case. brz_, slv_, gld_ in Databricks. STG_, CUR_ in Snowflake.

### Tests

| ID | Check | Expected |
| --- | --- | --- |
| T1 | Bronze rows per source equal CSV data rows | Equal |
| T2 | Silver duplicates on (city, ts) | 0 |
| T3 | Lahore Nov 2025 mean PM2.5, gold vs pandas on raw | Equal to 2 decimals |
| T4 | Days with n_hours = 24 | Over 99 percent |
| T5 | Null rate of pm25_mean, wind_mean | Under 1 percent |
| T6 | Day count per city | Identical |
| T7 | Gold rows in Databricks, Snowflake, Postgres | Identical |
| T8 | Clean rerun from dropped tables, T1 to T6 | Pass |

### Project guide criteria and where the evidence is

| Requirement | Evidence |
| --- | --- |
| Free tier only | docs/costs.md, R11 credits |
| Public data, cited | LICENSE-DATA.md, README |
| Centred on one platform | Databricks: notebooks, Job, dashboard, Delta |
| Ingest, store, process, serve | R01 to R08, dashboard, Snowflake, Power BI |
| Phase 1 learn | notes/phase1.md |
| Phase 2 design | docs/architecture.png, section 15 |
| Phase 3 ingest and store, row counts | R01, R02, T1 |
| Phase 4 transform and automate | R03, R04, Job screenshots, Snowflake task history |
| Phase 5 serve and validate | R06, R12, R13, T1 to T8 |
| Phase 6 optimise, secure, shut down | R10, R17, screenshot 16, lessons |
| Documentation | README, this runbook, REPORT.md |
| Presentation and demo | section 13, slides |
