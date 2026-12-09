# Plan: running pk-smog-lakehouse step by step

Follow the parts in order. Each step says where to click, what to type, what you should see, and what to keep as evidence.

| Part | What | Where | Time |
| --- | --- | --- | --- |
| 1 | Accounts and evidence folders | Browser, laptop | 15 min |
| 2 | Connect the GitHub repo to Databricks | Databricks | 10 min |
| 3 | Ingest | Databricks | 10 min |
| 4 | Bronze, silver, gold | Databricks | 15 min |
| 5 | Quality checks | Databricks | 5 min |
| 6 | Model | Databricks | 5 min |
| 7 | EDA | Databricks | 10 min |
| 8 | Streaming replay | Databricks | 15 min |
| 9 | Job with schedule | Databricks | 20 min |
| 10 | Dashboard | Databricks | 40 min |
| 11 | Delta features, storage and timing | Databricks | 15 min |
| 12 | Export gold CSVs | Databricks | 10 min |
| 13 | Power BI report | Windows PC | 1.5 h |
| 14 | Snowflake stream and task | Snowflake | 1 h |
| 15 | Postgres cross-check | Laptop | 15 min |
| 16 | Architecture diagram | Browser | 20 min |
| 17 | Clean rerun | Databricks | 10 min |
| 18 | Shutdown and secrets check | All | 15 min |

---

## Part 1. Accounts and evidence folders

### 1.1 Accounts

| Account | Address | Settings |
| --- | --- | --- |
| Databricks Free Edition | https://www.databricks.com/learn/free-edition | Sign up with Google or email. No card |
| Snowflake trial | https://signup.snowflake.com | Standard edition, AWS, the closest Asia region. No card. The 30 day trial starts at sign up, so do it when you reach Part 14 |
| Power BI Desktop | Microsoft Store on the Windows PC | Free. No Power BI account needed |

Keep passwords and tokens out of the repo, out of notebooks and out of screenshots.

### 1.2 Evidence folders

In the repo on the laptop:

```bash
mkdir -p results screenshots figures
```

- **results/**: text output copied from notebooks and SQL, and HTML exports of notebooks.
- **screenshots/**: screenshots.
- **figures/**: the EDA charts.

Every step below names the file to save. Commit these folders at the end.

Taking screenshots:
- Fedora: Shift+PrtScn.
- Windows: Win+Shift+S, then paste into Paint and save as PNG.

---

## Part 2. Connect the GitHub repo to Databricks

### 2.1 Catalog name

1. Log in to Databricks. Open **Catalog** in the left sidebar.
2. The catalog list should contain `workspace`.

All notebooks use `CAT = "workspace"`. If your catalog has another name, change that line at the top of every notebook. Also change `workspace.` in the SQL cell of `03_gold`, in `databricks/validate.sql`, and in the SQL of Parts 10, 11 and 17.

### 2.2 Git folder

1. Open **Workspace** in the sidebar, then **Home**.
2. Click **Create > Git folder**.
3. Fill in:
   - Git repository URL: `https://github.com/mwasifshkeel/pk-smog-lakehouse`
   - Git provider: GitHub
   - Folder name: `pk-smog-lakehouse`
4. Click **Create Git folder**.
5. Open `pk-smog-lakehouse/databricks`. Files 00 to 08 must show the notebook icon, not the file icon.

If the repo is private, Databricks asks for a GitHub token. Add one under **Settings > Linked accounts**, or make the repo public.

### 2.3 Compute

Every notebook runs on **Serverless**:
1. Open the notebook.
2. Click **Connect** at the top right.
3. Choose **Serverless**.

To run a whole notebook, use **Run all** at the top.

---

## Part 3. Ingest

1. Open `databricks/00_ingest` and run all.

It creates the schema `workspace.smogwatch` and the volume `raw`. Then it downloads 80 CSV files: 8 cities, 5 years, 2 sources (air quality and weather). It waits 1 second between calls, so it takes 4 to 6 minutes.

**You should see:** one line per file, then a summary like `80 files in /Volumes/workspace/smogwatch/raw, NN.N MB` and the data rows for `aq` and `wx`.

**Save:**
- The output as `results/R01_ingest.txt`.
- A screenshot of **Catalog > workspace > smogwatch > Volumes > raw** as `screenshots/01_raw_volume.png`.

### If ingest fails with a connection or name resolution error

Free Edition can block outbound internet. Download on the laptop and upload instead:

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
.venv/bin/python src/ingest.py
```

1. Open **Catalog > workspace > smogwatch > Volumes > raw > Upload to this volume** and drag in all 80 files from `data/raw`.
2. Run `00_ingest` again. It skips existing files and prints the summary.
3. Write at the top of `R01_ingest.txt` that the laptop download was used.

---

## Part 4. Bronze, silver, gold

Run each notebook from top to bottom, in this order.

### 4.1 `01_bronze`

- **What it does:** reads every CSV as text, adds `load_ts` and `source_file`, and writes the Delta tables `brz_aq` and `brz_wx`.
- **You should see:** two lines, `aq <rows>` and `wx <rows>`. The numbers equal the data rows printed by 00_ingest.
- **Save:** `results/R02_bronze.txt`.

### 4.2 `02_silver`

- **What it does:** casts the columns to timestamp and double, removes duplicate (city, hour) rows, and joins air quality to weather on city and hour. It sets negative PM2.5 to null and writes `slv_hourly`, partitioned by city.
- **You should see:** one row count.
- **Save:** `results/R03_silver.txt`.

### 4.3 `03_gold`

- **What it does:** builds one row per city per day:
  - mean and max PM2.5
  - max US AQI
  - mean wind and humidity
  - minimum temperature
  - total rain
  - hours counted
  - `unhealthy`: 1 when max AQI is 151 or more
  - `unhealthy_next`: tomorrow's flag

  It writes `gld_daily_city`. The last cell is the winter summary (city, season, unhealthy days, average PM2.5).
- **You should see:** one row count and the winter table.
- **Save:**
  - The count as `results/R04_gold.txt`.
  - The winter table, using the download icon under the result table, as `results/R04_winter.csv`.

**Screenshot:** **Catalog > workspace > smogwatch** showing the tables, as `screenshots/02_tables.png`.

---

## Part 5. Quality checks

Run `05_checks`.

| Check | Meaning |
| --- | --- |
| T1_aq, T1_wx | Bronze rows equal the rows in the CSV files |
| T2 | No duplicate (city, hour) in silver |
| T3 | Lahore November 2025 mean PM2.5 from gold equals the same number computed with pandas from the raw files |
| T4 | Over 99 percent of gold days have 24 hours |
| T5 | Under 1 percent nulls in pm25_mean and wind_mean |
| T6 | Every city has the same number of days |

**You should see:** seven lines with PASS, then `gold rows (for T7): N` and `7/7 passed`. If a check fails, the notebook stops with an error and shows the numbers.

**Save:**
- **File > Export > HTML** as `results/R06_checks.html`.
- The output text as `results/R06_checks.txt`.
- A screenshot as `screenshots/03_checks.png`.

Write down N. Snowflake and Postgres must show the same N later (check T7).

---

## Part 6. Model

Run `04_ml`.

- **What it does:** predicts whether tomorrow is unhealthy from today's PM2.5, wind, humidity, minimum temperature, rain and yesterday's flag.
  - It trains on days before 2025-07-01 and tests on the days after. The split is by time, so the model never sees the future.
  - It compares MLlib logistic regression with the simple rule "tomorrow equals today".
- **You should see:** the train and test counts, a line with precision, recall and AUC for the model, and a line with precision and recall for the rule.

If 04_ml fails with an error saying MLlib or `pyspark.ml` is not supported, run `04_ml_sklearn` instead. It is the same model in scikit-learn.

**Save:** **File > Export > HTML** as `results/R05_ml.html`. Note which notebook you used.

---

## Part 7. EDA

Run `07_eda`. It covers:

- summary statistics and missing value percentages
- distribution of hourly PM2.5, raw and log, with skew
- IQR outliers per city with a box plot
- Spearman correlation of PM2.5 with wind, humidity, temperature and rain, for all months and for November to January
- Lahore against Karachi in November: medians, means, Mann-Whitney U, Welch t-test and Cliff's delta
- month by city heatmap of mean PM2.5
- unhealthy days per smog season, October to January

The five charts are also saved to **Volumes > exports > figures**.

**Save:**
- **File > Export > HTML** as `results/R08_eda.html`.
- The five PNG files from **Catalog > workspace > smogwatch > Volumes > exports > figures**, downloaded into `figures/`. Use the three dot menu on each file, then **Download**.

---

## Part 8. Streaming replay

Run `08_streaming`.

**What it does:**
1. It takes Lahore's hourly readings for November 2025 from `slv_hourly`.
2. It writes them as JSON files into the volume `stream/landing`, three days per round.
3. After each round, a Structured Streaming query reads only the files it has not seen before. The checkpoint keeps track of what it has already read.
4. It appends the new hours to `stm_lahore_events`.
5. It writes the rolling 24 hour mean to `stm_lahore_rolling`, with `alert = 1` when that mean is above 150.

Serverless runs streams with the `availableNow` trigger, so each round processes what has landed and then stops.

**You should see:**
- About 10 round lines. The file count goes up by 3 each round, and the rows go up by about 72.
- A line where events, rolling rows, distinct hours and source rows are all the same number. That shows every hour was processed exactly once.
- A table of alert days and the full hourly table.

**Save:**
- **File > Export > HTML** as `results/R09_streaming.html`.
- A screenshot of the round lines and the alert table as `screenshots/04_streaming.png`.

The first cell after the setup resets everything, so the notebook can be rerun for a live demo.

---

## Part 9. Job with schedule

### 9.1 Create the job

1. Open **Jobs & Pipelines** in the sidebar.
2. Click **Create > Job**.
3. Click the job name at the top and rename it `smogwatch_pipeline`.

### 9.2 Add the tasks

For the first task, fill in:

| Field | Value |
| --- | --- |
| Task name | ingest |
| Type | Notebook |
| Source | Workspace |
| Path | Click the box and browse to `pk-smog-lakehouse/databricks/00_ingest` |
| Compute | Serverless |

Click **Create task**.

Then add the rest. For each one, click **Add task > Notebook** and fill in:

| Task name | Notebook | Depends on |
| --- | --- | --- |
| bronze | 01_bronze | ingest |
| silver | 02_silver | bronze |
| gold | 03_gold | silver |
| checks | 05_checks | gold |
| export | 06_export | checks |

The tasks run one after another, so the Free Edition limit of 5 tasks at once is never reached. If checks fails, export does not run.

If you used the laptop download in Part 3, leave out the ingest task and start at bronze.

### 9.3 Run it

1. Click **Run now**.
2. Open the run and wait until every task is green. This takes a few minutes.

### 9.4 Schedule it once

1. In the right panel, under **Schedules & Triggers**, click **Add trigger**.
2. Choose **Scheduled**. Switch to the advanced (cron) view.
3. Set a time 10 minutes from now, time zone `Asia/Karachi`. Click **Save**.
4. After that run finishes green, open the trigger and click **Pause**.

**Save:**
- The task graph as `screenshots/05_job_graph.png`.
- The **Runs** tab showing the manual run and the scheduled run as `screenshots/06_job_runs.png`.

---

## Part 10. Dashboard

### 10.1 Create it

1. Open **Dashboards** in the sidebar.
2. Click **Create dashboard**.
3. Rename it `Smog Watch`.

### 10.2 Datasets

Open the **Data** tab. For each query below, click **Create from SQL**, paste the query, click **Run**, then rename the dataset.

`ds_kpi`

```sql
SELECT COUNT(DISTINCT city) AS cities, COUNT(*) AS city_days,
       SUM(unhealthy) AS unhealthy_days, ROUND(AVG(pm25_mean), 1) AS avg_pm25,
       MAX(d) AS last_day
FROM workspace.smogwatch.gld_daily_city
```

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

`ds_latest`

```sql
SELECT city, d, ROUND(pm25_mean, 1) AS pm25_mean, aqi_max, unhealthy
FROM workspace.smogwatch.gld_daily_city
WHERE d >= date_sub((SELECT MAX(d) FROM workspace.smogwatch.gld_daily_city), 6)
ORDER BY d DESC, aqi_max DESC
```

`ds_stream`

```sql
SELECT ts, pm2_5, ROUND(rolling24, 1) AS rolling24, alert
FROM workspace.smogwatch.stm_lahore_rolling
```

### 10.3 Widgets

Open the **Canvas** tab. For each row of the table, click **Add a visualization**, place it on the canvas, and set it up in the panel on the right.

| Widget | Dataset | Visualization | Settings |
| --- | --- | --- | --- |
| Cities | ds_kpi | Counter | Value: cities |
| City days | ds_kpi | Counter | Value: city_days |
| Unhealthy days | ds_kpi | Counter | Value: unhealthy_days |
| Average PM2.5 | ds_kpi | Counter | Value: avg_pm25 |
| Unhealthy days per winter | ds_winter | Bar | X: city, Y: unhealthy_days (Sum), Color: season |
| Monthly PM2.5 | ds_monthly | Line | X: month, Y: avg_pm25 (Average), Color: city |
| Last 7 days | ds_latest | Table | all columns |
| Lahore streaming replay | ds_stream | Line | X: ts, Y: pm2_5 and rolling24 |

Then:
1. Click **Add a text box**. Write the title `Smog Watch Pakistan` and the line `Source: Open-Meteo (CAMS, ERA5). Model estimates on a 45 km grid.`
2. Click **Publish**.

**Save:** a screenshot of the whole dashboard as `screenshots/07_dashboard.png`. If **Export to PDF** is in the three dot menu, also save `screenshots/07_dashboard.pdf`.

---

## Part 11. Delta features, storage and timing

Open **SQL Editor** in the sidebar and choose the **Serverless Starter Warehouse** at the top. Run each block below separately.

### 11.1 History and time travel

```sql
DESCRIBE HISTORY workspace.smogwatch.gld_daily_city;
SELECT COUNT(*) FROM workspace.smogwatch.gld_daily_city VERSION AS OF 0;
```

**Save:** a screenshot of the history as `screenshots/08_delta_history.png`.

### 11.2 Size of each layer

```sql
DESCRIBE DETAIL workspace.smogwatch.brz_aq;
DESCRIBE DETAIL workspace.smogwatch.brz_wx;
DESCRIBE DETAIL workspace.smogwatch.slv_hourly;
DESCRIBE DETAIL workspace.smogwatch.gld_daily_city;
```

Write down `numFiles`, `sizeInBytes` and `partitionColumns` for each table. The raw CSV size is in R01.

### 11.3 Same question on silver and on gold

```sql
SELECT city, to_date(ts) AS d, AVG(pm2_5) AS pm25_mean
FROM workspace.smogwatch.slv_hourly
GROUP BY ALL;
```

```sql
SELECT city, d, pm25_mean
FROM workspace.smogwatch.gld_daily_city;
```

Run each query twice and note the time shown under the results from the second run.

### 11.4 Validation queries

Open `databricks/validate.sql` from the Git folder, copy it into the SQL editor and run it.

**Save:**
- The sizes and the two timings as `results/R10_storage.txt`.
- The four validation results as `results/R11_validate_databricks.txt`.

---

## Part 12. Export gold CSVs

The `export` task in the job already ran `06_export`. Open **Catalog > workspace > smogwatch > Volumes > exports** and download:

| File | Used for |
| --- | --- |
| gld_daily_city.csv | Snowflake first load |
| gld_daily_city_increment.csv | Snowflake stream demo (last 30 days) |
| gld_daily_city_full.csv | Postgres, and the Power BI fallback |

Where the files go:
- On the laptop: `data/gold/`.
- On the Windows PC: `gld_daily_city_full.csv` only, for example in `Documents`.

**Save:** the row counts printed by 06_export (open the export task in the last job run) as `results/R07_export.txt`.

---

## Part 13. Power BI report (Windows PC)

### 13.1 Install

1. Open the Microsoft Store, search **Power BI Desktop** and install it.
2. Open it and close the sign-in window.

### 13.2 Get the Databricks connection details

In Databricks:
1. Open **SQL Warehouses**, then **Serverless Starter Warehouse**, then the **Connection details** tab.
2. Copy **Server hostname** and **HTTP path**.
3. Click your initials at the top right, then **Settings > Developer > Access tokens > Manage > Generate new token**.
4. Comment: `powerbi`. Lifetime: 30 days. Copy the token and keep it only in a password manager.

### 13.3 Connect

1. In Power BI click **Home > Get data > More...**.
2. Search `Databricks` and choose **Databricks**. Use **Azure Databricks** if **Databricks** is missing; it accepts any Databricks host. Click **Connect**.
3. Fill in:
   - Server hostname and HTTP path from 13.2
   - Data connectivity mode: **Import**
4. Click **OK**.
5. Authentication: **Personal Access Token**. Paste the token and click **Connect**.
6. In the Navigator, open **workspace > smogwatch** and tick:
   - `gld_daily_city`
   - `stm_lahore_rolling`
7. Click **Transform Data**.

**If the connection fails:** use **Get data > Text/CSV** and pick `gld_daily_city_full.csv`. Everything below still works, except page 4.

**Save:** a screenshot of the Navigator as `screenshots/09_pbi_navigator.png`.

### 13.4 Power Query

The Power Query window opens.

1. Select `gld_daily_city` and rename it `daily` (right click, **Rename**).
2. Check the column types with the icon left of each column name:
   - `d`: Date
   - `city`: Text
   - `pm25_mean`, `pm25_max`, `aqi_max`, `wind_mean`, `rh_mean`, `t_min`, `rain_sum`: Decimal number
   - `n_hours`, `unhealthy`, `unhealthy_next`: Whole number
3. Select `stm_lahore_rolling` and rename it `stream`. Check the types:
   - `ts`: Date/Time
   - `pm2_5` and `rolling24`: Decimal number
   - `alert`: Whole number
4. Click **Close & Apply**.

### 13.5 Calculated columns

1. Open **Table view** (the grid icon on the left) and select `daily`.
2. For each line below, click **New column**, paste the line and press Enter.

```DAX
City = UPPER(LEFT(daily[city], 1)) & MID(daily[city], 2, 50)
```

```DAX
Season = IF(MONTH(daily[d]) >= 10, YEAR(daily[d]), YEAR(daily[d]) - 1)
```

```DAX
Season Label = FORMAT(daily[Season], "0") & "-" & RIGHT(FORMAT(daily[Season] + 1, "0"), 2)
```

```DAX
Period = IF(MONTH(daily[d]) IN {10, 11, 12, 1}, "Smog season", "Rest of year")
```

```DAX
Month Start = DATE(YEAR(daily[d]), MONTH(daily[d]), 1)
```

```DAX
Month Name = FORMAT(daily[d], "MMM")
```

```DAX
Month Num = MONTH(daily[d])
```

3. Select **Month Name**, then **Column tools > Sort by column > Month Num**.
4. Select **Season Label**, then **Sort by column > Season**.

### 13.6 Measures

Select `daily`. For each line, click **New measure**, paste the line and press Enter.

```DAX
Days = COUNTROWS(daily)
```

```DAX
Unhealthy Days = SUM(daily[unhealthy])
```

```DAX
Unhealthy Share = DIVIDE([Unhealthy Days], [Days])
```

```DAX
Avg PM2.5 = AVERAGE(daily[pm25_mean])
```

```DAX
Peak AQI = MAX(daily[aqi_max])
```

```DAX
Avg Wind = AVERAGE(daily[wind_mean])
```

```DAX
Avg Humidity = AVERAGE(daily[rh_mean])
```

```DAX
Last Day = MAX(daily[d])
```

```DAX
WHO Multiple = DIVIDE([Avg PM2.5], 15)
```

Formatting:
- Select **Unhealthy Share** and set **Measure tools > Format** to **Percentage**, 0 decimals.
- Set **Avg PM2.5**, **Avg Wind**, **Avg Humidity** and **WHO Multiple** to 1 decimal.

The WHO 2021 guideline for 24 hour PM2.5 is 15 ug/m3, so WHO Multiple tells you how many times over the guideline a city is.

### 13.7 Page 1: Overview

Go back to **Report view** (the chart icon on the left). Double click the page tab at the bottom and name it `Overview`.

For each visual: click an empty spot on the canvas, pick the visual in the **Visualizations** pane, then drag the fields from the **Data** pane into the wells.

| Visual | Fields | Format |
| --- | --- | --- |
| Slicer | Field: City | Slicer settings > Style: Dropdown |
| Slicer | Field: Season Label | Dropdown |
| Card | Days | |
| Card | Unhealthy Days | |
| Card | Avg PM2.5 | |
| Card | Last Day | |
| Clustered bar chart | Y-axis: City, X-axis: Avg PM2.5 | Three dot menu > Sort axis > Avg PM2.5, descending |
| Line chart | X-axis: Month Start, Y-axis: Avg PM2.5, Legend: City | X-axis type: Continuous |

Add a **Text box** with the title `Smog Watch Pakistan, 2022 to 2026`. Add a second text box with `Source: Open-Meteo (CAMS, ERA5). Model estimates on a 45 km grid.`

### 13.8 Page 2: Smog seasons

1. Click **+** at the bottom to add a page. Name it `Smog seasons`.
2. In the **Filters** pane, drag **Period** to **Filters on this page** and tick `Smog season`.

| Visual | Fields | Format |
| --- | --- | --- |
| Matrix | Rows: City, Columns: Season Label, Values: Unhealthy Days | Cell elements > Background color: On. Click fx, choose Gradient, white for lowest and dark red for highest |
| Clustered column chart | X-axis: Season Label, Y-axis: Unhealthy Days, Legend: City | |
| Matrix | Rows: City, Columns: Month Name, Values: Avg PM2.5 | Same background colour. In the Filters pane for this visual, remove the Period filter so all 12 months show |
| Card | Unhealthy Share | |

Then:
1. Click **View > Sync slicers**.
2. Tick both pages for the City slicer, so a city picked on page 1 also filters page 2.

### 13.9 Page 3: Weather and smog

Add a page named `Weather and smog`, with the page filter Period set to `Smog season`.

| Visual | Fields | Notes |
| --- | --- | --- |
| Scatter chart | Values: d, X-axis: Avg Humidity, Y-axis: Avg PM2.5, Legend: City | One dot per city per day |
| Scatter chart | Values: d, X-axis: Avg Wind, Y-axis: Avg PM2.5, Legend: City | |
| Key influencers | Analyze: unhealthy, Explain by: wind_mean, rh_mean, t_min, rain_sum, City | Shows which conditions raise the chance of an unhealthy day |
| Slicer | City | |

If Key influencers refuses `unhealthy`:
1. In Power Query, change the type of `unhealthy` to Text.
2. Click **Close & Apply**.
3. Change the Unhealthy Days measure to `CALCULATE(COUNTROWS(daily), daily[unhealthy] = "1")`.

### 13.10 Page 4: Streaming replay

Add a page named `Streaming replay`.

| Visual | Fields | Format |
| --- | --- | --- |
| Line chart | X-axis: ts, Y-axis: pm2_5 and rolling24 (both as Sum) | Analytics pane (magnifier icon) > Constant line, value 150, label `Alert threshold` |
| Card | Sum of alert | Rename to `Alert hours` |
| Table | ts, pm2_5, rolling24, alert | Filter alert is 1 |

### 13.11 Refresh

Click **Home > Refresh**. Power BI reads the tables from Databricks again. After any new job run, refresh shows the new data.

### 13.12 Save and export

1. Click **File > Save as** and save `smogwatch.pbix`. Copy it into the repo folder `powerbi/`.
2. Click **File > Export > Export to PDF**. Save it as `screenshots/10_powerbi.pdf`.
3. Take one screenshot per page:
   - `screenshots/11_pbi_overview.png`
   - `screenshots/12_pbi_seasons.png`
   - `screenshots/13_pbi_weather.png`
   - `screenshots/14_pbi_streaming.png`

---

## Part 14. Snowflake stream and task

### 14.1 Sign up

1. Sign up at https://signup.snowflake.com:
   - Standard edition
   - AWS
   - the closest Asia region
2. Activate the account from the email and set a username and password. Set up MFA if it asks.

### 14.2 Run the setup scripts

1. In Snowsight open **Projects > Workspaces** (or **Worksheets**) and create a new SQL file.
2. Set the role to **ACCOUNTADMIN** at the top.
3. For each script below, paste it in full and click **Run All**.

| Order | Script | Result |
| --- | --- | --- |
| 1 | snowflake/01_setup.sql | Database SMOGWATCH_DB, schema CORE, warehouse SMOGWATCH_WH (XSMALL, suspends after 60 seconds), tables STG_DAILY and CUR_DAILY |
| 2 | snowflake/02_stage.sql | File format CSV_HDR and stage GOLD_STAGE |
| 3 | snowflake/03_stream_task.sql | Stream STG_DAILY_STRM on STG_DAILY, and task T_MERGE_DAILY that merges new stream rows into CUR_DAILY every 5 minutes when the stream has data |

### 14.3 Upload the files to the stage

1. Open **Data > Database Explorer**, then **SMOGWATCH_DB > CORE > Stages > GOLD_STAGE**.
2. Click **+ Files** and upload `gld_daily_city.csv` and `gld_daily_city_increment.csv`.

### 14.4 First load

1. Run `snowflake/04_load_base.sql`. It lists the stage, copies the first file into STG_DAILY and runs the task once.
2. Wait one minute, then run:

```sql
SELECT COUNT(*) FROM SMOGWATCH_DB.CORE.CUR_DAILY;
```

The count equals the rows in `gld_daily_city.csv`.

### 14.5 Incremental load

1. Run `snowflake/05_load_increment.sql`. It copies the increment, shows `stream_has_data` as TRUE, and runs the task.
2. Wait one minute.

### 14.6 Validate

Run `snowflake/06_validate.sql`.

**You should see:**
- `cur_rows` equals N from Part 5.
- `last_day` is the last day of data.
- The task history shows SUCCEEDED.
- The four validation results match R11.

**Save:**
- All results as `results/R12_snowflake.txt`.
- A screenshot of the task history as `screenshots/15_snowflake_task.png`.
- From **Admin > Cost Management**, the credits used, added to R12.

### 14.7 Shut down

Run `snowflake/07_shutdown.sql`.

---

## Part 15. Postgres cross-check (laptop)

Postgres stands in for a managed cloud database such as Azure SQL or Amazon RDS. It needs `data/gold/gld_daily_city_full.csv` from Part 12, and podman or docker (Fedora has podman).

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
./postgres/setup.sh
PGHOST=localhost PGPASSWORD=localonly .venv/bin/python postgres/validate.py
```

`localonly` is the password of a container that only listens on your own machine.

**You should see:** the row count equals N, and the four validation results match R11 and R12.

**Save:** the output as `results/R13_postgres.txt`.

Stop it afterwards:

```bash
podman stop pg
```

---

## Part 16. Architecture diagram

1. Open https://app.diagrams.net and choose **Create new diagram > Blank**.
2. Draw these boxes left to right in three rows, and join them with arrows:
   - **Row 1:** Open-Meteo API -> 00_ingest -> raw volume (CSV)
   - **Row 2:** brz_aq / brz_wx (Delta) -> slv_hourly (Delta) -> gld_daily_city (Delta) -> 05_checks
   - **Row 3:** 06_export (CSV) -> Snowflake STG_DAILY -> stream + task -> CUR_DAILY
3. Draw arrows from gld_daily_city to:
   - Databricks dashboard
   - Power BI
   - 04_ml
   - 07_eda
   - 08_streaming
4. Draw an arrow from 06_export to Postgres.
5. Put a frame around the Databricks boxes labelled `Databricks Free Edition, job smogwatch_pipeline`.
6. Click **File > Export as > PNG** and save it as `screenshots/00_architecture.png`.

---

## Part 17. Clean rerun

Drop the tables, not the schema. Dropping the schema would also delete the volumes and the raw files.

1. In the SQL editor run:

```sql
DROP TABLE IF EXISTS workspace.smogwatch.brz_aq;
DROP TABLE IF EXISTS workspace.smogwatch.brz_wx;
DROP TABLE IF EXISTS workspace.smogwatch.slv_hourly;
DROP TABLE IF EXISTS workspace.smogwatch.gld_daily_city;
SHOW TABLES IN workspace.smogwatch;
```

2. Open the job and click **Run now**. Every task must turn green, and the checks task must show 7/7 again.
3. Run `08_streaming` again so the streaming tables match the rebuilt silver table.

**Save:**
- A screenshot of the green run as `screenshots/16_clean_rerun.png`.
- The checks output as `results/R14_clean_rerun.txt`.

---

## Part 18. Shutdown and secrets check

1. **Databricks:** the job schedule is paused (Part 9.4). Nothing else runs on its own.
2. **Snowflake:** run `snowflake/07_shutdown.sql`. The task state must show `suspended`.
3. **Postgres:** run `podman stop pg`.
4. **Secrets check** on the laptop:

```bash
grep -rniE "password|token|secret|apikey" . --exclude-dir=.venv --exclude-dir=.git --exclude-dir=data
```

The only hits should be `localonly` in `postgres/setup.sh`, and the mentions of passwords and tokens in this plan. Look at every screenshot before committing. No token, password or email inbox should be visible.

**Save:** the grep output as `results/R15_secrets.txt`.

5. **Commit and push:**

```bash
git add results screenshots figures powerbi
git commit -m "Add run results and screenshots"
git push
```

---

## Evidence list

| File | Part |
| --- | --- |
| results/R01_ingest.txt | 3 |
| results/R02_bronze.txt | 4 |
| results/R03_silver.txt | 4 |
| results/R04_gold.txt, results/R04_winter.csv | 4 |
| results/R05_ml.html | 6 |
| results/R06_checks.html, results/R06_checks.txt | 5 |
| results/R07_export.txt | 12 |
| results/R08_eda.html, figures/*.png | 7 |
| results/R09_streaming.html | 8 |
| results/R10_storage.txt | 11 |
| results/R11_validate_databricks.txt | 11 |
| results/R12_snowflake.txt | 14 |
| results/R13_postgres.txt | 15 |
| results/R14_clean_rerun.txt | 17 |
| results/R15_secrets.txt | 18 |
| screenshots/00 to 16, 10_powerbi.pdf | all |
| powerbi/smogwatch.pbix | 13 |

## Checks summary

| ID | Check | Where |
| --- | --- | --- |
| T1 | Bronze rows equal CSV rows | 05_checks |
| T2 | No duplicate (city, hour) in silver | 05_checks |
| T3 | Lahore Nov 2025 mean PM2.5, gold equals pandas | 05_checks |
| T4 | Over 99 percent of days have 24 hours | 05_checks |
| T5 | Under 1 percent nulls | 05_checks |
| T6 | Same day count for every city | 05_checks |
| T7 | Same row count in Databricks, Snowflake and Postgres | Parts 5, 14, 15 |
| T8 | Clean rerun passes T1 to T6 | Part 17 |

## Troubleshooting

| Problem | Fix |
| --- | --- |
| `TABLE_OR_VIEW_NOT_FOUND` | Catalog is not `workspace`. See Part 2.1 |
| `PATH_NOT_FOUND /Volumes/...` | Run 00_ingest first, or check the volume name in Catalog |
| Error on `_metadata.file_path` in 01_bronze | Replace `F.col("_metadata.file_path")` with `F.input_file_name()` |
| 04_ml fails on serverless | Run 04_ml_sklearn |
| Checks task fails | Open the task output; the failing check and its numbers are printed above the error |
| 08_streaming counts do not match | Run the notebook again from the top; the reset cell clears old files and the checkpoint |
| Notebooks show as plain files in the Git folder | Each file must start with `# Databricks notebook source`. Pull the latest commit with the Git button |
| Power BI cannot connect to Databricks | Check hostname and HTTP path have no `https://`, the token is valid, and the warehouse is running. Otherwise use the CSV route |
| Snowflake COPY loads 0 rows | The file was loaded before. Run `TRUNCATE TABLE STG_DAILY;`, then add `FORCE = TRUE` to the COPY |
| CUR_DAILY empty after the task | The stream was created after the load. Run 03_stream_task.sql again, truncate STG_DAILY and CUR_DAILY, then repeat 14.4 |
| Task never runs | `SHOW TASKS;` must show `started`. Run `ALTER TASK SMOGWATCH_DB.CORE.T_MERGE_DAILY RESUME;` |
| Port 5432 in use | `podman rm -f pg`, or stop the other Postgres |
