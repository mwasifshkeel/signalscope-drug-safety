# pk-smog-lakehouse

Winter smog in eight Pakistani cities, 2022 to 2026. Which cities are worst, what weather goes with bad air, and can tomorrow's unhealthy air be predicted from today's numbers.

Built on Databricks Free Edition (PySpark, Delta Lake), with Power BI for reporting, Snowflake as a serving warehouse and a local Postgres copy for cross-checking.

## Architecture

```
Open-Meteo API
  -> 00_ingest            raw CSV in volume workspace.smogwatch.raw
  -> 01_bronze            brz_aq, brz_wx         (Delta, strings)
  -> 02_silver            slv_hourly             (Delta, typed, joined, partitioned by city)
  -> 03_gold              gld_daily_city         (Delta, daily per city)
  -> 05_checks            quality checks T1 to T6
  -> 06_export            CSV in volume workspace.smogwatch.exports
       -> Snowflake       STG_DAILY -> stream -> task -> CUR_DAILY
       -> Postgres        gld_daily_city
  gold -> Databricks dashboard, Power BI
  04_ml, 07_eda, 08_streaming run on the same tables
```

## Repository

| Path | Contents |
| --- | --- |
| databricks/ | Notebooks 00 to 08 and validate.sql |
| snowflake/ | Scripts 01 to 07, run in order |
| postgres/ | Table, load script and validation |
| src/ | Laptop versions of ingest and of the whole pipeline |
| PLAN.md | Step by step instructions |

## Data

- Open-Meteo, Zippenfenig, P. (2023), Zenodo, https://doi.org/10.5281/zenodo.7970649, CC BY 4.0
- Air quality: Copernicus Atmosphere Monitoring Service (CAMS)
- Weather: ERA5, Copernicus Climate Change Service

Air quality values are model estimates on a grid of about 45 km, not sensor readings. Unhealthy means US AQI 151 or higher (US EPA AQI technical assistance document).

## Cost

Databricks Free Edition, Snowflake trial credits, Power BI Desktop and Postgres all cost nothing. No card is attached to any account.
