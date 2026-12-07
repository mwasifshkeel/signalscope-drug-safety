-- Part A: run once, before 03_stream_task.sql.
USE ROLE ACCOUNTADMIN;
USE WAREHOUSE SMOGWATCH_WH;
USE SCHEMA SMOGWATCH_DB.CORE;

CREATE OR REPLACE FILE FORMAT CSV_HDR
  TYPE = CSV SKIP_HEADER = 1 FIELD_OPTIONALLY_ENCLOSED_BY = '"' EMPTY_FIELD_AS_NULL = TRUE;
CREATE STAGE IF NOT EXISTS GOLD_STAGE FILE_FORMAT = CSV_HDR DIRECTORY = (ENABLE = TRUE);

-- Upload gld_daily_city.csv and gld_daily_city_increment.csv to GOLD_STAGE in Snowsight
-- (Database Explorer > SMOGWATCH_DB > CORE > Stages > GOLD_STAGE > + Files), then:
LIST @GOLD_STAGE;

-- Part B: first load. Run after 03_stream_task.sql so the stream sees the rows.
COPY INTO STG_DAILY FROM @GOLD_STAGE FILES = ('gld_daily_city.csv');
EXECUTE TASK T_MERGE_DAILY;
-- wait about a minute, then
SELECT COUNT(*) AS cur_rows FROM CUR_DAILY;

-- Part C: incremental load for the demo.
COPY INTO STG_DAILY FROM @GOLD_STAGE FILES = ('gld_daily_city_increment.csv');
SELECT SYSTEM$STREAM_HAS_DATA('STG_DAILY_STRM') AS stream_has_data;
EXECUTE TASK T_MERGE_DAILY;
-- wait about a minute, then
SELECT COUNT(*) AS cur_rows, MAX(d) AS last_day FROM CUR_DAILY;
SELECT name, state, scheduled_time, completed_time, error_message
FROM TABLE(INFORMATION_SCHEMA.TASK_HISTORY(TASK_NAME => 'T_MERGE_DAILY'))
ORDER BY scheduled_time DESC LIMIT 10;
