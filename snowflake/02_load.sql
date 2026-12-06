-- Run from Snowsight after uploading the first file with Data > Add data > Load data into a table
-- (target SMOGWATCH_DB.CORE.STG_DAILY, header row skipped), or from SnowSQL:
USE SCHEMA SMOGWATCH_DB.CORE;
CREATE OR REPLACE FILE FORMAT CSV_HDR TYPE = CSV SKIP_HEADER = 1 FIELD_OPTIONALLY_ENCLOSED_BY = '"' NULL_IF = ('');
CREATE STAGE IF NOT EXISTS GOLD_STAGE FILE_FORMAT = CSV_HDR;
-- PUT file://data/gold/gld_daily_city.csv @GOLD_STAGE;
-- COPY INTO STG_DAILY FROM @GOLD_STAGE/gld_daily_city.csv.gz;
