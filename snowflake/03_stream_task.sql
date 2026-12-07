USE ROLE ACCOUNTADMIN;
USE WAREHOUSE SMOGWATCH_WH;
USE SCHEMA SMOGWATCH_DB.CORE;

CREATE OR REPLACE STREAM STG_DAILY_STRM ON TABLE STG_DAILY;

CREATE OR REPLACE TASK T_MERGE_DAILY
  WAREHOUSE = SMOGWATCH_WH
  SCHEDULE = '5 MINUTE'
  WHEN SYSTEM$STREAM_HAS_DATA('STG_DAILY_STRM')
AS
MERGE INTO CUR_DAILY t
USING (
  SELECT city, d, pm25_mean, pm25_max, aqi_max, wind_mean, rh_mean, t_min, rain_sum,
         n_hours, unhealthy, unhealthy_next
  FROM STG_DAILY_STRM
  WHERE METADATA$ACTION = 'INSERT'
) s
ON t.city = s.city AND t.d = s.d
WHEN MATCHED THEN UPDATE SET
  pm25_mean = s.pm25_mean, pm25_max = s.pm25_max, aqi_max = s.aqi_max,
  wind_mean = s.wind_mean, rh_mean = s.rh_mean, t_min = s.t_min, rain_sum = s.rain_sum,
  n_hours = s.n_hours, unhealthy = s.unhealthy, unhealthy_next = s.unhealthy_next
WHEN NOT MATCHED THEN INSERT
  (city, d, pm25_mean, pm25_max, aqi_max, wind_mean, rh_mean, t_min, rain_sum, n_hours, unhealthy, unhealthy_next)
  VALUES (s.city, s.d, s.pm25_mean, s.pm25_max, s.aqi_max, s.wind_mean, s.rh_mean, s.t_min,
          s.rain_sum, s.n_hours, s.unhealthy, s.unhealthy_next);

ALTER TASK T_MERGE_DAILY RESUME;
-- For a quick demo run it by hand instead of waiting five minutes:
-- EXECUTE TASK T_MERGE_DAILY;
