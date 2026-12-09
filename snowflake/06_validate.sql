USE ROLE ACCOUNTADMIN;
USE WAREHOUSE SMOGWATCH_WH;
USE SCHEMA SMOGWATCH_DB.CORE;

-- row count and last day
SELECT COUNT(*) AS cur_rows, MAX(d) AS last_day FROM CUR_DAILY;

-- task runs
SELECT name, state, scheduled_time, completed_time, error_message
FROM TABLE(INFORMATION_SCHEMA.TASK_HISTORY(TASK_NAME => 'T_MERGE_DAILY'))
ORDER BY scheduled_time DESC LIMIT 10;

-- V1 row count
SELECT COUNT(*) AS n_rows FROM CUR_DAILY;

-- V2 days per city
SELECT city, COUNT(*) AS n_days FROM CUR_DAILY GROUP BY city ORDER BY city;

-- V3 unhealthy days per city, October to January
SELECT city, SUM(unhealthy) AS unhealthy_days
FROM CUR_DAILY
WHERE EXTRACT(MONTH FROM d) IN (10, 11, 12, 1)
GROUP BY city
ORDER BY unhealthy_days DESC, city;

-- V4 Lahore November 2025 mean of daily PM2.5
SELECT ROUND(CAST(AVG(pm25_mean) AS DECIMAL(12, 4)), 2) AS lahore_nov_2025
FROM CUR_DAILY
WHERE city = 'lahore' AND d >= '2025-11-01' AND d < '2025-12-01';
