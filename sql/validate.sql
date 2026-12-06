-- Same validation queries on Databricks, Snowflake and Postgres.
-- Replace TBL with the table name of the system being checked.

-- V1: row count
SELECT COUNT(*) AS n_rows FROM TBL;

-- V2: days per city
SELECT city, COUNT(*) AS n_days FROM TBL GROUP BY city ORDER BY city;

-- V3: unhealthy days per city, October to January
SELECT city, SUM(unhealthy) AS unhealthy_days
FROM TBL
WHERE EXTRACT(MONTH FROM d) IN (10, 11, 12, 1)
GROUP BY city
ORDER BY unhealthy_days DESC, city;

-- V4: Lahore November 2025 mean of daily PM2.5
SELECT ROUND(CAST(AVG(pm25_mean) AS DECIMAL(12, 4)), 2) AS lahore_nov_2025
FROM TBL
WHERE city = 'lahore' AND d >= '2025-11-01' AND d < '2025-12-01';
