# Lessons

1. Java version. PySpark 4.0 would not start on the system Java 25 (the gateway exited with no useful message). Installing OpenJDK 21 into a separate conda prefix fixed it.
2. Catalog names. The local session has no `workspace` catalog and its catalog is in memory, so tables vanished between runs. The local runner rewrites the catalog name and re-registers Delta tables from the warehouse folder.
3. Rounding in shared SQL. `ROUND(double, 2)` does not exist in Postgres. Casting to DECIMAL first works in Postgres, Snowflake and Databricks.
4. Databricks and Snowflake steps were not run from this machine, see the README section on manual steps. Add what broke there when you do them (likely volume path, task privileges, timestamp parsing).
