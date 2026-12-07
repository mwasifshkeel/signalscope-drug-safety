#!/usr/bin/env bash
# Local Postgres, standing in for a managed cloud database (Azure SQL, RDS).
# Uses docker or podman if present, otherwise a conda postgresql under $PGHOME.
# Loads data/gold/gld_daily_city_full.csv into smogwatch.gld_daily_city.
set -euo pipefail
cd "$(dirname "$0")/.."
CSV=data/gold/gld_daily_city_full.csv
[ -f "$CSV" ] || { echo "missing $CSV, download it from the Databricks exports volume first"; exit 1; }

ENGINE=$(command -v docker || command -v podman || true)
if [ -n "$ENGINE" ]; then
  $ENGINE ps -a --format '{{.Names}}' | grep -qx pg || \
    $ENGINE run -d --name pg -e POSTGRES_PASSWORD=localonly -p 5432:5432 docker.io/library/postgres:16
  $ENGINE start pg >/dev/null
  psql_() { $ENGINE exec -i pg psql -U postgres "$@"; }
else
  PGHOME=${PGHOME:-$HOME/.local/pg}
  export PATH="$PGHOME/bin:$PATH"
  DATA=data/pgdata
  [ -d "$DATA" ] || initdb -D "$DATA" -A trust -U postgres >/dev/null
  pg_ctl -D "$DATA" status >/dev/null 2>&1 || pg_ctl -D "$DATA" -o "-p 5432 -k /tmp" -l data/pg.log -w start
  psql_() { psql -h /tmp -U postgres "$@"; }
fi

until psql_ -c "select 1" >/dev/null 2>&1; do sleep 1; done
psql_ -c "DROP DATABASE IF EXISTS smogwatch" -c "CREATE DATABASE smogwatch"
psql_ -d smogwatch < postgres/schema.sql
psql_ -d smogwatch -c "\copy gld_daily_city FROM STDIN CSV HEADER" < "$CSV"
psql_ -d smogwatch -c "SELECT COUNT(*) AS gold_rows FROM gld_daily_city"
