#!/usr/bin/env bash
# Local Postgres stand-in for a managed cloud database. Use Docker if it is installed,
# otherwise a conda postgresql under $PGHOME.
set -euo pipefail
cd "$(dirname "$0")/.."

if command -v docker >/dev/null; then
  docker run -d --name pg -e POSTGRES_PASSWORD=localonly -p 5432:5432 postgres:16
  export PGPASSWORD=localonly
  PSQL="psql -h localhost -U postgres"
else
  PGHOME=${PGHOME:-$HOME/.local/pg}
  export PATH="$PGHOME/bin:$PATH"
  DATA=${PGDATA:-data/pgdata}
  [ -d "$DATA" ] || initdb -D "$DATA" -A trust -U postgres >/dev/null
  pg_ctl -D "$DATA" -o "-p 5432 -k /tmp" -l data/pg.log -w start
  PSQL="psql -h /tmp -U postgres"
fi

until $PSQL -c "select 1" >/dev/null 2>&1; do sleep 1; done
$PSQL -c "DROP DATABASE IF EXISTS smogwatch" -c "CREATE DATABASE smogwatch"
PSQL="$PSQL -d smogwatch"
$PSQL -f postgres/schema.sql
$PSQL -c "\copy gld_daily_city FROM 'data/gold/gld_daily_city_full.csv' CSV HEADER"
$PSQL -c "SELECT COUNT(*) FROM gld_daily_city"
