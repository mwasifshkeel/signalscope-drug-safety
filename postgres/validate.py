"""Run sql/validate.sql against the local Postgres and print the results.

Container: PGHOST=localhost PGPASSWORD=localonly python postgres/validate.py
Conda:     PGHOST=/tmp python postgres/validate.py
"""
import pathlib

import psycopg2

ROOT = pathlib.Path(__file__).resolve().parents[1]


def main():
    conn = psycopg2.connect(user="postgres", dbname="smogwatch")
    cur = conn.cursor()
    for block in (ROOT / "sql/validate.sql").read_text().replace("TBL", "gld_daily_city").split(";"):
        sql = "\n".join(l for l in block.splitlines() if not l.startswith("--")).strip()
        if not sql:
            continue
        cur.execute(sql)
        print(sql.splitlines()[0][:70])
        for row in cur.fetchall():
            print("  ", row)


if __name__ == "__main__":
    main()
