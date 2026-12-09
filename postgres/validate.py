"""Run postgres/validate.sql and print each result."""
import pathlib

import psycopg2

SQL = pathlib.Path(__file__).with_name("validate.sql")


def main():
    conn = psycopg2.connect(user="postgres", dbname="smogwatch")
    cur = conn.cursor()
    for block in SQL.read_text().split(";"):
        lines = [l for l in block.strip().splitlines() if l.strip()]
        if not lines or all(l.startswith("--") for l in lines):
            continue
        cur.execute("\n".join(l for l in lines if not l.startswith("--")))
        print(next((l[3:] for l in lines if l.startswith("--")), ""))
        for row in cur.fetchall():
            print("  ", row)


if __name__ == "__main__":
    main()
