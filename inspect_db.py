"""Show what is actually in your DataNiz/Neon database so config.json can be filled in.

  python inspect_db.py local                      # list tables and their columns
  python inspect_db.py local TABLE                # 5 newest rows (payload keys visible)
  python inspect_db.py local TABLE --uid-col asset_uid --ts-col time
                                                  # per-device first/last record + row count
Use `peer` instead of `local` to inspect the teammate's database.
"""
import argparse
import json
from contextlib import closing

import psycopg2
from psycopg2 import sql
from psycopg2.extras import RealDictCursor

from config import require_env


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("which", choices=["local", "peer"])
    ap.add_argument("table", nargs="?")
    ap.add_argument("--uid-col")
    ap.add_argument("--ts-col")
    args = ap.parse_args()

    dsn = require_env("LOCAL_DB_URL" if args.which == "local" else "PEER_DB_URL")
    with closing(psycopg2.connect(dsn, connect_timeout=10)) as conn, \
            conn.cursor(cursor_factory=RealDictCursor) as cur:
        if not args.table:
            cur.execute("SELECT table_name, column_name, data_type FROM information_schema.columns "
                        "WHERE table_schema = 'public' ORDER BY table_name, ordinal_position")
            current = None
            for r in cur.fetchall():
                if r["table_name"] != current:
                    current = r["table_name"]
                    print(f"\n{current}")
                print(f"    {r['column_name']:<24} {r['data_type']}")
            return

        tbl = sql.Identifier(*args.table.split("."))
        if args.uid_col and args.ts_col:
            cur.execute(sql.SQL("SELECT {u}::text AS uid, COUNT(*) AS n, MIN({t}) AS first, MAX({t}) AS last "
                                "FROM {tbl} GROUP BY {u} ORDER BY first").format(
                u=sql.Identifier(args.uid_col), t=sql.Identifier(args.ts_col), tbl=tbl))
            print(f"{'uid':<40} {'rows':>8}  first -> last")
            for r in cur.fetchall():
                print(f"{r['uid']:<40} {r['n']:>8}  {r['first']} -> {r['last']}")
            return

        cur.execute(sql.SQL("SELECT * FROM {tbl} LIMIT 5").format(tbl=tbl))
        for r in cur.fetchall():
            print(json.dumps(dict(r), indent=2, default=str))


if __name__ == "__main__":
    main()
