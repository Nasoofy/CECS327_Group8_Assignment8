"""Database access (PostgreSQL / NeonDB). One `Source` per database endpoint.

Table and column names come from config.json, so adapting to your DataNiz schema
never requires code changes. SQL identifiers are composed with psycopg2.sql (no string
concatenation) and all values are bound parameters.
"""
from __future__ import annotations

import json
from contextlib import closing

from datastore import Reading
from timeutil import to_db, to_utc


class Source:
    def __init__(self, name: str, dsn: str, db_cfg: dict):
        self.name = name      # "local-db" or "peer-db"; stored on every Reading
        self.dsn = dsn
        self.c = db_cfg

    # -- internals ---------------------------------------------------------------
    def _connect(self):
        import psycopg2  # imported lazily so unit tests don't need the driver
        return psycopg2.connect(self.dsn, connect_timeout=10)

    def _table(self, key="table"):
        from psycopg2 import sql
        return sql.Identifier(*self.c[key].split("."))

    # -- public API --------------------------------------------------------------
    def fetch(self, uids, start, end):
        """Readings of the given devices with start <= ts < end, ordered by time."""
        from psycopg2 import sql
        if not uids:
            return []
        c = self.c
        query = sql.SQL(
            "SELECT {ts}, {uid}::text, {payload} FROM {tbl} "
            "WHERE {uid}::text = ANY(%s) AND {ts} >= %s AND {ts} < %s ORDER BY {ts}"
        ).format(
            ts=sql.Identifier(c["ts_col"]),
            uid=sql.Identifier(c["uid_col"]),
            payload=sql.Identifier(c["payload_col"]),
            tbl=self._table(),
        )
        kind = c.get("ts_kind", "timestamptz")
        with closing(self._connect()) as conn, conn.cursor() as cur:
            cur.execute(query, (list(uids), to_db(start, kind), to_db(end, kind)))
            rows = cur.fetchall()

        readings = []
        for ts, uid, payload in rows:
            if isinstance(payload, (str, bytes)):
                payload = json.loads(payload)
            readings.append(Reading(to_utc(ts), uid, payload or {}, self.name))
        return readings

    def first_seen(self) -> dict:
        """uid -> timestamp of the first record stored in THIS database."""
        from psycopg2 import sql
        c = self.c
        query = sql.SQL("SELECT {uid}::text, MIN({ts}) FROM {tbl} GROUP BY {uid}").format(
            ts=sql.Identifier(c["ts_col"]),
            uid=sql.Identifier(c["uid_col"]),
            tbl=self._table(),
        )
        with closing(self._connect()) as conn, conn.cursor() as cur:
            cur.execute(query)
            return {uid: to_utc(ts) for uid, ts in cur.fetchall()}

    def metadata(self) -> list:
        """All rows of the DataNiz metadata table as dicts."""
        from psycopg2 import sql
        from psycopg2.extras import RealDictCursor
        query = sql.SQL("SELECT * FROM {tbl}").format(tbl=self._table("metadata_table"))
        with closing(self._connect()) as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(query)
            return [dict(r) for r in cur.fetchall()]
