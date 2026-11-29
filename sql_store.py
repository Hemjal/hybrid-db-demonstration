"""Relational database node: SQLite with a fixed schema, constraints and SQL queries."""
import sqlite3
import threading

from common import FIELDS, NodeUnavailable

SCHEMA = """
CREATE TABLE IF NOT EXISTS data_dictionary (
    column_name      TEXT PRIMARY KEY,
    description      TEXT NOT NULL DEFAULT '',
    data_type        TEXT NOT NULL DEFAULT '',
    example_value    TEXT NOT NULL DEFAULT '',
    business_meaning TEXT NOT NULL DEFAULT '',
    placement        TEXT NOT NULL CHECK (placement IN ('sql', 'nosql', 'both')),
    version          INTEGER NOT NULL DEFAULT 1,
    updated_at       TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_dd_type ON data_dictionary (data_type);
"""

COLUMNS = FIELDS + ["placement", "version", "updated_at"]

UPSERT = (
    "INSERT INTO data_dictionary (" + ", ".join(COLUMNS) + ") VALUES ("
    + ", ".join(":" + c for c in COLUMNS) + ") "
    "ON CONFLICT(column_name) DO UPDATE SET "
    + ", ".join(f"{c} = excluded.{c}" for c in COLUMNS if c != "column_name")
)


class SQLStore:
    name = "sql"
    label = "SQL (SQLite)"

    def __init__(self, path):
        self.online = True  # flipped by the "simulate outage" switch in the UI
        self._lock = threading.RLock()
        self._db = sqlite3.connect(str(path), check_same_thread=False)
        self._db.row_factory = sqlite3.Row
        self._db.executescript(SCHEMA)
        self._db.commit()

    def _check(self):
        if not self.online:
            raise NodeUnavailable("The SQL database is offline.")

    def _query(self, sql, params=()):
        with self._lock:
            return [dict(r) for r in self._db.execute(sql, params).fetchall()]

    # ---- reads -----------------------------------------------------------
    def get(self, key):
        self._check()
        rows = self._query("SELECT * FROM data_dictionary WHERE column_name = ?", (key,))
        return rows[0] if rows else None

    def search(self, q="", placement=None):
        self._check()
        where, params = [], []
        if q:
            esc = q.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
            where.append("(" + " OR ".join(f"{f} LIKE ? ESCAPE '\\'" for f in FIELDS) + ")")
            params += [f"%{esc}%"] * len(FIELDS)
        if placement:
            where.append("placement = ?")
            params.append(placement)
        sql = "SELECT * FROM data_dictionary"
        if where:
            sql += " WHERE " + " AND ".join(where)
        sql += " ORDER BY column_name COLLATE NOCASE"
        return self._query(sql, params)

    def all(self, placement=None):
        return self.search("", placement)

    # ---- writes ----------------------------------------------------------
    def put(self, rec):
        self._check()
        with self._lock, self._db:  # `with self._db` = one transaction
            self._db.execute(UPSERT, {c: rec[c] for c in COLUMNS})

    def delete(self, key):
        self._check()
        with self._lock, self._db:
            self._db.execute("DELETE FROM data_dictionary WHERE column_name = ?", (key,))

    # ---- admin helpers (ignore the simulated outage) ---------------------
    def peek_all(self):
        return self._query("SELECT * FROM data_dictionary ORDER BY column_name COLLATE NOCASE")

    def clear(self):
        with self._lock, self._db:
            self._db.execute("DELETE FROM data_dictionary")
