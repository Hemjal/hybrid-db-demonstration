"""Relational database node: SQLite with a schema derived from the transaction CSV."""
import sqlite3
import threading

from common import EDITABLE, FIELDS, RECORD_KEY, NodeUnavailable


class SQLStore:
    name = "sql"
    label = "SQL (SQLite)"

    def __init__(self, path):
        self.online = True
        self._lock = threading.RLock()
        self._db = sqlite3.connect(str(path), check_same_thread=False)
        self._db.row_factory = sqlite3.Row
        self.columns = FIELDS + ["placement", "version", "updated_at"]
        fields = ",\n".join(f'"{field}" TEXT NOT NULL DEFAULT \'\'' for field in EDITABLE)
        self._db.executescript(f"""
            CREATE TABLE IF NOT EXISTS sales_transactions (
                "{RECORD_KEY}" TEXT PRIMARY KEY,
                {fields},
                placement TEXT NOT NULL CHECK (placement IN ('sql', 'nosql', 'both')),
                version INTEGER NOT NULL DEFAULT 1,
                updated_at TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_transactions_id
                ON sales_transactions ("Transaction_ID");
        """)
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
        rows = self._query(
            f'SELECT * FROM sales_transactions WHERE "{RECORD_KEY}" = ?', (key,))
        return rows[0] if rows else None

    def search(self, q="", placement=None):
        self._check()
        where, params = [], []
        if q:
            esc = q.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
            where.append("(" + " OR ".join(
                f'"{field}" LIKE ? ESCAPE \'\\\'' for field in FIELDS) + ")")
            params += [f"%{esc}%"] * len(FIELDS)
        if placement:
            where.append("placement = ?")
            params.append(placement)
        sql = "SELECT * FROM sales_transactions"
        if where:
            sql += " WHERE " + " AND ".join(where)
        sql += f' ORDER BY "{RECORD_KEY}" COLLATE NOCASE'
        return self._query(sql, params)

    def all(self, placement=None):
        return self.search("", placement)

    # ---- writes ----------------------------------------------------------
    def put(self, rec):
        self.put_many([rec])

    def put_many(self, records):
        self._check()
        if not records:
            return
        columns = ", ".join(f'"{column}"' for column in self.columns)
        values = ", ".join("?" for _ in self.columns)
        updates = ", ".join(
            f'"{column}" = excluded."{column}"'
            for column in self.columns if column != RECORD_KEY
        )
        sql = (
            f"INSERT INTO sales_transactions ({columns}) VALUES ({values}) "
            f'ON CONFLICT("{RECORD_KEY}") DO UPDATE SET {updates}'
        )
        with self._lock, self._db:
            self._db.executemany(
                sql, ([rec[column] for column in self.columns] for rec in records))

    def delete(self, key):
        self._check()
        with self._lock, self._db:
            self._db.execute(
                f'DELETE FROM sales_transactions WHERE "{RECORD_KEY}" = ?', (key,))

    # ---- admin helpers (ignore the simulated outage) ---------------------
    def peek_all(self):
        return self._query(
            f'SELECT * FROM sales_transactions ORDER BY "{RECORD_KEY}" COLLATE NOCASE')

    def clear(self):
        with self._lock, self._db:
            self._db.execute("DELETE FROM sales_transactions")
