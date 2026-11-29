"""Replication between the SQL node and the NoSQL node.

Only records whose placement is "both" are replicated. Records placed in a
single database are written to that database alone.

Two modes (switchable at runtime):

SYNCHRONOUS  - two-phase commit.
    Phase 1 (prepare): the coordinator asks both nodes to vote; a node votes
                       "yes" only if it is online. It also snapshots the old
                       copy (the "before image").
    Phase 2 (commit):  the change is applied to both nodes. If the second
                       commit fails, the first is rolled back from its before
                       image. Result: both copies change, or neither does.

ASYNCHRONOUS - log shipping (eventual consistency).
    The write is applied to ONE node (the "origin", chosen by the user or
    failed over automatically) and appended to a durable replication log with
    status "pending". A background replicator (and the "Replicate now" button)
    ships pending entries, in order, to the other node. If the target is down
    the entries wait and are retried.

Conflict resolution (when both nodes were written before they synchronised):
    last-writer-wins on the tuple (version, updated_at, node priority).
    The tuple is a total order and is the same whichever direction an entry is
    shipped, so both nodes converge on the same winner. A delete wins a tie
    but never overrides a strictly newer update.

Anti-entropy: verify() compares every "both" record on the two nodes and
repair() converges any copies that still differ.
"""
import json
import sqlite3
import threading

from common import (EDITABLE, NODES, PLACEMENTS, Conflict, NodeUnavailable, NotFound,
                    ValidationError, clean_fields, now_iso, same_copy)

PRIORITY = {"sql": 1, "nosql": 0}  # final tie-breaker so ranks are never equal
LABEL = {"sql": "SQL", "nosql": "NoSQL"}

LOG_SCHEMA = """
CREATE TABLE IF NOT EXISTS repl_log (
    seq         INTEGER PRIMARY KEY AUTOINCREMENT,
    created_at  TEXT NOT NULL,
    mode        TEXT NOT NULL,
    op          TEXT NOT NULL,
    record_key  TEXT NOT NULL,
    source      TEXT NOT NULL,
    target      TEXT NOT NULL,
    version     INTEGER NOT NULL,
    payload     TEXT NOT NULL,
    status      TEXT NOT NULL,      -- pending | applied | superseded | aborted
    attempts    INTEGER NOT NULL DEFAULT 0,
    detail      TEXT NOT NULL DEFAULT '',
    applied_at  TEXT
);
CREATE INDEX IF NOT EXISTS idx_log_status ON repl_log (status);
"""


def rank(rec, node):
    return (rec["version"], rec["updated_at"], PRIORITY[node])


class Replicator:
    def __init__(self, sql, nosql, log_path, mode="sync"):
        self.nodes = {"sql": sql, "nosql": nosql}
        self.mode = mode
        self.lock = threading.RLock()
        self._log_db = sqlite3.connect(str(log_path), check_same_thread=False)
        self._log_db.row_factory = sqlite3.Row
        self._log_db.executescript(LOG_SCHEMA)
        self._log_db.commit()
        self._stop = threading.Event()
        self._thread = None

    # ====================================================================
    # background replicator
    # ====================================================================
    def start(self, interval=5.0):
        def loop():
            while not self._stop.wait(interval):
                try:
                    self.replicate_pending()
                except Exception:  # never let the worker die
                    pass
        self._thread = threading.Thread(target=loop, daemon=True, name="replicator")
        self._thread.start()

    def stop(self):
        self._stop.set()

    def set_mode(self, mode):
        if mode not in ("sync", "async"):
            raise ValidationError("mode must be 'sync' or 'async'")
        with self.lock:
            if mode == "sync":
                self.replicate_pending()  # drain the queue before switching
            self.mode = mode

    # ====================================================================
    # log helpers
    # ====================================================================
    def _log(self, mode, op, key, source, target, version, rec, status, detail):
        with self.lock:
            self._log_db.execute(
                "INSERT INTO repl_log (created_at, mode, op, record_key, source, target, version,"
                " payload, status, detail, applied_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                (now_iso(), mode, op, key, source, target, version, json.dumps(rec), status,
                 detail, None if status == "pending" else now_iso()))
            self._log_db.commit()

    def log(self, limit=40):
        with self.lock:
            rows = self._log_db.execute(
                "SELECT seq, created_at, mode, op, record_key, source, target, version, status,"
                " attempts, detail FROM repl_log ORDER BY seq DESC LIMIT ?", (limit,)).fetchall()
        return [dict(r) for r in rows]

    def pending_count(self):
        with self.lock:
            return self._log_db.execute(
                "SELECT COUNT(*) FROM repl_log WHERE status = 'pending'").fetchone()[0]

    def _pending_keys(self):
        with self.lock:
            return {r[0] for r in self._log_db.execute(
                "SELECT DISTINCT record_key FROM repl_log WHERE status = 'pending'")}

    def _last_seq(self):
        with self.lock:
            return self._log_db.execute("SELECT COALESCE(MAX(seq), 0) FROM repl_log").fetchone()[0]

    # ====================================================================
    # reads
    # ====================================================================
    def copies(self, key):
        """Copies of a record on every reachable node."""
        found, unavailable = {}, []
        for n, node in self.nodes.items():
            try:
                rec = node.get(key)
            except NodeUnavailable:
                unavailable.append(n)
                continue
            if rec:
                found[n] = rec
        return found, unavailable

    def get_record(self, key):
        found, unavailable = self.copies(key)
        if not found:
            if unavailable:
                raise NodeUnavailable(
                    f"Record not found on the reachable database; "
                    f"{', '.join(LABEL[u] for u in unavailable)} is offline.")
            raise NotFound(f"No record named '{key}'.")
        winner = max(found, key=lambda n: rank(found[n], n))
        return {"key": key, "copies": found, "winner": winner, "unavailable": unavailable,
                "placement": found[winner]["placement"]}

    def search(self, scope="all", q="", placement=None):
        if scope in NODES:
            recs = self.nodes[scope].search(q, placement)
            return {"results": [dict(r, matched_in=[scope], versions={scope: r["version"]},
                                     diverged=False) for r in recs],
                    "unavailable": []}
        if scope != "all":
            raise ValidationError("scope must be all, sql or nosql")

        matched, unavailable = {}, []
        for n, node in self.nodes.items():
            try:
                for r in node.search(q, placement):
                    matched.setdefault(r["column_name"], {})[n] = r
            except NodeUnavailable:
                unavailable.append(n)

        results = []
        for key, cps in matched.items():
            # A "both" record may match in only one store (copies differ): fetch the other copy
            # so the result shows the true state of replication.
            full = dict(cps)
            for n in NODES:
                if n not in full and n not in unavailable and any(
                        c["placement"] == "both" for c in cps.values()):
                    other = self.nodes[n].get(key)
                    if other:
                        full[n] = other
            win = max(full, key=lambda n: rank(full[n], n))
            diverged = len(full) > 1 and not same_copy(full["sql"], full["nosql"])
            results.append(dict(full[win], matched_in=sorted(cps),
                                versions={n: r["version"] for n, r in full.items()},
                                diverged=diverged))
        results.sort(key=lambda r: r["column_name"].lower())
        return {"results": results, "unavailable": unavailable}

    def stats(self):
        placement_of, nodes = {}, {}
        for n, node in self.nodes.items():
            items = node.peek_all()
            nodes[n] = {"online": node.online, "records": len(items)}
            for r in items:
                placement_of.setdefault(r["column_name"], r["placement"])
        counts = {p: 0 for p in PLACEMENTS}
        for p in placement_of.values():
            counts[p] += 1
        return {"mode": self.mode, "nodes": nodes, "placement": counts,
                "total": len(placement_of), "pending": self.pending_count(),
                "last_seq": self._last_seq()}

    # ====================================================================
    # writes (public API)
    # ====================================================================
    def create(self, fields, placement, via=None):
        data = clean_fields(fields)
        key = data.get("column_name", "")
        if not key:
            raise ValidationError("Column name is required.")
        if placement not in PLACEMENTS:
            raise ValidationError("placement must be sql, nosql or both.")
        rec = {f: data.get(f, "") for f in EDITABLE}
        rec.update(column_name=key, placement=placement, version=1, updated_at=now_iso())
        with self.lock:
            found, _ = self.copies(key)
            if found:
                raise Conflict(f"'{key}' already exists.")
            self._write("create", key, rec, via)
        return rec

    def update(self, key, fields, via=None, expected_version=None):
        with self.lock:
            base, via = self._base_for_write(key, via, expected_version)
            data = clean_fields(fields)
            data.pop("column_name", None)  # the key is immutable
            new = dict(base, **{f: data[f] for f in EDITABLE if f in data})
            new.update(version=base["version"] + 1, updated_at=now_iso())
            self._write("update", key, new, via)
        return new

    def delete(self, key, via=None, expected_version=None):
        with self.lock:
            base, via = self._base_for_write(key, via, expected_version)
            gone = dict(base, version=base["version"] + 1, updated_at=now_iso())
            self._write("delete", key, gone, via)
        return gone

    # ====================================================================
    # write internals
    # ====================================================================
    def _default_via(self):
        return "sql" if self.nodes["sql"].online else "nosql"

    def _base_for_write(self, key, via, expected_version):
        found, unavailable = self.copies(key)
        if not found:
            if unavailable:
                raise NodeUnavailable(
                    f"Record not found on the reachable database; "
                    f"{', '.join(LABEL[u] for u in unavailable)} is offline.")
            raise NotFound(f"No record named '{key}'.")
        placement = next(iter(found.values()))["placement"]
        if placement == "both" and self.mode == "async":
            via = via or self._default_via()
            if via not in NODES:
                raise ValidationError("via must be sql or nosql")
            if via not in found:
                raise NodeUnavailable(f"The {LABEL[via]} database is offline or has no copy of '{key}'.")
            base = found[via]
        else:
            if placement != "both" and placement not in found:
                raise NodeUnavailable(f"The {LABEL[placement]} database is offline.")
            base = max(found.items(), key=lambda kv: rank(kv[1], kv[0]))[1]
        if expected_version not in (None, "") and int(expected_version) != base["version"]:
            raise Conflict(
                f"'{key}' was changed by someone else (now version {base['version']}). Reload and retry.")
        return base, via

    def _write(self, op, key, rec, via):
        placement = rec["placement"]
        if placement != "both":
            node = placement
            self.nodes[node]._check()
            self._apply(node, op, key, rec)
        elif self.mode == "sync":
            self._two_phase(op, key, rec)
        else:
            self._async(op, key, rec, via)

    def _apply(self, node, op, key, rec):
        if op == "delete":
            self.nodes[node].delete(key)
        else:
            self.nodes[node].put(rec)

    def _restore(self, node, key, before):
        if before is None:
            self.nodes[node].delete(key)
        else:
            self.nodes[node].put(before)

    # ---- synchronous: two-phase commit ----------------------------------
    def _two_phase(self, op, key, rec):
        before = {}
        for n in NODES:  # phase 1: prepare / vote
            try:
                self.nodes[n]._check()
                before[n] = self.nodes[n].get(key)
            except NodeUnavailable:
                self._log("sync", op, key, "coordinator", "sql+nosql", rec["version"], rec,
                          "aborted", f"prepare failed: {n} voted no (offline); nothing was written")
                raise NodeUnavailable(
                    f"The {LABEL[n]} database is offline, so the change was cancelled on both "
                    f"(synchronous mode keeps the copies identical). Switch to asynchronous "
                    f"mode to keep working while it is down.")
        done = []
        try:  # phase 2: commit
            for n in NODES:
                self._apply(n, op, key, rec)
                done.append(n)
        except Exception as exc:
            for n in done:  # roll back what already committed
                self._restore(n, key, before[n])
            self._log("sync", op, key, "coordinator", "sql+nosql", rec["version"], rec,
                      "aborted", f"commit failed ({exc}); rolled back")
            raise
        self._log("sync", op, key, "coordinator", "sql+nosql", rec["version"], rec,
                  "applied", "two-phase commit: both databases committed")

    # ---- asynchronous: write one node, queue the other ------------------
    def _async(self, op, key, rec, via):
        via = via or self._default_via()
        if via not in NODES:
            raise ValidationError("via must be sql or nosql")
        self.nodes[via]._check()
        other = "nosql" if via == "sql" else "sql"
        self._apply(via, op, key, rec)
        self._log("async", op, key, via, other, rec["version"], rec, "pending",
                  f"written to {via}; queued for {other}")

    def replicate_pending(self):
        """Ship queued entries to their target nodes, oldest first."""
        summary = {"applied": 0, "superseded": 0, "waiting": 0}
        with self.lock:
            rows = self._log_db.execute(
                "SELECT * FROM repl_log WHERE status = 'pending' ORDER BY seq").fetchall()
            blocked = set()
            for r in rows:
                target = r["target"]
                if target in blocked:  # keep per-target ordering
                    summary["waiting"] += 1
                    continue
                try:
                    self.nodes[target]._check()
                except NodeUnavailable:
                    self._log_db.execute(
                        "UPDATE repl_log SET attempts = attempts + 1,"
                        " detail = ? WHERE seq = ?", (f"{target} is offline; will retry", r["seq"]))
                    blocked.add(target)
                    summary["waiting"] += 1
                    continue
                status, detail = self._resolve(target, r["source"], r["op"], r["record_key"],
                                               json.loads(r["payload"]))
                self._log_db.execute(
                    "UPDATE repl_log SET status = ?, detail = ?, attempts = attempts + 1,"
                    " applied_at = ? WHERE seq = ?", (status, detail, now_iso(), r["seq"]))
                summary[status] += 1
            self._log_db.commit()
        return summary

    def _resolve(self, target, source, op, key, rec):
        """Apply one shipped change to `target`, resolving conflicts (last-writer-wins)."""
        node = self.nodes[target]
        cur = node.get(key)
        if op == "delete":
            if cur is None:
                return "applied", "already absent"
            if cur["version"] > rec["version"]:
                return "superseded", (f"kept {target} copy v{cur['version']}: newer than "
                                      f"delete v{rec['version']}")
            node.delete(key)
            return "applied", "deleted"
        if cur is None:
            node.put(rec)
            return "applied", "created"
        if same_copy(cur, rec):
            return "applied", "already up to date"
        if rank(rec, source) > rank(cur, target):
            node.put(rec)
            return "applied", f"overwrote v{cur['version']} with v{rec['version']}"
        return "superseded", (f"conflict: kept {target} copy v{cur['version']} "
                              f"(wins over v{rec['version']})")

    # ====================================================================
    # anti-entropy
    # ====================================================================
    def verify(self):
        """Compare all 'both' records on the two nodes."""
        for n in NODES:
            self.nodes[n]._check()
        a = {r["column_name"]: r for r in self.nodes["sql"].all("both")}
        b = {r["column_name"]: r for r in self.nodes["nosql"].all("both")}
        pending = self._pending_keys()
        in_sync, diverged, missing = 0, [], []
        for key in sorted(set(a) | set(b), key=str.lower):
            if key in a and key in b:
                if same_copy(a[key], b[key]):
                    in_sync += 1
                else:
                    diverged.append({"key": key, "pending": key in pending,
                                     "sql": a[key]["version"], "nosql": b[key]["version"]})
            else:
                missing.append({"key": key, "pending": key in pending,
                                "missing_on": "nosql" if key in a else "sql"})
        return {"checked": len(set(a) | set(b)), "in_sync": in_sync, "diverged": diverged,
                "missing": missing, "pending_entries": len(pending)}

    def repair(self):
        """Ship the queue, then converge whatever still differs."""
        with self.lock:
            self.replicate_pending()
            report = self.verify()
            pending = self._pending_keys()
            fixed = 0
            for item in report["diverged"]:
                key = item["key"]
                if key in pending:
                    continue
                a, b = self.nodes["sql"].get(key), self.nodes["nosql"].get(key)
                win, lose = ("sql", "nosql") if rank(a, "sql") > rank(b, "nosql") else ("nosql", "sql")
                src = a if win == "sql" else b
                self.nodes[lose].put(src)
                self._log("repair", "update", key, win, lose, src["version"], src, "applied",
                          f"anti-entropy: copied {win} copy v{src['version']} to {lose}")
                fixed += 1
            for item in report["missing"]:
                key = item["key"]
                if key in pending:
                    continue
                src_node = "nosql" if item["missing_on"] == "sql" else "sql"
                src = self.nodes[src_node].get(key)
                self.nodes[item["missing_on"]].put(src)
                self._log("repair", "create", key, src_node, item["missing_on"], src["version"],
                          src, "applied", f"anti-entropy: restored missing copy from {src_node}")
                fixed += 1
        return {"repaired": fixed, "after": self.verify()}
