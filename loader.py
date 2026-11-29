"""Load sales_data_dictionary.csv into the two databases.

Row i goes to:   i % 3 == 0 -> NoSQL only
                 i % 3 == 1 -> SQL only
                 i % 3 == 2 -> both (replicated)

With the 36 rows of the supplied file that is exactly 12 / 12 / 12.
"""
import csv

from common import CSV_HEADERS, EDITABLE, now_iso

ASSIGNMENT = ("nosql", "sql", "both")


def read_csv(path):
    with open(path, newline="", encoding="utf-8-sig") as fh:
        rows = list(csv.DictReader(fh))
    records = []
    for i, row in enumerate(rows):
        rec = {field: (row.get(header) or "").strip() for header, field in CSV_HEADERS.items()}
        rec["placement"] = ASSIGNMENT[i % 3]
        rec["version"] = 1
        rec["updated_at"] = now_iso()
        records.append(rec)
    return records


def load(csv_path, nodes, log=None):
    """Write the initial data straight to the nodes (bypasses replication)."""
    records = read_csv(csv_path)
    for rec in records:
        targets = ("sql", "nosql") if rec["placement"] == "both" else (rec["placement"],)
        for t in targets:
            nodes[t].put({k: rec[k] for k in ["column_name", *EDITABLE, "placement",
                                              "version", "updated_at"]})
    if log:
        log("load", "create", f"{len(records)} records", "csv", "sql+nosql", 1, {},
            "applied", "initial load from sales_data_dictionary.csv")
    return records


def seed_if_empty(csv_path, repl):
    if all(not n.peek_all() for n in repl.nodes.values()):
        # Loading is an admin action, so it also works while a node is flagged offline.
        saved = {k: n.online for k, n in repl.nodes.items()}
        for n in repl.nodes.values():
            n.online = True
        try:
            load(csv_path, repl.nodes, repl._log)
        finally:
            for k, n in repl.nodes.items():
                n.online = saved[k]
        return True
    return False


def reset(csv_path, repl):
    """Wipe both databases and the replication log, then reload the CSV."""
    with repl.lock:
        for n in repl.nodes.values():
            n.clear()
        repl._log_db.execute("DELETE FROM repl_log")
        repl._log_db.commit()
        for n in repl.nodes.values():
            n.online = True
        repl.mode = "sync"
        load(csv_path, repl.nodes, repl._log)
