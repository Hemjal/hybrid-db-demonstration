"""Load transaction records and read their data-dictionary metadata.

Row i goes to:   i % 3 == 0 -> NoSQL only
                 i % 3 == 1 -> SQL only
                 i % 3 == 2 -> both (replicated)
"""
import csv
from functools import lru_cache

from common import EDITABLE, RECORD_KEY, configure_fields, now_iso

ASSIGNMENT = ("nosql", "sql", "both")


@lru_cache(maxsize=1)
def _read_transaction_csv(path):
    with open(path, newline="", encoding="utf-8-sig") as fh:
        reader = csv.DictReader(fh)
        fields = reader.fieldnames or []
        if not fields or "Transaction_ID" not in fields:
            raise ValueError(f"{path} must contain a Transaction_ID column")
        rows = list(reader)
    if not rows:
        raise ValueError(f"{path} does not contain any transaction rows")

    records = []
    for i, row in enumerate(rows):
        rec = {field: (row.get(field) or "").strip() for field in fields}
        rec[RECORD_KEY] = f"row-{i + 1:06d}"
        rec["placement"] = ASSIGNMENT[i % 3]
        rec["version"] = 1
        rec["updated_at"] = now_iso()
        records.append(rec)
    return fields, records


def read_csv(path):
    """Read transactions while retaining repeated Transaction_ID rows."""
    fields, records = _read_transaction_csv(str(path))
    configure_fields(fields)
    return records


def read_data_dictionary(path):
    """Map data-dictionary descriptions to the transaction CSV columns."""
    with open(path, newline="", encoding="utf-8-sig") as fh:
        reader = csv.DictReader(fh)
        descriptions = {row["Column_Name"]: row for row in reader}
    missing = set(EDITABLE) - descriptions.keys()
    if missing:
        raise ValueError(f"{path} is missing transaction metadata for: {', '.join(sorted(missing))}")
    return [
        {
            "name": field,
            "description": descriptions[field].get("Description", ""),
            "data_type": descriptions[field].get("Data_Type", ""),
            "example_value": descriptions[field].get("Example_Value", ""),
            "business_meaning": descriptions[field].get("Business_Meaning", ""),
        }
        for field in EDITABLE
    ]


def load(csv_path, nodes, log=None):
    """Write the initial data straight to the nodes (bypasses replication)."""
    records = read_csv(csv_path)
    batches = {"sql": [], "nosql": []}
    for rec in records:
        targets = ("sql", "nosql") if rec["placement"] == "both" else (rec["placement"],)
        for t in targets:
            batches[t].append(rec)
    for node, batch in batches.items():
        nodes[node].put_many(batch)
    if log:
        log("load", "create", f"{len(records)} records", "csv", "sql+nosql", 1, {},
            "applied", "initial load from sales_transactions_2022_2025.csv")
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
