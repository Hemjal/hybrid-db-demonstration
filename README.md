# Sales transactions on SQL + NoSQL with replication

The app loads `data/Sales_transactions_2022_2025.csv` into SQLite and a NoSQL document store. Each CSV row is assigned to exactly one of three placements: SQL only, NoSQL only, or both (replicated). The data dictionary supplies field names, types, and descriptions for the edit form.

## Run it

```bash
python -m venv venv                  # Create virtual environment
source venv/bin/activate            # Activate venv (Ubuntu)
pip install -r requirements.txt     # only Flask is required
python app.py                       # open http://127.0.0.1:5000
python -m unittest discover -s tests -v   # automated tests
```

The first start creates `data/sales_transactions.db`, `data/sales_transactions_documents.json` and `data/sales_transactions_replication_log.db`, then loads the transaction CSV. Use **Reload transactions from CSV** in the UI to discard changes and restore the original split.

## The two databases

| | Type | Implementation | Why this type |
|---|---|---|---|
| SQL | Relational | SQLite, table `sales_transactions` with a CSV-derived schema, row key, placement constraint, index, parameterized `LIKE` queries | Structured records, constraints, and transactions |
| NoSQL | Document store | JSON documents (`_id` + transaction fields + nested `meta`) queried with MongoDB-style filters (`$or`, `$regex`, dotted paths) | Flexible documents and nested replication metadata |

The NoSQL side defaults to a small embedded document engine so the project runs with no installation. To use a real MongoDB server instead (Using docker):

```bash
docker run --name mongodb -p 27017:27017 -d mongo
docker exec mongodb mongosh --eval 'db.runCommand({ ping: 1 })'
NOSQL_BACKEND=mongo MONGO_URI=mongodb://localhost:27017 python app.py
```

The MongoDB engine uses the same filters and the same interface as the embedded one. It could not be tested against a live MongoDB server while this project was written; the embedded engine is what the tests cover.

## Data placement (1/3, 1/3, 1/3)

Row *i* of the transaction CSV goes to NoSQL only (*i* mod 3 = 0), SQL only (1), or both (2). With 18,045 rows, there are exactly **6,015 NoSQL-only, 6,015 SQL-only, and 6,015 shared** records; each database contains 12,030 rows. The colored bar at the top of the page shows the current counts.

Some rows have the same `Transaction_ID` (including exact duplicate rows), so each source row gets a stable internal `record_id`. This preserves every CSV row and lets the UI modify or delete one specific row without treating `Transaction_ID` as unique.

## Front end

* Search transactions across **all databases**, **SQL only**, or **NoSQL only**, with free-text and placement filters. Results are paginated; shared rows show copy versions and any differences.
* **Add**, **edit**, and **delete** transaction records. The internal row key is immutable; `Transaction_ID` remains ordinary editable CSV data.
* Replication panel: queue state, replication log, *Replicate now*, *Check consistency*, *Repair*.
* Controls to test replication: switch mode, and *Simulate outage* for either database.

## Replication protocol

Only records stored in **both** databases are replicated. Every copy carries `version` and `updated_at`. Replication works in two modes, switchable at runtime.

**Synchronous: two-phase commit.**
1. *Prepare*: the coordinator asks both databases to vote. A database votes yes only if it is reachable, and it hands back its current copy (the before image).
2. *Commit*: the change is applied to both. If the second commit fails, the first is rolled back from the before image.

If a database is down the write is cancelled on both, so the copies never differ (consistency over availability).

**Asynchronous: log shipping.**
1. The change is written to one database (the *origin*, chosen in the dialog, or failed over automatically if the preferred one is down) and appended to a durable replication log as `pending`.
2. A background replicator (every 5 s, `REPL_INTERVAL` to change it) ships pending entries to the other database in order. If the target is down the entries stay pending and are retried (availability over consistency).

**Conflict resolution.** If both databases were changed before they synchronised, the winner is the copy with the higher `(version, updated_at, node priority)`. This is a total order that does not depend on shipping direction, so both databases converge to the same copy. A delete never overrides a strictly newer update.

**Anti-entropy.** *Check consistency* compares every shared record on both databases. *Repair* ships the queue first, then copies the winning version over any copy that still differs or is missing.

Every replicated write, abort, repair and conflict decision is recorded in `replication_log.db` and shown in the UI.

## Files

| File | Purpose |
|---|---|
| `app.py` | Flask server and JSON API |
| `sql_store.py` | SQL node (SQLite) |
| `nosql_store.py` | NoSQL node (document engines) |
| `replication.py` | Coordinator: 2PC, log shipping, conflict resolution, anti-entropy |
| `loader.py` | Transaction CSV import, split assignment, and dictionary metadata |
| `static/index.html` | Front end |
| `tests/test_system.py` | Tests |

## Known limits

* The coordinator runs in the same process as both databases, so "two-phase commit" does not cover a crash of the coordinator itself between the two commits.
* The NoSQL JSON engine is embedded for easy setup. A real MongoDB server can be selected with `NOSQL_BACKEND=mongo`; both engines use the same transaction documents and replication interface.
