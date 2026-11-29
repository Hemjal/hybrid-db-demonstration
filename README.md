# Sales data dictionary on SQL + NoSQL with replication

One dataset (`data/sales_data_dictionary.csv`, 36 rows) stored in two different kinds of database, with a web front end to search and edit it and a replication protocol that keeps the shared records consistent.

## Run it

```bash
python -m venv venv                  # Create virtual environment
source venv/bin/activate            # Activate venv (Ubuntu)
pip install -r requirements.txt     # only Flask is required
python app.py                       # open http://127.0.0.1:5000
python -m unittest discover -s tests -v   # 25 automated tests
```

The first start creates `data/sql.db`, `data/documents.json` and `data/replication_log.db` and loads the CSV. Delete those three files (or press "Reset both databases" in the UI) to start over.

## The two databases

| | Type | Implementation | Why this type |
|---|---|---|---|
| SQL | Relational | SQLite, table `data_dictionary` with primary key, `CHECK` constraint, index, parameterised `LIKE` queries | Fixed schema, constraints, transactions |
| NoSQL | Document store | JSON documents (`_id` + fields + nested `meta`) queried with MongoDB-style filters (`$or`, `$regex`, dotted paths) | Schema-less documents, nested metadata |

The NoSQL side defaults to a small embedded document engine so the project runs with no installation. To use a real MongoDB server instead (Using docker):

```bash
docker run --name mongodb -p 27017:27017 -d mongo
docker exec mongodb mongosh --eval 'db.runCommand({ ping: 1 })'
NOSQL_BACKEND=mongo MONGO_URI=mongodb://localhost:27017 python app.py
```

The MongoDB engine uses the same filters and the same interface as the embedded one. It could not be tested against a live MongoDB server while this project was written; the embedded engine is what the tests cover.

## Data placement (1/3, 1/3, 1/3)

Row *i* of the CSV goes to NoSQL only (*i* mod 3 = 0), SQL only (1) or both (2). The 36 rows give exactly **12 NoSQL only, 12 SQL only, 12 in both**, so each database holds 24 records. The coloured bar at the top of the page shows this live.

## Front end

* Search **all databases**, **SQL only** or **NoSQL only**; free text over every field, plus a placement filter. "All" merges both databases, shows where each record is stored with its version, and flags records whose two copies differ.
* **Add**, **edit** and **delete** records. The column name (primary key) cannot be changed.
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
| `loader.py` | CSV import and the 1/3 split |
| `static/index.html` | Front end |
| `tests/test_system.py` | Tests |

## Known limits

* The coordinator runs in the same process as both databases, so "two-phase commit" does not cover a crash of the coordinator itself between the two commits.
* The supplied CSV is a data dictionary (one row per column of a sales dataset), so each of its rows is one record here.
