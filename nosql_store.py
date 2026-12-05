"""Document database node.

Records are stored as schema-less JSON documents with the replication metadata
nested in a `meta` sub-document:

    {"_id": "row-000001", "Transaction_ID": "...", "Order_ID": "...", ...,
     "meta": {"placement": "both", "version": 3, "updated_at": "..."}}

Two interchangeable engines speak the same MongoDB-style filter language:

* EmbeddedEngine - zero-install document store persisted to one JSON file
  (default, so the project runs anywhere).
* MongoEngine    - real MongoDB through pymongo. Enable with
                   NOSQL_BACKEND=mongo (and optionally MONGO_URI).
"""
import copy
import json
import os
import re
import threading

from common import EDITABLE, RECORD_KEY, NodeUnavailable


def _get_path(doc, path):
    for part in path.split("."):
        if not isinstance(doc, dict):
            return None
        doc = doc.get(part)
    return doc


def match(doc, query):
    """Evaluate the subset of MongoDB filters this app uses:
    equality (incl. dotted paths), {"$regex", "$options"}, $or, $and."""
    for key, cond in query.items():
        if key == "$or":
            if not any(match(doc, q) for q in cond):
                return False
        elif key == "$and":
            if not all(match(doc, q) for q in cond):
                return False
        else:
            val = _get_path(doc, key)
            if isinstance(cond, dict) and "$regex" in cond:
                flags = re.I if "i" in cond.get("$options", "") else 0
                if not isinstance(val, str) or not re.search(cond["$regex"], val, flags):
                    return False
            elif val != cond:
                return False
    return True


class EmbeddedEngine:
    name = "Embedded document store (JSON file)"

    def __init__(self, path):
        self.path = str(path)
        self._lock = threading.RLock()
        self._docs = {}
        if os.path.exists(self.path):
            with open(self.path, encoding="utf-8") as fh:
                self._docs = json.load(fh)

    def _flush(self):
        tmp = self.path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(self._docs, fh, ensure_ascii=False, indent=1)
        os.replace(tmp, self.path)  # atomic on every platform

    def find(self, query):
        with self._lock:
            docs = [copy.deepcopy(d) for d in self._docs.values() if match(d, query)]
        return sorted(docs, key=lambda d: d["_id"].lower())

    def get(self, _id):
        with self._lock:
            return copy.deepcopy(self._docs.get(_id))

    def replace(self, doc):
        with self._lock:
            self._docs[doc["_id"]] = copy.deepcopy(doc)
            self._flush()

    def replace_many(self, docs):
        with self._lock:
            self._docs.update({doc["_id"]: copy.deepcopy(doc) for doc in docs})
            self._flush()

    def delete(self, _id):
        with self._lock:
            self._docs.pop(_id, None)
            self._flush()

    def clear(self):
        with self._lock:
            self._docs = {}
            self._flush()


class MongoEngine:
    def __init__(self, uri, db_name="sales_assignment"):
        from pymongo import MongoClient, ReplaceOne  # imported only for this engine
        client = MongoClient(uri, serverSelectionTimeoutMS=3000)
        client.admin.command("ping")  # fail fast if the server is not reachable
        self.col = client[db_name]["sales_transactions"]
        self._replace_one = ReplaceOne
        self.name = f"MongoDB ({uri})"

    def find(self, query):
        return list(self.col.find(query).sort("_id", 1))

    def get(self, _id):
        return self.col.find_one({"_id": _id})

    def replace(self, doc):
        self.col.replace_one({"_id": doc["_id"]}, doc, upsert=True)

    def replace_many(self, docs):
        if docs:
            self.col.bulk_write([
                self._replace_one({"_id": doc["_id"]}, doc, upsert=True)
                for doc in docs
            ], ordered=True)

    def delete(self, _id):
        self.col.delete_one({"_id": _id})

    def clear(self):
        self.col.delete_many({})


def make_engine(data_dir):
    if os.environ.get("NOSQL_BACKEND", "embedded").lower() == "mongo":
        return MongoEngine(os.environ.get("MONGO_URI", "mongodb://localhost:27017"))
    return EmbeddedEngine(os.path.join(str(data_dir), "sales_transactions_documents.json"))


class NoSQLStore:
    name = "nosql"
    label = "NoSQL (document store)"

    def __init__(self, engine):
        self.engine = engine
        self.online = True

    def _check(self):
        if not self.online:
            raise NodeUnavailable("The NoSQL database is offline.")

    # ---- record <-> document mapping -------------------------------------
    @staticmethod
    def to_doc(rec):
        doc = {"_id": rec[RECORD_KEY]}
        for f in EDITABLE:
            doc[f] = rec[f]
        doc["meta"] = {k: rec[k] for k in ("placement", "version", "updated_at")}
        return doc

    @staticmethod
    def from_doc(doc):
        if doc is None:
            return None
        rec = {RECORD_KEY: doc["_id"]}
        for f in EDITABLE:
            rec[f] = doc.get(f, "")
        rec.update(doc["meta"])
        return rec

    # ---- reads -----------------------------------------------------------
    def get(self, key):
        self._check()
        return self.from_doc(self.engine.get(key))

    def search(self, q="", placement=None):
        self._check()
        query = {}
        if q:
            pattern = re.escape(q)
            query["$or"] = [
                {f: {"$regex": pattern, "$options": "i"}} for f in ["_id", *EDITABLE]]
        if placement:
            query["meta.placement"] = placement
        return [self.from_doc(d) for d in self.engine.find(query)]

    def all(self, placement=None):
        return self.search("", placement)

    # ---- writes ----------------------------------------------------------
    def put(self, rec):
        self.put_many([rec])

    def put_many(self, records):
        self._check()
        self.engine.replace_many([self.to_doc(rec) for rec in records])

    def delete(self, key):
        self._check()
        self.engine.delete(key)

    # ---- admin helpers (ignore the simulated outage) ---------------------
    def peek_all(self):
        return [self.from_doc(d) for d in self.engine.find({})]

    def clear(self):
        self.engine.clear()
