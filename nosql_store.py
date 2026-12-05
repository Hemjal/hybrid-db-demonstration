"""MongoDB document database node for transaction records."""
import os
import re

from common import EDITABLE, RECORD_KEY, NodeUnavailable
from pymongo.errors import PyMongoError


class MongoEngine:
    def __init__(self, uri, db_name="sales_assignment"):
        from pymongo import MongoClient, ReplaceOne

        self.client = MongoClient(uri, serverSelectionTimeoutMS=3000)
        try:
            self.client.admin.command("ping")
        except PyMongoError:
            self.client.close()
            raise
        self.col = self.client[db_name]["sales_transactions"]
        self._replace_one = ReplaceOne
        self.name = f"MongoDB ({db_name})"

    def find(self, query):
        return list(self.col.find(query).sort("_id", 1))

    def get(self, record_id):
        return self.col.find_one({"_id": record_id})

    def replace(self, doc):
        self.col.replace_one({"_id": doc["_id"]}, doc, upsert=True)

    def replace_many(self, docs):
        if docs:
            self.col.bulk_write([
                self._replace_one({"_id": doc["_id"]}, doc, upsert=True)
                for doc in docs
            ], ordered=True)

    def delete(self, record_id):
        self.col.delete_one({"_id": record_id})

    def clear(self):
        self.col.delete_many({})


def make_engine():
    uri = os.environ.get("MONGO_URI", "mongodb://localhost:27017")
    db_name = os.environ.get("MONGO_DB_NAME", "sales_assignment")
    return MongoEngine(uri, db_name)


class NoSQLStore:
    name = "nosql"
    label = "NoSQL (MongoDB)"

    def __init__(self, engine):
        self.engine = engine
        self.online = True

    def _check(self):
        if not self.online:
            raise NodeUnavailable("The MongoDB database is offline.")

    @staticmethod
    def to_doc(rec):
        doc = {"_id": rec[RECORD_KEY]}
        for field in EDITABLE:
            doc[field] = rec[field]
        doc["meta"] = {key: rec[key] for key in ("placement", "version", "updated_at")}
        return doc

    @staticmethod
    def from_doc(doc):
        if doc is None:
            return None
        rec = {RECORD_KEY: doc["_id"]}
        for field in EDITABLE:
            rec[field] = doc.get(field, "")
        rec.update(doc["meta"])
        return rec

    def get(self, key):
        self._check()
        return self.from_doc(self.engine.get(key))

    def search(self, q="", placement=None):
        self._check()
        query = {}
        if q:
            pattern = re.escape(q)
            query["$or"] = [
                {field: {"$regex": pattern, "$options": "i"}}
                for field in ["_id", *EDITABLE]
            ]
        if placement:
            query["meta.placement"] = placement
        return [self.from_doc(doc) for doc in self.engine.find(query)]

    def all(self, placement=None):
        return self.search("", placement)

    def put(self, rec):
        self.put_many([rec])

    def put_many(self, records):
        self._check()
        self.engine.replace_many([self.to_doc(rec) for rec in records])

    def delete(self, key):
        self._check()
        self.engine.delete(key)

    def peek_all(self):
        return [self.from_doc(doc) for doc in self.engine.find({})]

    def clear(self):
        self.engine.clear()
