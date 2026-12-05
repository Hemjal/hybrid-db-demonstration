"""Run with: python -m unittest discover -s tests -v"""
import csv
import os
import sys
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import app as app_module  # noqa: E402
from app import create_app  # noqa: E402
from pymongo import MongoClient  # noqa: E402


class MongoTestCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        uri = os.environ.get("MONGO_URI", "mongodb://localhost:27017")
        try:
            with MongoClient(uri, serverSelectionTimeoutMS=1000) as client:
                client.admin.command("ping")
        except Exception as error:
            raise unittest.SkipTest(f"MongoDB server required for tests: {error}") from error

    def setUp(self):
        self.mongo_db_name = f"assignment_test_{uuid4().hex}"
        self.mongo_env = patch.dict(os.environ, {"MONGO_DB_NAME": self.mongo_db_name})
        self.mongo_env.start()
        self.apps = []

    def tearDown(self):
        for app in self.apps:
            client = app.replicator.nodes["nosql"].engine.client
            client.drop_database(self.mongo_db_name)
            client.close()
        self.mongo_env.stop()


class Base(MongoTestCase):
    def setUp(self):
        super().setUp()
        self.tmp = tempfile.TemporaryDirectory()
        source = app_module.CSV_PATH
        fixture_path = Path(self.tmp.name) / "transactions.csv"
        with source.open(newline="", encoding="utf-8-sig") as src:
            reader = csv.DictReader(src)
            rows = [next(reader) for _ in range(6)]
            with fixture_path.open("w", newline="", encoding="utf-8") as dst:
                writer = csv.DictWriter(dst, fieldnames=reader.fieldnames)
                writer.writeheader()
                writer.writerows(rows)
        self.csv_patch = patch.object(app_module, "CSV_PATH", fixture_path)
        self.csv_patch.start()
        self.app = create_app(self.tmp.name, auto_replicate=False)
        self.apps.append(self.app)
        self.c = self.app.test_client()
        self.r = self.app.replicator

    def tearDown(self):
        self.csv_patch.stop()
        self.tmp.cleanup()
        super().tearDown()

    def search(self, scope="all", q="", placement="", page=1, per_page=50):
        return self.c.get("/api/search", query_string={
            "scope": scope, "q": q, "placement": placement,
            "page": page, "per_page": per_page,
        }).get_json()

    def both_key(self):
        return self.search(placement="both", per_page=1)["results"][0]["record_id"]


class PlacementTests(Base):
    def test_fixture_rows_are_split_into_equal_thirds(self):
        status = self.c.get("/api/status").get_json()
        self.assertEqual(status["total"], 6)
        self.assertEqual(status["placement"], {"sql": 2, "nosql": 2, "both": 2})
        self.assertEqual(status["nodes"]["sql"]["records"], 4)
        self.assertEqual(status["nodes"]["nosql"]["records"], 4)

    def test_all_shared_rows_are_identical(self):
        sql = {row["record_id"]: row for row in self.r.nodes["sql"].all("both")}
        nosql = {row["record_id"]: row for row in self.r.nodes["nosql"].all("both")}
        self.assertEqual(len(sql), 2)
        self.assertEqual(sql, nosql)

    def test_rows_in_only_one_store_are_disjoint(self):
        sql_only = {row["record_id"] for row in self.r.nodes["sql"].all("sql")}
        nosql_only = {row["record_id"] for row in self.r.nodes["nosql"].all("nosql")}
        self.assertEqual(len(sql_only), 2)
        self.assertEqual(len(nosql_only), 2)
        self.assertFalse(sql_only & {row["record_id"] for row in self.r.nodes["nosql"].all()})
        self.assertFalse(nosql_only & {row["record_id"] for row in self.r.nodes["sql"].all()})


class FullDatasetTests(MongoTestCase):
    def test_attached_csv_is_loaded_and_split_without_losing_duplicate_ids(self):
        with tempfile.TemporaryDirectory() as directory:
            app = create_app(directory, auto_replicate=False)
            self.apps.append(app)
            repl = app.replicator
            client = app.test_client()
            status = repl.stats()
            self.assertEqual(status["total"], 18045)
            self.assertEqual(status["placement"], {"sql": 6015, "nosql": 6015, "both": 6015})
            all_rows = repl.search("all")["results"]
            self.assertEqual(len(all_rows), 18045)
            self.assertEqual(len({row["record_id"] for row in all_rows}), 18045)
            self.assertEqual(len({row["Transaction_ID"] for row in all_rows}), 18000)
            first = client.get("/api/search?scope=all&per_page=100").get_json()
            last = client.get("/api/search?scope=all&page=181&per_page=100").get_json()
            self.assertEqual(first["total"], 18045)
            self.assertEqual(len(first["results"]), 100)
            self.assertEqual(len(last["results"]), 45)


class SearchTests(Base):
    def test_scopes_and_placement_filters(self):
        all_rows = self.search(per_page=1)
        sql_rows = self.search("sql", per_page=1)
        nosql_rows = self.search("nosql", per_page=1)
        both_rows = self.search(placement="both", per_page=1)
        self.assertEqual((all_rows["total"], sql_rows["total"], nosql_rows["total"]),
                         (6, 4, 4))
        self.assertEqual(both_rows["total"], 2)

    def test_search_matches_any_field_case_insensitively(self):
        response = self.search(q="WEBCAM", per_page=100)
        self.assertGreater(response["total"], 0)
        self.assertTrue(all(any("webcam" in value.casefold() for value in row.values())
                            for row in response["results"]))

    def test_search_all_is_union_of_each_database(self):
        for query in ("webcam", "laptop", "australia"):
            sql = {row["record_id"] for row in self.r.search("sql", query)["results"]}
            nosql = {row["record_id"] for row in self.r.search("nosql", query)["results"]}
            all_rows = {row["record_id"] for row in self.r.search("all", query)["results"]}
            self.assertEqual(sql | nosql, all_rows, query)

    def test_search_special_characters_are_literal(self):
        for query in ("%", ".*", "_"):
            self.assertEqual(self.search(q=query)["total"], 0)

    def test_invalid_pagination_is_rejected(self):
        self.assertEqual(self.c.get("/api/search?page=0").status_code, 400)
        self.assertEqual(self.c.get("/api/search?per_page=101").status_code, 400)
        self.assertEqual(self.c.get("/api/search?page=not-a-number").status_code, 400)

    def test_dictionary_metadata_matches_transaction_fields(self):
        metadata = self.c.get("/api/fields").get_json()
        self.assertEqual(len(metadata), 36)
        self.assertEqual(metadata[0]["name"], "Transaction_ID")
        self.assertTrue(metadata[0]["description"])


class SyncReplicationTests(Base):
    def test_update_reaches_both_copies(self):
        key = self.both_key()
        response = self.c.put(f"/api/records/{key}", json={"Quantity": "77"})
        self.assertEqual(response.status_code, 200)
        sql, nosql = self.r.nodes["sql"].get(key), self.r.nodes["nosql"].get(key)
        self.assertEqual(sql, nosql)
        self.assertEqual(sql["Quantity"], "77")
        self.assertEqual(sql["version"], 2)

    def test_single_store_update_touches_only_that_store(self):
        key = self.search("sql", placement="sql", per_page=1)["results"][0]["record_id"]
        self.c.put(f"/api/records/{key}", json={"Sales_Channel": "Test channel"})
        self.assertEqual(self.r.nodes["sql"].get(key)["Sales_Channel"], "Test channel")
        self.assertIsNone(self.r.nodes["nosql"].get(key))
        self.assertEqual(self.r.pending_count(), 0)

    def test_outage_aborts_synchronous_update(self):
        key = self.both_key()
        before = self.r.nodes["sql"].get(key)
        self.c.post("/api/nodes/nosql", json={"online": False})
        response = self.c.put(f"/api/records/{key}", json={"Quantity": "77"})
        self.assertEqual(response.status_code, 503)
        self.c.post("/api/nodes/nosql", json={"online": True})
        self.assertEqual(self.r.nodes["sql"].get(key), before)
        self.assertEqual(self.r.nodes["nosql"].get(key), before)
        self.assertEqual(self.r.log(1)[0]["status"], "aborted")

    def test_commit_failure_rolls_back_first_node(self):
        key = self.both_key()
        before = self.r.nodes["sql"].get(key)
        original_put = self.r.nodes["nosql"].put

        self.r.nodes["nosql"].put = Mock(side_effect=RuntimeError("disk full"))
        with self.assertRaises(RuntimeError):
            self.r.update(key, {"Quantity": "77"})
        self.r.nodes["nosql"].put = original_put
        self.assertEqual(self.r.nodes["sql"].get(key), before)

    def test_create_allows_duplicate_transaction_ids_and_delete(self):
        body = {"Transaction_ID": "T-MANUAL", "Product_Name": "Test item", "placement": "both"}
        first = self.c.post("/api/records", json=body)
        second = self.c.post("/api/records", json=body)
        self.assertEqual(first.status_code, 201)
        self.assertEqual(second.status_code, 201)
        key = first.get_json()["record_id"]
        self.assertNotEqual(key, second.get_json()["record_id"])
        self.assertIsNotNone(self.r.nodes["sql"].get(key))
        self.assertIsNotNone(self.r.nodes["nosql"].get(key))
        self.assertEqual(self.c.delete(f"/api/records/{key}").status_code, 200)
        self.assertIsNone(self.r.nodes["sql"].get(key))
        self.assertIsNone(self.r.nodes["nosql"].get(key))

    def test_transaction_id_is_editable_but_row_key_is_immutable(self):
        key = self.both_key()
        self.c.put(f"/api/records/{key}", json={
            "record_id": "changed-key", "Transaction_ID": "T-UPDATED",
        })
        self.assertEqual(self.r.nodes["sql"].get(key)["Transaction_ID"], "T-UPDATED")
        self.assertIsNone(self.r.nodes["sql"].get("changed-key"))

    def test_create_requires_transaction_id(self):
        response = self.c.post("/api/records", json={"placement": "both"})
        self.assertEqual(response.status_code, 400)

    def test_optimistic_concurrency(self):
        key = self.both_key()
        self.c.put(f"/api/records/{key}", json={"Quantity": "2"})
        stale = self.c.put(f"/api/records/{key}", json={
            "Quantity": "3", "expected_version": 1,
        })
        self.assertEqual(stale.status_code, 409)


class AsyncReplicationTests(Base):
    def setUp(self):
        super().setUp()
        self.c.post("/api/mode", json={"mode": "async"})
        self.key = self.both_key()

    def test_write_is_queued_then_shipped(self):
        self.c.put(f"/api/records/{self.key}", json={
            "Product_Name": "Async edit", "via": "sql",
        })
        self.assertEqual(self.r.nodes["sql"].get(self.key)["Product_Name"], "Async edit")
        self.assertNotEqual(self.r.nodes["nosql"].get(self.key)["Product_Name"], "Async edit")
        self.assertEqual(self.r.pending_count(), 1)
        self.assertTrue(self.search(q="Async edit")["results"][0]["diverged"])
        self.r.replicate_pending()
        self.assertEqual(self.r.pending_count(), 0)
        self.assertEqual(self.r.nodes["sql"].get(self.key), self.r.nodes["nosql"].get(self.key))

    def test_offline_target_keeps_entries_pending(self):
        self.c.post("/api/nodes/nosql", json={"online": False})
        self.c.put(f"/api/records/{self.key}", json={"Quantity": "77"})
        self.c.put(f"/api/records/{self.key}", json={"Quantity": "88"})
        self.assertEqual(self.r.replicate_pending()["waiting"], 2)
        self.c.post("/api/nodes/nosql", json={"online": True})
        self.r.replicate_pending()
        self.assertEqual(self.r.pending_count(), 0)
        self.assertEqual(self.r.nodes["nosql"].get(self.key)["Quantity"], "88")
        self.assertEqual(self.r.nodes["nosql"].get(self.key)["version"], 3)

    def test_origin_failover(self):
        self.c.post("/api/nodes/sql", json={"online": False})
        response = self.c.put(f"/api/records/{self.key}", json={"Quantity": "99"})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(self.r.log(1)[0]["source"], "nosql")

    def test_conflicting_writes_converge(self):
        self.c.put(f"/api/records/{self.key}", json={
            "Product_Name": "SQL edit", "via": "sql",
        })
        self.c.put(f"/api/records/{self.key}", json={
            "Product_Name": "NoSQL edit", "via": "nosql",
        })
        self.assertEqual(self.r.pending_count(), 2)
        self.r.replicate_pending()
        sql, nosql = self.r.nodes["sql"].get(self.key), self.r.nodes["nosql"].get(self.key)
        self.assertEqual(sql, nosql)
        self.assertEqual(sql["Product_Name"], "NoSQL edit")
        self.assertIn("superseded", {entry["status"] for entry in self.r.log(10)})

    def test_delete_replicates(self):
        self.c.delete(f"/api/records/{self.key}")
        self.r.replicate_pending()
        self.assertIsNone(self.r.nodes["sql"].get(self.key))
        self.assertIsNone(self.r.nodes["nosql"].get(self.key))

    def test_newer_update_beats_older_delete(self):
        self.c.delete(f"/api/records/{self.key}?via=sql")
        self.c.put(f"/api/records/{self.key}", json={"Quantity": "3", "via": "nosql"})
        self.c.put(f"/api/records/{self.key}", json={"Quantity": "4", "via": "nosql"})
        self.r.replicate_pending()
        self.assertEqual(self.r.nodes["nosql"].get(self.key)["Quantity"], "4")

    def test_switching_to_sync_drains_queue(self):
        self.c.put(f"/api/records/{self.key}", json={"Quantity": "55"})
        self.c.post("/api/mode", json={"mode": "sync"})
        self.assertEqual(self.r.pending_count(), 0)
        self.assertEqual(self.r.nodes["nosql"].get(self.key)["Quantity"], "55")


class AntiEntropyTests(Base):
    def test_verify_and_repair_diverged_record(self):
        key = self.both_key()
        bad = self.r.nodes["nosql"].get(key)
        bad.update(Sales_Amount="0", version=1)
        self.r.nodes["nosql"].put(bad)
        self.r.nodes["sql"].put(dict(
            self.r.nodes["sql"].get(key), version=4, Sales_Amount="100"))
        report = self.c.post("/api/replication/verify").get_json()
        self.assertEqual(len(report["diverged"]), 1)
        fixed = self.c.post("/api/replication/repair").get_json()
        self.assertEqual(fixed["repaired"], 1)
        self.assertEqual(fixed["after"]["diverged"], [])
        self.assertEqual(self.r.nodes["nosql"].get(key)["Sales_Amount"], "100")

    def test_repair_restores_missing_copy(self):
        key = self.both_key()
        self.r.nodes["sql"].delete(key)
        report = self.c.post("/api/replication/verify").get_json()
        self.assertEqual(report["missing"][0]["key"], key)
        self.c.post("/api/replication/repair")
        self.assertIsNotNone(self.r.nodes["sql"].get(key))


class PersistenceTests(Base):
    def test_data_and_log_survive_restart(self):
        key = self.search(placement="both", per_page=1)["results"][0]["record_id"]
        self.c.put(f"/api/records/{key}", json={"Product_Name": "Persisted edit"})
        app2 = create_app(self.tmp.name, auto_replicate=False)
        self.apps.append(app2)
        status = app2.test_client().get("/api/status").get_json()
        self.assertEqual(status["total"], 6)
        self.assertEqual(app2.replicator.nodes["nosql"].get(key)["Product_Name"],
                         "Persisted edit")
        self.assertGreaterEqual(len(app2.replicator.log()), 2)


if __name__ == "__main__":
    unittest.main()
