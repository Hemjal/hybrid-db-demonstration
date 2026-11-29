"""Run with:  python -m unittest discover -s tests -v"""
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app import create_app  # noqa: E402


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.app = create_app(self.tmp.name, auto_replicate=False)
        self.c = self.app.test_client()
        self.r = self.app.replicator

    def tearDown(self):
        self.tmp.cleanup()

    def search(self, scope="all", q="", placement=""):
        return self.c.get("/api/search", query_string={"scope": scope, "q": q,
                                                       "placement": placement}).get_json()

    def one(self, key):
        return self.c.get(f"/api/records/{key}").get_json()


class PlacementTests(Base):
    def test_thirds(self):
        s = self.c.get("/api/status").get_json()
        self.assertEqual(s["total"], 36)
        self.assertEqual(s["placement"], {"sql": 12, "nosql": 12, "both": 12})
        self.assertEqual(s["nodes"]["sql"]["records"], 24)    # sql-only + both
        self.assertEqual(s["nodes"]["nosql"]["records"], 24)  # nosql-only + both

    def test_both_records_are_identical_in_both_stores(self):
        sql = {r["column_name"]: r for r in self.r.nodes["sql"].all("both")}
        nosql = {r["column_name"]: r for r in self.r.nodes["nosql"].all("both")}
        self.assertEqual(len(sql), 12)
        self.assertEqual(sql, nosql)

    def test_sql_only_not_in_nosql_and_vice_versa(self):
        sql_only = {r["column_name"] for r in self.r.nodes["sql"].all("sql")}
        nosql_only = {r["column_name"] for r in self.r.nodes["nosql"].all("nosql")}
        self.assertEqual(len(sql_only), 12)
        self.assertEqual(len(nosql_only), 12)
        self.assertEqual(sql_only & {r["column_name"] for r in self.r.nodes["nosql"].all()}, set())
        self.assertEqual(nosql_only & {r["column_name"] for r in self.r.nodes["sql"].all()}, set())


class SearchTests(Base):
    def test_scopes(self):
        self.assertEqual(len(self.search("all")["results"]), 36)
        self.assertEqual(len(self.search("sql")["results"]), 24)
        self.assertEqual(len(self.search("nosql")["results"]), 24)

    def test_text_search_matches_any_field_case_insensitive(self):
        res = self.search("all", "CUSTOMER")["results"]
        self.assertTrue(res)
        for r in res:
            blob = " ".join(str(r[k]) for k in
                            ("column_name", "description", "data_type", "example_value",
                             "business_meaning")).lower()
            self.assertIn("customer", blob)

    def test_search_all_is_union_of_each_database(self):
        for q in ("customer", "price", "date"):
            union = {r["column_name"] for r in self.search("sql", q)["results"]} | \
                    {r["column_name"] for r in self.search("nosql", q)["results"]}
            allr = {r["column_name"] for r in self.search("all", q)["results"]}
            self.assertEqual(union, allr, q)

    def test_special_characters_are_literal(self):
        # No field contains a literal '%' or '.*', so these must match nothing
        # (an unescaped LIKE '%' or regex '.*' would match every record).
        self.assertEqual(self.search("all", "%")["results"], [])
        self.assertEqual(self.search("nosql", ".*")["results"], [])
        # '_' is a LIKE wildcard in SQL; here it must match only a literal underscore.
        for scope in ("sql", "nosql"):
            res = self.search(scope, "_")["results"]
            self.assertTrue(res)
            self.assertLess(len(res), 24)
            for r in res:
                blob = " ".join(str(r[k]) for k in
                                ("column_name", "description", "data_type", "example_value",
                                 "business_meaning"))
                self.assertIn("_", blob)

    def test_placement_filter(self):
        self.assertEqual(len(self.search("all", "", "both")["results"]), 12)


class SyncReplicationTests(Base):
    def both_key(self):
        return self.search("all", "", "both")["results"][0]["column_name"]

    def test_update_reaches_both_copies(self):
        key = self.both_key()
        r = self.c.put(f"/api/records/{key}", json={"description": "changed"})
        self.assertEqual(r.status_code, 200)
        a, b = self.r.nodes["sql"].get(key), self.r.nodes["nosql"].get(key)
        self.assertEqual(a["description"], "changed")
        self.assertEqual(a, b)
        self.assertEqual(a["version"], 2)

    def test_single_store_update_touches_only_that_store(self):
        key = self.search("sql", "", "sql")["results"][0]["column_name"]
        self.c.put(f"/api/records/{key}", json={"description": "sql only edit"})
        self.assertEqual(self.r.nodes["sql"].get(key)["description"], "sql only edit")
        self.assertIsNone(self.r.nodes["nosql"].get(key))
        self.assertEqual(self.r.pending_count(), 0)

    def test_outage_aborts_atomically(self):
        key = self.both_key()
        before = self.r.nodes["sql"].get(key)
        self.c.post("/api/nodes/nosql", json={"online": False})
        r = self.c.put(f"/api/records/{key}", json={"description": "nope"})
        self.assertEqual(r.status_code, 503)
        self.c.post("/api/nodes/nosql", json={"online": True})
        self.assertEqual(self.r.nodes["sql"].get(key), before)       # untouched
        self.assertEqual(self.r.nodes["nosql"].get(key), before)
        self.assertEqual(self.r.log(1)[0]["status"], "aborted")

    def test_commit_failure_rolls_back(self):
        key = self.both_key()
        before = self.r.nodes["sql"].get(key)
        original_put = self.r.nodes["nosql"].put

        def boom(rec):
            raise RuntimeError("disk full")
        self.r.nodes["nosql"].put = boom
        with self.assertRaises(RuntimeError):
            self.r.update(key, {"description": "x"})
        self.r.nodes["nosql"].put = original_put
        self.assertEqual(self.r.nodes["sql"].get(key), before)       # SQL change rolled back

    def test_create_and_delete(self):
        r = self.c.post("/api/records", json={"column_name": "Test_Col", "description": "d",
                                              "placement": "both"})
        self.assertEqual(r.status_code, 201)
        self.assertIsNotNone(self.r.nodes["sql"].get("Test_Col"))
        self.assertIsNotNone(self.r.nodes["nosql"].get("Test_Col"))
        self.assertEqual(self.c.post("/api/records", json={"column_name": "Test_Col",
                                                           "placement": "sql"}).status_code, 409)
        self.assertEqual(self.c.delete("/api/records/Test_Col").status_code, 200)
        self.assertIsNone(self.r.nodes["sql"].get("Test_Col"))
        self.assertIsNone(self.r.nodes["nosql"].get("Test_Col"))

    def test_optimistic_concurrency(self):
        key = self.both_key()
        self.c.put(f"/api/records/{key}", json={"description": "v2"})
        stale = self.c.put(f"/api/records/{key}", json={"description": "v?", "expected_version": 1})
        self.assertEqual(stale.status_code, 409)

    def test_primary_key_is_immutable(self):
        key = self.both_key()
        self.c.put(f"/api/records/{key}", json={"column_name": "Renamed", "description": "z"})
        self.assertIsNotNone(self.r.nodes["sql"].get(key))
        self.assertIsNone(self.r.nodes["sql"].get("Renamed"))


class AsyncReplicationTests(Base):
    def setUp(self):
        super().setUp()
        self.c.post("/api/mode", json={"mode": "async"})
        self.key = self.search("all", "", "both")["results"][0]["column_name"]

    def test_write_is_queued_then_shipped(self):
        self.c.put(f"/api/records/{self.key}", json={"description": "async edit", "via": "sql"})
        self.assertEqual(self.r.nodes["sql"].get(self.key)["description"], "async edit")
        self.assertNotEqual(self.r.nodes["nosql"].get(self.key)["description"], "async edit")
        self.assertEqual(self.r.pending_count(), 1)
        item = [x for x in self.search("all", self.key)["results"] if x["column_name"] == self.key][0]
        self.assertTrue(item["diverged"])
        self.r.replicate_pending()
        self.assertEqual(self.r.pending_count(), 0)
        self.assertEqual(self.r.nodes["sql"].get(self.key), self.r.nodes["nosql"].get(self.key))

    def test_offline_target_keeps_entries_pending_until_it_returns(self):
        self.c.post("/api/nodes/nosql", json={"online": False})
        self.c.put(f"/api/records/{self.key}", json={"description": "while nosql down"})  # failover to sql
        self.c.put(f"/api/records/{self.key}", json={"description": "second edit"})
        self.assertEqual(self.r.replicate_pending()["waiting"], 2)
        self.c.post("/api/nodes/nosql", json={"online": True})
        self.r.replicate_pending()
        self.assertEqual(self.r.pending_count(), 0)
        self.assertEqual(self.r.nodes["nosql"].get(self.key)["description"], "second edit")
        self.assertEqual(self.r.nodes["nosql"].get(self.key)["version"], 3)

    def test_origin_failover(self):
        self.c.post("/api/nodes/sql", json={"online": False})
        r = self.c.put(f"/api/records/{self.key}", json={"description": "via nosql"})
        self.assertEqual(r.status_code, 200)
        self.assertEqual(self.r.log(1)[0]["source"], "nosql")

    def test_conflicting_writes_converge(self):
        # Both nodes are edited before they synchronise.
        self.c.put(f"/api/records/{self.key}", json={"description": "from sql", "via": "sql"})
        self.c.put(f"/api/records/{self.key}", json={"description": "from nosql", "via": "nosql"})
        self.assertEqual(self.r.pending_count(), 2)
        self.r.replicate_pending()
        a, b = self.r.nodes["sql"].get(self.key), self.r.nodes["nosql"].get(self.key)
        self.assertEqual(a, b)  # converged
        self.assertEqual(a["description"], "from nosql")  # later timestamp wins (same version)
        statuses = {x["status"] for x in self.r.log(10)}
        self.assertIn("superseded", statuses)

    def test_delete_replicates(self):
        self.c.delete(f"/api/records/{self.key}")
        self.r.replicate_pending()
        self.assertIsNone(self.r.nodes["sql"].get(self.key))
        self.assertIsNone(self.r.nodes["nosql"].get(self.key))

    def test_newer_update_beats_older_delete(self):
        self.c.delete(f"/api/records/{self.key}?via=sql")                        # sql v2 = deleted
        self.c.put(f"/api/records/{self.key}", json={"description": "u1", "via": "nosql"})
        self.c.put(f"/api/records/{self.key}", json={"description": "u2", "via": "nosql"})  # nosql v3
        self.r.replicate_pending()
        self.assertEqual(self.r.nodes["nosql"].get(self.key)["description"], "u2")

    def test_switching_to_sync_drains_queue(self):
        self.c.put(f"/api/records/{self.key}", json={"description": "queued"})
        self.c.post("/api/mode", json={"mode": "sync"})
        self.assertEqual(self.r.pending_count(), 0)
        self.assertEqual(self.r.nodes["nosql"].get(self.key)["description"], "queued")


class AntiEntropyTests(Base):
    def test_verify_and_repair(self):
        key = self.search("all", "", "both")["results"][0]["column_name"]
        # Simulate silent corruption / a missed update on the NoSQL side.
        bad = self.r.nodes["nosql"].get(key)
        bad.update(description="corrupted", version=1)
        self.r.nodes["nosql"].put(bad)
        self.r.nodes["sql"].put(dict(self.r.nodes["sql"].get(key), version=4, description="good"))
        rep = self.c.post("/api/replication/verify").get_json()
        self.assertEqual(len(rep["diverged"]), 1)
        fixed = self.c.post("/api/replication/repair").get_json()
        self.assertEqual(fixed["repaired"], 1)
        self.assertEqual(fixed["after"]["diverged"], [])
        self.assertEqual(self.r.nodes["nosql"].get(key)["description"], "good")

    def test_repair_restores_missing_copy(self):
        key = self.search("all", "", "both")["results"][0]["column_name"]
        self.r.nodes["sql"].delete(key)
        self.assertEqual(self.c.post("/api/replication/verify").get_json()["missing"][0]["key"], key)
        self.c.post("/api/replication/repair")
        self.assertIsNotNone(self.r.nodes["sql"].get(key))


class PersistenceTests(unittest.TestCase):
    def test_data_and_log_survive_restart(self):
        with tempfile.TemporaryDirectory() as d:
            app = create_app(d, auto_replicate=False)
            c = app.test_client()
            key = c.get("/api/search?scope=all&placement=both").get_json()["results"][0]["column_name"]
            c.put(f"/api/records/{key}", json={"description": "persisted"})
            app2 = create_app(d, auto_replicate=False)          # "restart"
            s = app2.test_client().get("/api/status").get_json()
            self.assertEqual(s["total"], 36)                    # not re-seeded or duplicated
            self.assertEqual(app2.replicator.nodes["nosql"].get(key)["description"], "persisted")
            self.assertGreaterEqual(len(app2.replicator.log()), 2)


if __name__ == "__main__":
    unittest.main()
