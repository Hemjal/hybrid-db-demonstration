"""Flask server: serves the front end and a JSON API over both databases.

Run:  python app.py        then open  http://127.0.0.1:5000
"""
import os
from pathlib import Path

from flask import Flask, jsonify, request, send_from_directory

import loader
from common import NODES, DbError, ValidationError
from nosql_store import NoSQLStore, make_engine
from replication import Replicator
from sql_store import SQLStore

BASE = Path(__file__).parent
CSV_PATH = BASE / "data" / "Sales_transactions_2022_2025.csv"
DICTIONARY_PATH = BASE / "data" / "sales_data_dictionary.csv"


def create_app(data_dir=None, auto_replicate=True, interval=None):
    data_dir = Path(data_dir or BASE / "data")
    data_dir.mkdir(parents=True, exist_ok=True)

    loader.read_csv(CSV_PATH)
    field_metadata = loader.read_data_dictionary(DICTIONARY_PATH)

    sql = SQLStore(data_dir / "sales_transactions.db")
    nosql = NoSQLStore(make_engine(data_dir))
    repl = Replicator(sql, nosql, data_dir / "sales_transactions_replication_log.db")
    loader.seed_if_empty(CSV_PATH, repl)
    if auto_replicate:
        repl.start(interval or float(os.environ.get("REPL_INTERVAL", "5")))

    app = Flask(__name__, static_folder=None)
    app.replicator = repl
    app.nosql_engine_name = nosql.engine.name

    @app.errorhandler(DbError)
    def handle_db_error(err):
        return jsonify(error=str(err)), err.status

    # ---- front end -------------------------------------------------------
    @app.get("/")
    def index():
        return send_from_directory(BASE / "static", "index.html")

    # ---- status ----------------------------------------------------------
    @app.get("/api/status")
    def status():
        return jsonify(repl.stats() | {"nosql_engine": app.nosql_engine_name})

    @app.post("/api/mode")
    def set_mode():
        repl.set_mode((request.get_json(silent=True) or {}).get("mode"))
        return jsonify(repl.stats())

    @app.post("/api/nodes/<name>")
    def set_node(name):
        if name not in NODES:
            raise ValidationError("unknown database")
        repl.nodes[name].online = bool((request.get_json(silent=True) or {}).get("online"))
        return jsonify(repl.stats())

    # ---- search ----------------------------------------------------------
    @app.get("/api/search")
    def search():
        placement = request.args.get("placement") or None
        try:
            page = int(request.args.get("page", "1"))
            per_page = int(request.args.get("per_page", "50"))
        except ValueError as exc:
            raise ValidationError("page and per_page must be integers") from exc
        if page < 1 or not 1 <= per_page <= 100:
            raise ValidationError("page must be positive and per_page must be between 1 and 100")

        data = repl.search(request.args.get("scope", "all"),
                           request.args.get("q", "").strip(), placement)
        total = len(data["results"])
        start = (page - 1) * per_page
        data.update(results=data["results"][start:start + per_page],
                    page=page, per_page=per_page,
                    total=total, pages=(total + per_page - 1) // per_page)
        return jsonify(data)

    @app.get("/api/fields")
    def fields():
        return jsonify(field_metadata)

    @app.get("/api/records/<path:key>")
    def get_record(key):
        return jsonify(repl.get_record(key))

    # ---- modify ----------------------------------------------------------
    @app.post("/api/records")
    def create_record():
        body = request.get_json(silent=True) or {}
        rec = repl.create(body, body.get("placement"), body.get("via"))
        return jsonify(rec), 201

    @app.put("/api/records/<path:key>")
    def update_record(key):
        body = request.get_json(silent=True) or {}
        rec = repl.update(key, body, body.get("via"), body.get("expected_version"))
        return jsonify(rec)

    @app.delete("/api/records/<path:key>")
    def delete_record(key):
        rec = repl.delete(key, request.args.get("via") or None,
                          request.args.get("expected_version") or None)
        return jsonify(rec)

    # ---- replication -----------------------------------------------------
    @app.get("/api/replication/log")
    def repl_log():
        return jsonify(repl.log(int(request.args.get("limit", 40))))

    @app.post("/api/replication/run")
    def repl_run():
        return jsonify(repl.replicate_pending())

    @app.post("/api/replication/verify")
    def repl_verify():
        return jsonify(repl.verify())

    @app.post("/api/replication/repair")
    def repl_repair():
        return jsonify(repl.repair())

    @app.post("/api/reset")
    def reset():
        loader.reset(CSV_PATH, repl)
        return jsonify(repl.stats())

    return app


if __name__ == "__main__":
    create_app().run(host="127.0.0.1", port=int(os.environ.get("PORT", "5000")),
                     debug=False, use_reloader=False, threaded=True)
