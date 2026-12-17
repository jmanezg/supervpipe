import json
import os
import threading
import unittest
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlsplit

from inventory import airflow, catalog


class InventoryTests(unittest.TestCase):
    def setUp(self):
        self.db = catalog.connect(":memory:")
        self.addCleanup(self.db.close)

    def test_stats_and_pause(self):
        catalog.save(self.db, "local", "demo", airflow.demo())
        rows = {r["id"]: r for r in catalog.records(self.db)}
        m = rows["ventas_diarias"]["stats"]
        self.assertEqual((m["started"], m["failed"], m["success_pct"], m["p95_seconds"]),
                         (3, 1, 66.7, 240))
        self.assertEqual(rows["stock"]["stats"]["running"], 1)
        self.assertIsNone(rows["stock"]["stats"]["success_pct"])
        self.assertTrue(rows["legacy"]["observed"]["paused"])
        self.assertEqual(rows["legacy"]["stats"]["started"], 0)
        self.assertIsNone(rows["legacy"]["stats"]["p95_seconds"])

    def test_refresh_preserves_notes_and_isolates_sources(self):
        for name in ("a", "b"):
            catalog.save(self.db, name, name, airflow.demo())
        catalog.annotate(self.db, "a", "stock", domain="producto", owner="ventas")
        catalog.annotate(self.db, "a", "stock", description="Inventario")
        catalog.save(self.db, "a", "a", airflow.demo())
        self.assertEqual(len(list(catalog.records(self.db))), 6)
        a = catalog.find(self.db, "a", "stock")
        self.assertEqual((a["owner"], a["domain"], a["description"]), ("ventas", "producto", "Inventario"))
        self.assertEqual(a["observed"]["owners"], ["ops"])
        self.assertEqual(catalog.find(self.db, "b", "stock")["owner"], "ops")
        with self.assertRaises(ValueError):
            catalog.save(self.db, "a", "otro", airflow.demo())
        catalog.annotate(self.db, "a", "stock", owner="")
        self.assertEqual(catalog.find(self.db, "a", "stock")["owner"], "ops")

    def test_denied_is_not_zero(self):
        def get(path, params):
            if path == "dags":
                return dict(dags=[{"dag_id": "private"}], total_entries=1)
            raise HTTPError("url", 403, "Forbidden", None, None)

        catalog.save(self.db, "a", "url", airflow.discover(get, 1))
        row = catalog.find(self.db, "a", "private")
        self.assertIsNone(row["stats"])
        self.assertEqual(row["observation"]["history"], "forbidden")

    def test_incomplete_scan_does_not_replace_snapshot(self):
        catalog.save(self.db, "a", "url", airflow.demo())
        for result in ([], [{"dag_id": "same"}]):
            with self.assertRaises(ValueError):
                data = airflow.discover(lambda *_: dict(dags=result, total_entries=2), 1)
                catalog.save(self.db, "a", "url", data)
            self.assertEqual(len(list(catalog.records(self.db))), 3)

    def test_no_credentials_in_url_or_remote_http(self):
        with self.assertRaises(ValueError):
            airflow.client("https://user:password@airflow.example/api/v2")
        with patch.dict(os.environ, {"AIRFLOW_TOKEN": "fake"}, clear=True):
            with self.assertRaises(ValueError):
                airflow.client("http://airflow.example/api/v2")

    def test_http_read_only_both_api_versions(self):
        visits = []

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                url = urlsplit(self.path)
                params = parse_qs(url.query)
                visits.append((url.path, self.headers.get("Authorization"), params))
                offset = int(params.get("offset", ["0"])[0])
                if url.path.endswith("/dags"):
                    payload = dict(dags=[dict(dag_id=str(offset), tags=[{"name": "batch"}],
                                              schedule_interval={"value": "@daily"})], total_entries=2)
                elif url.path.endswith("/tasks"):
                    payload = dict(tasks=[dict(task_id="extract", operator_name="PythonOperator",
                                              downstream_task_ids=[])], total_entries=1)
                elif url.path.endswith("/dags/~/dagRuns"):
                    payload = dict(dag_runs=[dict(
                        dag_id="0", dag_run_id=str(offset), state="success", conf={"unused": "secret"},
                        start_date=["2026-12-16T09:00:00-03:00", "2026-12-15T11:00:00Z"][offset],
                        end_date="2026-12-16T12:00:10Z",
                    )], total_entries=2)
                else:
                    self.send_error(404)
                    return
                self.send_response(200)
                self.end_headers()
                self.wfile.write(json.dumps(payload).encode())

        with HTTPServer(("127.0.0.1", 0), Handler) as server:
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                for version in ("v1", "v2"):
                    visits.clear()
                    env = {"AIRFLOW_TOKEN": "fake"} if version == "v2" else {"INVENTORY_AIRFLOW_BASIC": "u:p"}
                    with patch.dict(os.environ, env, clear=True):
                        get = airflow.client(f"http://127.0.0.1:{server.server_port}/api/{version}")
                        snapshot = airflow.discover(get, 1, datetime(2026, 12, 17, 12, tzinfo=timezone.utc), structure=True)
                    self.assertEqual(len(visits), 6)
                    self.assertTrue(all(v[0].startswith("/api/" + version) for v in visits))
                    self.assertEqual(visits[0][1], "Bearer fake" if version == "v2" else "Basic dTpw")
                    self.assertIn("start_date_gte", visits[3][2])
                    self.assertNotIn("secret", json.dumps(snapshot))
                    item = snapshot["items"]["0"]
                    self.assertEqual(item["structure"]["steps"][0]["implementation"], "PythonOperator")
                    self.assertEqual(item["metadata"]["schedule"], "@daily")
                    self.assertEqual(item["metadata"]["tags"], ["batch"])
                    self.assertEqual(len(item["runs"]), 1)
                    self.assertEqual(catalog.stats(item["runs"])["p95_seconds"], 10)
            finally:
                server.shutdown()
                thread.join()
