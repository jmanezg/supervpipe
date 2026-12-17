import json
from pathlib import Path
import unittest
from unittest.mock import patch
from urllib.error import HTTPError

from inventory import adapters, airflow, catalog
from inventory.contract import pipeline, snapshot
from inventory.openlineage import Events
from inventory.structure import Step, Structure, explain

SAMPLE = Path(airflow.__file__).with_name("example.jsonl")
PARENT, CHILD = SAMPLE.read_text().splitlines()


class StructureTests(unittest.TestCase):
    def setUp(self):
        self.db = catalog.connect(":memory:")
        self.addCleanup(self.db.close)

    def test_demo_separates_order_from_data_movement(self):
        catalog.save(self.db, "a", "demo", airflow.demo())
        row = catalog.find(self.db, "a", "ventas_diarias")
        g = row["structure"]
        self.assertEqual(g["precedes"], [["preparar", "consolidar"], ["consolidar", "validar"],
                                         ["consolidar", "publicar"]])
        root, child = g["steps"][1]["executions"]
        self.assertEqual(child["parent"]["run_id"], root["run_id"])
        self.assertEqual(child["engine"], "Spark")
        self.assertEqual(child["inputs"][0]["name"], "ventas.public.pedidos")
        self.assertEqual(child["outputs"][0]["namespace"], "s3://demo-lake")
        self.assertFalse(g["steps"][2]["executions"])
        self.assertIn("Lee · postgres://", "\n".join(explain(row)))

    def test_reader_does_not_guess_datasets_or_store_task_params(self):
        def get(path, params):
            self.assertEqual(path, "dags/a%2Fb/tasks")
            return dict(tasks=[dict(task_id="copy_from_postgres_to_s3", params={"password": "secret"},
                                    class_ref={"class_name": "SparkSubmitOperator"},
                                    operator_name="UI alias", downstream_task_ids=[])], total_entries=1)
        graph = airflow.task_graph(get, "a/b").export()
        self.assertNotIn("secret", json.dumps(graph))
        self.assertEqual(graph["steps"][0]["hint"], "Apache Spark")
        self.assertEqual(graph["steps"][0]["executions"], [])

    def test_partial_structure_and_permissions(self):
        for code, status in [(403, "forbidden"), (404, "missing"), (500, None)]:
            def get(path, params):
                raise HTTPError("url", code, "error", None, None)
            if status:
                self.assertEqual(airflow.task_graph(get, "x").status, status)
            else:
                with self.assertRaises(HTTPError):
                    airflow.task_graph(get, "x")
        get = lambda *_: dict(total_entries=1, tasks=[dict(task_id="a", downstream_task_ids=["hidden"])])
        g = airflow.task_graph(get, "x")
        self.assertEqual(g.status, "partial")
        self.assertFalse(g.precedes)

    def test_old_snapshots_still_readable(self):
        item = dict(metadata=dict(owners=[], tags=[], description=None, paused=None), runs=[])
        catalog.save(self.db, "a", "a", snapshot({"old": item}))
        self.assertIn("sin consultar", "\n".join(explain(catalog.find(self.db, "a", "old"))))

    def test_reject_partial_and_duplicate_definitions(self):
        with self.assertRaises(ValueError):
            airflow.task_graph(lambda *_: dict(tasks=[], total_entries=1), "x")
        with self.assertRaises(ValueError):
            Structure("other", [Step("x"), Step("x")]).export()
        with self.assertRaises(ValueError):
            Structure("other", [Step("x")], [("x", "y")]).export()

    def test_ambiguous_dotted_names_are_not_joined(self):
        def get(path, params):
            key = "b.c" if path == "dags/a/tasks" else "c"
            return dict(tasks=[dict(task_id=key, downstream_task_ids=[])], total_entries=1)
        items = {"a": {}, "a.b": {}}
        airflow.structures(get, items, Events([PARENT.replace("ventas_diarias.consolidar", "a.b.c")]), "demo-airflow")
        for item in items.values():
            self.assertEqual(item["structure"]["status"], "partial")
            self.assertFalse(item["structure"]["steps"][0]["executions"])

    def test_parent_identity_and_order_independent_replay(self):
        old = json.loads(PARENT)
        old["run"]["runId"] = "older"
        old["eventTime"] = "2026-12-16T00:00:00Z"
        wrong = json.loads(CHILD)
        wrong["run"]["facets"]["parent"]["run"]["runId"] = "older"
        wrong["run"]["runId"] = "other"
        events = Events([CHILD, PARENT, json.dumps(old), json.dumps(wrong), CHILD])
        self.assertFalse(events.match("other-namespace", "ventas_diarias.consolidar"))
        root, child = events.match("demo-airflow", "ventas_diarias.consolidar")
        self.assertEqual(child.parent["run_id"], root.run_id)
        self.assertFalse(Events([CHILD]).match("demo-airflow", "ventas_diarias.consolidar"))

    def test_event_reader_rejects_invalid_files_and_skips_failed_events(self):
        with self.assertRaisesRegex(ValueError, "línea 2"):
            Events([PARENT, "not-json"])
        with self.assertRaises(ValueError):
            Events([CHILD.replace("COMPLETE", "FAIL")]).discover("demo-spark")
        event = CHILD.replace("postgres://", "postgres://user:secret@").replace("diarias\"", "diarias?secret\"")
        self.assertNotIn("secret", json.dumps(Events([event]).discover("demo-spark")))

    def test_standalone_source_uses_common_catalog(self):
        opts = adapters.Discovery(events=str(SAMPLE), namespace="demo-spark")
        origin, data = adapters.discover("openlineage", opts)
        catalog.save(self.db, "spark", origin, data)
        row = catalog.find(self.db, "spark", "consolidar_pedidos")
        self.assertIsNone(row["stats"])
        self.assertIn("Spark 3.5.1", "\n".join(explain(row)))
        with self.assertRaises(ValueError):
            adapters.discover("openlineage", adapters.Discovery())

    def test_another_adapter_needs_no_airflow_fields(self):
        def read(options):
            graph = Structure("example", [Step("scan"), Step("publish")], [("scan", "publish")])
            return "local-example", snapshot({"delivery": pipeline(structure=graph)})
        with patch.dict(adapters.ADAPTERS, example=read):
            origin, data = adapters.discover("example", adapters.Discovery())
        catalog.save(self.db, "test", origin, data)
        catalog.annotate(self.db, "test", "delivery", domain="ventas")
        row = catalog.find(self.db, "test", "delivery")
        self.assertEqual(row["domain"], "ventas")
        self.assertIn("→ publish", "\n".join(explain(row)))
