from copy import deepcopy
import json
from pathlib import Path
import tempfile
import unittest

from inventory import adapters, airflow, catalog, health


class HealthTests(unittest.TestCase):
    def setUp(self):
        self.db = catalog.connect(":memory:")
        self.addCleanup(self.db.close)
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name) / "input.json"
        fixture = Path(__file__).resolve().parents[1] / "examples" / "supervision.json"
        self.data = json.loads(fixture.read_text())
        self.orders = self.data["pipelines"][0]

    def capture(self):
        self.path.write_text(json.dumps(self.data))
        origin, snapshot = adapters.discover("custom", adapters.Discovery(path=str(self.path)))
        catalog.save(self.db, "erp", origin, snapshot)
        return {r["id"]: health.assess(r)["checks"] for r in catalog.records(self.db, include_runs=True)}

    def test_success_does_not_hide_other_issues(self):
        checks = self.capture()["pedidos"]
        self.assertEqual(checks["execution"]["status"], "ok")
        self.assertIn("turno-11", checks["schedule"]["detail"])
        self.assertIn("17 de 1000", checks["delivery"]["detail"])
        self.assertEqual(checks["security"]["status"], "unknown")

    def test_upgrades_and_security_are_independent(self):
        checks = self.capture()["notificaciones"]
        self.assertIn("cliente-demo", checks["versions"]["detail"])
        self.assertNotIn("lector-demo", checks["versions"]["detail"])
        self.assertIn("DEMO-001", checks["security"]["detail"])
        self.assertEqual(checks["execution"]["status"], "pending")
        self.data["pipelines"][1]["packages"] = [{"name": "lib", "version": "1.2", "advisories": []}]
        checks = self.capture()["notificaciones"]
        self.assertEqual(checks["security"]["status"], "ok")
        self.assertEqual(checks["versions"]["status"], "unknown")

    def test_deadlines_and_open_window(self):
        self.orders["expected_runs"][1]["deadline"] = "2026-12-17T10:00:01-03:00"
        self.orders["delivery"]["closed"] = False
        checks = self.capture()["pedidos"]
        self.assertEqual(checks["schedule"]["status"], "ok")
        self.assertEqual(checks["delivery"]["status"], "pending")
        self.orders["expected_runs"][0]["deadline"] = "2026-12-17T10:00:01Z"
        self.assertIn("tardío", self.capture()["pedidos"]["schedule"]["detail"])

    def test_absent_coverage_is_not_success(self):
        self.data.pop("history_since")
        self.data["pipelines"] = [{"id": "a"}]
        self.assertEqual({v["status"] for v in self.capture()["a"].values()}, {"unknown"})
        self.data["pipelines"][0]["expected_runs"] = []
        with self.assertRaises(ValueError):
            self.capture()

    def test_invalid_snapshot_cannot_replace_previous(self):
        self.capture()
        good = deepcopy(self.data)
        for change in ("counts", "timezone", "duplicates", "version", "foreign"):
            self.data = deepcopy(good)
            if change == "counts":
                self.data["pipelines"][0]["delivery"]["matched_unique"] = 1001
            elif change == "timezone":
                self.data["observed_at"] = "2026-12-17T12:00:00"
            elif change == "duplicates":
                self.data["pipelines"].append(self.orders)
            elif change == "version":
                self.data["schema_version"] = 9
            else:
                self.data["namespace"] = "other"
            with self.assertRaises(ValueError):
                self.capture()
        self.assertEqual(len(list(catalog.records(self.db))), 2)

    def test_report_mix_and_no_raw_secrets(self):
        self.orders["password"] = "secret-string"
        self.capture()
        catalog.save(self.db, "demo", "synthetic", airflow.demo())
        rows = list(catalog.records(self.db, include_runs=True))
        self.assertNotIn("secret-string", json.dumps(rows))
        report = health.render([health.assess(r) for r in rows])
        self.assertIn("erp/pedidos", report)
        self.assertIn("demo/ventas_diarias", report)
        self.assertIn("turno-11", report)
        self.assertIn("2026-12-17", report)
