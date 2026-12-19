import io
import json
import os
from pathlib import Path
import re
import sys
import unittest
from contextlib import redirect_stdout
from unittest.mock import patch

from inventory import adapters, airflow, catalog, health
from inventory.__main__ import arguments, run
from inventory.terminal import cells, render_inventory

ANSI = re.compile(r"\033\[[0-9;]*m")


class TerminalTests(unittest.TestCase):
    def setUp(self):
        self.db = catalog.connect(":memory:")
        self.addCleanup(self.db.close)
        fixture = Path(__file__).resolve().parents[1] / "examples" / "supervision.json"
        origin, data = adapters.discover("custom", adapters.Discovery(path=str(fixture)))
        catalog.save(self.db, "erp", origin, data)
        catalog.save(self.db, "demo", "synthetic", airflow.demo())
        self.rows = list(catalog.records(self.db, include_runs=True))
        self.reports = [health.assess(row) for row in self.rows]

    def cli(self, *argv, tty=False):
        out = io.StringIO()
        with patch.object(sys, "argv", ["supervpipe", *argv]), redirect_stdout(out), \
             patch.object(out, "isatty", return_value=tty):
            run(arguments(), self.db)
        return out.getvalue()

    def test_summary_order_and_grouping(self):
        result = health.render(self.reports, width=120, color=False)
        self.assertIn("4 alertas en 2 pipelines", result)
        self.assertLess(result.index("erp/pedidos"), result.index("demo/stock"))
        self.assertEqual(result.count("erp/pedidos"), 2)
        self.assertEqual(result.count("2026-12-17"), 1)
        self.assertIn("— Sin evidencia", result)
        self.assertIn("✓ OK", result)
        self.assertIn("▲ Alerta", result)
        self.assertIn("turno-11", result)
        self.assertIn("DEMO-001", result)

    def test_widths_and_colors(self):
        for width in (24, 40, 55, 76, 80, 100, 126, 180):
            for fn, data in [(render_inventory, self.rows), (health.render, self.reports)]:
                with self.subTest(width=width, view=fn.__name__):
                    output = fn(data, width=width, color=True)
                    visible = ANSI.sub("", output)
                    self.assertEqual(visible, fn(data, width=width, color=False))
                    self.assertLessEqual(max(map(cells, visible.splitlines())), width)
                    self.assertIn("erp/pedidos", visible)
        self.assertIn("Seguridad", health.render(self.reports, width=80, color=False))
        self.assertIn("Se omiten", health.render(self.reports, width=40, color=False))

    def test_controls_long_names_and_multiple_dates(self):
        item = self.reports[-1]
        item["pipeline"] = "例" * 100 + "fin"
        item["owner"] = "equipo\x1b[2J\nventas"
        for report in self.reports:
            if report["source"] == "demo":
                report["as_of"] = "2026-12-18T04:00:00-03:00"
        output = health.render(self.reports, width=41, color=False)
        self.assertNotIn("\x1b", output)
        self.assertLessEqual(max(map(cells, output.splitlines())), 41)
        self.assertIn("07:00 UTC", output)
        self.assertEqual(output.count("例"), 200)
        self.assertIn("turno-11", output)

    def test_tty_color_opt_out_and_json(self):
        with patch.dict(os.environ, {"TERM": "xterm-256color"}, clear=True):
            for action in ("health", "list"):
                self.assertIn("\033[", self.cli(action, tty=True))
                self.assertNotIn("\033[", self.cli(action))
                self.assertNotIn("\033[", self.cli(action, "--no-color", tty=True))
            self.assertEqual(json.loads(self.cli("health", "--json", tty=True)), self.reports)
            os.environ["NO_COLOR"] = "1"
            self.assertNotIn("\033[", self.cli("health", tty=True))

    def test_filters_and_empty_selection(self):
        data = json.loads(self.cli("health", "--alerts-only", "--json"))
        self.assertEqual([r["pipeline"] for r in data], ["notificaciones", "pedidos"])
        self.assertIn("Sin alertas", self.cli("health", "--alerts-only", "--source", "demo"))
        self.assertIn("Sin pipelines", self.cli("health", "--source", "nada"))
        self.assertEqual(json.loads(self.cli("health", "--source", "demo", "--alerts-only", "--json")), [])
