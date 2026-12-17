import contextlib
from importlib.util import find_spec
import io
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from inventory import adapters, airflow, catalog, static
from inventory.static.python import analyze_python
from inventory.static.sql import analyze_sql
from inventory.structure import explain

SQL = unittest.skipUnless(find_spec("sqlglot"), "Instalar requirements-code.txt")
EXAMPLES = Path(__file__).resolve().parents[1] / "examples"


def names(findings, kind):
    return [f.dataset.name for f in findings if f.kind == kind and f.dataset]


class CodeTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name)
        self.db = catalog.connect(":memory:")
        self.addCleanup(self.db.close)

    def sync(self):
        origin, data = adapters.discover("code", adapters.Discovery(path=str(self.path)))
        catalog.save(self.db, "code", origin, data)

    def test_no_import_execution_or_leak(self):
        marker = self.path / "should_not_exist"
        src = self.path / "simple.py"
        src.write_text(f'''import pandas as frames
from pathlib import Path
Path({str(marker)!r}).touch()
raise RuntimeError("never")
df = frames.read_csv("https://user:secret@api.example.org/data.csv?key=secret")
df.to_parquet("s3://warehouse/out.parquet?x=secret")
''')
        self.sync()
        self.assertFalse(marker.exists())
        item = catalog.find(self.db, "code", "simple.py")
        self.assertIsNone(item["stats"])
        step = item["structure"]["steps"][0]
        self.assertFalse(step["executions"])
        self.assertEqual(step["analysis"]["findings"][0]["line"], 5)
        self.assertNotIn("secret", json.dumps(item))
        self.assertIn("s3://warehouse / out.parquet", "\n".join(explain(item)))

    def test_partial_dynamic_and_no_guess_from_branch(self):
        ops = analyze_python('''import pandas as pd
p = "raw/"
df = pd.read_csv(p + "ventas.csv")
if active:
    x = "good.csv"
else:
    x = "other.csv"
df.to_csv(x)
df.to_parquet(f"{get_path()}/ventas")
''')
        self.assertEqual(names(ops, "input"), ["raw/ventas.csv"])
        self.assertFalse(names(ops, "output"))
        self.assertEqual(sum(bool(f.reason) for f in ops), 2)

    def test_function_scope_and_open_modes(self):
        ops = analyze_python('''path = "outer.csv"
def read(path):
    return open(path)
def write():
    path = "local.csv"
    open(path, mode="w")
open(path, "rb")
''')
        self.assertEqual(names(ops, "input"), ["outer.csv"])
        self.assertEqual(names(ops, "output"), ["local.csv"])
        self.assertTrue(ops[0].reason)

    def test_spark_options_tables_and_aliases(self):
        ops = analyze_python('''src = spark.read.format("jdbc").option("dbtable", "raw.sales")
rows = src.load().join(spark.table("dim.users"), "id")
rows.write.mode("append").saveAsTable("target.sales")
spark.read.parquet("a", "b")
spark.read.jdbc(url="jdbc:postgresql://host:5432/db", table="raw.more")
spark.readStream.format("csv").option("path", "input").load()
rows.writeStream.option("path", "output").start()
''')
        self.assertEqual(names(ops, "input"), ["raw.sales", "dim.users", "a", "b", "raw.more", "input"])
        self.assertEqual(names(ops, "output"), ["target.sales", "output"])
        self.assertIn("join", [f.operation for f in ops])

    def test_jdbc_hints_without_connection_and_spark_builder(self):
        ops = analyze_python("""from pyspark.sql import SparkSession
spark = SparkSession.builder.getOrCreate()
spark.table('sales')
spark.read.format('jdbc').load(url='jdbc:postgresql://user:secret@myhost/db', dbtable='public.orders')
""")
        self.assertEqual(names(ops, "input"), ["sales", "public.orders"])
        self.assertIn("postgresql", ops[-1].operation)
        self.assertNotIn("secret", str(ops))

    def test_errors_and_repeated_sync(self):
        (self.path / "bad.py").write_text('open(not valid syntax')
        (self.path / "alias.py").symlink_to(self.path / "bad.py")
        for sub in ("venv", ".hidden", "jobs"):
            (self.path / sub).mkdir()
            (self.path / sub / "a.py").write_text("pass")
        self.sync()
        catalog.annotate(self.db, "code", "jobs/a.py", owner="data")
        self.sync()
        self.assertEqual([r["id"] for r in catalog.records(self.db)], ["bad.py", "jobs/a.py"])
        self.assertEqual(catalog.find(self.db, "code", "jobs/a.py")["owner"], "data")
        self.assertEqual(catalog.find(self.db, "code", "bad.py")["structure"]["status"], "partial")

    def test_bind_to_existing_step_without_replacing_observation(self):
        data = airflow.demo()
        static.attach(data, EXAMPLES / "bindings.json")
        catalog.save(self.db, "a", "a", data)
        row = catalog.find(self.db, "a", "ventas_diarias")
        step = row["structure"]["steps"][1]
        self.assertEqual(len(step["executions"]), 2)
        self.assertEqual(step["analysis"]["file"], "code/consolidar.py")
        self.assertEqual(step["analysis"]["findings"][0]["dataset"]["name"], "public.pedidos")
        self.assertEqual(row["stats"]["failed"], 1)

    def test_invalid_bindings(self):
        f = self.path / "map.json"
        (self.path / "bad.py").symlink_to(EXAMPLES / "code" / "clientes.py")
        for key, path in [("incorrecto", "a.py"), ("consolidar", "../x.py"), ("consolidar", "bad.py")]:
            f.write_text(json.dumps({"ventas_diarias": {key: path}}))
            with self.assertRaises(ValueError):
                static.attach(airflow.demo(), f)

    @SQL
    def test_external_tables_and_ctes(self):
        ops = analyze_sql((EXAMPLES / "code/resumen.sql").read_text())
        self.assertCountEqual(names(ops, "input"), ["raw.pedidos", "raw.clientes"])
        self.assertEqual(names(ops, "output"), ["analytics.resumen"])
        self.assertIn("SQL GROUP BY", [f.operation for f in ops])
        ops = analyze_sql("WITH t AS (SELECT * FROM raw.t) SELECT * FROM T JOIN dim.t d ON true")
        self.assertCountEqual(names(ops, "input"), ["raw.t", "dim.t"])

    @SQL
    def test_multiple_statements_embedded_and_dynamic(self):
        ops = analyze_python('''spark.sql("CREATE TABLE out1 AS SELECT * FROM src1")
cursor.execute("INSERT INTO out2 (id) SELECT id FROM src2")
df = pd.read_sql_query(query, conn)
''')
        self.assertEqual(names(ops, "input"), ["src1", "src2"])
        self.assertEqual(names(ops, "output"), ["out1", "out2"])
        self.assertEqual(ops[-1].kind, "unknown")
        ops = analyze_sql('CREATE VIEW v AS SELECT * FROM src; MERGE INTO d USING s ON d.a=s.a WHEN MATCHED THEN UPDATE SET b=s.b')
        self.assertEqual(names(ops, "output"), ["v", "d"])
        self.assertEqual(names(ops, "input"), ["src", "s"])

    @SQL
    def test_bad_unsupported_and_templated_sql(self):
        for sql in ("SELECT * FROM", "SELECT * FROM {{ ref('orders') }}",
                    "CREATE DATABASE x", "CALL sensitive('secret')"):
            stderr = io.StringIO()
            with contextlib.redirect_stderr(stderr):
                ops = analyze_sql(sql)
            self.assertNotIn("secret", stderr.getvalue())
            self.assertEqual(ops[0].kind, "unknown")
