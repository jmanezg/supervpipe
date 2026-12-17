"""Reglas locales sobre el AST. No se importa ningún módulo del proyecto inspeccionado."""
import ast

from ..structure import Finding
from .common import reference
from .sql import analyze_sql


def argument(call, index, *keys):
    if index is not None and index < len(call.args):
        return call.args[index]
    return next((kw.value for kw in call.keywords if kw.arg in keys), None)


class Reader(ast.NodeVisitor):
    def __init__(self):
        self.findings = []
        self.values = {}
        self.chains = {}

    def literal(self, node):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            return node.value
        if isinstance(node, ast.Name):
            return self.values.get(node.id)
        if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
            a, b = self.literal(node.left), self.literal(node.right)
            if a is not None and b is not None and len(a) + len(b) <= 4096:
                return a + b
        if isinstance(node, ast.JoinedStr):
            parts = []
            for part in node.values:
                if isinstance(part, ast.FormattedValue):
                    if part.conversion != -1 or part.format_spec:
                        return None
                    part = part.value
                value = self.literal(part)
                if value is None:
                    return None
                parts.append(value)
            if sum(map(len, parts)) <= 4096:
                return "".join(parts)
        return None

    def chain(self, node):
        """Lista de atributos y llamadas encadenadas, incluidas variables intermedias."""
        if isinstance(node, ast.Name):
            return self.chains.get(node.id, [(node.id, None)])
        if isinstance(node, ast.Attribute):
            return self.chain(node.value) + [(node.attr, None)]
        if isinstance(node, ast.Call):
            path = self.chain(node.func)
            if path:
                return path[:-1] + [(path[-1][0], node)]
        return []

    def visit_Import(self, node):
        for alias in node.names:
            self.chains[alias.asname or alias.name] = [(alias.name, None)]

    def visit_ImportFrom(self, node):
        for alias in node.names:
            self.chains[alias.asname or alias.name] = [(node.module or "", None), (alias.name, None)]

    def visit_FunctionDef(self, node):
        values, chains = self.values, self.chains
        self.values, self.chains = values.copy(), chains.copy()
        for sub in ast.walk(node):
            if isinstance(sub, ast.arg):
                self.forget(sub.arg)
            if isinstance(sub, ast.Name) and isinstance(sub.ctx, ast.Store):
                self.forget(sub.id)
        self.generic_visit(node)
        self.values, self.chains = values, chains

    visit_AsyncFunctionDef = visit_FunctionDef
    visit_ClassDef = visit_FunctionDef

    def forget(self, name):
        self.values.pop(name, None)
        self.chains.pop(name, None)

    def visit_Name(self, node):
        if isinstance(node.ctx, (ast.Store, ast.Del)):
            self.forget(node.id)

    def visit_Assign(self, node):
        self.visit(node.value)
        value = self.literal(node.value)
        chain = self.chain(node.value)
        targets = node.targets if isinstance(node, ast.Assign) else [node.target]
        for target in targets:
            self.visit(target)
            if isinstance(target, ast.Name):
                if value is not None:
                    self.values[target.id] = value
                if chain and len(chain) <= 64:
                    self.chains[target.id] = chain

    def visit_AnnAssign(self, node):
        if node.value is not None:
            self.visit_Assign(node)

    def visit_If(self, node):
        # No propagar como cierta la última rama recorrida por el analizador.
        self.visit(node.test)
        values, chains = self.values, self.chains
        for branch in (node.body, node.orelse):
            self.values, self.chains = values.copy(), chains.copy()
            for statement in branch:
                self.visit(statement)
        self.values, self.chains = values, chains
        self.invalidate(node)

    def invalidate(self, node):
        for part in ast.walk(node):
            if isinstance(part, ast.Name) and isinstance(part.ctx, (ast.Store, ast.Del)):
                self.forget(part.id)

    def visit_For(self, node):
        self.invalidate(node)
        self.generic_visit(node)
        self.invalidate(node)

    visit_While = visit_AsyncFor = visit_Try = visit_TryStar = visit_Match = visit_For

    def visit_Call(self, node):
        self.generic_visit(node)
        chain = self.chain(node)
        if not chain:
            return
        names = [name for name, _ in chain]
        method = names[-1]
        line = node.func.end_lineno
        first = argument(node, 0)

        def add(kind, value, *, table=False, provider="Python"):
            self.findings.append(reference(line, f"{provider} {method}", kind, value, table=table))

        if names == ["open"] or names == ["io", "open"]:
            mode_node = argument(node, 1, "mode")
            mode = self.literal(mode_node) if mode_node else "r"
            if not mode:
                self.findings.append(Finding(line, "open", "unknown", reason="modo de apertura dinámico"))
                return
            path = self.literal(argument(node, 0, "file"))
            if "r" in mode or "+" in mode:
                add("input", path)
            if any(m in mode for m in "wax+"):
                add("output", path)
            return
        if method in ("execute", "executemany", "read_sql_query", "read_sql") or (
                method == "sql" and ("spark" in names or "SparkSession" in names)):
            expr = argument(node, 0, "sql", "sqlQuery", "statement", "query")
            if isinstance(expr, ast.Call) and isinstance(expr.func, ast.Name) and expr.func.id == "text":
                expr = argument(expr, 0)
            sql = self.literal(expr)
            if method == "read_sql" and sql and not any(c.isspace() for c in sql):
                add("input", sql, table=True, provider="pandas")
            else:
                self.findings.extend(analyze_sql(sql, line=line, dialect="spark" if method == "sql" else None))
            return
        if method in ("read_csv", "read_excel", "read_json", "read_parquet", "read_sql_table", "read_feather") and names[0] in ("pandas", "pd"):
            value = self.literal(argument(node, 0, "filepath_or_buffer", "path", "path_or_buf", "io", "table_name"))
            add("input", value, table=method == "read_sql_table", provider="pandas")
            return
        if method in ("to_csv", "to_excel", "to_json", "to_parquet", "to_sql", "to_feather"):
            target = argument(node, 0, "path_or_buf", "path", "excel_writer", "name")
            if target is not None and not (isinstance(target, ast.Constant) and target.value is None):
                value = self.literal(target)
                schema = argument(node, None, "schema")
                if schema and method == "to_sql":
                    prefix = self.literal(schema)
                    value = f"{prefix}.{value}" if prefix and value else None
                add("output", value, table=method == "to_sql", provider="pandas")
            return

        if method in ("join", "merge", "groupBy", "groupby", "filter", "where", "agg", "dropDuplicates",
                      "drop_duplicates", "unionByName") and len(names) > 1:
            self.findings.append(Finding(line, method, "transform"))
            return
        if method == "table" and (names[-2:-1] == ["spark"] or (
                "SparkSession" in names and names[-2:-1] == ["getOrCreate"])):
            add("input", self.literal(argument(node, 0, "tableName")), table=True, provider="PySpark")
            return
        markers = [i for i, (key, call) in enumerate(chain[:-1])
                   if key in ("read", "readStream", "write", "writeStream") and call is None]
        if not markers or method not in ("csv", "json", "parquet", "text", "orc", "load", "save", "jdbc",
                                        "table", "saveAsTable", "insertInto", "start", "toTable"):
            return
        idx = markers[-1]
        direction = "input" if names[idx].startswith("read") else "output"
        opts = {}
        for key, call in chain[idx+1:-1]:
            if key == "option" and call:
                option = self.literal(argument(call, 0, "key"))
                if option:
                    opts[option.lower()] = argument(call, 1, "value")
            if key == "options" and call:
                opts.update({kw.arg.lower(): kw.value for kw in call.keywords if kw.arg})
        # Conservar sólo el tipo de base de un JDBC literal. La URL puede incluir credenciales.
        url = argument(node, 0, "url") if method == "jdbc" else opts.get("url") or argument(node, None, "url")
        jdbc = self.literal(url) or ""
        provider = "PySpark"
        for driver in ("postgresql", "mysql", "sqlserver", "oracle", "mariadb"):
            if jdbc.lower().startswith(f"jdbc:{driver}:"):
                provider += f" JDBC/{driver}"
                break
        if method == "jdbc":
            add(direction, self.literal(argument(node, 1, "table")), table=True, provider=provider)
        elif method in ("saveAsTable", "table", "insertInto", "toTable"):
            add(direction, self.literal(argument(node, 0, "name", "tableName")), table=True, provider="PySpark")
        elif "query" in opts or argument(node, None, "query"):
            query = opts.get("query") or argument(node, None, "query")
            self.findings.extend(analyze_sql(self.literal(query), line=line))
        elif "dbtable" in opts or argument(node, None, "dbtable"):
            add(direction, self.literal(opts.get("dbtable") or argument(node, None, "dbtable")),
                table=True, provider=provider)
        else:
            path = first or argument(node, None, "path", "paths") or opts.get("path")
            paths = path.elts if isinstance(path, (ast.List, ast.Tuple)) else [path]
            if method == "parquet" and len(node.args) > 1 and direction == "input":
                paths = node.args
            for expr in paths:
                add(direction, self.literal(expr), provider="PySpark")


def analyze_python(text):
    try:
        tree = ast.parse(text)
        reader = Reader()
        reader.visit(tree)
        return reader.findings
    except (SyntaxError, RecursionError) as error:
        return [Finding(getattr(error, "lineno", None) or 1, "Python", "unknown",
                        reason="no se pudo interpretar el código")]
