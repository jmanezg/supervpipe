"""Relaciones y operaciones SQL. Las consultas embebidas se ubican en su llamada."""
import logging

from ..structure import Finding
from .common import reference


def analyze_sql(text, *, line=None, dialect=None):
    if not text or any(marker in text for marker in ("{{", "{%", "${")):
        return [Finding(line or 1, "SQL", "unknown", reason="consulta dinámica o plantilla")]
    try:
        import sqlglot
        from sqlglot import exp
        from sqlglot.errors import SqlglotError
        from sqlglot.optimizer.normalize_identifiers import normalize_identifiers
        from sqlglot.optimizer.scope import Scope, traverse_scope
    except ModuleNotFoundError as exc:
        raise ValueError("Para SQL usá .venv/bin/python con requirements-code.txt instalado.") from exc

    findings = []
    # Los avisos de fallback de SQLGlot pueden incluir un fragmento de la consulta.
    logger = logging.getLogger("sqlglot")
    def omit_sql(record):
        return False

    logger.addFilter(omit_sql)
    try:
        for tree in sqlglot.parse(text, read=dialect):
            if tree is None or isinstance(tree, exp.Semicolon):
                continue
            supported = isinstance(tree, (exp.Query, exp.Insert, exp.Merge, exp.Update, exp.Delete))
            if isinstance(tree, exp.Create):
                supported = tree.args.get("kind") in ("TABLE", "VIEW")
            if not supported:
                findings.append(Finding(line or 1, "SQL", "unknown", reason="sentencia no admitida"))
                continue
            target = None if isinstance(tree, exp.Query) else tree.this
            if isinstance(target, exp.Schema):
                target = target.this
            tables = list(tree.find_all(exp.Table))
            names = {id(t): [p.name for p in t.parts] for t in tables}
            normalize_identifiers(tree, dialect=dialect)
            # Los alias de CTE son locales. Una tabla calificada puede compartir el nombre.
            internal = {id(t) for scope in traverse_scope(tree) for t in scope.tables
                        if not t.db and isinstance(scope.sources.get(t.alias_or_name), Scope)}
            # SQLGlot no crea scope de consulta para algunos DML con WITH.
            if isinstance(tree, (exp.Update, exp.Delete, exp.Merge)):
                clause = tree.args.get("with_")
                aliases = {cte.alias for cte in clause.expressions} if clause else set()
                internal.update(id(t) for t in tables if t.name in aliases and not t.db
                                and t is not target and not t.find_ancestor(exp.CTE))
            for table in tables:
                if id(table) in internal:
                    continue
                direction = "output" if table is target else "input"
                parts = names[id(table)]
                pos = line or table.parts[0].meta.get("line", 1)
                op = "SQL " + (tree.key.upper() if direction == "output" else "FROM/JOIN")
                if not all(isinstance(part, exp.Identifier) for part in table.parts):
                    findings.append(Finding(pos, op, direction, reason="relación calculada"))
                elif "://" in parts[-1]:
                    findings.append(reference(pos, op, direction, parts[-1]))
                else:
                    findings.append(reference(pos, op, direction, ".".join(parts), table=True))
            for node in tree.find_all(exp.Join, exp.Where, exp.Group, exp.Union):
                pos = line or min((n.meta["line"] for n in node.walk() if "line" in n.meta), default=1)
                label = "GROUP BY" if isinstance(node, exp.Group) else node.key.upper()
                findings.append(Finding(pos, "SQL " + label, "transform"))
    except (SqlglotError, RecursionError):
        return [Finding(line or 1, "SQL", "unknown", reason="SQL no interpretable")]
    finally:
        logger.removeFilter(omit_sql)
    return findings
