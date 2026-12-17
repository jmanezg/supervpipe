import argparse
from contextlib import closing
from http.client import HTTPException
import json
import sqlite3
from urllib.error import HTTPError

from . import adapters, airflow, catalog, health, static
from .structure import explain


def arguments():
    parser = argparse.ArgumentParser(description="SuperVPipe · Supervisión de pipelines")
    parser.add_argument("--db", default=".inventory/catalog.db")
    commands = parser.add_subparsers(dest="action", required=True)
    demo = commands.add_parser("demo", help="Cargar tres DAGs de ejemplo")
    demo.add_argument("--bindings", help="Mapa JSON de tareas a archivos de código")
    sync = commands.add_parser("sync", help="Actualizar una fuente del inventario")
    sync.add_argument("source", help="Alias estable de la instalación")
    sync.add_argument("--path", help="Archivo de integración custom o ruta para code")
    sync.add_argument("--bindings", help="Mapa JSON de pasos a archivos de código")
    sync.add_argument("--adapter", choices=sorted(adapters.ADAPTERS), default="airflow")
    sync.add_argument("--structure", action="store_true", help="Consultar las tareas de cada DAG visible")
    sync.add_argument("--events", help="Archivo local de eventos OpenLineage JSONL")
    sync.add_argument("--namespace", help="Namespace de los jobs en el archivo de eventos")
    sync.add_argument("--url", help="URL base terminada en /api/v1 o /api/v2")
    sync.add_argument("--days", type=int, default=7)
    report = commands.add_parser("health", help="Evaluar la última captura de cada fuente")
    report.add_argument("--source")
    report.add_argument("--json", action="store_true")
    listing = commands.add_parser("list", help="Explorar la última observación de cada fuente")
    listing.add_argument("--source")
    listing.add_argument("--tag")
    listing.add_argument("--domain")
    listing.add_argument("--owner")
    listing.add_argument("--json", action="store_true")
    for cmd in ("show", "annotate", "explain"):
        sub = commands.add_parser(cmd)
        sub.add_argument("source")
        sub.add_argument("pipeline")
        if cmd == "explain":
            sub.add_argument("--json", action="store_true")
        if cmd == "annotate":
            sub.add_argument("--domain")
            sub.add_argument("--owner")
            sub.add_argument("--description")
    return parser.parse_args()


def display(rows):
    sources = {row["source"]: row["observation"] for row in rows}
    for name, obs in sources.items():
        window = f'{obs["days"]} días hasta' if obs["days"] else "importado el"
        if obs["since"] and not obs["days"]:
            window = f'desde {obs["since"]} hasta'
        print(f'{name} · {window} {obs["as_of"]}')
        if obs["unmatched_runs"]:
            print(f'  {obs["unmatched_runs"]} corridas sin pipeline visible')
    table = [["FUENTE", "PIPELINE", "DOMINIO", "RESPONSABLE", "PAUSA", "ÚLTIMA", "OK", "FALLOS", "ÉXITO", "P95"]]
    for row in rows:
        m = row["stats"]
        latest = "sin acceso" if m is None else "sin corridas"
        if row["observation"]["history"] == "unavailable":
            latest = "sin historial"
        if m and m["latest"]:
            latest = m["latest"]["state"]
        table.append([
            row["source"], row["id"], row["domain"] or "—", row["owner"] or "—",
            {True: "sí", False: "no", None: "—"}[row["observed"]["paused"]], latest,
            str(m["succeeded"]) if m else "—", str(m["failed"]) if m else "—",
            f'{m["success_pct"]}%' if m and m["success_pct"] is not None else "—",
            f'{m["p95_seconds"]:g}s' if m and m["p95_seconds"] is not None else "—",
        ])
    widths = [max(map(len, col)) for col in zip(*table)]
    for line in table:
        print("  ".join(v.ljust(w) for v, w in zip(line, widths)).rstrip())
    if not rows:
        print("Sin pipelines para mostrar.")


def run(args, db):
    if args.action in ("sync", "demo"):
        if args.action == "demo":
            source, origin, data = "demo", "synthetic", airflow.demo()
            if args.bindings:
                static.attach(data, args.bindings)
        else:
            source = args.source
            options = adapters.Discovery(url=args.url, days=args.days, structure=args.structure,
                                         events=args.events, namespace=args.namespace,
                                         path=args.path, bindings=args.bindings)
            origin, data = adapters.discover(args.adapter, options)
        catalog.save(db, source, origin, data)
        print(f'{source} · {len(data["items"])} pipelines · {data["as_of"]}')
        structures = [item["structure"] for item in data["items"].values() if item.get("structure")]
        if structures:
            partial = sum(g["status"] != "available" for g in structures)
            matched = sum(bool(s["executions"]) for g in structures for s in g["steps"])
            print(f"Estructuras consultadas: {len(structures)} · incompletas: {partial} · pasos con eventos: {matched}")
        if data["history"] == "forbidden":
            print("Airflow denegó el historial (403). Se guardó solo el catálogo.")
        if data["unmatched_runs"]:
            print(f'{data["unmatched_runs"]} corridas sin pipeline visible.')
    elif args.action == "health":
        reports = [health.assess(row) for row in catalog.records(db, args.source, include_runs=True)]
        print(json.dumps(reports, indent=2, ensure_ascii=False) if args.json else health.render(reports))
    elif args.action == "list":
        rows = [r for r in catalog.records(db, args.source)
                if (not args.tag or args.tag in r["observed"]["tags"])
                and (not args.domain or args.domain == r["domain"])
                and (not args.owner or args.owner == r["owner"]
                     or (not r["annotations"].get("owner") and args.owner in r["observed"]["owners"]))]
        if not args.json:
            return display(rows)
        print(json.dumps(rows, indent=2, ensure_ascii=False))
    else:
        if args.action == "annotate":
            catalog.annotate(db, args.source, args.pipeline, args.domain, args.owner, args.description)
        row = catalog.find(db, args.source, args.pipeline)
        if args.action == "explain" and not args.json:
            print("\n".join(explain(row)))
        else:
            print(json.dumps(row, indent=2, ensure_ascii=False))


def main():
    args = arguments()
    try:
        with closing(catalog.connect(args.db)) as db:
            run(args, db)
    except HTTPError as error:
        raise SystemExit(f"Airflow respondió HTTP {error.code}. Revisá URL, autenticación y permisos.")
    except (OSError, HTTPException, ValueError, TypeError, KeyError, AttributeError,
            OverflowError, sqlite3.Error) as error:
        raise SystemExit(f"Error de inventario: {error}")


if __name__ == "__main__":
    main()
