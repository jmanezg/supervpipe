"""Adaptador de lectura. Las respuestas crudas de Airflow nunca se persisten."""
from base64 import b64encode
from datetime import datetime, timedelta, timezone
import json
import os
from urllib.error import HTTPError
from urllib.parse import quote, urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

from .contract import Evidence, pipeline, snapshot
from .structure import Step, Structure


class NoRedirect(HTTPRedirectHandler):
    # No reenviar el encabezado de autenticación a otro servicio.
    def redirect_request(self, *args):
        return None


def client(url):
    parsed = urlsplit(url)
    if (parsed.scheme not in ("http", "https") or not parsed.hostname
            or parsed.username is not None or parsed.query or parsed.fragment
            or not parsed.path.endswith(("/api/v1", "/api/v2"))):
        raise ValueError("Usá la URL base de la API, sin credenciales, terminada en /api/v1 o /api/v2.")
    token = os.environ.get("AIRFLOW_TOKEN")
    basic = os.environ.get("INVENTORY_AIRFLOW_BASIC")
    if token and basic:
        raise ValueError("Definí una sola forma de autenticación.")
    if (token or basic) and parsed.scheme == "http" and parsed.hostname not in ("localhost", "127.0.0.1", "::1"):
        raise ValueError("Usá HTTPS para enviar credenciales fuera de localhost.")
    headers = {"Accept": "application/json"}
    if token:
        headers["Authorization"] = "Bearer " + token
    if basic:
        if ":" not in basic:
            raise ValueError("INVENTORY_AIRFLOW_BASIC requiere usuario y contraseña separados por dos puntos.")
        headers["Authorization"] = "Basic " + b64encode(basic.encode()).decode()
    opener = build_opener(NoRedirect())

    def get(path, params):
        request = Request(f"{url}/{path}?{urlencode(params)}", headers=headers)
        with opener.open(request, timeout=30) as response:
            return json.load(response)

    return get


def pages(get, path, key, **filters):
    offset = 0
    total = None
    while total is None or offset < total:
        data = get(path, dict(filters, offset=offset, limit=100))
        rows = data[key]
        if total is None:
            total = data["total_entries"]
        if (not isinstance(rows, list) or not isinstance(total, int)
                or total != data["total_entries"] or offset + len(rows) > total
                or (not rows and offset < total)):
            raise ValueError("Paginación inconsistente. Repetí la sincronización.")
        yield from rows
        offset += len(rows)


def timestamp(value):
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        raise ValueError("Fecha sin zona horaria en Airflow.")
    return dt.astimezone(timezone.utc)


def describe(dag):
    schedule = dag.get("schedule_interval")
    if isinstance(schedule, dict):
        schedule = schedule.get("value")
    return {
        "description": dag.get("description"),
        "owners": dag.get("owners") or [],
        "tags": sorted(t["name"] if isinstance(t, dict) else t for t in dag.get("tags") or []),
        "paused": dag.get("is_paused"),
        "schedule": dag.get("timetable_summary") or dag.get("timetable_description") or schedule,
    }


# Sólo indicios sobre la implementación. Los conjuntos de datos requieren evidencia aparte.
OPERATOR_HINTS = {
    "SparkSubmitOperator": "Apache Spark",
    "SparkKubernetesOperator": "Spark en Kubernetes",
    "KubernetesPodOperator": "Kubernetes",
    "DatabricksSubmitRunOperator": "Databricks",
    "DatabricksRunNowOperator": "Databricks",
    "PostgresOperator": "PostgreSQL",
    "BigQueryInsertJobOperator": "BigQuery",
    "TriggerDagRunOperator": "otro DAG",
}


def task_graph(get, dag_id):
    try:
        result = get(f"dags/{quote(dag_id, safe='')}/tasks", {})
    except HTTPError as exc:
        if exc.code not in (403, 404):
            raise
        return Structure("Airflow", status="forbidden" if exc.code == 403 else "missing")
    tasks = result["tasks"]
    if not isinstance(tasks, list) or len(tasks) != result["total_entries"]:
        raise ValueError("Lista de tareas incompleta.")
    graph = Structure("Airflow")
    ids = {t["task_id"] for t in tasks}
    for task in tasks:
        key = task["task_id"]
        ref = task.get("class_ref") or {}
        operator = ref.get("class_name") or task.get("operator_name")
        graph.steps.append(Step(key, operator, OPERATOR_HINTS.get(operator)))
        if task.get("downstream_task_ids") is None:
            graph.warn(f"{key} · dependencias posteriores no informadas.")
        for child in task.get("downstream_task_ids") or []:
            if child not in ids:
                graph.warn(f"{key} · referencia a paso no visible: {child}.")
            else:
                graph.precedes.append((key, child))
    return graph


def structures(get, items, events: Evidence | None, namespace):
    graphs = {dag_id: task_graph(get, dag_id) for dag_id in items}
    if events is not None:
        # Los IDs de DAG y tarea admiten puntos. No partir el nombre por el primer punto.
        candidates = {}
        for dag_id, graph in graphs.items():
            for step in graph.steps:
                candidates.setdefault(f"{dag_id}.{step.id}", []).append((graph, step))
        for job, matches in candidates.items():
            if len(matches) > 1:
                for graph, step in matches:
                    graph.warn(f"{step.id} · nombre de evento ambiguo, sin atribuir.")
                continue
            graph, step = matches[0]
            step.executions = events.match(namespace, job)
    for dag_id, graph in graphs.items():
        items[dag_id]["structure"] = graph.export()


def discover(get, days, now=None, *, structure=False, events=None, namespace=None):
    now = now or datetime.now(timezone.utc)
    since = now - timedelta(days=days)
    items = {}
    for dag in pages(get, "dags", "dags"):
        key = dag["dag_id"]
        if key in items:
            raise ValueError("DAG repetido durante la paginación.")
        items[key] = pipeline(describe(dag))
    result = snapshot(items, as_of=now, days=days)
    seen = set()
    try:
        for run in pages(get, "dags/~/dagRuns", "dag_runs", start_date_gte=since.isoformat(),
                         start_date_lte=now.isoformat(), order_by="id"):
            identity = run["dag_id"], run["dag_run_id"]
            if identity in seen:
                raise ValueError("Corrida repetida durante la paginación.")
            seen.add(identity)
            if run["dag_id"] not in items:
                result["unmatched_runs"] += 1
                continue
            if not run.get("start_date"):
                continue
            start = timestamp(run["start_date"])
            if not since <= start <= now:
                continue
            end = timestamp(run["end_date"]) if run.get("end_date") else None
            items[run["dag_id"]]["runs"].append({
                "id": run["dag_run_id"], "state": run["state"], "type": run.get("run_type"),
                "start": start.isoformat(), "end": end.isoformat() if end else None,
            })
    except HTTPError as exc:
        if exc.code != 403 or seen:
            raise
        result["history"] = "forbidden"
    if structure or events is not None:
        structures(get, items, events, namespace)
    return result


def demo():
    """Respuestas sintéticas que pasan por el mismo adaptador."""
    dags = [
        dict(dag_id="ventas_diarias", description="Consolida pedidos por día", owners=["data"],
             tags=[{"name": "ventas"}], is_paused=False, timetable_summary="0 6 * * *"),
        dict(dag_id="stock", owners=["ops"], tags=["logistica"], is_paused=False),
        dict(dag_id="legacy", owners=[], is_paused=True),
    ]
    now = datetime(2026, 12, 17, 12, tzinfo=timezone.utc)
    runs = []
    for i, (dag, state, seconds) in enumerate([
        ("ventas_diarias", "success", 60), ("ventas_diarias", "failed", 240),
        ("ventas_diarias", "success", 90), ("stock", "running", None),
    ]):
        start = now - timedelta(hours=[54, 30, 6, 1][i])
        runs.append(dict(dag_id=dag, dag_run_id=str(i), state=state, run_type="scheduled",
                         start_date=start.isoformat(),
                         end_date=(start + timedelta(seconds=seconds)).isoformat() if seconds else None))

    from .openlineage import Events
    from importlib.resources import files

    definitions = {
        "ventas_diarias": [
            ("preparar", "PythonOperator", ["consolidar"]),
            ("consolidar", "SparkSubmitOperator", ["validar", "publicar"]),
            ("validar", "SQLCheckOperator", []),
            ("publicar", "BashOperator", []),
        ],
        "stock": [("actualizar", "PythonOperator", [])],
        "legacy": [("cargar", "CustomOperator", [])],
    }

    def get(path, params):
        if path.endswith("/tasks"):
            tasks = [dict(task_id=k, operator_name=op, downstream_task_ids=children)
                     for k, op, children in definitions[path.split("/")[1]]]
            return dict(tasks=tasks, total_entries=len(tasks))
        if path == "dags":
            return dict(dags=dags, total_entries=len(dags))
        return dict(dag_runs=runs, total_entries=len(runs))

    with files("inventory").joinpath("example.jsonl").open(encoding="utf-8") as lines:
        events = Events(lines)
    return discover(get, 7, now, events=events, namespace="demo-airflow")
