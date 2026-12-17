"""Lectura de RunEvents COMPLETE. Un evento describe una ejecución, no una garantía futura."""
from collections import defaultdict
from datetime import datetime, timezone
import json
from urllib.parse import urlsplit

from .contract import pipeline, snapshot
from .structure import Dataset, Execution, Step, Structure


def identifier(value):
    if not isinstance(value, str) or not value.strip() or not value.isprintable():
        raise ValueError("Identificador de evento inválido.")
    return value


def clean(value):
    # Evitar credenciales de URLs, parámetros de consulta y fragmentos.
    value = identifier(value).split("?", 1)[0].split("#", 1)[0]
    if "://" in value:
        url = urlsplit(value)
        if url.username is not None:
            value = url._replace(netloc=url.netloc.rsplit("@", 1)[1]).geturl()
    return identifier(value)


def identity(value):
    # Una clave alterada al ocultar secretos podría unir dos jobs diferentes.
    if clean(value) != value:
        raise ValueError("Identificador de job con credenciales o parámetros.")
    return value


def parse(event):
    job, run = event["job"], event["run"]
    facets = run.get("facets") or {}
    parent = facets.get("parent")
    if parent:
        parent = dict(namespace=identity(parent["job"]["namespace"]), job=identity(parent["job"]["name"]),
                      run_id=identifier(parent["run"]["runId"]))
    engine = facets.get("processing_engine") or {}
    instant = datetime.fromisoformat(event["eventTime"].replace("Z", "+00:00"))
    if instant.tzinfo is None:
        raise ValueError("Falta zona horaria en el evento.")

    def datasets(key):
        return [Dataset(clean(d["namespace"]), clean(d["name"])) for d in event.get(key) or []]

    return Execution(
        provider="OpenLineage", namespace=identity(job["namespace"]), job=identity(job["name"]),
        run_id=identifier(run["runId"]), observed_at=instant.astimezone(timezone.utc).isoformat(),
        inputs=datasets("inputs"), outputs=datasets("outputs"), parent=parent,
        engine=identifier(engine["name"]) if engine.get("name") else None,
        version=identifier(engine["version"]) if engine.get("version") else None,
    )


class Events:
    def __init__(self, lines):
        self.latest = {}
        self.children = defaultdict(dict)
        for n, line in enumerate(lines, 1):
            if not line.strip():
                continue
            try:
                raw = json.loads(line)
                if raw.get("eventType") != "COMPLETE":
                    continue
                event = parse(raw)
            except (AttributeError, KeyError, TypeError, ValueError) as error:
                raise ValueError(f"Evento OpenLineage inválido en línea {n}.") from error
            key = (event.namespace, event.job)
            previous = self.latest.get(key)
            if not previous or (event.observed_at, event.run_id) > (previous.observed_at, previous.run_id):
                self.latest[key] = event
            if event.parent:
                p = event.parent
                children = self.children[p["namespace"], p["job"], p["run_id"]]
                children[event.namespace, event.job, event.run_id] = event

    def match(self, namespace, job):
        """El nombre solo no alcanza para unir corridas padre e hija."""
        root = self.latest.get((namespace, job))
        if not root:
            return []
        result = [root]
        seen = {(root.namespace, root.job, root.run_id)}
        for event in result:
            identity = (event.namespace, event.job, event.run_id)
            for child_key, child in self.children.get(identity, {}).items():
                if child_key not in seen:
                    seen.add(child_key)
                    result.append(child)
        return result

    def discover(self, namespace):
        items = {}
        for ns, job in sorted(self.latest):
            if ns != namespace:
                continue
            step = Step(job, executions=self.match(ns, job))
            items[job] = pipeline(structure=Structure("OpenLineage", [step]))
        if not items:
            raise ValueError("Sin eventos COMPLETE para el namespace elegido.")
        return snapshot(items)
