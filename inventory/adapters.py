"""Registro de integraciones. El catálogo sólo recibe instantáneas normalizadas."""
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

from . import airflow, custom, static
from .openlineage import Events


@dataclass(frozen=True)
class Discovery:
    url: str | None = None
    days: int = 7
    structure: bool = False
    events: str | None = None
    namespace: str | None = None
    path: str | None = None
    bindings: str | None = None

    def read_events(self):
        if not self.events or not self.namespace:
            raise ValueError("Se requieren --events ARCHIVO y --namespace NOMBRE juntos.")
        with Path(self.events).open(encoding="utf-8") as lines:
            return Events(lines)


def airflow_source(options):
    if not options.url or options.days <= 0:
        raise ValueError("Airflow requiere --url y una ventana de días positiva.")
    origin = options.url.rstrip("/")
    events = options.read_events() if options.events or options.namespace else None
    snapshot = airflow.discover(airflow.client(origin), options.days,
                                structure=options.structure or bool(options.bindings) or events is not None,
                                events=events, namespace=options.namespace)
    if events:
        snapshot["event_namespace"] = options.namespace
    return origin, snapshot


def event_source(options):
    if options.url:
        raise ValueError("El adaptador OpenLineage usa --events y --namespace.")
    events = options.read_events()
    return "openlineage:" + options.namespace, events.discover(options.namespace)


ADAPTERS: dict[str, Callable[[Discovery], tuple[str, dict]]] = {
    "airflow": airflow_source,
    "code": static.discover,
    "custom": custom.discover,
    "openlineage": event_source,
}


def discover(adapter, options):
    if options.path and adapter in ("airflow", "openlineage"):
        raise ValueError("--path requiere un adaptador de archivos.")
    if options.bindings and adapter in ("code", "custom"):
        raise ValueError("--bindings vincula código a una fuente externa.")
    origin, snapshot = ADAPTERS[adapter](options)
    if options.bindings:
        static.attach(snapshot, options.bindings)
    snapshot["adapter"] = adapter
    return origin, snapshot
