"""Formato compartido con el catálogo y contrato para adjuntar evidencia externa."""
from datetime import datetime, timedelta, timezone
from typing import Protocol

from .structure import Execution, Structure


class Evidence(Protocol):
    def match(self, namespace: str, job: str) -> list[Execution]: ...


def pipeline(metadata=None, structure: Structure | None = None):
    """Valores desconocidos para capacidades opcionales, sin exigir un orquestador."""
    fields = dict(description=None, owners=[], tags=[], paused=None, schedule=None)
    fields.update(metadata or {})
    item = dict(metadata=fields, runs=[])
    if structure is not None:
        item["structure"] = structure.export()
    return item


def snapshot(items, *, as_of=None, days=None):
    now = as_of or datetime.now(timezone.utc)
    result = dict(as_of=now.isoformat(), history="unavailable", days=days,
                  since=None, unmatched_runs=0, items=items)
    if days is not None:
        result.update(history="available", since=(now - timedelta(days=days)).isoformat())
    return result
