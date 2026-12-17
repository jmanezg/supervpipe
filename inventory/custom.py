"""Intercambio JSON v1 para integraciones externas de solo lectura."""
from datetime import datetime, timezone
import json
from pathlib import Path

from .contract import pipeline, snapshot


def text(value):
    if not isinstance(value, str) or not value.strip() or not value.isprintable():
        raise ValueError("Se esperaba texto no vacío en la integración.")
    return value


def instant(value):
    value = datetime.fromisoformat(text(value))
    if value.tzinfo is None:
        raise ValueError("Las fechas requieren zona horaria.")
    return value.astimezone(timezone.utc)


def array(value):
    if not isinstance(value, list):
        raise ValueError("Se esperaba una lista en la integración.")
    return value


def unique(rows, field="id"):
    seen = set()
    for row in array(rows):
        key = text(row[field])
        if key in seen:
            raise ValueError(f"Identificador repetido en {field}.")
        seen.add(key)
        yield row


def delivery(data, at):
    start, end = instant(data["start"]), instant(data["end"])
    if not start < end <= at:
        raise ValueError("Ventana de entrega inválida.")
    expected, matched = data["expected_unique"], data["matched_unique"]
    if (type(expected) is not int or type(matched) is not int
            or not 0 <= matched <= expected or type(data["closed"]) is not bool):
        raise ValueError("Conciliación de entrega inválida.")
    return dict(start=start.isoformat(), end=end.isoformat(), closed=data["closed"],
                expected_unique=expected, matched_unique=matched)


def package(data):
    result = dict(name=text(data["name"]), version=text(data["version"]))
    if "outdated" in data:
        if type(data["outdated"]) is not bool:
            raise ValueError("outdated debe ser un booleano.")
        result["outdated"] = data["outdated"]
    if "advisories" in data:
        result["advisories"] = [text(ref) for ref in array(data["advisories"])]
    return result


def read_item(data, since, at):
    owner = text(data["owner"]) if "owner" in data else None
    item = pipeline(dict(description=text(data["description"]) if "description" in data else None,
                         owners=[owner] if owner else [], tags=[text(t) for t in array(data.get("tags", []))]))
    signals = {}
    if since is not None:
        for run in unique(data["runs"]):
            start = instant(run["start"])
            end = instant(run["end"]) if run.get("end") is not None else None
            state = run["state"]
            if (not since <= start <= at or state not in ("success", "failed", "running")
                    or (state == "running") != (end is None) or end and not start <= end <= at):
                raise ValueError("Estado o fechas de ejecución incompatibles con la captura.")
            item["runs"].append(dict(id=run["id"], state=state, start=start.isoformat(),
                                     end=end.isoformat() if end else None))
        if "expected_runs" in data:
            expected = []
            for slot in unique(data["expected_runs"]):
                due = instant(slot["deadline"])
                if due < since:
                    raise ValueError("El vencimiento precede a la ventana de cobertura.")
                expected.append(dict(id=slot["id"], deadline=due.isoformat()))
            signals["expected_runs"] = expected
    elif "runs" in data or "expected_runs" in data:
        raise ValueError("Para informar corridas se requiere history_since y cobertura completa.")
    if "delivery" in data:
        signals["delivery"] = delivery(data["delivery"], at)
    if "packages" in data:
        signals["packages"] = [package(p) for p in unique(data["packages"], "name")]
    item["signals"] = signals
    return item


def discover(options):
    if not options.path or options.url or options.events or options.namespace:
        raise ValueError("Usá --adapter custom --path captura.json.")
    data = json.loads(Path(options.path).read_text(encoding="utf-8"))
    if type(data["schema_version"]) is not int or data["schema_version"] != 1:
        raise ValueError("Versión de integración no admitida. Se espera schema_version 1.")
    at = instant(data["observed_at"])
    since = instant(data["history_since"]) if "history_since" in data else None
    if since and since >= at:
        raise ValueError("La cobertura debe empezar antes de la captura.")
    items = {row["id"]: read_item(row, since, at) for row in unique(data["pipelines"])}
    if not items:
        raise ValueError("Captura vacía. Se conserva el inventario anterior.")
    result = snapshot(items, as_of=at)
    if since:
        result.update(history="available", since=since.isoformat())
    return "custom:" + text(data["namespace"]), result
