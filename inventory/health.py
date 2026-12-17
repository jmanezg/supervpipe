"""Evaluaciones comunes para la última captura de cada fuente."""
from datetime import datetime


def execution(row):
    stats = row["stats"]
    if stats is None:
        return "unknown", "Historial sin acceso" if row["observation"]["history"] == "forbidden" else "Sin historial"
    latest = stats["latest"]
    if not latest:
        return "unknown", "Sin corridas iniciadas en la ventana"
    return {
        "failed": ("issue", "Última corrida fallida"),
        "success": ("ok", "Última corrida exitosa"),
        "running": ("pending", "Última corrida en curso"),
    }.get(latest["state"], ("unknown", "Estado sin clasificar"))


def schedule(row):
    if not row["stats"] or not row["signals"].get("expected_runs"):
        return "unknown", "Sin calendario verificable"
    at = datetime.fromisoformat(row["observation"]["as_of"])
    due = [r for r in row["signals"]["expected_runs"] if datetime.fromisoformat(r["deadline"]) <= at]
    if not due:
        return "pending", "Sin vencimientos en la captura"
    starts = {r["id"]: datetime.fromisoformat(r["start"]) for r in row["runs"]}
    missing = [r["id"] for r in due if r["id"] not in starts]
    late = [r["id"] for r in due if r["id"] in starts and starts[r["id"]] > datetime.fromisoformat(r["deadline"])]
    messages = []
    if missing:
        messages.append("Sin inicio registrado: " + ", ".join(missing))
    if late:
        messages.append("Inicio tardío: " + ", ".join(late))
    return ("issue", " · ".join(messages)) if messages else ("ok", f"{len(due)} inicios a tiempo")


def delivery(row):
    data = row["signals"].get("delivery")
    if not data:
        return "unknown", "Sin conciliación de claves"
    if not data["closed"]:
        return "pending", "Ventana de conciliación abierta"
    missing = data["expected_unique"] - data["matched_unique"]
    if missing:
        return "issue", f'{missing} de {data["expected_unique"]} claves sin conciliar al cierre'
    if not data["expected_unique"]:
        return "unknown", "Sin claves esperadas para evaluar"
    return "ok", f'{data["matched_unique"]} claves conciliadas'


def packages(row, field):
    items = row["signals"].get("packages", [])
    flagged = []
    for item in items:
        if item.get(field):
            label = f'{item["name"]} {item["version"]}'
            if field == "advisories":
                label += " (" + ", ".join(item[field]) + ")"
            flagged.append(label)
    partial = sum(field not in item for item in items)
    if flagged:
        prefix = "Avisos reportados" if field == "advisories" else "Versiones desactualizadas"
        suffix = f" · {partial} sin evaluar" if partial else ""
        return "issue", prefix + ": " + ", ".join(flagged) + suffix
    if not items or partial:
        return "unknown", "Falta evaluación de paquetes"
    return "ok", f"Sin hallazgos informados para {len(items)} paquetes"


CHECKS = {
    "execution": execution,
    "schedule": schedule,
    "delivery": delivery,
    "versions": lambda row: packages(row, "outdated"),
    "security": lambda row: packages(row, "advisories"),
}
LABELS = {"ok": "OK", "issue": "ALERTA", "unknown": "?", "pending": "PEND."}


def assess(row):
    checks = {}
    for key, check in CHECKS.items():
        status, detail = check(row)
        checks[key] = dict(status=status, detail=detail)
    return dict(source=row["source"], pipeline=row["id"], owner=row["owner"],
                as_of=row["observation"]["as_of"], checks=checks)


def render(reports):
    if not reports:
        return "Sin pipelines para evaluar."
    lines = ["SuperVPipe · Última captura por fuente · ? sin evidencia · PEND. en curso"]
    for source, at in sorted({(r["source"], r["as_of"]) for r in reports}):
        lines.append(f"{source} · {at}")
    table = [["PIPELINE", "CORRIDA", "HORARIO", "ENTREGA", "VERSIONES", "SEGURIDAD"]]
    issues = []
    for r in reports:
        name = f'{r["source"]}/{r["pipeline"]}'
        checks = r["checks"]
        table.append([name] + [LABELS[c["status"]] for c in checks.values()])
        for c in checks.values():
            if c["status"] == "issue":
                issues.append(f'  {name} · {r["owner"] or "sin responsable"} · {c["detail"]}')
    widths = [max(map(len, col)) for col in zip(*table)]
    lines.extend("  ".join(value.ljust(width) for value, width in zip(row, widths)).rstrip() for row in table)
    return "\n".join(lines + issues)
