"""Presentación en terminal. Las salidas JSON no pasan por esta capa."""
from datetime import datetime, timezone
import os
import shutil
import sys
import unicodedata


STYLES = {
    "brand": "1;36", "strong": "1", "muted": "2",
    "issue": "1;31", "pending": "33", "ok": "32", "unknown": "2",
}
CHECK_TITLES = {
    "execution": "Corrida", "schedule": "Horario", "delivery": "Entrega",
    "versions": "Versiones", "security": "Seguridad",
}


def plain(value):
    # Los nombres, responsables y mensajes pueden venir de un sistema externo.
    return "".join(c if c.isprintable() else " " for c in str(value))


def cells(text):
    return sum(0 if unicodedata.combining(c) else 2 if unicodedata.east_asian_width(c) in "WF"
               else 1 for c in text)


def wrap(text, width):
    """Cortar por palabras o, para IDs largos, por celdas de terminal."""
    line = ""
    for word in text.split():
        if line and cells(line) + 1 + cells(word) > width:
            yield line
            line = ""
        if cells(word) > width:
            size = 0
            for c in word:
                if size + cells(c) > width:
                    yield line
                    line, size = "", 0
                line += c
                size += cells(c)
        else:
            line = (line + " " + word).lstrip()
    if line:
        yield line


def stamp(iso):
    dt = datetime.fromisoformat(iso).astimezone(timezone.utc)
    return dt.strftime("%Y-%m-%d  %H:%M UTC")


def count(n, singular, plural):
    return f"{n} {singular if n == 1 else plural}"


class Terminal:
    def __init__(self, width=None, color=None):
        columns = width or shutil.get_terminal_size(fallback=(100, 24)).columns
        self.margin = "  " if columns >= 60 else ""
        self.width = min(120, max(16, columns - 2 * len(self.margin)))
        self.color = (sys.stdout.isatty() and "NO_COLOR" not in os.environ
                      and os.getenv("TERM") != "dumb") if color is None else color
        self.lines = []

    def paint(self, text, style):
        if not self.color or not style:
            return text
        return f"\033[{STYLES[style]}m{text}\033[0m"

    def line(self, text=""):
        self.lines.append(self.margin + text if text else "")

    def paragraph(self, text, style=None, indent=0):
        for part in wrap(plain(text), self.width - indent):
            self.line(" " * indent + self.paint(part, style))

    def header(self, title, sources, summary):
        self.line()
        brand = "SuperVPipe"
        left = self.paint(brand, "brand") + self.paint("  /  ", "muted") + self.paint(title, "strong")
        dates = set(sources.values())
        right = "Captura · " + stamp(next(iter(dates))) if len(dates) == 1 else ""
        space = self.width - cells(brand + "  /  " + title + right)
        if space >= 2:
            self.line(left + (" " * space + self.paint(right, "muted") if right else ""))
        else:
            self.paragraph(brand + " / " + title, "brand")
            if right:
                self.paragraph(right, "muted")
        if len(dates) > 1:
            for source, date in sorted(sources.items()):
                self.paragraph(f"{source} · {stamp(date)}", "muted")
        text = "   ·   ".join(t for t, _ in summary)
        if cells(text) <= self.width:
            self.line(self.paint("   ·   ", "muted").join(self.paint(t, s) for t, s in summary))
        else:
            for text, style in summary:
                self.paragraph(text, style)
        self.line()

    def table(self, titles, rows, *, left=1):
        """Las celdas son pares (texto, estilo). Si no caben, usar la vista por ficha."""
        widths = [cells(title) for title in titles]
        for row in rows:
            for i, (value, _) in enumerate(row):
                widths[i] = max(widths[i], cells(value))
        gap = min(6, (self.width - sum(widths)) // max(1, len(widths) - 1))
        if gap < 2:
            return False

        def print_row(row):
            parts = []
            for i, (value, style) in enumerate(row):
                extra = widths[i] - cells(value)
                before = 0 if i < left else extra // 2
                parts.append(" " * before + self.paint(value, style) + " " * (extra - before))
            self.line((" " * gap).join(parts).rstrip())

        print_row([(title, "strong") for title in titles])
        self.line(self.paint("─" * (sum(widths) + gap * (len(widths) - 1)), "muted"))
        for row in rows:
            print_row(row)
        return True

    def __str__(self):
        return "\n".join(self.lines) + "\n"


def status(key, state):
    pending = "En curso" if key == "execution" else "En espera"
    label = {"ok": "✓ OK", "pending": pending, "issue": "▲ Alerta", "unknown": "—"}[state]
    return label, state


def render_health(reports, *, width=None, color=None):
    if not reports:
        return "Sin pipelines para evaluar."
    term = Terminal(width, color)
    alerts = []
    quiet = []
    sources = {}
    for report in reports:
        source = plain(report["source"])
        sources[source] = report["as_of"]
        name = source + "/" + plain(report["pipeline"])
        checks = report["checks"]
        issues = [(CHECK_TITLES[k], plain(checks[k]["detail"])) for k in CHECK_TITLES
                  if checks[k]["status"] == "issue"]
        owner = plain(report["owner"] or "Sin asignar")
        row = [(name, "strong" if issues else None)]
        row.extend(status(k, checks[k]["status"]) for k in CHECK_TITLES)
        (alerts if issues else quiet).append((row, owner, issues))

    total = sum(len(issues) for _, _, issues in alerts)
    message = (count(total, "alerta", "alertas") + " en " + count(len(alerts), "pipeline", "pipelines")
               if total else "Sin alertas registradas")
    term.width = min(term.width, 108)
    term.header("Salud", sources, [
        (count(len(reports), "pipeline", "pipelines"), None),
        (count(len(sources), "fuente", "fuentes"), None),
        (message, "issue" if alerts else None),
    ])
    rows = [r for r, _, _ in alerts + quiet]
    with_owners = [[row[0], (owner, "muted"), *row[1:]] for row, owner, _ in alerts + quiet]
    if (term.table(["Pipeline", "Responsable", *CHECK_TITLES.values()], with_owners, left=2)
            or term.table(["Pipeline", *CHECK_TITLES.values()], rows)):
        if any(style == "unknown" for row in rows for _, style in row):
            term.paragraph("— Sin evidencia", "muted")
    else:
        for row in rows:
            term.paragraph(row[0][0], "strong")
            visible = [(key, value, style) for key, (value, style) in zip(CHECK_TITLES.values(), row[1:])
                       if style != "unknown"]
            for key, value, style in visible:
                term.paragraph(f"{key} · {value}", style, 2)
            if not visible:
                term.paragraph("Sin evidencia", "muted", 2)
        term.line()
        term.paragraph("Se omiten los controles sin evidencia.", "muted")

    if alerts:
        term.line()
        term.line(term.paint("Alertas", "strong") + "  " + term.paint("─" * (term.width - 9), "muted"))
        for row, owner, issues in alerts:
            term.line()
            name = row[0][0]
            if cells(name + "  ·  " + owner) <= term.width:
                term.line(term.paint(name, "strong") + term.paint("  ·  " + owner, "muted"))
            else:
                term.paragraph(name, "strong")
                term.paragraph(owner, "muted")
            for i, (key, detail) in enumerate(issues):
                branch = "└─ " if i == len(issues) - 1 else "├─ "
                if key == "Versiones":
                    detail = detail.replace("Versiones desactualizadas: ", "Desactualizadas · ", 1)
                elif key == "Seguridad":
                    detail = detail.removeprefix("Avisos reportados: ")
                if term.width < 42:
                    term.line(term.paint(branch + key, "issue"))
                    term.paragraph(detail, indent=3)
                else:
                    prefix = branch + key.ljust(10) + "  "
                    for j, part in enumerate(wrap(detail, term.width - len(prefix))):
                        lead = " " * len(prefix) if j else term.paint(prefix, "issue")
                        term.line(lead + part)
    return str(term)


def render_inventory(records, *, width=None, color=None):
    if not records:
        return "Sin pipelines para mostrar."
    term = Terminal(width, color)
    sources = {}
    windows = {}
    rows = []
    for record in records:
        source = plain(record["source"])
        obs = record["observation"]
        sources[source] = obs["as_of"]
        if obs["days"]:
            windows[source] = count(obs["days"], "día", "días")
        elif obs["since"]:
            windows[source] = "desde " + stamp(obs["since"])
        if obs["unmatched_runs"]:
            windows[source] = (windows.get(source, "") + " · " +
                               count(obs["unmatched_runs"], "corrida sin pipeline", "corridas sin pipeline")).strip(" ·")
        stats = record["stats"]
        last = ("Sin historial", "muted")
        if obs["history"] == "forbidden":
            last = ("Sin acceso", "muted")
        elif stats:
            if not stats["latest"]:
                last = ("Sin corridas", "muted")
            else:
                state = stats["latest"]["state"]
                last = {"success": ("✓ OK", "ok"), "failed": ("▲ Falló", "issue"),
                        "running": ("En curso", "pending")}.get(state, (plain(state), None))
        paused = {True: "Sí", False: "No", None: "—"}[record["observed"]["paused"]]
        rows.append([
            (source + "/" + plain(record["id"]), "strong"),
            (plain(record["domain"] or "—"), None), (plain(record["owner"] or "—"), None),
            (paused, "pending" if paused == "Sí" else "muted"), last,
            (str(stats["succeeded"]) if stats else "—", None),
            (str(stats["failed"]) if stats else "—", "issue" if stats and stats["failed"] else None),
            (f'{stats["success_pct"]}%' if stats and stats["success_pct"] is not None else "—", None),
            (f'{stats["p95_seconds"]:g}s' if stats and stats["p95_seconds"] is not None else "—", None),
        ])
    titles = ["Pipeline", "Dominio", "Responsable", "Pausa", "Última", "OK", "Fallos", "Éxito", "P95"]
    term.header("Inventario", sources, [
        (count(len(rows), "pipeline", "pipelines"), None),
        (count(len(sources), "fuente", "fuentes"), None),
    ])
    # En anchos intermedios omitir columnas vacías antes de pasar a fichas.
    shown = [i for i in range(len(titles)) if i == 0 or any(row[i][0] != "—" for row in rows)]
    if not term.table([titles[i] for i in shown], [[row[i] for i in shown] for row in rows],
                      left=sum(i < 3 for i in shown)):
        for row in rows:
            term.paragraph(row[0][0], "strong")
            metadata = [f"{k} · {value}" for k, (value, _) in zip(titles[1:4], row[1:4]) if value != "—"]
            if metadata:
                term.paragraph("  /  ".join(metadata), indent=2)
            term.paragraph("Última · " + row[4][0], row[4][1], 2)
            measures = [f"{k} {value}" for k, (value, _) in zip(titles[5:], row[5:]) if value != "—"]
            if measures:
                term.paragraph(" · ".join(measures), indent=2)
            term.line()
    for source, window in sorted(windows.items()):
        term.paragraph(f"{source} · {window}", "muted")
    return str(term)
