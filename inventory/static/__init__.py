"""Descubrimiento local y enriquecimiento explícito de pasos existentes."""
from dataclasses import asdict
import json
from pathlib import Path

from ..contract import pipeline, snapshot
from ..structure import Analysis, Finding, Step, Structure
from .python import analyze_python
from .sql import analyze_sql

ANALYZERS = {".py": analyze_python, ".sql": analyze_sql}
SKIP = {"__pycache__", "node_modules", "venv", "site-packages", "build", "dist"}


def analyze(path, label):
    text = path.read_text(encoding="utf-8-sig")
    findings = ANALYZERS[path.suffix.lower()](text)
    if not findings:
        findings = [Finding(1, "Análisis", "unknown", reason="sin operaciones reconocidas")]
    return Analysis(label, sorted(findings, key=lambda f: f.line))


def incomplete(analysis):
    return any(f.reason for f in analysis.findings)


def files(path):
    if path.is_symlink():
        return
    if path.is_dir():
        for entry in sorted(path.iterdir()):
            if entry.name not in SKIP and not entry.name.startswith("."):
                yield from files(entry)
    elif path.is_file() and path.suffix.lower() in ANALYZERS:
        yield path


def discover(options):
    if not options.path or options.url or options.events or options.namespace:
        raise ValueError("Usá --adapter code --path ARCHIVO_O_DIRECTORIO, sin URL ni eventos.")
    path = Path(options.path).absolute()
    root = path if path.is_dir() else path.parent
    items = {}
    for file in files(path):
        key = file.relative_to(root).as_posix()
        analysis = analyze(file, key)
        language = file.suffix.lower().lstrip(".")
        tags = ["code", language]
        if any(f.operation.startswith("PySpark") for f in analysis.findings):
            tags.append("pyspark")
        step = Step(key, language, analysis=analysis)
        graph = Structure("Código fuente", [step])
        if incomplete(analysis):
            graph.warn("Análisis parcial. Revisar las referencias sin resolver.")
        items[key] = pipeline({"tags": tags}, graph)
    if not items:
        raise ValueError("No se encontraron archivos compatibles.")
    return "code:" + str(path.resolve()), snapshot(items)


def attach(data, mapping):
    """Los vínculos se validan antes de guardar la captura. Nunca se busca por nombre parcial."""
    config = Path(mapping).resolve()
    bindings = json.loads(config.read_text(encoding="utf-8"))
    if not isinstance(bindings, dict) or not bindings:
        raise ValueError("El mapeo requiere un objeto con pipelines, pasos y archivos.")
    for key, links in bindings.items():
        graph = data["items"].get(key, {}).get("structure")
        if not graph or not isinstance(links, dict) or not links:
            raise ValueError(f"Pipeline o estructura no disponible para el mapeo de {key}.")
        steps = {s["id"]: s for s in graph["steps"]}
        for step_id, filename in links.items():
            if step_id not in steps or not isinstance(filename, str):
                raise ValueError(f"Mapeo inválido para {key}/{step_id}.")
            relative = Path(filename)
            file = config.parent / relative
            if (relative.is_absolute() or ".." in relative.parts or not file.is_file()
                    or file.resolve() != file or file.suffix.lower() not in ANALYZERS):
                raise ValueError("Usá un archivo compatible dentro del directorio del mapeo, sin enlaces.")
            result = analyze(file, relative.as_posix())
            steps[step_id]["analysis"] = asdict(result)
            if incomplete(result):
                graph["status"] = "partial"
                graph["warnings"].append(f"{step_id} · análisis estático parcial.")
