"""Estructura declarada y evidencia de ejecución, independientes del proveedor."""
from dataclasses import asdict, dataclass, field
from typing import Literal


@dataclass(frozen=True)
class Dataset:
    namespace: str
    name: str


@dataclass(frozen=True)
class Execution:
    provider: str
    namespace: str
    job: str
    run_id: str
    observed_at: str
    inputs: list[Dataset]
    outputs: list[Dataset]
    engine: str | None = None
    version: str | None = None
    parent: dict | None = None


@dataclass(frozen=True)
class Finding:
    line: int
    operation: str
    kind: Literal["input", "output", "transform", "unknown"]
    dataset: Dataset | None = None
    reason: str | None = None


@dataclass
class Analysis:
    file: str
    findings: list[Finding] = field(default_factory=list)


@dataclass
class Step:
    id: str
    implementation: str | None = None
    hint: str | None = None
    executions: list[Execution] = field(default_factory=list)
    analysis: Analysis | None = None


@dataclass
class Structure:
    provider: str
    steps: list[Step] = field(default_factory=list)
    precedes: list[tuple[str, str]] = field(default_factory=list)
    status: Literal["available", "partial", "forbidden", "missing"] = "available"
    warnings: list[str] = field(default_factory=list)

    def warn(self, message):
        self.warnings.append(message)
        self.status = "partial"

    def export(self):
        ids = {s.id for s in self.steps}
        if len(ids) != len(self.steps) or not all(isinstance(k, str) and k for k in ids):
            raise ValueError("Identificadores de pasos vacíos o repetidos.")
        if any(a not in ids or b not in ids for a, b in self.precedes):
            raise ValueError("Dependencia sin paso de origen o destino.")
        return asdict(self)


def explain(row):
    """Una topología de control puede tener varias entradas y salidas independientes."""
    graph = row.get("structure")
    lines = [f'{row["source"]}/{row["id"]} · {row["description"] or "Sin descripción"}']
    if graph is None:
        return lines + ["Estructura sin consultar. Sincronizá con --structure si el origen lo permite."]
    lines.append(f'Definición · {graph["provider"]} · {row["observation"]["as_of"]}')
    if graph["status"] in ("forbidden", "missing"):
        return lines + [{"forbidden": "Sin permiso para leer la estructura.",
                         "missing": "Definición no disponible."}[graph["status"]]]
    lines += ["Aviso · " + text for text in graph["warnings"]]
    steps = graph["steps"]
    edges = graph["precedes"]
    lines.append(f"{len(steps)} pasos · {len(edges)} dependencias de control")
    successors = {s["id"]: [] for s in steps}
    for a, b in edges:
        successors[a].append(b)
    for step in steps:
        label = step["implementation"] or "implementación desconocida"
        if step["hint"]:
            label += f' · indicio por tipo: {step["hint"]}'
        lines.append(f'  {step["id"]} [{label}]')
        if successors[step["id"]]:
            lines.append("    → " + ", ".join(sorted(successors[step["id"]])))
        if analysis := step.get("analysis"):
            lines.append(f'    Código · {analysis["file"]} · inferencias sin ejecutar')
            for finding in analysis["findings"]:
                verb = {"input": "Lectura", "output": "Escritura", "transform": "Transformación",
                        "unknown": "Sin resolver"}[finding["kind"]]
                info = f'      L{finding["line"]} · {verb} · {finding["operation"]}'
                if dataset := finding["dataset"]:
                    info += f' · {dataset["namespace"]} / {dataset["name"]}'
                if finding["reason"]:
                    info += " · " + finding["reason"]
                lines.append(info)
        for event in step["executions"]:
            parent = event["parent"]
            kind = "Proceso hijo" if parent else "Ejecución"
            lines.append(f'    {kind} · {event["namespace"]}/{event["job"]} · {event["provider"]} · {event["observed_at"]}')
            if parent:
                lines.append(f'      Padre · {parent["namespace"]}/{parent["job"]} · {parent["run_id"]}')
            if event["engine"]:
                lines.append(f'      Motor informado · {event["engine"]} {event["version"] or ""}'.rstrip())
            for direction, verb in (("inputs", "Lee"), ("outputs", "Escribe")):
                for dataset in event[direction]:
                    lines.append(f'      {verb} · {dataset["namespace"]} / {dataset["name"]}')
    for side, label in (("inputs", "Entradas"), ("outputs", "Salidas")):
        if not any(e[side] for s in steps for e in s["executions"]):
            inferred = any(f["kind"] == side[:-1] and f["dataset"] for s in steps
                           for f in (s.get("analysis") or {}).get("findings", []))
            lines.append(f"{label} inferidas, sin confirmar en ejecución." if inferred
                         else f"{label} sin evidencia.")
    return lines
