"""Inventario local de fuentes, observaciones y anotaciones independientes."""
from datetime import datetime
import json
from math import ceil
from pathlib import Path
import sqlite3


def connect(path):
    Path(path).parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    db = sqlite3.connect(path)
    db.executescript("""
        CREATE TABLE IF NOT EXISTS sources(
            name TEXT PRIMARY KEY, origin TEXT NOT NULL, snapshot TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS annotations(
            source TEXT, external_id TEXT, domain TEXT, owner TEXT, description TEXT,
            PRIMARY KEY(source, external_id)
        );
    """)
    return db


def save(db, source, origin, snapshot):
    with db:
        changed = db.execute("""
            INSERT INTO sources VALUES (?, ?, ?)
            ON CONFLICT(name) DO UPDATE SET snapshot=excluded.snapshot
            WHERE sources.origin=excluded.origin
        """, (source, origin, json.dumps(snapshot))).rowcount
        if not changed:
            raise ValueError("El alias ya corresponde a otro origen. Elegí uno distinto.")


def annotate(db, source, key, domain=None, owner=None, description=None):
    if all(v is None for v in (domain, owner, description)):
        raise ValueError("Indicá --domain, --owner o --description.")
    with db:
        find(db, source, key)
        db.execute("""
            INSERT INTO annotations VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(source, external_id) DO UPDATE SET
                domain=coalesce(excluded.domain, domain),
                owner=coalesce(excluded.owner, owner),
                description=coalesce(excluded.description, description)
        """, (source, key, domain, owner, description))


def stats(runs):
    final = [r for r in runs if r["state"] in ("success", "failed")]
    successful = [r for r in final if r["state"] == "success"]
    durations = sorted((datetime.fromisoformat(r["end"]) - datetime.fromisoformat(r["start"])).total_seconds()
                       for r in final if r["end"] and r["end"] >= r["start"])
    last = max(runs, key=lambda r: (r["start"], r["id"]), default=None)
    return dict(
        started=len(runs), succeeded=len(successful), failed=len(final) - len(successful),
        running=sum(r["state"] == "running" for r in runs),
        success_pct=round(100 * len(successful) / len(final), 1) if final else None,
        duration_samples=len(durations),
        p95_seconds=durations[ceil(.95 * len(durations)) - 1] if durations else None,
        last_success=max((r["end"] for r in successful if r["end"]), default=None),
        latest=last,
    )


def records(db, source=None, *, include_runs=False):
    notes = {(s, k): dict(domain=d, owner=o, description=t)
             for s, k, d, o, t in db.execute("SELECT * FROM annotations")}
    for name, origin, raw in db.execute(
        "SELECT * FROM sources WHERE ? IS NULL OR name=? ORDER BY name", (source, source)
    ):
        snapshot = json.loads(raw)
        items = snapshot.pop("items")
        for key, item in sorted(items.items()):
            meta = item["metadata"]
            note = notes.get((name, key), {})
            yield dict(
                source=name, origin=origin, id=key, observation=snapshot, observed=meta,
                signals=item.get("signals", {}),
                **({"runs": item["runs"]} if include_runs else {}),
                structure=item.get("structure"), annotations=note, domain=note.get("domain") or None,
                owner=note.get("owner") or ", ".join(meta["owners"]) or None,
                description=note.get("description") or meta["description"],
                stats=stats(item["runs"]) if snapshot["history"] == "available" else None,
            )


def find(db, source, key):
    for row in records(db, source):
        if row["id"] == key:
            return row
    raise ValueError(f"No se encontró {source}/{key} en la última observación.")
