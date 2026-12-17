"""Reducir las referencias a identificadores. No guardar valores de conexión o consultas."""
import re
from urllib.parse import urlsplit

from ..structure import Dataset, Finding


def reference(line, operation, kind, value, *, table=False):
    dataset = None
    if (isinstance(value, str) and value.strip() and value.isprintable()
            and not any(c in value for c in ("{", "}", "%(", "%s"))):
        if table:
            # Evitar persistir expresiones en dbtable, que también admite subconsultas.
            if re.fullmatch(r"[\w.$@-]+", value):
                dataset = Dataset("table", value)
        elif "://" in value:
            try:
                url = urlsplit(value)
                if url.scheme in {"s3", "s3a", "s3n", "gs", "hdfs", "abfs", "abfss", "http", "https", "file"}:
                    authority = url.netloc.rsplit("@", 1)[-1]
                    dataset = Dataset(f"{url.scheme}://{authority}", url.path.lstrip("/") or "/")
            except ValueError:
                pass
        elif not value.startswith(("jdbc:", "$")):
            dataset = Dataset("path", value.split("?", 1)[0].split("#", 1)[0])
    return Finding(line, operation, kind, dataset, None if dataset else "referencia dinámica o no admitida")
