"""Shared paths and DuckDB helpers for the local CityPulse pipeline."""

import hashlib
from pathlib import Path

ROOT = Path(__file__).resolve().parent
DATA = ROOT / "data"
DB = DATA / "citypulse.duckdb"


def connect():
    """Open the local warehouse, creating its data directory if needed."""
    DATA.mkdir(parents=True, exist_ok=True)
    import duckdb

    return duckdb.connect(str(DB))


def sha256(path):
    """Return the SHA-256 digest of a file."""
    digest = hashlib.sha256()
    with Path(path).open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def count(con, table):
    """Return a table's row count."""
    return con.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
