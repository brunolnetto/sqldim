"""The simulated data of the benchmark, frozen in the repository (AB-04, #204).

``data/`` has one CSV file for each table of the model, and a manifest that says
where the rows come from and the hash of each file.  Nobody edits them.  They are
made from an export of SOSE, once, and the benchmark never makes them again::

    sose commerce-export --config tests/dgm_ab/sose/commerce.toml --output DIR
    PYTHONPATH=. python -m tests.dgm_ab.dataset DIR

:func:`load` reads them and does not need SOSE.
"""

from __future__ import annotations

import hashlib
import json
import platform
import sys
import tomllib
from pathlib import Path
from typing import Any

import duckdb

from tests.dgm_ab import contract, model, projection, situations

DATA = Path(__file__).parent / "data"
CONFIG = Path(__file__).parent / "sose" / "commerce.toml"
MANIFEST = "manifest.json"
VERSION = "simulated-1"
"""It rises when the rows change: a result is valid for one version."""

# In a file, NULL is an empty field, and an empty text is "".
_CSV = "FORMAT csv, HEADER, DELIMITER ',', QUOTE '\"', ESCAPE '\"', NULLSTR ''"


class DatasetError(ValueError):
    """The data is damaged, or an export cannot become the data."""


def _sha256(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


def projection_sha256() -> str:
    """The hash of the SQL that makes the tables, and of the tables' definitions."""
    parts = [projection.READS, {k: sorted(v) for k, v in projection.WHEN_OBSERVED.items()},
             projection._MACROS, projection._VIEWS, projection.TABLES, model.ddl()]  # fmt: skip
    return _sha256(" ".join(json.dumps(parts).replace("\\n", " ").split()).encode())


# --------------------------------------------------------------------------
# From an export to the files
# --------------------------------------------------------------------------


def _differences(asked: Any, used: Any, where: str = "") -> list[str]:
    """What the configuration file asks for and the export does not say it used.

    SOSE adds the values that the file leaves out, and they are not differences.
    """
    if isinstance(asked, dict) and isinstance(used, dict):
        return [d for k, v in asked.items()
                for d in _differences(v, used.get(k), f"{where}.{k}".lstrip("."))]  # fmt: skip
    if isinstance(asked, list) and isinstance(used, list) and len(asked) == len(used):
        return [d for i, (a, u) in enumerate(zip(asked, used))
                for d in _differences(a, u, f"{where}[{i}]")]  # fmt: skip
    return [] if asked == used else [f"{where}: {asked!r}, not {used!r}"]


def _refuse(con: duckdb.DuckDBPyConnection, export: dict[str, Any]) -> None:
    asked = tomllib.loads(CONFIG.read_text(encoding="utf-8"))
    problems = {
        "the export has another configuration": _differences(asked, export["config"]),
        "the data breaks the contract": contract.violations(con),
        "the data lacks a situation": situations.missing(con),
    }
    for problem, found in problems.items():
        if found:
            raise DatasetError(f"{problem}: {found}")


def write_tables(con: duckdb.DuckDBPyConnection, where: Path) -> dict[str, Any]:
    """The tables of *con* as files of *where*, with the rows and hash of each."""
    where.mkdir(parents=True, exist_ok=True)
    tables = {}
    for table in model.TABLES:
        file = where / f"{table}.csv"
        # in the order of the rows, so that equal tables are equal files
        con.execute(f"COPY (SELECT * FROM {table} ORDER BY ALL) TO '{file}' ({_CSV})")
        count = con.execute(f"SELECT COUNT(*) FROM {table}").fetchone()
        tables[table] = {"rows": count[0], "sha256": _sha256(file.read_bytes())}  # type: ignore[index]
    return tables


def freeze(export: Path, where: Path = DATA) -> dict[str, Any]:
    """Write the data from an export of SOSE.  Return the manifest."""
    source = (export / projection.MANIFEST).read_bytes()
    about = json.loads(source)
    with projection.project(export) as con:
        _refuse(con, about)
        tables = write_tables(con, where)
    manifest = {
        "version": VERSION,
        "sose": about["sose"],
        "root_seed": about["root_seed"],
        "cut": about["cut"]["logical_time"],
        "config_sha256": _sha256(CONFIG.read_bytes()),
        "export_sha256": _sha256(source),  # it has the hash of each file of the export
        "projection_sha256": projection_sha256(),
        "made_with": {"python": platform.python_version(),
                      "duckdb": duckdb.__version__},
        "tables": tables,
    }  # fmt: skip
    text = json.dumps(manifest, indent=2) + "\n"
    (where / MANIFEST).write_text(text, encoding="utf-8")
    return manifest


# --------------------------------------------------------------------------
# From the files to a database
# --------------------------------------------------------------------------


def manifest(where: Path = DATA) -> dict[str, Any]:
    return json.loads((where / MANIFEST).read_text(encoding="utf-8"))


def load(where: Path = DATA) -> duckdb.DuckDBPyConnection:
    """A new in-memory database with the data, after checking every file."""
    tables = manifest(where)["tables"]
    files = {f.stem for f in where.glob("*.csv")}
    if not files == set(tables) == set(model.TABLES):
        wrong = sorted((files ^ set(tables)) | (set(tables) ^ set(model.TABLES)))
        raise DatasetError(f"the files, the manifest and the model differ: {wrong}")
    for table, about in tables.items():
        if _sha256((where / f"{table}.csv").read_bytes()) != about["sha256"]:
            raise DatasetError(f"{table}.csv is not the file of the manifest")
    con = duckdb.connect()
    for statement in model.ddl():
        con.execute(statement)
    for table in model.TABLES:
        con.execute(f"COPY {table} FROM '{where / table}.csv' ({_CSV}, "
                    "ALLOW_QUOTED_NULLS false)")  # fmt: skip
    return con


if __name__ == "__main__":
    print(json.dumps(freeze(Path(sys.argv[1])), indent=2))
