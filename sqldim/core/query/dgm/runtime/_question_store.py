"""A durable :class:`QuestionStore`, so a turn can resume in another process.

A checkpoint names a question by its ``question_key`` only (§11.10).  With the
in-memory store, the question behind the key is gone after a restart and the
resumed turn ends with ``UNKNOWN``.
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Mapping
from contextlib import closing
from pathlib import Path

from sqldim.core.query.dgm.runtime._errors import NotConfigured

__all__ = ["SqliteQuestionStore"]


class SqliteQuestionStore:
    """Questions in one SQLite file; a stored question is never overwritten.

    Each call opens its own connection, so one store may be used from several
    threads, and several processes may share the file.
    """

    def __init__(self, path: str | Path) -> None:
        if str(path) in ("", ":memory:"):
            raise NotConfigured("SqliteQuestionStore needs a file")
        self._path = Path(path)
        with closing(self._connect()) as con, con:
            con.execute(
                "CREATE TABLE IF NOT EXISTS questions "
                "(question_key TEXT PRIMARY KEY, spec TEXT NOT NULL)"
            )

    def _connect(self) -> sqlite3.Connection:
        return sqlite3.connect(self._path)

    def get(self, key: str) -> Mapping[str, object] | None:
        with closing(self._connect()) as con:
            row = con.execute(
                "SELECT spec FROM questions WHERE question_key = ?", (key,)
            ).fetchone()
        return None if row is None else json.loads(row[0])

    def put(self, key: str, spec: Mapping[str, object]) -> None:
        with closing(self._connect()) as con, con:
            con.execute(
                "INSERT OR IGNORE INTO questions VALUES (?, ?)",
                (key, json.dumps(dict(spec))),
            )
