"""What the ``WriteIdSink`` implementations of D46 share: errors and names."""

from __future__ import annotations

import re

from sqldim.exceptions import SqldimError

_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_WRITE_ID = re.compile(r"^[A-Za-z0-9_-]+$")


class WriteIdSinkError(SqldimError):
    """An operation of a ``WriteIdSink`` that did not run."""


class SinkNotAttached(WriteIdSinkError):
    """The connection handed to ``write`` has not been attached."""


class WriteAlreadyCommitted(WriteIdSinkError):
    """A commit with this ``write_id`` exists; the write is not repeated."""


class CommitRecordMismatch(WriteIdSinkError):
    """The ``write_id`` is recorded for another relation."""


def _ident(name: object, what: str) -> str:
    if not isinstance(name, str) or not _IDENT.match(name):
        raise WriteIdSinkError(f"{what} must be a plain identifier, got {name!r}")
    return f'"{name}"'


def _write_id(value: object) -> str:
    if not isinstance(value, str) or not _WRITE_ID.match(value):
        raise WriteIdSinkError(f"write_id must be a hash token, got {value!r}")
    return value


def _literal(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"
