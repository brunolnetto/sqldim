"""
sqldim/sinks/file/iceberg_write_id.py

:class:`IcebergWriteIdSink` is the ``WriteIdSink`` of D46 for PipelineArtifact
materialisation into an Iceberg table: the plan of Rule 10 (§6.2), run by DuckDB
on an attached REST catalog.  It needs no ``pyiceberg``.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import TYPE_CHECKING

import duckdb

from sqldim.sinks._write_id import (
    SinkNotAttached,
    WriteAlreadyCommitted,
    WriteIdSinkError,
    _ident,
    _literal,
    _write_id,
)

if TYPE_CHECKING:
    from sqldim.core.query.dgm.planner import IcebergCatalog
    from sqldim.core.query.dgm.runtime import SinkWrite

__all__ = ["IcebergWriteIdSink", "NotMergeOnRead"]

_MODES = ("write.delete.mode", "write.merge.mode", "write.update.mode")
_RECORD = "sqldim.write_id."


class NotMergeOnRead(WriteIdSinkError):
    """A MERGE into a table that is not declared merge-on-read (§6.2)."""


class IcebergWriteIdSink:
    """A :class:`~sqldim.core.query.dgm.runtime.WriteIdSink` for Iceberg (D46).

    Each ``write`` is one DuckDB transaction on the attached catalog, which
    reaches the catalog as one commit of the table: a MERGE deletes the window's
    rows, the window query's rows are inserted, and the table property
    ``sqldim.write_id.<write_id>`` is set to their number.  They commit together
    or not at all.

    The catalog refuses the commit when another writer changed the table since
    this transaction read it, so one ``write_id`` is never written twice, not
    even by two processes at once.  That refusal is a failed run, and the runtime
    plans a retry from the recorded state.

    A commit adds one small property to the table and none is removed.  The
    property of a run may be removed once its ``succeeded`` transition is stored.

    Setup is explicit: :meth:`attach` the runtime's DuckDB connection, and create
    the table, for a MERGE with the three ``write.*.mode`` properties set to
    ``merge-on-read``.  The sink creates, guesses and changes neither.

    Parameters
    ----------
    uri       : The endpoint of the REST catalog.
    warehouse : The warehouse that the catalog is asked for, if it has several.
    alias     : The name it is attached under: a target is
                ``<alias>.<schema>.<table>`` (§6.2).
    secret    : The DuckDB secret with the credentials; ``None`` for a catalog
                without authorisation.
    connect   : Opens the connection that :meth:`committed` reads with.  A host
                whose secret is not persistent creates it there.
    """

    def __init__(
        self,
        uri: str,
        *,
        warehouse: str = "",
        alias: str = "sqldim_ice_wid",
        secret: str | None = None,
        connect: Callable[[], duckdb.DuckDBPyConnection] = duckdb.connect,
    ) -> None:
        if not isinstance(uri, str) or not uri:
            raise WriteIdSinkError("IcebergWriteIdSink needs the URI of a REST catalog")
        _ident(alias, "alias")
        auth = (
            "AUTHORIZATION_TYPE 'none'"
            if secret is None
            else f"SECRET {_ident(secret, 'secret')}"
        )
        self._alias = alias
        self._connect = connect
        self._attach_sql = (
            f"ATTACH {_literal(warehouse)} AS {alias} "
            f"(TYPE iceberg, ENDPOINT {_literal(uri)}, {auth})"
        )

    # -- setup ---------------------------------------------------------------

    def _attached(self, con: duckdb.DuckDBPyConnection) -> bool:
        row = con.execute(
            "SELECT count(*) FROM duckdb_databases() WHERE database_name = ?",
            [self._alias],
        ).fetchone()
        return bool(row and row[0])

    def attach(self, con: duckdb.DuckDBPyConnection) -> None:
        """Attach the REST catalog to *con* under this sink's alias."""
        con.execute("INSTALL httpfs; LOAD httpfs; INSTALL iceberg; LOAD iceberg;")
        if not self._attached(con):
            con.execute(self._attach_sql)

    def _require_attached(self, con: duckdb.DuckDBPyConnection) -> None:
        if not self._attached(con):
            raise SinkNotAttached(
                f"the connection has no database {self._alias!r}; call attach() first"
            )

    def _target(self, relation: object) -> str:
        parts = relation.split(".") if isinstance(relation, str) else []
        if len(parts) != 3 or parts[0] != self._alias:
            raise WriteIdSinkError(
                f"an Iceberg target is {self._alias}.<schema>.<table>, got {relation!r}"
            )
        return ".".join(_ident(p, "relation") for p in parts)

    # -- what the planner needs ----------------------------------------------

    def iceberg_catalog(
        self, con: duckdb.DuckDBPyConnection, relation: str
    ) -> IcebergCatalog:
        """The catalog as Rule 10 needs it, read from the engine and the table.

        A MERGE into a table that is not merge-on-read is then refused when it is
        planned (§6.2), before a run is dispatched.
        """
        from sqldim.core.query.dgm.planner import IcebergCatalog

        self._require_attached(con)
        properties = self._properties(con, self._target(relation))
        version = (con.execute("SELECT version()").fetchone() or ("",))[0]
        return IcebergCatalog(
            self._alias, version.lstrip("v"), merge_on_read=not _other_mode(properties)
        )

    @staticmethod
    def _properties(con: duckdb.DuckDBPyConnection, target: str) -> dict[str, str]:
        rows = con.execute(
            f"SELECT key, value FROM iceberg_table_properties({target})"
        ).fetchall()
        return {str(k): str(v) for k, v in rows}

    # -- WriteIdSink ---------------------------------------------------------

    def write(self, con: duckdb.DuckDBPyConnection, request: SinkWrite) -> int:
        """Commit the window's rows and the ``write_id`` record together."""
        self._require_attached(con)
        record = _RECORD + _write_id(request.write_id)
        target = self._target(request.relation)
        merge = request.operation.value == "MERGE"
        window_col = _ident(request.window_column, "window_column") if merge else ""
        con.begin()
        try:
            properties = self._properties(con, target)
            if record in properties:
                raise WriteAlreadyCommitted(
                    f"write {request.write_id} is already committed; it is not repeated"
                )
            if merge:
                _require_merge_on_read(request.relation, properties)
                con.execute(
                    f"DELETE FROM {target} "
                    f"WHERE {window_col} >= ? AND {window_col} < ?",
                    [request.window_start, request.window_end],
                )
            row = con.execute(
                f"INSERT INTO {target} BY NAME SELECT * FROM ({request.query_sql}) AS w"
            ).fetchone()
            rows = int(row[0]) if row else 0
            con.execute(
                f"CALL set_iceberg_table_properties({target}, "
                f"{{{_literal(record)}: '{rows}'}})"
            ).fetchall()
            con.commit()
        except BaseException:
            _rollback(con)
            raise
        return rows

    def committed(self, relation: str, write_id: str) -> bool:
        """Whether a commit of *write_id* exists, read from the table's properties.

        A connection of its own reads them, so recovery works from any process.
        A catalog or a table that cannot be read is an error, never a ``False``.
        """
        record = _RECORD + _write_id(write_id)
        target = self._target(relation)
        probe = self._connect()
        try:
            self.attach(probe)
            return record in self._properties(probe, target)
        except duckdb.Error as exc:
            raise WriteIdSinkError(
                f"the properties of {relation!r} could not be read: {exc}"
            ) from exc
        finally:
            probe.close()


def _other_mode(properties: dict[str, str]) -> list[str]:
    """The write modes that are not merge-on-read, an absent one included.

    Iceberg's default is copy-on-write; DuckDB 2.0.1 takes an absent mode for
    merge-on-read, which other writers of the table would not.
    """
    return [m for m in _MODES if properties.get(m) != "merge-on-read"]


def _require_merge_on_read(relation: str, properties: dict[str, str]) -> None:
    other = _other_mode(properties)
    if other:
        found = ", ".join(f"{m} = {properties.get(m, 'not set')}" for m in other)
        raise NotMergeOnRead(
            f"a MERGE into {relation!r} needs a merge-on-read table (§6.2 Iceberg "
            f"writes); found {found}"
        )


def _rollback(con: duckdb.DuckDBPyConnection) -> None:
    """Undo the open transaction; a refused COMMIT has already closed it."""
    try:
        con.rollback()
    except duckdb.TransactionException:
        pass
