"""What a query reads of each relation at its reference instant τ (§2.5, §2.6).

Under ``as_of(τ)`` a hop follows only the edges and nodes valid at τ, and an Anchor,
which has no event time, reads ``version(T, key, τ)``.  Which relations have a
validity window, and in which columns, is declared in ``M``: a relation with no
window is valid at every instant, and without a model nothing is known.

A version read is one row of its entity, and an edge belongs to the entity.  A fact
that stores a version key may store an earlier version, so a hop on that key goes
through the version the fact stores (issues #294 and #300).
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field

from sqldim.core.query.dgm._dim_joins import quote, valid_at, with_condition
from sqldim.core.query.dgm.model import DGMModel, Derived, NodeTable, RelationTable
from sqldim.core.query.dgm.planner._ir import (
    Conj,
    Fragment,
    Pred,
    RawCondition,
    ReadRole,
    Scan,
    UnsupportedConstruct,
    check_fragment,
    check_identifier,
    rename_aliases,
)
from sqldim.core.query.dgm.planner._sql_ast import column, parse, walk

__all__ = ["Hop", "Instant"]

Mapped = NodeTable | RelationTable | Derived


@dataclass(frozen=True)
class _Read:
    """The version of an entity that an alias reads."""

    relation: str
    entity_key: tuple[str, ...]
    version_key: str


@dataclass(frozen=True)
class Hop:
    """How a hop to *alias* is read at τ.

    *valid* is the condition on the rows of *alias*, if it has one.  When the hop
    is over a version key, *stored* is the version that its end stores, to be read
    before it, and *same* relates that version to the near end."""

    alias: str
    on: Fragment
    valid: Fragment | None = None
    stored: Scan | None = None
    same: Fragment | None = None

    def condition(self) -> Fragment:
        """*on* and *valid* as one condition."""
        if self.valid is None:
            return self.on
        scope = frozenset(a for a, _ in _columns(self.on) if a) | {self.alias}
        return check_fragment(with_condition(self.on.sql, self.valid.sql), scope)


def _tables(model: DGMModel, relation: str) -> list[Mapped]:
    out: list[Mapped] = [
        n.mapping
        for n in model.node_types
        if n.mapping is not None and n.mapping.relation == relation
    ]
    for e in model.edge_types:
        m = e.mapping
        if (isinstance(m, RelationTable) and m.relation == relation) or (
            isinstance(m, Derived) and m.view == relation
        ):
            out.append(m)
    return out


def _window(m: Mapped) -> tuple[str | None, str | None]:
    if isinstance(m, NodeTable):
        return m.effective_from, m.effective_to
    return m.valid_from, m.valid_to


def _columns(on: Fragment) -> set[tuple[str | None, str]]:
    return {c for n in walk(parse(on.sql)) if (c := column(n)) is not None}


@dataclass(frozen=True)
class Instant:
    """The relations of *model* at *at*; *reads* are the versions read so far."""

    model: DGMModel
    at: str
    reads: Mapping[str, _Read] = field(default_factory=dict)

    # -- one relation -----------------------------------------------------------

    def _declared(
        self, relation: str
    ) -> tuple[tuple[str | None, str | None], NodeTable | None]:
        """The one window that the mappings of *relation* declare, and its node."""
        tables = _tables(self.model, relation)
        windows = {_window(m) for m in tables} or {(None, None)}
        if len(windows) > 1:
            raise UnsupportedConstruct(
                f"the model declares several validity windows for {relation!r}, so "
                "as_of does not say which of its rows are read"
            )
        node = next((m for m in tables if isinstance(m, NodeTable)), None)
        return windows.pop(), node

    def valid(self, relation: str, alias: str) -> Fragment | None:
        """The rows of *alias* valid at τ; ``None`` when all of them are."""
        window, node = self._declared(relation)
        if window != (None, None):
            sql = valid_at(alias, quote(self.at), *window)
            return check_fragment(sql, frozenset({alias}))
        if node is not None and node.version_key is not None:
            raise UnsupportedConstruct(
                f"{relation!r} holds versions and the model declares no validity "
                "window, so as_of cannot choose the one to read (§2.6)"
            )
        return None

    def reading(self, relation: str, alias: str) -> "Instant":
        """This instant, once *alias* reads one version of each entity."""
        _, node = self._declared(relation)
        reads = {a: r for a, r in self.reads.items() if a != alias}
        if node is not None and node.version_key is not None:
            reads[alias] = _Read(relation, node.entity_key, node.version_key)
        return Instant(self.model, self.at, reads)

    def anchor(self, relation: str, alias: str, where: Pred | None) -> Pred | None:
        """*where* over the version that the anchor reads."""
        valid = self.valid(relation, alias)
        if valid is None:
            return where
        rest = where.preds if isinstance(where, Conj) else (where,) if where else ()
        return Conj((RawCondition(valid), *rest))

    # -- one hop -----------------------------------------------------------------

    def hop(self, relation: str, alias: str, on: Fragment) -> "tuple[Hop, Instant]":
        """The hop to *alias* at τ, and what is read after it."""
        refs = _columns(on)
        _, node = self._declared(relation)
        if node is not None and (alias, node.version_key) in refs:
            # the near end stores the version: it is read as it is (§2.5, AS_WAS)
            return Hop(alias, on), Instant(self.model, self.at, self._without(alias))
        stored, same, on = self._through_stored(alias, on, refs)
        hop = Hop(alias, on, self.valid(relation, alias), stored, same)
        return hop, self.reading(relation, alias)

    def _without(self, alias: str) -> dict[str, _Read]:
        return {a: r for a, r in self.reads.items() if a != alias}

    def _through_stored(
        self, far: str, on: Fragment, refs: set[tuple[str | None, str]]
    ) -> tuple[Scan | None, Fragment | None, Fragment]:
        near = [a for a, r in self._without(far).items() if (a, r.version_key) in refs]
        if not near:
            return None, None, on
        read = self.reads[near[0]]
        used = {name for a, name in refs if a == near[0]}
        if len(near) > 1 or used != {read.version_key}:
            raise UnsupportedConstruct(
                f"the hop to {far!r} reads a version key and other columns of "
                f"{', '.join(near)}: under as_of they may belong to two versions"
            )
        stored = check_identifier(f"{far}__stored", "alias")
        same = " AND ".join(f"{stored}.{k} = {near[0]}.{k}" for k in read.entity_key)
        return (
            Scan(read.relation, stored, ReadRole.VERSIONED_JOIN),
            check_fragment(same, frozenset({stored, near[0]})),
            rename_aliases(on, {near[0]: stored}),
        )
