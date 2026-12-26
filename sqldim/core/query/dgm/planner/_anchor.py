"""The version an Anchor reads at the instant of the query (§2.5, issue #294).

An Anchor has no event time, so under ``as_of(τ)`` it reads ``version(T, key, τ)``
in both SCD modes.  Whether a relation holds versions, and in which columns, is
declared in ``M`` (§2.6): without a model the anchor is read as it is.

The version read is one row of the entity, and an edge belongs to the entity.  A
fact that stores a version key may store an earlier version, so a hop on that key
goes through the version the fact stores.
"""

from __future__ import annotations

from dataclasses import dataclass

from sqldim.core.query.dgm._dim_joins import quote, valid_at
from sqldim.core.query.dgm.model import DGMModel, Derived, NodeTable, RelationTable
from sqldim.core.query.dgm.planner._ir import (
    Conj,
    Fragment,
    Pred,
    RawCondition,
    UnsupportedConstruct,
    check_fragment,
    check_identifier,
    rename_aliases,
)
from sqldim.core.query.dgm.planner._sql_ast import column, parse, walk

__all__ = ["AnchorVersion", "anchor_version"]


@dataclass(frozen=True)
class AnchorVersion:
    """The anchor *alias* over *relation*, read at one instant."""

    alias: str
    relation: str
    at: Fragment
    entity_key: tuple[str, ...] = ()
    version_key: str | None = None

    def where(self, pred: Pred | None) -> Pred:
        """*pred* over the version read."""
        rest = pred.preds if isinstance(pred, Conj) else (pred,) if pred else ()
        return Conj((RawCondition(self.at), *rest))

    def through_stored(
        self, on: Fragment, far: str
    ) -> tuple[str, Fragment, Fragment] | None:
        """How a hop to *far* reaches the anchor through the version *far* stores.

        ``None`` when *on* does not read the version key.  Otherwise the alias of
        the stored version, the condition that relates it to the anchor, and *on*
        over it.
        """
        if self.version_key is None:
            return None
        refs = [c for n in walk(parse(on.sql)) if (c := column(n)) is not None]
        used = {name for alias, name in refs if alias == self.alias}
        if self.version_key not in used:
            return None
        if used != {self.version_key}:
            raise UnsupportedConstruct(
                f"the hop to {far!r} reads the version key of the anchor and "
                f"{sorted(used - {self.version_key})}: under as_of they may belong "
                "to two versions"
            )
        stored = check_identifier(f"{far}__stored", "alias")
        same = " AND ".join(f"{stored}.{k} = {self.alias}.{k}" for k in self.entity_key)
        scope = frozenset({stored, self.alias})
        renamed = rename_aliases(on, {self.alias: stored})
        return stored, check_fragment(same, scope), renamed


def _tables(
    model: DGMModel, relation: str
) -> list[NodeTable | RelationTable | Derived]:
    out: list[NodeTable | RelationTable | Derived] = [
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


def _window(m: NodeTable | RelationTable | Derived) -> tuple[str | None, str | None]:
    if isinstance(m, NodeTable):
        return m.effective_from, m.effective_to
    return m.valid_from, m.valid_to


def _declared_window(relation: str, tables: list) -> tuple[str | None, str | None]:
    """The one window that the mappings of *relation* declare, or none."""
    windows = {_window(m) for m in tables} or {(None, None)}
    if len(windows) > 1:
        raise UnsupportedConstruct(
            f"the model declares several validity windows for {relation!r}, so "
            "as_of does not say which rows the anchor reads"
        )
    return windows.pop()


def anchor_version(
    model: DGMModel | None, relation: str, alias: str, as_of: str | None
) -> AnchorVersion | None:
    """The version the anchor reads, ``None`` when it has only one to read."""
    if model is None or as_of is None:
        return None
    tables = _tables(model, relation)
    window = _declared_window(relation, tables)
    node = next((m for m in tables if isinstance(m, NodeTable)), None)
    key, version_key = (node.entity_key, node.version_key) if node else ((), None)
    if window == (None, None):
        if version_key is None:
            return None
        raise UnsupportedConstruct(
            f"{relation!r} holds versions and the model declares no validity "
            "window, so as_of cannot choose the one the anchor reads (§2.6)"
        )
    at = check_fragment(valid_at(alias, quote(as_of), *window), frozenset({alias}))
    return AnchorVersion(alias, relation, at, key, version_key)
