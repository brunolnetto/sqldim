"""The Join context of a query, typed by the declared model (§2.1, §2.6, §5.2.2).

:class:`TypedContext` binds every alias of a :class:`DGMQuery` to a type of
the model through ``M``, checks that each hop is over a declared edge type,
and derives the **fact branches** of the context:

* a relation that ``M`` does not map, or maps to several node types, has no
  known type: :class:`UnsupportedConstruct`;
* a hop that is over no declared edge type: :class:`InvalidQuery`;
* two facts joined through a dimension that is not ``Conformed`` for both:
  :class:`InvalidQuery`.

The label and the direction of a hop are compared with ``E_S``.  Its ``ON``
text is the caller's: it is only required to relate the two aliases.  A
bridge table joined under an alias of its own is typed by the edge types it
stores, and a hop into or out of it by their endpoints.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Sequence
from itertools import combinations
from typing import TYPE_CHECKING, Any, TypeVar

from sqldim.core.query.dgm.annotations import Conformed, SchemaAnnotation
from sqldim.core.query.dgm.model import (
    AnnotationNotDeclared,
    DGMModel,
    Derived,
    EdgeKind,
    EdgeType,
    ForeignKey,
    NodeKind,
    NodeType,
    RelationTable,
)
from sqldim.core.query.dgm.planner._ir import InvalidQuery, UnsupportedConstruct
from sqldim.core.query.dgm.planner._sql_ast import column, parse, walk

if TYPE_CHECKING:
    from sqldim.core.query.dgm._dim_joins import DimJoin
    from sqldim.core.query.dgm.core import DGMQuery
    from sqldim.core.query.dgm.preds import Repeat, _HopBase

__all__ = ["TypedContext", "declared"]

Edges = tuple[EdgeType, ...]
Type = NodeType | Edges
"""A node type, or the edge types a bridge table stores."""

_A = TypeVar("_A", bound=SchemaAnnotation)
_KIND = {
    "verb": EdgeKind.VERB,
    "verb_inverse": EdgeKind.VERB,
    "bridge": EdgeKind.BRIDGE,
}


def declared(model: DGMModel, kind: type[_A]) -> tuple[_A, ...]:
    """The annotations of *kind*; a kind Σ is not complete for is refused (§2.6)."""
    try:
        return model.annotations(kind)
    except AnnotationNotDeclared:
        raise UnsupportedConstruct(
            f"the model does not declare {kind.__name__}, which decides whether "
            "the query is valid (§2.6)"
        ) from None


def _stores(edge: EdgeType, relation: str) -> bool:
    m = edge.mapping
    if isinstance(m, RelationTable):
        return m.relation == relation
    return isinstance(m, Derived) and m.view == relation


def _name(t: Type) -> str:
    return t.name if isinstance(t, NodeType) else "/".join(e.label for e in t)


def _named(edge: EdgeType, kind: str | None, label: str) -> bool:
    """*edge* has the label and the kind of the hop, where the hop has one."""
    right_kind = kind is None or edge.kind is _KIND.get(kind)
    return right_kind and label in ("", edge.label)


def _undeclared(
    near: str, far: str, kind: str | None, label: str, between: Sequence[EdgeType]
) -> str:
    what = f"a {kind or 'path'} hop {label!r}" if label else f"a {kind or 'path'} hop"
    text = f"{what} from {near} to {far} is over no declared edge type"
    if not between:
        return text
    other = "VerbHopInverse" if kind == "verb" else "VerbHop"
    return f"{text}; {between[0].term} is traversed this way with {other}"


class TypedContext:
    """The aliases of *q*, their types, and how the joins connect them."""

    def __init__(self, q: "DGMQuery", model: DGMModel) -> None:
        self.model = model
        self.types: dict[str, Type] = {}
        self._links: list[tuple[str, str, Edges]] = []
        self._bind(q._anchor_alias or q._anchor_table or "", q._anchor_table or "")
        self.anchor = next(iter(self.types))
        for j in q._joins:
            self._path_join(q, j)
        for d in q._scd2_joins:
            self._dim_join(d)
        self._check_paths(q._where_pred, self.types)
        self.neighbours = self._contract()

    # -- types -----------------------------------------------------------------

    def _bind(self, alias: str, relation: str) -> Type:
        self.types[alias] = self._type(relation)
        return self.types[alias]

    def _type(self, relation: str) -> Type:
        nodes = [
            n for n in self.model.node_types
            if n.mapping is not None and n.mapping.relation == relation
        ]  # fmt: skip
        if len(nodes) == 1:
            return nodes[0]
        if nodes:
            raise UnsupportedConstruct(
                f"relation {relation!r} is the NodeTable of several node types: "
                f"{', '.join(n.name for n in nodes)}"
            )
        edges = tuple(e for e in self.model.edge_types if _stores(e, relation))
        if not edges:
            raise UnsupportedConstruct(
                f"the model maps no node type and no edge type to relation "
                f"{relation!r} (§2.6)"
            )
        return edges

    # -- hops ------------------------------------------------------------------

    def _path_join(self, q: "DGMQuery", join: Any) -> None:
        from sqldim.core.query.dgm.preds import Repeat

        if isinstance(join, Repeat):
            body = dict(self.types)  # its inner aliases are local to it
            end = self._repeat(join, body)
            self.types[end] = body[end]
            self._links.append((join.from_alias, end, ()))
            return
        table, alias, on = join
        start, kind, label = q._hops[alias]
        self._relates(on, start, alias, label)
        near, far = self._start(start, label, self.types), self._bind(alias, table)
        self._links.append((start, alias, self._edges(near, far, kind, label)))

    def _dim_join(self, d: "DimJoin") -> None:
        fact, dim = self.types[self.anchor], self._bind(d.alias, d.table)
        edges = self._edges(fact, dim, "verb_inverse", "")
        by_fk = tuple(
            e for e in edges
            if isinstance(e.mapping, ForeignKey) and e.mapping.columns == (d.fact_fk,)
        )  # fmt: skip
        self._links.append((self.anchor, d.alias, by_fk or edges))

    def _start(self, alias: str, label: str, types: dict[str, Type]) -> Type:
        if alias not in types:
            raise UnsupportedConstruct(
                f"hop {label!r} starts from {alias!r}, which is not in the context"
            )
        return types[alias]

    @staticmethod
    def _relates(on: str, start: str, end: str, label: str) -> None:
        refs = [c for n in walk(parse(on)) if (c := column(n)) is not None]
        names = {alias for alias, _ in refs}
        if None not in names and not {start, end} <= names:
            raise UnsupportedConstruct(
                f"the ON clause of hop {label!r} does not relate {start!r} to "
                f"{end!r}: {on!r}"
            )

    def _edges(self, near: Type, far: Type, kind: str | None, label: str) -> Edges:
        """The declared edge types the hop from *near* to *far* may be over."""
        if isinstance(near, NodeType) and isinstance(far, NodeType):
            return self._declared(near.name, far.name, kind, label)
        stored = far if isinstance(near, NodeType) else near
        node = near if isinstance(near, NodeType) else far
        if isinstance(node, NodeType) and not isinstance(stored, NodeType):
            edges = tuple(e for e in stored if node.name in (e.source, e.target))
            if edges:
                return edges
        raise InvalidQuery(
            "§2.1",
            f"no declared edge type joins {_name(near)} and {_name(far)}",
        )

    def _declared(self, near: str, far: str, kind: str | None, label: str) -> Edges:
        between = [
            e for e in self.model.edge_types
            if {e.source, e.target} == {near, far} and _named(e, kind, label)
        ]  # fmt: skip
        ends = {"verb": (near, far), "verb_inverse": (far, near)}.get(kind or "")
        edges = tuple(
            e for e in between if ends is None or (e.source, e.target) == ends
        )
        if edges:
            return edges
        raise InvalidQuery("§2.1", _undeclared(near, far, kind, label, between))

    def _repeat(self, r: "Repeat", types: dict[str, Type]) -> str:
        """Check the body of a Repeat; its aliases join *types*."""
        from sqldim.core.query.dgm.preds import _flatten_path

        return self._path(_flatten_path(r.path), types)

    def _path(self, hops: Sequence[Any], types: dict[str, Type]) -> str:
        """Check consecutive hops, binding their aliases; the last alias."""
        from sqldim.core.query.dgm.preds import Repeat

        end = ""
        for h in hops:
            end = self._repeat(h, types) if isinstance(h, Repeat) else self._hop(
                h, types
            )  # fmt: skip
        return end

    def _hop(self, h: "_HopBase", types: dict[str, Type]) -> str:
        near = self._start(h.from_alias, h.label, types)
        far = types[h.to_alias] = self._type(h.table or "")
        self._edges(near, far, getattr(h, "kind", None), h.label)
        return h.to_alias

    def _check_paths(self, pred: Any, types: dict[str, Type]) -> None:
        """Every PathPred of *pred*, with the aliases it binds in scope."""
        from sqldim.core.query.dgm.preds import AND, NOT, OR, PathPred, _flatten_path

        if isinstance(pred, (AND, OR)):
            for p in pred.preds:
                self._check_paths(p, types)
        elif isinstance(pred, NOT):
            self._check_paths(pred.pred, types)
        elif isinstance(pred, PathPred):
            inner = dict(types)
            self._path(_flatten_path(pred.path), inner)
            self._check_paths(pred.sub_filter, inner)
            self._check_paths(getattr(pred.temporal_mode, "pred", None), inner)

    # -- the join tree -----------------------------------------------------------

    def _contract(self) -> dict[str, dict[str, Edges]]:
        """Per node alias, its neighbours: a bridge table's alias is replaced
        by the edge it stores."""
        tables = {a: t for a, t in self.types.items() if not isinstance(t, NodeType)}
        out: dict[str, dict[str, Edges]] = {
            a: {} for a in self.types if a not in tables
        }
        links = [(a, b, e) for a, b, e in self._links if not {a, b} & set(tables)]
        for t, stored in tables.items():
            links += self._through(t, stored)  # type: ignore[arg-type]
        for a, b, e in links:
            out[a][b] = out[b][a] = e
        return out

    def _through(self, table: str, stored: Edges) -> Iterator[tuple[str, str, Edges]]:
        """The links between the aliases joined to a bridge table's alias."""
        ends = [b if a == table else a for a, b, _ in self._links if table in (a, b)]
        for a, b in combinations(ends, 2):
            names = {_name(self.types[a]), _name(self.types[b])}
            yield a, b, tuple(e for e in stored if {e.source, e.target} == names)

    def node(self, alias: str) -> NodeType | None:
        t = self.types.get(alias)
        return t if isinstance(t, NodeType) else None

    def of_kind(self, kind: NodeKind) -> list[str]:
        nodes = ((a, self.node(a)) for a in self.types)
        return [a for a, n in nodes if n is not None and n.kind is kind]

    def fact_types(self, aliases: Iterable[str]) -> set[str]:
        nodes = [self.node(a) for a in aliases]
        return {n.name for n in nodes if n is not None and n.kind is NodeKind.FACT}

    def path(self, start: str, end: str) -> list[str]:
        """The aliases between two node aliases of the join tree, both included."""
        stack = [[start]]
        while stack:
            trail = stack.pop()
            if trail[-1] == end:
                return trail
            stack += [[*trail, n] for n in self.neighbours[trail[-1]] if n not in trail]
        raise UnsupportedConstruct(f"{start!r} and {end!r} are not joined")

    # -- fact branches (§5.2.2) ----------------------------------------------------

    def conformed(self, alias: str, facts: Iterable[str]) -> bool:
        """Conformed(d, Fs) ∈ Σ for the type *d* of *alias* and every fact type."""
        node = self.node(alias)
        needed = set(facts)
        return node is not None and any(
            a.dim == node.name and needed <= a.fact_types
            for a in declared(self.model, Conformed)
        )

    def _crossings(self, trail: Sequence[str]) -> Iterator[str]:
        """The dimensions of *trail* passed by a constellation hop: a verb edge
        in from one fact and a verb edge out to another."""
        facts = set(self.of_kind(NodeKind.FACT))
        for before, at, after in zip(trail, trail[1:], trail[2:]):
            verbs = all(
                any(e.kind is EdgeKind.VERB for e in self.neighbours[at][n])
                for n in (before, after)
            )
            if at not in facts and {before, after} <= facts and verbs:
                yield at

    def branches(self) -> tuple[list[frozenset[str]], frozenset[str]]:
        """The fact branches of the context, and the dimensions they share.

        Each branch holds its facts and the dimensions reached only through
        them.  A crossing over a dimension that is not conformed is rejected.
        """
        facts = self.of_kind(NodeKind.FACT)
        cut: set[str] = set()
        apart: set[frozenset[str]] = set()
        for a, b in combinations(facts, 2):
            crossed = list(self._crossings(self.path(a, b)))
            for at in crossed:
                self._require_conformed(at, a, b)
            if crossed:
                apart.add(frozenset((a, b)))
            cut |= set(crossed)
        parts = self._components(cut)
        for a, b in combinations(facts, 2):
            together = any({a, b} <= p for p in parts)
            if together == (frozenset((a, b)) in apart):
                raise UnsupportedConstruct(
                    f"the facts {a!r} and {b!r} are in no definite fact branch: a "
                    "third path relates them (§5.2.2)"
                )
        own = [p for p in parts if p & set(facts)]
        return own, frozenset(self.neighbours).difference(*own)

    def _require_conformed(self, at: str, *facts: str) -> None:
        names = [_name(self.types[f]) for f in facts]
        if not self.conformed(at, names):
            raise InvalidQuery(
                "§3.2",
                f"{' and '.join(names)} are joined through {_name(self.types[at])}, "
                "which is not declared Conformed for them",
            )

    def _components(self, cut: set[str]) -> list[frozenset[str]]:
        left = [a for a in self.neighbours if a not in cut]
        out: list[frozenset[str]] = []
        while left:
            seen, stack = set(), [left[0]]
            while stack:
                a = stack.pop()
                if a not in seen and a not in cut:
                    seen.add(a)
                    stack += self.neighbours[a]
            out.append(frozenset(seen))
            left = [a for a in left if a not in seen]
        return out
