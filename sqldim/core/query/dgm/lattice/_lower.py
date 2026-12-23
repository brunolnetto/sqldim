"""From a skeleton to the plan IR over the declared mapping ``M`` (§2.6, §8.11).

:func:`lower_skeleton` is ``(q, π) → plan``: *sk* is a point of the lattice
and *bindings* give a value to each of its parameter slots.  Relations, keys
and columns come from the ``NodeTable`` and edge mappings of the model, never
from names.

* A PathJoin puts one tuple in C per path instance (§3.3), so a start with no
  instance has no tuple.  The IR joins are LEFT JOINs; the end of each path is
  therefore required to exist by its entity key.
* An aggregate counts ENTITIES (§4.2), each identified by its entity key.

What has no faithful form here is refused with :class:`UnsupportedConstruct`:
a versioned node type (the skeleton does not say AS_WAS or AS_IS, §2.5), an
edge with a validity window, a ``Derived`` edge, ``PROD``, a constellation
(§5.2.2), Band 3, a filter that is not a conjunction, and an atom other than
a comparison with a slot.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field

from sqldim.core.query.dgm._entities import entity_aggregate
from sqldim.core.query.dgm.lattice._bdd import BDD
from sqldim.core.query.dgm.lattice._context import JoinCtx, Term, anchor_alias
from sqldim.core.query.dgm.lattice._skeleton import Filter, Skeleton
from sqldim.core.query.dgm.lattice._space import Hop
from sqldim.core.query.dgm.model import (
    DGMModel,
    ForeignKey,
    Holder,
    NodeTable,
    Reference,
    RelationTable,
)
from sqldim.core.query.dgm.planner._ir import (
    BandQuery,
    Compare,
    Conj,
    Fragment,
    Join,
    Literal,
    Neg,
    PlanIR,
    Pred,
    ReadRole,
    Scan,
    UnsupportedConstruct,
    check_fragment,
    check_identifier,
    check_relation_name,
)

__all__ = ["aggregate_names", "conjuncts", "lower_skeleton"]

_SQL_OPS = {"=": "=", "≠": "!=", "<": "<", "≤": "<=", ">": ">", "≥": ">="}

Value = bool | int | float | str


def conjuncts(flt: Filter) -> list[tuple[Term, bool]]:
    """The literals ``(atom, positive)`` of a filter that is a conjunction."""
    atoms, f = flt
    out: list[tuple[Term, bool]] = []
    node: BDD = f
    while not isinstance(node, bool):
        var, low, high = node
        if low is not False and high is not False:
            raise UnsupportedConstruct(
                "a filter that is not a conjunction has no lowering: under NULL, "
                "equal Boolean functions need not select the same rows"
            )
        positive = low is False
        out.append((atoms[var], positive))
        node = high if positive else low
    if node is False:
        raise UnsupportedConstruct("the filter FALSE selects nothing")
    return out


def aggregate_names(ctx: JoinCtx, aggs: Sequence[Term]) -> list[str]:
    """Output columns of *aggs*; the alias tells equal names apart."""
    names = []
    for _, fn, arg in aggs:
        what = arg[2] if arg[0] == "prop" else ctx.alias_type[arg[1]]
        names.append(f"{fn}_{what}".lower())
    return [
        check_identifier(
            n if names.count(n) == 1 else f"{n}_{term[2][1]}", "output name"
        )
        for n, term in zip(names, aggs)
    ]


def _table(model: DGMModel, type_: str) -> NodeTable:
    node = model.node(type_)
    if node is None or node.mapping is None:
        raise UnsupportedConstruct(f"{type_} has no NodeTable (§2.6)")
    if node.mapping.version_key is not None or model.versioned(type_):
        raise UnsupportedConstruct(
            f"{type_} is versioned; a question of the lattice does not say which "
            "version it reads (AS_WAS or AS_IS, §2.5)"
        )
    return node.mapping


@dataclass
class _Lowering:
    ctx: JoinCtx
    model: DGMModel
    joins: list[Join] = field(default_factory=list)

    def __post_init__(self) -> None:
        self.tables = {a: _table(self.model, t) for a, t in self.ctx.aliases}
        self.scope = frozenset(self.tables)

    # -- names ----------------------------------------------------------------

    def _columns(self, alias: str, columns: Sequence[str]) -> list[str]:
        return [f"{alias}.{check_identifier(c, 'column')}" for c in columns]

    def key(self, alias: str) -> list[str]:
        return self._columns(alias, self.tables[alias].entity_key)

    def ref(self, term: Term) -> str:
        """``alias.column`` of a PropRef."""
        _, alias, prop = term
        column = self.tables[alias].props.get(prop)
        if column is None:
            raise UnsupportedConstruct(f"{alias}.{prop} is mapped to no column")
        return self._columns(alias, (column,))[0]

    # -- Band 1 ---------------------------------------------------------------

    def _join(
        self, relation: str, alias: str, bridge: str, pairs: list[tuple[str, str]]
    ) -> None:
        on = " AND ".join(f"{a} = {b}" for a, b in pairs)
        scan = Scan(check_relation_name(relation), alias, ReadRole.PATH_JOIN)
        self.joins.append(Join(scan, check_fragment(on, self.scope | {bridge})))

    def hop(self, hop: Hop, start: str, end: str, bridge: str) -> None:
        source, label, target, direction = hop
        edge = self.model.edge(source, target, label)
        mapping = None if edge is None else edge.mapping
        src, dst = (start, end) if direction == "+" else (end, start)
        relation = self.tables[end].relation
        if isinstance(mapping, ForeignKey):
            self._entity_reference(mapping.references, label)
            holder, held = (src, dst) if mapping.holder is Holder.SOURCE else (dst, src)
            columns = self._columns(holder, mapping.columns)
            self._join(relation, end, bridge, _pairs(columns, self.key(held), label))
            return
        if not isinstance(mapping, RelationTable):
            raise UnsupportedConstruct(
                f"edge {label!r} is not a ForeignKey or RelationTable; it has no lowering"
            )
        if mapping.valid_from is not None or mapping.valid_to is not None:
            raise UnsupportedConstruct(
                f"edge {label!r} has a validity window, which needs a reference "
                "instant (§5.1)"
            )
        self._entity_reference(mapping.references, label)
        sides = {
            src: self._columns(bridge, mapping.source),
            dst: self._columns(bridge, mapping.target),
        }
        near = _pairs(sides[start], self.key(start), label)
        self._join(mapping.relation, bridge, bridge, near)
        far = _pairs(sides[end], self.key(end), label)
        self._join(relation, end, bridge, far)

    @staticmethod
    def _entity_reference(references: Reference, label: str) -> None:
        if references is not Reference.ENTITY_KEY:
            raise UnsupportedConstruct(
                f"edge {label!r} references a version key (§2.5)"
            )

    def paths(self) -> list[Pred]:
        """Join every path; one existence condition per path end."""
        ends: list[Pred] = []
        for t, (start, hops) in enumerate(self.ctx.join):
            end = start
            for j, hop in enumerate(hops):
                last = j == len(hops) - 1
                here, end = end, anchor_alias(t + 1) if last else f"p{t + 2}_{j + 1}"
                self.hop(hop, here, end, f"b{t + 2}_{j + 1}")
            present = check_fragment(self.key(end)[0], self.scope)
            ends.append(Compare(present, "IS NOT", Literal(None)))
        return ends

    def filter(
        self,
        flt: Filter,
        bindings: Mapping[Term, Value],
        sql: Callable[[Term], Fragment],
    ) -> list[Pred]:
        out: list[Pred] = []
        for atom, positive in conjuncts(flt):
            if atom[0] != "cmp" or atom[3][0] != "param":
                raise UnsupportedConstruct(f"atom {atom!r} has no lowering")
            if atom not in bindings:
                raise UnsupportedConstruct(f"the slot of {atom!r} has no value")
            pred = Compare(sql(atom[1]), _SQL_OPS[atom[2]], Literal(bindings[atom]))
            out.append(pred if positive else Neg(pred))
        return out

    # -- Band 2 ---------------------------------------------------------------

    def aggregate(self, term: Term) -> Fragment:
        _, fn, arg = term
        if fn == "PROD":
            raise UnsupportedConstruct("PROD has no ENTITIES rendering (§4.2)")
        alias = arg[1]
        key = self.key(alias)
        what = key[0] if arg[0] == "node" else self.ref(arg)
        identity = key[0] if len(key) == 1 else f"row({', '.join(key)})"
        return check_fragment(
            entity_aggregate(f"{fn}({what})", {alias: identity}), self.scope
        )


def _pairs(a: Sequence[str], b: Sequence[str], label: str) -> list[tuple[str, str]]:
    if len(a) != len(b):
        raise UnsupportedConstruct(
            f"edge {label!r} references {len(b)} key columns with {len(a)}"
        )
    return list(zip(a, b))


def _conj(preds: Sequence[Pred]) -> Pred | None:
    if len(preds) < 2:
        return preds[0] if preds else None
    return Conj(tuple(preds))


def _refuse(ctx: JoinCtx, sk: Skeleton, bindings: Mapping[Term, Value]) -> None:
    if sk.band3 is not None:
        raise UnsupportedConstruct("Band 3 of a skeleton has no lowering")
    if ctx.constellation:
        raise UnsupportedConstruct(
            "a constellation is evaluated by drill-across (§5.2.2), which has no "
            "lowering from a skeleton"
        )
    having = () if sk.band2 is None else sk.band2[2][0]
    unused = [a for a in bindings if a not in (*sk.where[0], *having)]
    if unused:
        raise UnsupportedConstruct(f"values with no slot in the question: {unused}")


def lower_skeleton(
    ctx: JoinCtx, sk: Skeleton, bindings: Mapping[Term, Value]
) -> PlanIR:
    """The plan of *sk*, a member of ``Q_valid`` over the Join of *ctx*.

    *bindings* maps each ``("cmp", ref, op, ("param", type))`` atom of Where
    and Having to the value of its slot; a slot without a value, or a value
    without a slot, is refused.
    """
    _refuse(ctx, sk, bindings)
    low = _Lowering(ctx, ctx.space.schema)
    first = ctx.aliases[0][0]
    anchor = Scan(
        check_relation_name(low.tables[first].relation), first, ReadRole.ANCHOR
    )
    ends = low.paths()
    where = low.filter(
        sk.where, bindings, lambda r: check_fragment(low.ref(r), low.scope)
    )
    band2: dict = {}
    if sk.band2 is not None:
        keys, aggs, flt = sk.band2
        names = aggregate_names(ctx, aggs)
        by_term = dict(zip(aggs, (Fragment(n) for n in names)))
        band2 = {
            "group_by": tuple(check_fragment(low.ref(k), low.scope) for k in keys),
            "aggregates": tuple(zip(names, (low.aggregate(a) for a in aggs))),
            "having": _conj(low.filter(flt, bindings, by_term.__getitem__)),
        }
    return PlanIR(
        root=BandQuery(anchor, tuple(low.joins), _conj([*where, *ends]), **band2)
    )
