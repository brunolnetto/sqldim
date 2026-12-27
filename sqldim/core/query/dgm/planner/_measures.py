"""Which aggregates the declared model admits (§2.4 AD1–AD4, §6.2 Rule 1b).

:class:`Measures` reads every aggregate of a query — in Agg, Having, the
windows and Qualify — from its syntax tree:

* ``SUM`` (and ``PRODUCT``) over a measure is decided by its ``Additivity``,
  or by the default of the fact's ``Grain``.  A ``SEMI_ADDITIVE`` measure needs
  every axis confined to one value: by a GroupBy key, by an equality in
  Where or in the aggregate's ``FILTER``, or, for a window, by its
  ``PARTITION BY``;
* ``SUM`` over a dimension attribute or a degenerate attribute is rejected;
* a ``FactlessFact`` admits ``COUNT`` only;
* ``AVG`` over a ``NON_ADDITIVE`` measure is accepted with a warning.

**The period of a fact** (axis ``TIME``) is the column its NodeTable declares
as ``event_time``.  **A summand** is a property, possibly scaled by a constant,
negated, cast, defaulted by ``COALESCE``, chosen by ``CASE``, or a sum of
those.  Σ gives no Additivity to a product or a ratio of properties, so a SUM
over one is refused, as is any aggregate outside §4.2 and any text that
cannot be read: what is not decided is never taken as allowed.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator
from typing import TYPE_CHECKING, Any

from sqldim.core.query.dgm.annotations import (
    TIME,
    Additivity,
    AdditivityKind,
    Degenerate,
    FactlessFact,
    Grain,
    GrainKind,
)
from sqldim.core.query.dgm.model import (
    EdgeKind,
    EdgeType,
    ForeignKey,
    Holder,
    NodeKind,
    NodeType,
)
from sqldim.core.query.dgm.planner._ir import InvalidQuery, UnsupportedConstruct
from sqldim.core.query.dgm.planner._sql_ast import (
    Node,
    aggregate_functions,
    children,
    column,
    parse,
    walk,
)
from sqldim.core.query.dgm.planner._typed_context import TypedContext, declared

if TYPE_CHECKING:
    from sqldim.core.query.dgm.core import DGMQuery

__all__ = ["Measures"]

Column = tuple[str, str]  # (alias, column in lower case)

_SUMS = frozenset(
    {"sum", "product", "fsum", "kahan_sum", "sumkahan", "sum_no_overflow"}
)
_AVGS = frozenset({"avg", "mean", "favg"})
_COUNTS = frozenset({"count", "count_star"})
_EXTREMA = frozenset({"min", "max"})
_AGGREGATES = _SUMS | _AVGS | _COUNTS | _EXTREMA
_LINEAR = frozenset({"+", "-"})
_NUMERIC = frozenset({"Integer", "Real"})


def _function(node: Node) -> str:
    is_call = node.get("class") in ("FUNCTION", "WINDOW")
    return str(node.get("function_name", "")).lower() if is_call else ""


def _arguments(node: Node) -> list[Node]:
    return [a["expression"] for a in node.get("arguments") or ()]


def _shape(node: Any) -> Any:
    """*node* without its place in the text, to compare two expressions."""
    if isinstance(node, dict):
        skip = ("query_location", "alias")
        return {k: _shape(v) for k, v in node.items() if k not in skip}
    return [_shape(v) for v in node] if isinstance(node, list) else node


def _constant(node: Node) -> bool:
    return column(node) is None and all(column(n) is None for n in walk(node))


def _terms(fn: str, args: list[Node]) -> list[Node]:
    """The arguments of *fn* it is linear in, up to a constant factor."""
    if fn in _LINEAR:
        return args
    if fn == "*" and sum(not _constant(a) for a in args) == 1:
        return args
    if fn in ("/", "nullif", "round") and all(map(_constant, args[1:])):
        return args[:1]
    raise UnsupportedConstruct(
        "the argument of a SUM is a product, a ratio or a function of properties, "
        "for which Σ declares no Additivity (§2.4): declare it as a property of "
        "the fact, or compute it from SUMs of its parts"
    )


def equalities(node: Node) -> Iterator[Node]:
    """The columns a condition pins: ``column = constant``, under AND only."""
    if node.get("type") == "CONJUNCTION_AND":
        for c in node["children"]:
            yield from equalities(c)
    elif node.get("type") == "COMPARE_EQUAL":
        for side, other in (("left", "right"), ("right", "left")):
            if column(node[side]) is not None and _constant(node[other]):
                yield node[side]


class Measures:
    """The aggregates of *q* against the annotations of its context."""

    def __init__(self, q: "DGMQuery", ctx: TypedContext) -> None:
        self.q = q
        self.ctx = ctx
        self.warnings: list[str] = []
        self.aggregates = {n: parse(sql) for n, sql in q._agg_exprs.items()}
        # the aggregates an unqualified name may stand for, in Bands 2 and 3
        self.outputs: dict[str, Node] = {}
        self.keys: dict[str, Column] = {}
        self.key_refs: set[tuple[str | None, str] | None] = set()
        self.key_shapes: list[Any] = []
        for sql in q._group_by_cols:
            self._key(parse(sql))
        self.pinned = frozenset(self._pins(q._where_pred))
        self.confined = self.pinned | frozenset(self.keys.values())

    # -- columns ---------------------------------------------------------------

    def _key(self, node: Node) -> None:
        self.key_refs.add(column(node))
        self.key_shapes.append(_shape(node))
        ref = self._lookup(node)
        if ref is not None:
            self.keys[(node.get("alias") or ref[1]).lower()] = ref

    def _lookup(self, node: Node) -> Column | None:
        """The alias and column a reference names, if the context settles it."""
        alias, name = column(node) or (None, "")
        if not name:
            return None
        if alias is not None:
            return (alias, name.lower()) if alias in self.ctx.types else None
        if name.lower() in self.keys:
            return self.keys[name.lower()]
        return (self.ctx.anchor, name.lower()) if len(self.ctx.types) == 1 else None

    def _resolve(self, node: Node) -> Column:
        ref = self._lookup(node)
        if ref is None:
            raise UnsupportedConstruct(
                f"{'.'.join(node['column_names'])!r} names no typed alias of the "
                "context: qualify it with one"
            )
        return ref

    def _output(self, node: Node) -> Node | None:
        """The expression an output name of the query stands for."""
        alias, name = column(node) or ("", "")
        return self.outputs.get(name.lower()) if alias is None else None

    def _pins(self, pred: Any) -> Iterator[Column]:
        from sqldim.core.query.dgm._query_helpers import _has_path_pred
        from sqldim.core.query.dgm._where import conjuncts

        for c in conjuncts(pred):
            if not _has_path_pred(c):
                yield from self._equal(parse(c.to_sql()))  # type: ignore[attr-defined]

    def _equal(self, condition: Node) -> Iterator[Column]:
        refs = (self._lookup(n) for n in equalities(condition))
        return (r for r in refs if r is not None)

    def _property(self, ref: Column) -> tuple[NodeType, str]:
        """The node type and the property key *ref* reads."""
        node = self.ctx.node(ref[0])
        if node is None:
            raise UnsupportedConstruct(
                f"{'.'.join(ref)} is a property of an edge: Σ declares no "
                "Additivity for it (§2.4)"
            )
        props = node.mapping.props if node.mapping is not None else {}
        for key, col in props.items():
            if col.lower() == ref[1] and key in node.properties:
                return node, key
        return node, ""

    # -- the checks --------------------------------------------------------------

    def check(self) -> None:
        aggregated = bool(self.aggregates or self.q._group_by_cols)
        for node in self.aggregates.values():
            self._expression(node, aggregated)
        self.outputs = {n.lower(): node for n, node in self.aggregates.items()}
        later = list(self.q._window_exprs.values())
        later += [p.to_sql() for p in (self.q._having_pred, self.q._qualify_pred) if p]
        for sql in later:
            node = parse(sql)
            self._expression(node, False)
            if aggregated:
                self._unconsumed(node)

    def _unconsumed(self, node: Node) -> None:
        """After an aggregation, a property outside an aggregate is a GroupBy key.
        A window function is no aggregate: it reads the rows of the result."""
        if _shape(node) in self.key_shapes or node.get("class") == "SUBQUERY":
            return
        if node.get("class") == "FUNCTION" and _function(node) in aggregate_functions():
            return
        alias, name = column(node) or (None, "")
        if alias is not None and self._loose(node):
            raise InvalidQuery(
                "§5.2.3",
                f"{alias}.{name} is read after an aggregation that consumed {alias!r}: "
                "read an output of Agg, or make it a GroupBy key",
            )
        for c in children(node):
            self._unconsumed(c)

    def _expression(self, node: Node, strict: bool) -> None:
        """Check every aggregate in *node*.  With *strict*, a column outside
        an aggregate of §4.2 must be a GroupBy key."""
        fn = _function(node)
        if node.get("class") == "WINDOW":
            self._window(node, fn)
        elif fn in _AGGREGATES:
            self._aggregate(node, fn, self.confined | self._filter(node))
            return
        elif node.get("class") == "SUBQUERY":
            raise UnsupportedConstruct("an aggregate expression holds a subquery")
        elif strict and self._loose(node):
            raise UnsupportedConstruct(
                f"{'.'.join(node.get('column_names') or ['*'])} is neither a GroupBy "
                "key nor inside SUM, COUNT, AVG, MIN, MAX or PRODUCT (§4.2)"
            )
        for c in children(node):
            self._expression(c, strict and node.get("class") != "WINDOW")

    def _loose(self, node: Node) -> bool:
        if node.get("class") == "STAR":
            return True
        ref = column(node)
        if ref is None or ref in self.key_refs:
            return False
        return self._lookup(node) not in self.keys.values()

    def _filter(self, node: Node) -> frozenset[Column]:
        condition = node.get("filter")
        return frozenset(self._equal(condition)) if condition else frozenset()

    def _aggregate(self, node: Node, fn: str, confined: frozenset[Column]) -> None:
        args = _arguments(node)
        if fn in _COUNTS:
            self._counted(args)
            return
        if fn in _SUMS:
            for leaf in self._summands(args):
                self._leaf(leaf, confined)
            return
        for n in (n for a in args for n in walk(a) if column(n) is not None):
            if self._output(n) is None:
                self._unsummed(self._resolve(n), fn)

    def _counted(self, args: Iterable[Node]) -> None:
        """A bare name in a COUNT is an alias (NodeArg, §4.2), an output or a key.
        A column that no alias qualifies would be counted once for each row."""
        nodes = {a.lower() for a in self.ctx.types}
        for node in (n for a in args for n in walk(a)):
            alias, name = column(node) or ("", "")
            known = alias is not None or name.lower() in nodes
            if not known and self._output(node) is None:
                self._resolve(node)

    def _window(self, node: Node, fn: str) -> None:
        """A window aggregates over its partition, not over a group."""
        if fn not in _AGGREGATES:
            return
        parts = [n for n in node.get("partitions") or () if column(n) is not None]
        inside = {r for n in parts if (r := self._lookup(n)) is not None}
        self._aggregate(node, fn, self.pinned | inside)

    def _leaf(self, node: Node, confined: frozenset[Column]) -> None:
        """One summand: a column, an output name, or an aggregate summed again."""
        fn = _function(node)
        output = self._output(node)
        if output is not None:
            names, self.outputs = self.outputs, {}  # it reads columns, not names
            for inner in self._summands([output]):
                self._leaf(inner, confined)
            self.outputs = names
        elif fn in _SUMS | _COUNTS:
            self._aggregate(node, fn, confined)
        elif fn:
            raise UnsupportedConstruct(
                f"a sum of {fn.upper()} values is not an aggregate of the measure"
            )
        else:
            self._summed(self._resolve(node), confined)

    def _summands(self, nodes: Iterable[Node]) -> Iterator[Node]:
        """The columns and aggregates *nodes* add up (see the module docstring)."""
        for n in nodes:
            parts = self._parts(n)
            if parts is None:
                yield n
            else:
                yield from self._summands(parts)

    @staticmethod
    def _parts(n: Node) -> list[Node] | None:
        """The terms *n* is a sum or a choice of; ``None`` for a leaf."""
        if _function(n) in _AGGREGATES or column(n) is not None:
            return None
        if _constant(n):
            return []
        if n.get("class") == "CAST":
            return [n["child"]]
        if n.get("class") == "CASE":
            return [*(c["then_expr"] for c in n["case_checks"]), n["else_expr"]]
        if n.get("type") == "OPERATOR_COALESCE":
            return list(n["children"])
        return _terms(_function(n), _arguments(n))

    # -- the annotations -----------------------------------------------------------

    def _unsummed(self, ref: Column, fn: str) -> None:
        """AVG, MIN or MAX over *ref*: Rule 1b, and the warning of AD3."""
        node = self.ctx.node(ref[0])
        if node is None or node.kind is not NodeKind.FACT:
            return
        self._not_factless(node, fn)
        _, key = self._property(ref)
        if fn in _AVGS and any(
            (a.fact, a.key, a.kind) == (node.name, key, AdditivityKind.NON_ADDITIVE)
            for a in declared(self.ctx.model, Additivity)
        ):
            self.warnings.append(
                f"AD3: AVG({'.'.join(ref)}) is unweighted, because {node.name}.{key} "
                "is NON_ADDITIVE; the exact figure is recomputed from additive "
                "measures"
            )

    def _not_factless(self, node: NodeType, fn: str) -> None:
        if any(a.fact == node.name for a in declared(self.ctx.model, FactlessFact)):
            raise InvalidQuery(
                "Rule 1b",
                f"{fn.upper()} over {node.name}, a FactlessFact: it admits COUNT only",
            )

    def _summed(self, ref: Column, confined: frozenset[Column]) -> None:
        node, key = self._property(ref)
        what = f"SUM over {'.'.join(ref)}"
        if node.kind is not NodeKind.FACT:
            raise InvalidQuery(
                "§2.4",
                f"{what}: a property of the dimension {node.name} is not a measure; "
                "it admits MIN, MAX, AVG and COUNT",
            )
        self._not_factless(node, "SUM")
        if not key:
            raise UnsupportedConstruct(
                f"{what}: the model declares no property of {node.name} in that column"
            )
        if any((a.fact, a.dim) == (node.name, key)
               for a in declared(self.ctx.model, Degenerate)):  # fmt: skip
            raise InvalidQuery("§2.4", f"{what}: a degenerate attribute, not a measure")
        if node.properties[key].name not in _NUMERIC:
            raise InvalidQuery("§4.2", f"{what}: the property is not numeric")
        self._additive(ref[0], node, key, what, confined)

    def _additive(
        self, alias: str, node: NodeType, key: str, what: str, confined: frozenset
    ) -> None:
        kind, over = self._kind(node, key)
        if kind is AdditivityKind.NON_ADDITIVE:
            raise InvalidQuery(
                "AD3",
                f"{what}: {node.name}.{key} is NON_ADDITIVE; recompute the figure "
                "from additive measures",
            )
        for axis in sorted(over) if kind is AdditivityKind.SEMI_ADDITIVE else ():
            if axis == TIME:
                self._one_period(alias, node, what, confined)
            elif not self._one_entity(alias, node, axis, confined):
                raise InvalidQuery(
                    "AD2",
                    f"{what}: {node.name}.{key} is not summable across {axis}; group "
                    f"by the key of {axis}, pin one {axis}, or use AVG",
                )

    def _kind(self, node: NodeType, key: str) -> tuple[AdditivityKind, frozenset[str]]:
        """The declared Additivity, or the default of the grain (§2.4)."""
        model = self.ctx.model
        for a in declared(model, Additivity):
            if (a.fact, a.key) == (node.name, key):
                return a.kind, a.over
        for g in declared(model, Grain):
            if g.fact == node.name:
                period = g.grain is GrainKind.PERIOD
                return (
                    (AdditivityKind.SEMI_ADDITIVE, frozenset({TIME}))
                    if period
                    else (AdditivityKind.ADDITIVE, frozenset())
                )
        raise UnsupportedConstruct(
            f"{node.name}.{key} has no Additivity, and {node.name} has no Grain to "
            "take a default from (§2.4)"
        )

    # -- AD2: one value of an axis ---------------------------------------------------

    def _one_period(
        self, alias: str, node: NodeType, what: str, confined: frozenset
    ) -> None:
        period = node.mapping.event_time if node.mapping is not None else None
        if period is None:
            raise UnsupportedConstruct(
                f"{what}: {node.name} is not summable across TIME, and its NodeTable "
                "declares no event_time that says which column is its period"
            )
        if (alias, period.lower()) not in confined:
            raise InvalidQuery(
                "AD2",
                f"{what}: {node.name} is not summable across TIME; group by "
                f"{alias}.{period}, pin one period, or use AVG",
            )

    def _one_entity(
        self, alias: str, node: NodeType, dim: str, confined: frozenset
    ) -> bool:
        """Every verb edge from *dim* to the fact reaches one entity."""
        edges = [
            e for e in self.ctx.model.edge_types
            if e.kind is EdgeKind.VERB and (e.source, e.target) == (dim, node.name)
        ]  # fmt: skip
        return bool(edges) and all(
            self._by_reference(alias, e, confined) or self._by_key(alias, e, confined)
            for e in edges
        )

    @staticmethod
    def _by_reference(alias: str, edge: EdgeType, confined: frozenset) -> bool:
        """The fact's own reference to the entity is confined."""
        m = edge.mapping
        return (
            isinstance(m, ForeignKey)
            and m.holder is Holder.TARGET
            and all((alias, c.lower()) in confined for c in m.columns)
        )

    def _by_key(self, alias: str, edge: EdgeType, confined: frozenset) -> bool:
        """The key of a joined entity, or of one of its versions, is confined."""
        for other, edges in self.ctx.neighbours[alias].items():
            node = self.ctx.node(other)
            if edges != (edge,) or node is None or node.mapping is None:
                continue
            m = node.mapping
            keys = [m.entity_key] + ([(m.version_key,)] if m.version_key else [])
            if any(all((other, c.lower()) in confined for c in k) for k in keys):
                return True
        return False
