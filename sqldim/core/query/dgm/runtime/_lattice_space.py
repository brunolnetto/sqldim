"""A :class:`QuestionSpace` over the question lattice (§7.1 Layer 1, §8.11).

:class:`LatticeQuestionSpace` turns a grounding into points of ``L(G_𝒜)``:

* **Anchors** — the node types of the grounded aliases (§11.6 *Anchor
  selection*), checked against AS1–AS3.
* **Join** — one candidate per way the anchors connect, shortest first, from
  the enumeration's own Joins; a Join that binds a node type twice is left out.
* **Where** — exactly the user's values, one parameter slot each.
* **GroupBy and aggregates** — every other grounded property is a measure or
  a key; without a measure, the instances of each fact and anchor are counted.

Every skeleton is checked to be a vertex of the lattice and then lowered to a
plan.  A grounding is used whole: a question that would leave out a property,
a value or an intent is not proposed, and if none is left
:class:`NoCandidates` says why.  No value is ever supplied here, so there are
no refinements either: a further Where atom would need one from the user.
"""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from itertools import islice

from sqldim.core.query.dgm.lattice import (
    InvalidAnchors,
    LatticeUnsupported,
    QuestionLattice,
    Skeleton,
)
from sqldim.core.query.dgm.lattice import _bdd
from sqldim.core.query.dgm.lattice._context import (
    JoinCtx,
    PathJoin,
    Term,
    join_ctx,
    sort_terms,
)
from sqldim.core.query.dgm.lattice._enumerate import joins
from sqldim.core.query.dgm.lattice._lower import lower_skeleton
from sqldim.core.query.dgm.lattice._skeleton import TRUE_FILTER, Filter
from sqldim.core.query.dgm.lattice._space import NUMERIC, Space
from sqldim.core.query.dgm.model import AnnotationNotDeclared
from sqldim.core.query.dgm.planner._ir import PlanIR, UnsupportedConstruct
from sqldim.core.query.dgm.runtime._errors import (
    InvalidRuntimeArgument,
    NoCandidates,
    UnknownIdentifier,
    UnsupportedOperation,
)
from sqldim.core.query.dgm.runtime._recommender import Grounding, ProposedQuestion
from sqldim.core.query.dgm.runtime._registry import GroundedEntityRegistry
from sqldim.core.query.dgm.runtime._spec import encode_spec
from sqldim.core.query.dgm.runtime._values import OPS, Scalar, read_value

__all__ = ["MAX_JOINS", "MAX_JOINS_SCANNED", "LatticeQuestionSpace"]

MAX_JOINS = 8
"""Ways of connecting the anchors that are proposed for one grounding."""
MAX_JOINS_SCANNED = 512
"""Joins of the enumeration looked at to find them."""

_MEASURE_FNS = ("SUM", "AVG", "MIN", "MAX")
_TOTALS = {"SUM": "total", "AVG": "average", "MIN": "lowest", "MAX": "highest"}

Ref = tuple[str, str]  # (node type, property)


@dataclass(frozen=True)
class _Request:
    """A grounding over node types: aliases of the registry are resolved."""

    types: tuple[str, ...]
    free: tuple[Ref, ...]  # grounded, not fixed to one value: a measure or key
    values: tuple[tuple[Ref, str, Scalar], ...]  # (ref, §4.1 operator, value)


class LatticeQuestionSpace:
    """Questions of ``Q_valid(𝒜)`` for the anchors a grounding names."""

    def __init__(
        self, registry: GroundedEntityRegistry, *, max_anchors: int, max_hops: int
    ) -> None:
        if not isinstance(registry, GroundedEntityRegistry):
            raise InvalidRuntimeArgument(
                "LatticeQuestionSpace needs a GroundedEntityRegistry"
            )
        self._registry = registry
        self._model = registry.vocab.model
        self._lattice = QuestionLattice(
            self._model, max_anchors=max_anchors, max_hops=max_hops
        )

    # -- grounding → request ---------------------------------------------------

    def _type(self, alias: str) -> str:
        if alias not in self._registry.alias_types:
            raise UnknownIdentifier(f"alias {alias!r} is not bound to a node type")
        return self._registry.alias_types[alias]

    def _ref(self, alias: str, prop: str) -> Ref:
        type_ = self._type(alias)
        if prop not in self._registry.vocab.property_keys(type_):
            raise UnknownIdentifier(f"{alias}.{prop} is not declared")
        return type_, prop

    def _slots(self, g: Grounding) -> dict[tuple[Ref, str], Scalar]:
        """The user's values by the parameter slot each one fills."""
        slots: dict[tuple[Ref, str], Scalar] = {}
        for v in g.values:
            ref = self._ref(v.alias, v.prop)
            node = self._model.node(ref[0])
            assert node is not None
            value = read_value(node.properties[v.prop], v.op, v.words, v.value)
            if slots.setdefault((ref, OPS[v.op]), value) != value:
                raise NoCandidates(
                    f"two values for {ref[0]}.{v.prop} {v.op}: a question has one "
                    "slot per property and operator, and no 'one of' condition"
                )
        return slots

    def _request(self, g: Grounding) -> _Request:
        _refuse_intents(g)
        types = [self._type(a) for a in sorted(g.aliases)]
        if len(set(types)) != len(types):
            raise NoCandidates(
                f"two aliases stand for one node type ({', '.join(sorted(types))}); "
                "which role each one plays was not stated (AS2)"
            )
        slots = self._slots(g)
        fixed = {ref for ref, op in slots if op == "="}  # one value: not a key
        refs = dict.fromkeys(self._ref(a, p) for a, p in g.resolved)
        return _Request(
            tuple(types),
            tuple(r for r in refs if r not in fixed),
            tuple((ref, op, value) for (ref, op), value in slots.items()),
        )

    # -- request → questions ----------------------------------------------------

    def _space(self, types: Sequence[str]) -> Space:
        try:
            return self._lattice.space(types)
        except InvalidAnchors as exc:
            raise NoCandidates(f"no question over {', '.join(types)}: {exc}") from exc
        except (LatticeUnsupported, AnnotationNotDeclared) as exc:
            raise UnsupportedOperation(str(exc)) from exc

    def questions(self, grounding: Grounding) -> list[ProposedQuestion]:
        """The questions that use the whole *grounding*, best first."""
        req = self._request(grounding)
        space = self._space(req.types)
        shaped: list[tuple[int, int, ProposedQuestion]] = []
        reasons: list[str] = []
        for i, join in enumerate(_simple_joins(space)):
            ctx = join_ctx(space, join)
            try:
                for shape, q in enumerate(self._over(ctx, req)):
                    shaped.append((shape, i, q))
            except (UnsupportedConstruct, NoCandidates) as exc:
                reasons.append(str(exc))
        if not shaped:
            why = "; ".join(dict.fromkeys(reasons)) or "the anchors have no simple path"
            raise NoCandidates(f"no question over {', '.join(req.types)}: {why}")
        ordered = sorted(shaped, key=lambda item: item[:2])
        return [
            ProposedQuestion(q.spec, q.description, rank)
            for rank, (_, _, q) in enumerate(ordered)
        ]

    def _over(self, ctx: JoinCtx, req: _Request) -> Iterator[ProposedQuestion]:
        """The questions of *req* over one Join; nothing of *req* is left out."""
        alias = {t: a for a, t in ctx.aliases}
        bindings: dict[Term, Scalar] = {}
        for (type_, prop), op, value in req.values:
            ref = ("prop", alias[type_], prop)
            bindings[("cmp", ref, op, ("param", ctx.type_of(ref)))] = value
        where = _conjunction(tuple(bindings))
        free = [("prop", alias[t], p) for t, p in req.free]
        for keys, aggs in _bands(ctx, free):
            sk = Skeleton(
                ctx.space.anchor_names, ctx.join, where, (keys, aggs, TRUE_FILTER)
            )
            if not self._lattice.contains(sk):
                raise NoCandidates("Σ or the typing rules reject the question")
            plan = lower_skeleton(ctx, sk, bindings)
            text = _describe(ctx, keys, aggs, bindings)
            yield ProposedQuestion(encode_spec(plan), text)

    def refinements(self, ir: PlanIR) -> list[ProposedQuestion]:
        """None: a descent step adds a slot, and only the user has its value."""
        return []


def _refuse_intents(g: Grounding) -> None:
    """An intent a snapshot question cannot carry is refused, never dropped."""

    def stated(result: object, *names: str) -> list[object]:
        get = result.get if isinstance(result, dict) else None
        found = (get(n) if get else getattr(result, n, None) for n in names)
        return [v for v in found if v is not None]

    temporal = stated(g.temporal, "mode", "property_", "window_type")
    if temporal:
        raise UnsupportedOperation(
            f"the question lattice has no lowering for a time pattern or window "
            f"({getattr(temporal[0], 'value', temporal[0])}); state the dates instead"
        )
    if stated(g.compositional, "operation"):
        raise UnsupportedOperation(
            "a composed question is not a point of the lattice; ask its parts "
            "one at a time"
        )


def _simple_joins(space: Space) -> Iterator[tuple[PathJoin, ...]]:
    """Joins that bind each node type once, in enumeration order (shortest first)."""

    def simple(join: tuple[PathJoin, ...]) -> bool:
        types = [t for _, t in join_ctx(space, join).aliases]
        return len(set(types)) == len(types)

    return islice(filter(simple, islice(joins(space), MAX_JOINS_SCANNED)), MAX_JOINS)


def _conjunction(atoms: tuple[Term, ...]) -> Filter:
    f: _bdd.BDD = True
    for i in range(len(atoms)):
        f = _bdd.conjoin_var(f, i)
    return sort_terms(atoms), f


def _measure_fns(ctx: JoinCtx, ref: Term) -> list[str]:
    """The functions a numeric property may be read with besides COUNT."""
    if ctx.type_of(ref) not in NUMERIC:
        return []
    return [fn for fn in _MEASURE_FNS if ctx.agg_ok(("agg", fn, ref))]


def _bands(
    ctx: JoinCtx, free: Sequence[Term]
) -> Iterator[tuple[tuple[Term, ...], tuple[Term, ...]]]:
    """``(GroupBy, aggregates)`` pairs that use every ref of *free* once."""
    fns = {ref: _measure_fns(ctx, ref) for ref in free}
    for measures in _readings(ctx, [r for r in free if fns[r]]):
        keys = sort_terms(r for r in free if r not in measures)
        aggs = _aggregates(fns, measures) if measures else ((c,) for c in _counts(ctx))
        yield from ((keys, chosen) for chosen in aggs)


def _readings(ctx: JoinCtx, numeric: list[Term]) -> list[list[Term]]:
    """Which numeric refs are measures: a dimension's is one, then a key."""
    facts = [r for r in numeric if ctx.space.kind(ctx.alias_type[r[1]]) == "fact"]
    return [numeric] if facts == numeric else [numeric, facts]


def _aggregates(
    fns: dict[Term, list[str]], measures: Sequence[Term]
) -> Iterator[tuple[Term, ...]]:
    """One set per function; a measure that does not admit it keeps its first."""
    sets = (
        sort_terms(("agg", fn if fn in fns[r] else fns[r][0], r) for r in measures)
        for fn in _MEASURE_FNS
    )
    yield from dict.fromkeys(sets)


def _counts(ctx: JoinCtx) -> Iterator[Term]:
    """COUNT of the instances of each fact, then of each other anchor."""
    facts = [a for a, t in ctx.aliases if ctx.space.kind(t) == "fact"]
    others = [a for a, _ in ctx.aliases if a.startswith("a") and a not in facts]
    for alias in (*facts, *others):
        term = ("agg", "COUNT", ("node", alias))
        if ctx.agg_ok(term):
            yield term


# ---------------------------------------------------------------------------
# Plain-language description (§11.5)
# ---------------------------------------------------------------------------


def _words(name: str) -> str:
    return name.replace("_", " ")


def _phrase(ctx: JoinCtx, ref: Term) -> str:
    return f"{ctx.alias_type[ref[1]]} {_words(ref[2])}"


def _aggregate(ctx: JoinCtx, term: Term) -> str:
    _, fn, arg = term
    if arg[0] == "node":
        return f"number of {ctx.alias_type[arg[1]]} records"
    return f"{_TOTALS[fn]} {_phrase(ctx, arg)}"


def _literal(value: Scalar) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    return f"'{value}'" if isinstance(value, str) else str(value)


def _route(ctx: JoinCtx) -> str:
    out = []
    for _, hops in ctx.join:
        out += [f"{source} {label} {target}" for source, label, target, _ in hops]
    return ", ".join(dict.fromkeys(out))


def _describe(
    ctx: JoinCtx,
    keys: Sequence[Term],
    aggs: Sequence[Term],
    bindings: dict[Term, Scalar],
) -> str:
    """What is computed, per what, under which filter and over which edges."""
    text = " and ".join(_aggregate(ctx, a) for a in aggs)
    text = text[0].upper() + text[1:]
    if keys:
        text += " for each " + " and ".join(_phrase(ctx, k) for k in keys)
    filters = [
        f"{_phrase(ctx, ref)} {op} {_literal(value)}"
        for (_, ref, op, _), value in bindings.items()
    ]
    only = "only where " + " and ".join(filters) if filters else "no filter"
    return f"{text}; {only}; through {_route(ctx)}"
