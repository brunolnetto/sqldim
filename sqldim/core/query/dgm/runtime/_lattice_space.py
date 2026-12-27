"""A :class:`QuestionSpace` over the question lattice (§7.1 Layer 1, §8.11).

:class:`LatticeQuestionSpace` turns a grounding into points of ``L(G_𝒜)``:

* **Anchors** — the node types of the grounded aliases (§11.6 *Anchor
  selection*), checked against AS1–AS3.
* **Join** — one candidate per way the anchors connect, from the enumeration's
  own Joins; a Join that binds a node type twice is left out.  Those that the
  words of the question support come first, and then the shortest.  The others
  say in ``unsaid`` what the words do not state (D65).
* **Where** — exactly the user's values, one parameter slot each.
* **GroupBy and aggregates** — every other grounded property is a measure or
  a key; without a measure, the instances of each fact and anchor are counted.
  A function the user stated is computed and no other: one that the measure
  does not admit is refused with its rule.  A measure with no stated function
  has one question per function, or its total if defaults apply (D58).

Every skeleton is checked to be a vertex of the lattice and then lowered to a
plan.  A grounding is used whole: a question that would leave out a property,
a value or an intent is not proposed, and if none is left
:class:`NoCandidates` says why.  No value is ever supplied here, so there are
no refinements either: a further Where atom would need one from the user.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, replace
from itertools import islice
from typing import Any

from sqldim.core.query.dgm.lattice import (
    InvalidAnchors,
    LatticeUnsupported,
    Question,
    QuestionLattice,
    Skeleton,
    _bdd,
)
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
from sqldim.core.query.dgm.model import AnnotationNotDeclared, DGMModel, NodeKind
from sqldim.core.query.dgm.planner._ir import (
    BandQuery,
    PlanIR,
    UnsupportedConstruct,
)
from sqldim.core.query.dgm.runtime._errors import (
    InvalidRuntimeArgument,
    NoCandidates,
    Refusal,
    UnknownIdentifier,
    UnsupportedOperation,
)
from sqldim.core.query.dgm.runtime._functions import is_additive, refuse_function
from sqldim.core.query.dgm.runtime._periods import (
    is_dated,
    period_words,
    stated_filters,
)
from sqldim.core.query.dgm.runtime._recommender import (
    Grounding,
    Listing,
    Neighbour,
    Neighbourhood,
    ProposedQuestion,
)
from sqldim.core.query.dgm.runtime._registry import GroundedEntityRegistry
from sqldim.core.query.dgm.runtime._relations import (
    GroundedRelation,
    states,
    unsaid,
)
from sqldim.core.query.dgm.runtime._spec import encode_spec
from sqldim.core.query.dgm.runtime._values import (
    OPS,
    InvalidValue,
    Scalar,
    check_value,
    read_value,
)

__all__ = ["MAX_JOINS", "MAX_JOINS_SCANNED", "LatticeQuestionSpace", "fact_types"]

MAX_JOINS = 8
"""Ways of connecting the anchors that are proposed for one grounding."""
MAX_JOINS_SCANNED = 512
"""Joins of the enumeration looked at to find them."""

_MEASURE_FNS = ("SUM", "AVG", "MIN", "MAX")
_SQL = {op: sql for sql, op in OPS.items()}
_TOTALS = {"SUM": "total", "AVG": "average", "MIN": "lowest", "MAX": "highest"}

Ref = tuple[str, str]  # (node type, property)
Route = tuple[PathJoin, ...]  # one way to connect the anchors: a Join


@dataclass(frozen=True)
class _Request:
    """A grounding over node types: aliases of the registry are resolved."""

    types: tuple[str, ...]
    free: tuple[Ref, ...]  # grounded, not fixed to one value: a measure or key
    values: tuple[tuple[Ref, str, Scalar], ...]  # (ref, §4.1 operator, value)
    stated: Mapping[Ref, tuple[str, ...]]  # the functions the user stated
    counted: tuple[str, ...]  # the types whose records are to be counted
    use_defaults: bool
    relations: tuple[GroundedRelation, ...]


@dataclass(frozen=True)
class _Choice:
    """Which functions the aggregates of one Join may use."""

    stated: Mapping[Term, tuple[str, ...]]
    summed: frozenset[Term]  # with no stated function: the total, by default
    counted: tuple[Term, ...]

    def fns(self, ref: Term, fn: str, admitted: Sequence[str]) -> tuple[str, ...]:
        """The functions of *ref* in the set of *fn*; its first if not admitted."""
        if ref in self.stated:
            return self.stated[ref]
        if ref in self.summed:
            return ("SUM",)
        return (fn if fn in admitted else admitted[0],)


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
                    "slot per property and operator, and no 'one of' condition",
                    Refusal.UNSUPPORTED,
                )
        return slots

    def _stated(self, g: Grounding) -> dict[Ref, tuple[str, ...]]:
        """The functions the user stated for each measure."""
        stated: dict[Ref, tuple[str, ...]] = {}
        for f in g.functions:
            if f.prop is not None:
                ref = self._ref(f.alias, f.prop)
                stated[ref] = tuple(dict.fromkeys((*stated.get(ref, ()), f.fn)))
        return stated

    def _free(
        self, g: Grounding, slots: Iterable[tuple[Ref, str]], stated: Iterable[Ref]
    ) -> tuple[Ref, ...]:
        """The measures and keys: a ref fixed to one value is not a key."""
        fixed = {ref for ref, op in slots if op == "="} - set(stated)
        refs = dict.fromkeys((*(self._ref(a, p) for a, p in g.resolved), *stated))
        return tuple(r for r in refs if r not in fixed)

    def _request(self, g: Grounding) -> _Request:
        _refuse_intents(g)
        types = [self._type(a) for a in sorted(g.aliases)]
        if len(set(types)) != len(types):
            raise NoCandidates(
                f"two aliases stand for one node type ({', '.join(sorted(types))}); "
                "which role each one plays was not stated (AS2)",
                Refusal.UNDERSPECIFIED,
                "AS2",
            )
        slots = self._slots(g)
        stated = self._stated(g)
        counted = [self._type(f.alias) for f in g.functions if f.prop is None]
        return _Request(
            tuple(types),
            self._free(g, slots, stated),
            tuple((ref, op, value) for (ref, op), value in slots.items()),
            stated,
            tuple(dict.fromkeys(counted)),
            g.use_defaults,
            self._relations(g),
        )

    def _relations(self, g: Grounding) -> tuple[GroundedRelation, ...]:
        declared = {label for _, label, _ in self._registry.relations}
        for r in g.relations:
            if unknown := sorted(set(r.labels) - declared):
                raise UnknownIdentifier(f"{unknown} is not a declared relation")
        return g.relations

    # -- request → questions ----------------------------------------------------

    def _space(self, types: Sequence[str]) -> Space:
        try:
            return self._lattice.space(types)
        except InvalidAnchors as exc:
            raise _no_anchor_set(types, exc.problems) from exc
        except (LatticeUnsupported, AnnotationNotDeclared) as exc:
            raise UnsupportedOperation(str(exc)) from exc

    def questions(self, grounding: Grounding) -> Listing[ProposedQuestion]:
        """The questions that use the whole *grounding*, best first.

        Not ``complete`` when the types are joined by more routes than
        :data:`MAX_JOINS`, by more than were looked at, or by one whose question
        is valid and cannot be run.
        """
        req = self._request(grounding)
        space = self._space(req.types)
        _refuse_functions(space, req)
        shaped: list[tuple[bool, int, int, ProposedQuestion]] = []
        refused: dict[Route, UnsupportedConstruct | NoCandidates] = {}
        routes, every = _simple_joins(space)
        stating = _stating(req, routes)
        for i, join in enumerate(routes):
            ctx = join_ctx(space, join)
            not_said = unsaid(join, req.types, req.relations)
            try:
                for shape, q in enumerate(self._over(ctx, req)):
                    item = replace(q, unsaid=not_said)
                    shaped.append((bool(not_said), shape, i, item))
            except (UnsupportedConstruct, NoCandidates) as exc:
                refused[join] = exc
        if not {routes[i] for _, _, i, _ in shaped} & set(stating):
            why = [refused[join] for join in stating if join in refused]
            raise _no_question(req.types, why)
        ordered = sorted(shaped, key=lambda item: item[:3])
        return Listing(
            (replace(q, rank=rank) for rank, (*_, q) in enumerate(ordered)),
            complete=every and all(map(_breaks_a_rule, refused.values())),
        )

    def _over(self, ctx: JoinCtx, req: _Request) -> Iterator[ProposedQuestion]:
        """The questions of *req* over one Join; nothing of *req* is left out."""
        if ctx.unconformed:
            raise NoCandidates(f"{ctx.unconformed} (§3.2)", Refusal.REJECTED, "§3.2")
        alias = {t: a for a, t in ctx.aliases}
        bindings: dict[Term, Scalar] = {}
        for (type_, prop), op, value in req.values:
            ref = ("prop", alias[type_], prop)
            bindings[("cmp", ref, op, ("param", ctx.type_of(ref)))] = value
        where = _conjunction(tuple(bindings))
        free = [("prop", alias[t], p) for t, p in req.free]
        choice = _choice(ctx, req, free)
        for keys, aggs in _bands(ctx, free, choice):
            sk = Skeleton(
                ctx.space.anchor_names, ctx.join, where, (keys, aggs, TRUE_FILTER)
            )
            _refuse_keys(ctx, keys)
            if not self._lattice.contains(sk):
                raise NoCandidates(
                    "Σ or the typing rules reject the question", Refusal.REJECTED
                )
            assumed = [_aggregate(ctx, a) for a in aggs if a[2] in choice.summed]
            yield replace(_proposal(ctx, sk, bindings), assumed=tuple(assumed))

    def _skeleton(self, point: Mapping[str, Any]) -> Skeleton:
        sk = Skeleton.from_json(json.dumps(point["skeleton"]))
        if not self._lattice.contains(sk):
            raise InvalidRuntimeArgument("the point is not a question of this schema")
        return sk

    # -- parametric moves -------------------------------------------------------

    def with_parameter(
        self, point: Mapping[str, Any], parameter: str, value: object
    ) -> ProposedQuestion:
        """The question of *point* with *parameter* at *value*, all else equal.

        Raises :class:`UnknownIdentifier` for a name that is no slot of the
        question and :class:`InvalidValue` for a value outside its domain.
        """
        sk = self._skeleton(point)
        ctx = join_ctx(self._space(sk.anchors), sk.join)
        slots = _slot_atoms(ctx, sk)
        if parameter not in slots:
            raise UnknownIdentifier(
                f"{parameter!r} is not a parameter of the question; it has "
                f"{sorted(slots)}"
            )
        bindings = {slots[name]: v for name, v in point["parameters"].items()}
        bindings[slots[parameter]] = self._valid(ctx, slots[parameter], value)
        return _proposal(ctx, sk, bindings)

    def _valid(self, ctx: JoinCtx, atom: Term, value: object) -> Scalar:
        _, (_, alias, prop), op, _ = atom
        node = self._model.node(ctx.alias_type[alias])
        assert node is not None
        try:
            return check_value(node.properties[prop], _SQL[op], value)
        except InvalidValue as exc:
            raise InvalidValue(f"{_slot_name(ctx, atom)}: {exc}") from exc

    # -- structural moves -------------------------------------------------------

    def neighbourhood(self, point: Mapping[str, Any]) -> Neighbourhood:
        """The members of ``Q_valid`` one move (§8.16.6) from *point*.

        A neighbour keeps the value of every slot that has the same name in
        *point*.  One without a lowering, or whose Join binds a node type twice
        (its slots would share names), is counted in ``not_offered``.
        """
        sk = self._skeleton(point)
        space, given = self._space(sk.anchors), point["parameters"]
        ctx = join_ctx(space, sk.join)
        slots = _slot_atoms(ctx, sk)
        source = _proposal(ctx, sk, {slots[name]: v for name, v in given.items()})
        found, left_out = [], 0
        for q in self._lattice.neighbours(sk):
            there = join_ctx(space, q.skeleton.join)
            try:
                found.append(_neighbour((ctx, sk), (there, q.skeleton), given, q))
            except UnsupportedConstruct:
                left_out += 1
        return Neighbourhood(source, tuple(found), left_out)

    def refinements(self, ir: PlanIR) -> list[ProposedQuestion]:
        """None: a descent step adds a slot, and only the user has its value."""
        return []


def _slot_name(ctx: JoinCtx, atom: Term) -> str:
    """How a parameter is named: ``Customer.country_code =`` (D53)."""
    _, (_, alias, prop), op, _ = atom
    return f"{ctx.alias_type[alias]}.{prop} {_SQL[op]}"


def _slot_atoms(ctx: JoinCtx, sk: Skeleton) -> dict[str, Term]:
    """The parameter slots of the Where of *sk*, by name."""
    return {
        _slot_name(ctx, atom): atom
        for atom in sk.where[0]
        if atom[0] == "cmp" and atom[3][0] == "param"
    }


def _columns(ctx: JoinCtx, sk: Skeleton, plan: PlanIR) -> dict[str, dict[str, str]]:
    """What each column of the result holds: a GroupBy key or an aggregate."""
    root = plan.root
    assert isinstance(root, BandQuery)
    out = {
        sql.sql.rpartition(".")[2]: {"key": f"{ctx.alias_type[alias]}.{prop}"}
        for sql, (_, alias, prop) in zip(root.group_by, sk.group_by or (), strict=True)
    }
    for (name, _), (_, fn, arg) in zip(root.aggregates, sk.aggregates, strict=True):
        what = ".".join([ctx.alias_type[arg[1]], *arg[2:]])
        out[name] = {"aggregate": fn, "of": what}
    return out


def fact_types(model: DGMModel, point: Mapping[str, Any]) -> frozenset[str]:
    """The fact types that the question of *point* passes through."""
    _, join, *_ = point["skeleton"]
    ends = {
        t for _, hops in join for source, _, target, _ in hops for t in (source, target)
    }
    nodes = [n for t in ends if (n := model.node(t)) is not None]
    return frozenset(n.name for n in nodes if n.kind is NodeKind.FACT)


def _proposal(
    ctx: JoinCtx, sk: Skeleton, bindings: dict[Term, Scalar]
) -> ProposedQuestion:
    """The question *sk* at the values *bindings*, with its plan and its point."""
    plan = lower_skeleton(ctx, sk, bindings)
    text = _describe(ctx, sk.group_by or (), sk.aggregates, bindings)
    point = {
        "skeleton": json.loads(sk.to_json()),
        "parameters": {_slot_name(ctx, a): v for a, v in bindings.items()},
        "columns": _columns(ctx, sk, plan),
    }
    return ProposedQuestion(encode_spec(plan), text, point=point)


Placed = tuple[JoinCtx, Skeleton]


def _neighbour(
    source: Placed, target: Placed, given: Mapping[str, Any], q: Question
) -> Neighbour:
    """The question of *target*; raises if it cannot be run even with values."""
    ctx, sk = target
    if not _binds_once(ctx):
        raise UnsupportedConstruct("the Join binds a node type twice")
    slots = _slot_atoms(ctx, sk)
    needs = tuple(name for name in slots if name not in given)
    # A needed slot is lowered with a stand-in only to learn whether the
    # question has a plan; that plan is dropped, and the slot stays open.
    plan = lower_skeleton(ctx, sk, {a: given.get(n, 0) for n, a in slots.items()})
    known = {a: given.get(n) for n, a in slots.items()}
    text = _describe(ctx, sk.group_by or (), sk.aggregates, known)
    return Neighbour(
        question_key=q.question_key,
        move=_move(source, target, given),
        description=text,
        skeleton=json.loads(sk.to_json()),
        parameters={n: given.get(n) for n in slots},
        needs=needs,
        question=None if needs else ProposedQuestion(encode_spec(plan), text),
    )


def _changed(old: Sequence[Term], new: Sequence[Term]) -> tuple[Term, Term]:
    """The one term that a move replaced, and the one that took its place."""
    (before,), (after,) = set(old) - set(new), set(new) - set(old)
    return before, after


def _move(source: Placed, target: Placed, given: Mapping[str, Any]) -> str:
    """Which of the four moves of §8.16.6 leads from *source* to *target*."""
    (old_ctx, old), (ctx, new) = source, target
    if old.join != new.join:
        return f"go through {_route(ctx)} instead of {_route(old_ctx)}"
    if old.where != new.where:
        had, has = set(_slot_atoms(old_ctx, old)), set(_slot_atoms(ctx, new))
        if has - had:
            return f"add a filter on {', '.join(has - had)}"
        gone = ", ".join(f"{n} {_literal(given[n])}" for n in had - has)
        return f"remove the filter {gone}"
    if old.group_by != new.group_by:
        before, after = _changed(old.group_by or (), new.group_by or ())
        return f"group by {_phrase(ctx, after)} instead of {_phrase(ctx, before)}"
    before, after = _changed(old.aggregates, new.aggregates)
    return (
        f"compute the {_aggregate(ctx, after)} instead of the {_aggregate(ctx, before)}"
    )


def _refuse_intents(g: Grounding) -> None:
    """An intent a snapshot question cannot carry is refused, never dropped."""

    def stated(result: object, *names: str) -> list[object]:
        get = result.get if isinstance(result, dict) else None
        found = (get(n) if get else getattr(result, n, None) for n in names)
        return [v for v in found if v is not None]

    temporal = stated(g.temporal, "mode", "property_", "window_type")
    period = period_words(g.temporal)
    if period is not None and is_dated(period, stated_filters(g.values)):
        temporal = []  # its dates are filters, and each option names them (D67)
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


def _binds_once(ctx: JoinCtx) -> bool:
    types = [t for _, t in ctx.aliases]
    return len(set(types)) == len(types)


def _simple_joins(space: Space) -> tuple[list[Route], bool]:
    """Joins that bind each node type once, in enumeration order (shortest
    first), and whether these are all of them."""

    def simple(join: Route) -> bool:
        return _binds_once(join_ctx(space, join))

    source = joins(space)
    found = list(
        islice(filter(simple, islice(source, MAX_JOINS_SCANNED)), MAX_JOINS + 1)
    )
    every = len(found) <= MAX_JOINS and next(source, None) is None
    return found[:MAX_JOINS], every


def _stating(req: _Request, routes: Sequence[Route]) -> list[Route]:
    """The routes that use every stated relation; there must be one."""
    found = [join for join in routes if states(join, req.relations)]
    if routes and not found:
        words = ", ".join(repr(r.words) for r in req.relations)
        raise NoCandidates(
            f"no route between {', '.join(req.types)} uses the relations in {words}",
            Refusal.UNSUPPORTED,
        )
    return found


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


def _no_anchor_set(types: Sequence[str], problems: Sequence[str]) -> NoCandidates:
    """An unconnected set or an unstated role breaks AS1 or AS2.  One type
    alone and more than MAX_ANCHORS (AS3) are limits of this space."""
    text = f"no question over {', '.join(types)}: {'; '.join(problems)}"
    for p in problems:
        if (rule := p.partition(":")[0]) in ("AS1", "AS2"):
            return NoCandidates(text, Refusal.REJECTED, rule)
    return NoCandidates(text, Refusal.UNSUPPORTED)


def _breaks_a_rule(refused: UnsupportedConstruct | NoCandidates) -> bool:
    return getattr(refused, "cause", None) is Refusal.REJECTED


def _no_question(
    types: Sequence[str], refused: Sequence[UnsupportedConstruct | NoCandidates]
) -> NoCandidates:
    """Why no Join has a question: rejected only if each one breaks a rule."""
    why = "; ".join(dict.fromkeys(map(str, refused)))
    text = f"no question over {', '.join(types)}: "
    text += why or "the anchors have no simple path"
    broken = [e for e in refused if _breaks_a_rule(e)]
    if not broken or len(broken) < len(refused):
        return NoCandidates(text, Refusal.UNSUPPORTED)
    return NoCandidates(text, Refusal.REJECTED, getattr(broken[0], "rule", None))


def _refuse_keys(ctx: JoinCtx, keys: Iterable[Term]) -> None:
    for key in keys:
        if not ctx.key_ok(key):
            bronze = ctx.space.bronze(ctx.alias_type[key[1]])
            rule = "MedallionLayer" if bronze else "DA2"
            why = (
                "its type is BRONZE" if bronze else "it is not conformed for the facts"
            )
            raise NoCandidates(
                f"{_phrase(ctx, key)} is no GroupBy key: {why} ({rule})",
                Refusal.REJECTED,
                rule,
            )


def _refuse_functions(space: Space, req: _Request) -> None:
    for (type_, prop), fns in req.stated.items():
        for fn in fns:
            refuse_function(space, type_, prop, fn)


def _summed(ctx: JoinCtx, refs: Iterable[Term]) -> frozenset[Term]:
    """Those of *refs* that are ADDITIVE: with no stated function, the total."""
    kinds = ((r, ctx.alias_type[r[1]]) for r in refs)
    return frozenset(r for r, t in kinds if is_additive(ctx.space, t, r[2]))


def _require_valid(ctx: JoinCtx, aggs: Iterable[Term]) -> None:
    for term in aggs:
        if not ctx.agg_ok(term):
            raise NoCandidates(
                f"the {_aggregate(ctx, term)} is not valid here", Refusal.REJECTED
            )


def _choice(ctx: JoinCtx, req: _Request, free: Sequence[Term]) -> _Choice:
    alias = {t: a for a, t in ctx.aliases}
    stated = {("prop", alias[t], p): fns for (t, p), fns in req.stated.items()}
    counted = tuple(("agg", "COUNT", ("node", alias[t])) for t in req.counted)
    _require_valid(ctx, (("agg", fn, r) for r, fns in stated.items() for fn in fns))
    _require_valid(ctx, counted)
    summed = _summed(ctx, set(free) - set(stated) if req.use_defaults else ())
    return _Choice(stated, summed, counted)


def _bands(
    ctx: JoinCtx, free: Sequence[Term], choice: _Choice
) -> Iterator[tuple[tuple[Term, ...], tuple[Term, ...]]]:
    """``(GroupBy, aggregates)`` pairs that use every ref of *free* once."""
    fns = {ref: _measure_fns(ctx, ref) for ref in free}
    for measures in _readings(ctx, [r for r in free if fns[r]]):
        if choice.stated.keys() <= set(measures):  # a stated measure is no key
            keys = sort_terms(r for r in free if r not in measures)
            for chosen in _aggregates(ctx, fns, measures, choice):
                yield keys, chosen


def _readings(ctx: JoinCtx, numeric: list[Term]) -> list[list[Term]]:
    """Which numeric refs are measures: a dimension's is one, then a key."""
    facts = [r for r in numeric if ctx.space.kind(ctx.alias_type[r[1]]) == "fact"]
    return [numeric] if facts == numeric else [numeric, facts]


def _aggregates(
    ctx: JoinCtx,
    fns: dict[Term, list[str]],
    measures: Sequence[Term],
    choice: _Choice,
) -> Iterator[tuple[Term, ...]]:
    """One set per function, each with the counts that were asked for."""
    if not measures and not choice.counted:
        yield from ((c,) for c in _counts(ctx))
        return
    sets = (
        sort_terms(
            [("agg", f, r) for r in measures for f in choice.fns(r, fn, fns[r])]
            + list(choice.counted)
        )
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
    if fn == "COUNT":
        return f"number of {_phrase(ctx, arg)} values"
    return f"{_TOTALS[fn]} {_phrase(ctx, arg)}"


def _literal(value: Scalar | None) -> str:
    if value is None:
        return "(a value to state)"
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
    bindings: Mapping[Term, Scalar | None],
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
