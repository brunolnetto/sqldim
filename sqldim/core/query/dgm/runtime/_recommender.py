"""The recommender runtime of §11.10 over the three layers of §7.1.

:class:`RuntimeRecommender` is the ``recommender`` of ``DGMRuntime``:

* :meth:`~RuntimeRecommender.top_k_candidates` — questions from the
  :class:`QuestionSpace` (Layer 1: drawn from ``Q_valid`` over the schema),
  each decoded to a plan IR, kept only if its filters are BDD-feasible
  (Layer 2), priced by the :class:`CostModel` and ordered by the space's rank
  then cost (Layer 3).  Candidates are plan IR, never SQL templates.
* :meth:`~RuntimeRecommender.refinements` — the gate's
  :class:`RefinementProvider` (§6.3 C1): single descent steps that add one
  conjunct to the B1 filter of a single-leaf question and are BDD-valid.
* :meth:`~RuntimeRecommender.clarification_options` — the options of the
  gate's ``CLARIFY`` decision for a plan, as candidates.  They are exactly the
  options the gate admitted under C1–C3; the recommender adds none.

:class:`DeclaredQuestionSpace` is a :class:`QuestionSpace` over questions
and refinement atoms the host declares; ``LatticeQuestionSpace``
(:mod:`._lattice_space`) draws them from the question lattice.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from typing import Any, Protocol, TypeVar

from sqldim.core.query.dgm.planner._gate import (
    ClarifyDecision,
    ClarifyOption,
    ExecutionBudget,
    ExecutionGate,
    Refinement,
    cost_total,
)
from sqldim.core.query.dgm.planner._ir import (
    BandQuery,
    Compare,
    Compose,
    Conj,
    DrillAcross,
    Fragment,
    Join,
    Literal,
    PlanIdentityUnavailable,
    PlanIR,
    PlanNode,
    Pred,
)
from sqldim.core.query.dgm.planner._ir_identity import dag_hash
from sqldim.core.query.dgm.planner._targets import ExportPlan
from sqldim.core.query.dgm.runtime._bdd import PredicateBDD
from sqldim.core.query.dgm.runtime._dag import CostModel, PlanRefLike, QueryDAG
from sqldim.core.query.dgm.runtime._errors import (
    InvalidRuntimeArgument,
    NoCandidates,
    Refusal,
    NotConfigured,
    UnsupportedOperation,
)
from sqldim.core.query.dgm.runtime._functions import GroundedFunction
from sqldim.core.query.dgm.runtime._relations import GroundedRelation
from sqldim.core.query.dgm.runtime._spec import (
    band_coverage,
    decode_pred,
    decode_spec,
    encode_spec,
    spec_hash,
)
from sqldim.core.query.dgm.runtime._periods import (
    HOW_TO_STATE,
    stated_filters,
    undated_period,
)
from sqldim.core.query.dgm.runtime._values import GroundedValue, occurs

__all__ = [
    "Grounding",
    "ProposedQuestion",
    "Neighbour",
    "Neighbourhood",
    "Listing",
    "QuestionSpace",
    "QuestionCandidate",
    "RefinementAtom",
    "DeclaredQuestion",
    "DeclaredQuestionSpace",
    "RuntimeRecommender",
]


# ---------------------------------------------------------------------------
# Types
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Grounding:
    """What candidate generation is grounded in (§11.10 agents 1–3)."""

    utterance_version: int
    resolved: tuple[tuple[str, str], ...]  # (alias, prop)
    node_aliases: Mapping[str, str]  # NL term → alias
    temporal: Any = None
    compositional: Any = None
    values: tuple[GroundedValue, ...] = ()  # what the user stated (ADR 0015)
    functions: tuple[GroundedFunction, ...] = ()  # stated, never replaced
    use_defaults: bool = False  # sum an additive measure with no function (D58)
    relations: tuple[GroundedRelation, ...] = ()  # stated between types (D65)

    @property
    def aliases(self) -> frozenset[str]:
        return (
            frozenset(a for a, _ in self.resolved)
            | frozenset(self.node_aliases.values())
            | frozenset(v.alias for v in self.values)
            | frozenset(f.alias for f in self.functions)
        )


@dataclass(frozen=True)
class ProposedQuestion:
    """A question proposed by a :class:`QuestionSpace`; lower rank first.

    *point* is the question's ``(q, π)`` (§8.15) as JSON data, for a space that
    has one: ``skeleton``, ``parameters`` (the value of each slot by name) and
    ``columns`` (the key or aggregate each result column holds).  *assumed*
    names what a default filled in, because the user did not state it, and
    *unsaid* what its route needs that the words do not state (D65).
    """

    spec: Mapping[str, object]
    description: str
    rank: int = 0
    point: Mapping[str, Any] | None = None
    assumed: tuple[str, ...] = ()
    unsaid: tuple[str, ...] = ()


T = TypeVar("T")


class Listing(list[T]):
    """A list of questions that says what it leaves out.

    ``total`` counts the questions found, which may be more than are listed.
    ``complete`` is false when the search itself stopped at a limit, so that
    questions may exist that were never counted.
    """

    def __init__(
        self, items: Iterable[T], *, total: int | None = None, complete: bool = True
    ) -> None:
        super().__init__(items)
        self.total = len(self) if total is None else total
        self.complete = complete


@dataclass(frozen=True)
class Neighbour:
    """A question one structural move (§8.16.6) away from another.

    ``question`` is ``None`` while a parameter slot is in ``needs``: the move
    added a filter, and only the user has its value.
    """

    question_key: str  # of the skeleton, as in §12.7
    move: str
    description: str
    skeleton: list[Any]
    parameters: Mapping[str, Any]  # slot → value, None for one in ``needs``
    needs: tuple[str, ...]
    question: ProposedQuestion | None
    cost_estimate: float | None = None


@dataclass(frozen=True)
class Neighbourhood:
    """The valid questions one move from ``source``.

    ``not_offered`` counts those that are valid but have no lowering here.
    """

    source: ProposedQuestion
    neighbours: tuple[Neighbour, ...]
    not_offered: int
    source_cost: float | None = None


class QuestionSpace(Protocol):
    def questions(self, grounding: Grounding) -> Sequence[ProposedQuestion]:
        """Questions of ``Q_valid`` that use the grounded aliases and values.

        A question that does not apply one of the values is not returned.  A
        space that stops at a limit says so with a :class:`Listing`.
        """
        ...

    def refinements(self, ir: PlanIR) -> Sequence[ProposedQuestion]:
        """Single descent steps from the question *ir* in ``L(G_AB)``."""
        ...

    def with_parameter(
        self, point: Mapping[str, Any], parameter: str, value: object
    ) -> ProposedQuestion:
        """The question of *point* with one parameter at *value* in ``Π_valid(q)``."""
        ...

    def neighbourhood(self, point: Mapping[str, Any]) -> Neighbourhood:
        """The questions of ``Q_valid`` one structural move from *point*."""
        ...


@dataclass(frozen=True)
class QuestionCandidate:
    """§11.10 ``QueryCandidate`` plus what a CLARIFY option adds."""

    candidate_id: str
    spec: dict
    description: str
    band_coverage: list[str]
    cost_estimate: float
    kind: str = "QUESTION"  # QUESTION | REFINEMENT | SUBSTITUTION
    substitution: str | None = None
    warning: str | None = None
    point: dict | None = None
    assumed: tuple[str, ...] = ()
    unsaid: tuple[str, ...] = ()

    def to_dict(self) -> dict:
        return {
            "candidate_id": self.candidate_id,
            "spec": self.spec,
            "description": self.description,
            "band_coverage": list(self.band_coverage),
            "cost_estimate": self.cost_estimate,
            "kind": self.kind,
            "substitution": self.substitution,
            "warning": self.warning,
            "point": self.point,
            "assumed": list(self.assumed),
            "unsaid": list(self.unsaid),
        }


# ---------------------------------------------------------------------------
# Grounding from agent results
# ---------------------------------------------------------------------------


def _field(obj: object, name: str) -> Any:
    if isinstance(obj, Mapping):
        if name not in obj:
            raise InvalidRuntimeArgument(f"grounding result has no {name!r}")
        return obj[name]
    if not hasattr(obj, name):
        raise InvalidRuntimeArgument(f"grounding result has no {name!r}")
    return getattr(obj, name)


def _version(obj: object, what: str) -> int:
    v = _field(obj, "utterance_version")
    if isinstance(v, bool) or not isinstance(v, int):
        raise InvalidRuntimeArgument(f"{what}.utterance_version must be an int")
    return v


def _value(mention: object) -> GroundedValue:
    ref = _field(mention, "ref")
    return GroundedValue(
        str(_field(ref, "alias")),
        str(_field(ref, "prop")),
        str(_field(mention, "op")),
        str(_field(mention, "words")),
        _field(mention, "value"),
    )


def _function(mention: object) -> GroundedFunction:
    prop = _field(mention, "prop")
    return GroundedFunction(
        str(_field(mention, "alias")),
        None if prop is None else str(prop),
        str(_field(mention, "fn")),
        str(_field(mention, "words")),
    )


def _relation(mention: object) -> GroundedRelation:
    labels = tuple(map(str, _field(mention, "labels")))
    return GroundedRelation(labels, str(_field(mention, "words")))


def _stated(entity: object, name: str) -> Sequence[object]:
    """The mentions in *name*; a result without the field states none."""
    get = entity.get if isinstance(entity, Mapping) else None
    return (get(name) if get else getattr(entity, name, None)) or ()


def _refuse_unknown(
    unresolved: list[str], temporal: object, values: Iterable[GroundedValue]
) -> None:
    """Refuse a term that nothing explains, and a period without dates (D67).

    The entity agent may list the words of that period too: they are explained.
    """
    period = undated_period(temporal, stated_filters(values))
    unknown = [t for t in unresolved if period is None or not occurs(t, period)]
    if unknown:
        raise NoCandidates(
            f"terms {unknown} are unresolved; they are asked back, not guessed",
            Refusal.UNINTERPRETABLE,
        )
    if period is not None:
        raise NoCandidates(
            f"{period!r} has no dates; {HOW_TO_STATE}",
            Refusal.UNDERSPECIFIED,
            missing=("period",),
        )


def _grounding(
    entity: object, temporal: object, compositional: object, use_defaults: bool
) -> Grounding:
    if entity is None or temporal is None or compositional is None:
        raise InvalidRuntimeArgument(
            "candidate generation needs the entity, temporal and compositional results"
        )
    versions = {
        _version(entity, "entity_result"),
        _version(temporal, "temporal_result"),
        _version(compositional, "compositional"),
    }
    if len(versions) != 1:
        raise InvalidRuntimeArgument(
            f"grounding results are of different utterance versions {sorted(versions)}"
        )
    values = tuple(_value(v) for v in _field(entity, "values"))
    _refuse_unknown(list(_field(entity, "unresolved")), temporal, values)
    resolved = tuple(
        (str(_field(r, "alias")), str(_field(r, "prop")))
        for r in _field(entity, "resolved")
    )
    aliases = dict(_field(entity, "node_aliases"))
    return Grounding(
        versions.pop(),
        resolved,
        aliases,
        temporal,
        compositional,
        values,
        tuple(map(_function, _stated(entity, "functions"))),
        use_defaults,
        tuple(map(_relation, _stated(entity, "relations"))),
    )


# ---------------------------------------------------------------------------
# Descent steps
# ---------------------------------------------------------------------------


def _conjuncts(p: Pred | None) -> tuple[Pred, ...]:
    if p is None:
        return ()
    return p.preds if isinstance(p, Conj) else (p,)


def _is_descent(base: PlanNode, refined: PlanNode, bdd: PredicateBDD) -> bool:
    """*refined* adds exactly one conjunct to the B1 filter of *base* (C1)."""
    if not isinstance(base, BandQuery) or not isinstance(refined, BandQuery):
        return False
    old, new = list(_conjuncts(base.where)), list(_conjuncts(refined.where))
    if len(new) != len(old) + 1:
        return False
    rest = list(new)
    for p in old:
        if p not in rest:
            return False
        rest.remove(p)
    same_shape = replace(refined, where=base.where) == base
    return (
        same_shape
        and bdd.satisfiable(refined.where)
        and not bdd.equivalent(refined.where, base.where)
    )


def _score(n: Neighbour) -> tuple[bool, float, str]:
    return n.cost_estimate is None, n.cost_estimate or 0.0, n.question_key


def _feasible(ir: PlanIR, bdd: PredicateBDD) -> bool:
    """No leaf filter is contradictory by Boolean structure (§7.1 Layer 2)."""
    stack: list[PlanNode] = [ir.root]
    while stack:
        n = stack.pop()
        if isinstance(n, Compose):
            stack += [n.left, n.right]
        elif isinstance(n, DrillAcross):
            if not bdd.satisfiable(n.having):
                return False
            stack += list(n.branches)
        elif not all(bdd.satisfiable(p) for p in (n.where, n.having, n.qualify)):
            return False
    return True


# ---------------------------------------------------------------------------
# RuntimeRecommender
# ---------------------------------------------------------------------------


class RuntimeRecommender:
    """``recommender`` of §11.10; also the gate's :class:`RefinementProvider`.

    The gate that :meth:`clarification_options` consults is attached after
    construction (:meth:`attach_gate`), because the gate itself is built with
    this recommender as its refinement provider.
    """

    def __init__(
        self, *, dag: QueryDAG, space: QuestionSpace, cost_model: CostModel
    ) -> None:
        for name, dep in (("dag", dag), ("space", space), ("cost_model", cost_model)):
            if dep is None:
                raise NotConfigured(f"RuntimeRecommender needs a {name}")
        self._dag = dag
        self._space = space
        self._cost_model = cost_model
        self._gate: ExecutionGate | None = None
        self._described: dict[str, str] = {}  # dag_hash → refinement description

    def attach_gate(self, gate: ExecutionGate) -> None:
        if self._gate is not None:
            raise InvalidRuntimeArgument("a gate is already attached")
        self._gate = gate

    # -- pricing -----------------------------------------------------------

    def _priced(self, plan: ExportPlan) -> ExportPlan:
        est = self._cost_model.estimate(plan)
        if est.cost is None:
            raise UnsupportedOperation(
                "the cost model gives no estimate for a candidate; an unpriced "
                "candidate is not offered"
            )
        plan.cost_estimate = est.cost
        plan.estimated_rows = est.rows
        return plan

    def _candidate(
        self, p: ProposedQuestion, bdd: PredicateBDD
    ) -> tuple[str, QuestionCandidate] | None:
        qs = decode_spec(p.spec)
        if not _feasible(qs.ir, bdd):
            return None
        key = self._dag.key_for_spec(p.spec)
        plan = self._priced(ExportPlan.from_ir(qs.ir, self._dag.query_target))
        assert plan.cost_estimate is not None
        canon = encode_spec(qs.ir, qs.params)
        return key, QuestionCandidate(
            spec_hash(canon),
            canon,
            p.description,
            band_coverage(qs.ir),
            cost_total(plan.cost_estimate),
            point=None if p.point is None else dict(p.point),
            assumed=p.assumed,
            unsaid=p.unsaid,
        )

    # -- top_k_candidates ----------------------------------------------------

    def top_k_candidates(
        self,
        *,
        entity_result: object,
        temporal_result: object,
        compositional: object,
        k: int,
        page: int = 0,
        use_defaults: bool = False,
    ) -> Listing[QuestionCandidate]:
        """Page *page* of the *k* best feasible questions for the grounding.

        *use_defaults* fills a part the user did not state with its authorised
        default (D58); each question says so in ``assumed``.
        """
        if isinstance(k, bool) or not isinstance(k, int) or k < 1:
            raise InvalidRuntimeArgument(f"k must be a positive int, got {k!r}")
        if isinstance(page, bool) or not isinstance(page, int) or page < 0:
            raise InvalidRuntimeArgument(
                f"page must be a non-negative int, got {page!r}"
            )
        g = _grounding(entity_result, temporal_result, compositional, use_defaults)
        if not g.aliases:
            raise NoCandidates(
                "nothing was resolved; there is no question to propose",
                Refusal.UNINTERPRETABLE,
            )
        proposed = self._space.questions(g)
        ranked = self._ranked(proposed)
        items = ranked[page * k : (page + 1) * k]
        if not items:
            raise NoCandidates(
                "no feasible question for this grounding"
                if page == 0
                else f"no candidates beyond page {page - 1}"
            )
        complete = getattr(proposed, "complete", True)
        return Listing(items, total=len(ranked), complete=complete)

    def _ranked(self, proposals: Sequence[ProposedQuestion]) -> list[QuestionCandidate]:
        bdd = PredicateBDD()
        best: dict[str, tuple[tuple[int, float, int], QuestionCandidate]] = {}
        for i, p in enumerate(proposals):
            got = self._candidate(p, bdd)
            if got is None:
                continue
            key, cand = got
            order = (p.rank, cand.cost_estimate, i)
            if key not in best or order < best[key][0]:  # one per question
                best[key] = (order, cand)
        return [c for _, c in sorted(best.values(), key=lambda pair: pair[0])]

    # -- parametric moves ----------------------------------------------------

    def with_parameter(
        self, point: Mapping[str, Any], parameter: str, value: object
    ) -> ProposedQuestion:
        """The question of *point* with one parameter changed (§8.15)."""
        return self._space.with_parameter(point, parameter, value)

    # -- structural moves ----------------------------------------------------

    def explore(self, point: Mapping[str, Any]) -> Neighbourhood:
        """The neighbours of *point* (§8.16.6), cheapest first, then by key.

        The score is the estimated cost (§7.1 Layer 3).  A neighbour that still
        needs a value cannot be priced and comes after those that are.
        """
        found = self._space.neighbourhood(point)
        bdd, scored = PredicateBDD(), []
        for n in found.neighbours:
            if n.question is None:
                scored.append(n)
            elif (got := self._candidate(n.question, bdd)) is not None:
                scored.append(replace(n, cost_estimate=got[1].cost_estimate))
        source = self._candidate(found.source, bdd)
        return replace(
            found,
            neighbours=tuple(sorted(scored, key=_score)),
            source_cost=None if source is None else source[1].cost_estimate,
        )

    # -- RefinementProvider --------------------------------------------------

    def refinements(
        self, plan: ExportPlan, budget: ExecutionBudget
    ) -> list[Refinement]:
        """Single BDD-valid descent steps from *plan*, priced (§6.3 C1)."""
        if plan.ir is None:
            raise PlanIdentityUnavailable("a plan without IR has no refinements")
        proposals = self._space.refinements(plan.ir)
        if not proposals:
            return []
        if not isinstance(plan.ir.root, BandQuery) or plan.ir.ctes:
            raise UnsupportedOperation(
                "refinement of a composed question is not validated in this version"
            )
        bdd = PredicateBDD()
        out = []
        for i, p in enumerate(proposals):
            refined = decode_spec(p.spec).ir
            if refined.ctes or not _is_descent(plan.ir.root, refined.root, bdd):
                raise UnsupportedOperation(
                    f"proposal {p.description!r} is not a single BDD-valid descent step"
                )
            priced = self._priced(ExportPlan.from_ir(refined, plan.query_target))
            self._described[dag_hash(refined)] = p.description
            out.append(Refinement(plan=priced, rank=p.rank * len(proposals) + i))
        return out

    # -- clarification_options -----------------------------------------------

    def _option(self, o: ClarifyOption, params: dict) -> QuestionCandidate:
        spec = self._dag.spec_for_plan(o.plan, params)
        assert o.plan.ir is not None
        if o.substitution is not None:
            description = o.warning or ""
            sub: str | None = o.substitution.value
        else:
            description = self._described.get(dag_hash(o.plan.ir), "")
            sub = None
        if not description:
            raise UnsupportedOperation("a clarification option has no description")
        return QuestionCandidate(
            spec_hash(spec),
            spec,
            description,
            band_coverage(o.plan.ir),
            cost_total(o.cost),
            o.kind.value,
            sub,
            o.warning,
        )

    def clarification_options(
        self, plan: PlanRefLike, *, budget: ExecutionBudget
    ) -> list[QuestionCandidate]:
        """The gate's CLARIFY options for *plan* (C1–C3 of §6.3), as candidates."""
        if self._gate is None:
            raise NotConfigured("no gate is attached to the recommender")
        decision = self._gate.gate(self._dag.plan_for(plan), budget)
        if not isinstance(decision, ClarifyDecision):
            raise NoCandidates(
                f"the gate returned {decision.kind.value}, not CLARIFY; there "
                "are no clarification options"
            )
        params = self._dag.params_for(plan.question_key)
        return [self._option(o, params) for o in decision.options]


# ---------------------------------------------------------------------------
# DeclaredQuestionSpace
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class DeclaredQuestion:
    spec: Mapping[str, object]
    description: str


@dataclass(frozen=True)
class RefinementAtom:
    """A predicate (spec form) that narrows a question that binds ``alias``."""

    alias: str
    pred: Mapping[str, object]
    description: str


def _aliases(ir: PlanIR) -> frozenset[str]:
    out: set[str] = set()
    stack: list[PlanNode] = [ir.root]
    while stack:
        n = stack.pop()
        if isinstance(n, Compose):
            stack += [n.left, n.right]
        else:
            out |= {s.alias for s in n.scans()}
    return frozenset(out)


def _computed(sql: str, f: GroundedFunction) -> bool:
    """*sql* is the aggregate *f* states, written over ``alias.prop``."""
    if f.prop is not None:
        return sql == f"{f.fn}({f.alias}.{f.prop})"
    return re.fullmatch(rf"COUNT\((DISTINCT )?{f.alias}\.\w+\)", sql) is not None


def _computes(
    spec: Mapping[str, object], functions: Sequence[GroundedFunction]
) -> bool:
    """Every stated function is an aggregate of the question."""
    if not functions:
        return True
    root = decode_spec(spec).ir.root
    if not isinstance(root, BandQuery):
        return False
    have = [fragment.sql for _, fragment in root.aggregates]
    return all(any(_computed(sql, f) for sql in have) for f in functions)


def _applies(spec: Mapping[str, object], values: Sequence[GroundedValue]) -> bool:
    """Every value is a conjunct of the question's B1 filter."""
    if not values:
        return True
    root = decode_spec(spec).ir.root
    if not isinstance(root, BandQuery):
        return False
    have = _conjuncts(root.where)
    return all(
        Compare(Fragment(f"{v.alias}.{v.prop}"), v.op, Literal(v.value)) in have
        for v in values
    )


@dataclass
class DeclaredQuestionSpace:
    """A :class:`QuestionSpace` over host-declared questions and atoms.

    ``questions`` returns, in declaration order, every declared question that
    binds all grounded aliases.  ``refinements`` conjoins each declared atom
    whose alias the question's anchor or joins bind, and that is not already a
    conjunct, to the question's B1 filter.  Every declaration is decoded at
    construction, so a malformed one fails there.

    A value the user stated is applied when the declared question has it as a
    conjunct of its B1 filter, written as ``alias.prop``; a question without
    it is not returned.  Nor is one that does not compute a function the user
    stated, written as ``FN(alias.prop)``.
    """

    questions_declared: Sequence[DeclaredQuestion] = ()
    atoms: Sequence[RefinementAtom] = ()
    _decoded: list[tuple[DeclaredQuestion, frozenset[str]]] = field(
        init=False, default_factory=list
    )

    def __post_init__(self) -> None:
        for q in self.questions_declared:
            self._decoded.append((q, _aliases(decode_spec(q.spec).ir)))
        for a in self.atoms:
            decode_pred(a.pred, frozenset({a.alias}))

    def questions(self, grounding: Grounding) -> list[ProposedQuestion]:
        need = grounding.aliases
        return [
            ProposedQuestion(q.spec, q.description, i)
            for i, (q, bound) in enumerate(self._decoded)
            if need <= bound
            and _applies(q.spec, grounding.values)
            and _computes(q.spec, grounding.functions)
        ]

    def with_parameter(
        self, point: Mapping[str, Any], parameter: str, value: object
    ) -> ProposedQuestion:
        """Refused: a declared question states no parameters, only its plan."""
        raise UnsupportedOperation("a declared question has no parameters to vary")

    def neighbourhood(self, point: Mapping[str, Any]) -> Neighbourhood:
        """Refused: declared questions are a list, with no moves between them."""
        raise UnsupportedOperation("a declared question has no structural moves")

    def refinements(self, ir: PlanIR) -> list[ProposedQuestion]:
        root = ir.root
        if not isinstance(root, BandQuery) or ir.ctes:
            return []
        joins = [j for j in root.joins if isinstance(j, Join)]
        if len(joins) != len(root.joins):  # no atom is declared for a Repeat
            return []
        scope = frozenset([root.anchor.alias, *(j.scan.alias for j in joins)])
        base = _conjuncts(root.where)
        out = []
        for i, a in enumerate(self.atoms):
            if a.alias not in scope:
                continue
            atom = decode_pred(a.pred, scope)
            if atom in base:
                continue
            refined = replace(root, where=Conj((*base, atom)))
            out.append(
                ProposedQuestion(encode_spec(PlanIR(root=refined)), a.description, i)
            )
        return out
