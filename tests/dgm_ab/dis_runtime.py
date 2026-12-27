"""How each DIS case is put to ``sqldim`` (AB-07, #207).

A request goes to its contract tool through the dispatcher of the supervisor.  A
question about the space goes to ``QuestionLattice``, and one that runs goes to
``LatticeQuestionSpace``.  The rules of ``sem_runtime.py`` hold here too: the adapter
does not read the expected answer, does not compute part of an answer, and says with
:func:`absent` that there is no construct for what is asked.

``dgm_explore_from`` and ``dgm_sensitivity_sweep`` start from a result of
``dgm_query``, which needs a language model.  That model is scripted here: it says
which properties the words name, and the runtime does the rest.
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import re
from collections.abc import Callable, Iterable, Sequence
from typing import Any

from sqldim.core.query.dgm.annotations import (
    AnnotationSigma,
    Degenerate,
    Grain,
    GrainKind,
    Hierarchy,
)
from sqldim.core.query.dgm.lattice import QuestionLattice, Skeleton
from sqldim.core.query.dgm.lattice._skeleton import TRUE_FILTER
from sqldim.core.query.dgm.nl.supervisor._auth import Action
from sqldim.core.query.dgm.nl.supervisor._dispatch import execute_tool
from sqldim.core.query.dgm.nl.supervisor._kb import SQLiteKnowledgeBase, tenant_handle
from sqldim.core.query.dgm.nl.supervisor._schemas import DEFAULT_POLICY
from sqldim.core.query.dgm.nl.supervisor._tools import build_registry
from sqldim.core.query.dgm.nl.supervisor._tools_lattice import (
    LatticeMoveGraph,
    SkeletonIndex,
)
from sqldim.core.query.dgm.nl.supervisor._tools_query import ContractQueryTool
from sqldim.core.query.dgm.nl.supervisor._types import (
    ToolCallRequest,
    ToolCallResult,
    ToolErrorKind,
)
from sqldim.core.query.dgm.nl.supervisor._validation import bind_plan
from sqldim.core.query.dgm.planner import ExportPlan
from sqldim.core.query.dgm.planner._targets import QueryTarget
from sqldim.core.query.dgm.recommender import DGMRecommender
from sqldim.core.query.dgm.runtime import (
    GroundedEntityRegistry,
    GroundedValue,
    Grounding,
    LatticeQuestionSpace,
    NoCandidates,
    Refusal,
    SchemaVocabulary,
    decode_spec,
)
from tests.dgm_ab import fixtures
from tests.dgm_ab.fixtures import Fixture
from tests.dgm_ab.schema import Case, Error, Rejected
from tests.dgm_ab.schema import Unsupported as UnsupportedOutcome
from tests.dgm_ab.sem_runtime import _kind, _refusal, _Source, absent, answer
from tests.supervisor._fakes import auth, plan, step, tool_context
from tests.supervisor.test_query_tool import script

TENANT = "t1"
GRANTS = {"shop": {Action.READ}}

# --------------------------------------------------------------------------
# Errors to outcomes
# --------------------------------------------------------------------------

RULE_OF: tuple[tuple[str, str], ...] = (
    (
        r"\bat least (two|2) anchors|\btwo anchors or more",
        "not an anchor set (AS1–AS3)",
    ),
    (r"^values outside the domain of", "a value outside `Π_valid(q)`"),
)


def rule_of(message: str) -> str | None:
    """The rule that a message names.  One that names several names none."""
    named = set(re.findall(r"\bAS[1-3](?=:)", message))
    if len(named) == 1:
        return named.pop()
    return next((rule for text, rule in RULE_OF if re.search(text, message)), None)


class ToolRefused(Exception):
    """A tool that did not succeed."""

    def __init__(self, error: Any) -> None:
        problems = [str(p) for p in error.context.get("problems", ())]
        super().__init__("; ".join([error.message, *problems]))
        self.error = error


_NOT_BUILT = frozenset({ToolErrorKind.UNSUPPORTED, ToolErrorKind.NOT_IMPLEMENTED})


def _outcome(exc: Exception) -> Any:
    message = str(exc)
    if isinstance(exc, ToolRefused):
        kind = exc.error.kind
        if kind in _NOT_BUILT:
            return UnsupportedOutcome(feature=message, error_type=kind.value)
        if kind is ToolErrorKind.INVALID_ARGUMENTS:
            return Rejected(rule=rule_of(message), message=message)
        return Error(stage="execution", error_type=kind.value, message=message)
    if isinstance(exc, NoCandidates) and exc.cause is Refusal.UNSUPPORTED:
        return UnsupportedOutcome(feature=message, error_type="NoCandidates")
    return _refusal(exc)


# --------------------------------------------------------------------------
# Tools
# --------------------------------------------------------------------------


def _call(
    fixture: Fixture,
    tool: str,
    arguments: dict[str, Any],
    registry: Any = None,
    source: ToolCallResult | None = None,
    kb: Any = None,
) -> dict[str, Any]:
    """The data of one call, through the dispatcher and with the grants of a user.
    With a language model, the registry also has the tools that start from a result."""
    registry = registry or build_registry(model=script().model)
    asked: ToolCallRequest = step("s", tool, arguments, fraction=1.0)
    if source is None:
        bound, errors = bind_plan(plan(asked))
        if errors:
            raise ValueError(errors)
        asked = bound.steps[0]
    else:
        asked = asked.model_copy(update={"depends_on": ["q"], "datasets": ["shop"],
                                         "idempotency_key": "s"})  # fmt: skip
    ctx = tool_context(auth(GRANTS, tenant=TENANT), _Source(fixture))  # type: ignore[arg-type]
    ctx = dataclasses.replace(ctx, results={"q": source} if source else {}, kb=kb)
    return _data(asyncio.run(execute_tool(asked, registry, ctx)))


def _data(result: ToolCallResult) -> dict[str, Any]:
    if result.error is not None:
        raise ToolRefused(result.error)
    assert result.data is not None
    return result.data


def _table(names: str, rows: Iterable[Sequence[Any]]) -> Any:
    """A table with stated columns, ``name:type``."""
    columns = [c.split(":") for c in names.split()]
    return answer([n for n, _ in columns], [k for _, k in columns], list(rows))


# --------------------------------------------------------------------------
# Building blocks
# --------------------------------------------------------------------------

Build = Callable[[Fixture, dict[str, Any]], Any]
BUILDERS: dict[str, Build] = {}
"""How each need is asked: by capability (without ``DIS-``) and need.  The second
argument is what the request states; a formal question states nothing here."""


def asks(*needs: str) -> Callable[[Build], Build]:
    def add(build: Build) -> Build:
        for need in needs:
            assert need not in BUILDERS, need
            BUILDERS[need] = build
        return build

    return add


def lattice(f: Fixture) -> QuestionLattice:
    limits = DEFAULT_POLICY
    return QuestionLattice(
        f.model, max_anchors=limits.max_anchors, max_hops=limits.max_enum_hops
    )


# --------------------------------------------------------------------------
# Anchor sets, vocabulary, enumeration
# --------------------------------------------------------------------------


def _scope(f: Fixture, *anchors: str) -> Any:
    found = lattice(f).space(anchors, max_hops=2).nodes
    return _table("node_type:text", [(n,) for n in found])


@asks("ANCHORS/connected")
def _(f: Fixture, asked: dict[str, Any]) -> Any:
    return _scope(f, "Customer", "Product", "Date")


@asks("ANCHORS/roles")
def _(f: Fixture, asked: dict[str, Any]) -> Any:
    return _scope(f, "Date@ordered_on", "Date@promised_on")


@asks(
    "ANCHORS/unconnected", "ANCHORS/too-far", "ANCHORS/missing-role",
    "ANCHORS/too-many", "ENUMERATION/one-anchor", "ENUMERATION/prefix",
)  # fmt: skip
def _(f: Fixture, asked: dict[str, Any]) -> Any:
    data = _call(f, "dgm_what_can_i_answer", asked)
    questions = data["questions"]
    first, second = (q["skeleton"].split(" | ", 2)[2] for q in questions[:2])
    different = len({q["question_key"] for q in questions})
    return _table(
        "listed:integer different:integer first:text second:text complete:boolean",
        [(len(questions), different, first, second, data["complete"])],
    )


@asks("VOCABULARY/six-vocabularies", "VOCABULARY/no-edges")
def _(f: Fixture, asked: dict[str, Any]) -> Any:
    data = _call(f, "dgm_map_analytical_space", asked)
    held, sizes = data["vocabularies"], data["sizes"]
    rows = [(v, sizes[v]) for v in ("V_N", "V_E", "V_P", "V_Pred", "V_Op")]
    families = {p.partition(".")[0] for p in held["V_Par"]}
    rows += [("V_Par", len(families)), ("anchor sets", len(data["anchor_sets"]))]
    return _table("vocabulary:text size:integer", rows)


@asks("VOCABULARY/grounded-utterance")
def _(f: Fixture, asked: dict[str, Any]) -> Any:
    _call(f, "dgm_map_analytical_space", asked)
    return absent("a reader of the grounding answer in this adapter")


@asks("ENUMERATION/exhausted")
def _(f: Fixture, asked: dict[str, Any]) -> Any:
    return absent(
        "a list of a whole domain: the smallest one has 2^16 conditions, and "
        f"dgm_what_can_i_answer lists {DEFAULT_POLICY.max_enum_questions} questions"
    )


# --------------------------------------------------------------------------
# Membership
# --------------------------------------------------------------------------

Term = tuple[Any, ...]


@dataclasses.dataclass(frozen=True)
class Asked:
    """Questions over one Join; ``offers`` says whether one is in ``Q_valid``."""

    space: QuestionLattice
    top: Skeleton
    alias: dict[str, str]
    """The alias of each node type of the Join."""

    def ref(self, name: str) -> Term:
        type_, _, prop = name.partition(".")
        if not prop:
            return ("node", self.alias[type_])
        return ("prop", self.alias[type_], prop)

    def offers(self, *aggs: tuple[str, str], by: tuple[str, ...] = ()) -> bool:
        terms = tuple(("agg", fn, self.ref(arg)) for fn, arg in aggs)
        keys = tuple(map(self.ref, by))
        return any(
            self.space.contains(
                dataclasses.replace(self.top, band2=(keys, order, TRUE_FILTER))
            )
            for order in {terms, terms[::-1]}  # the canonical order of the two
        )


def asked_over(f: Fixture, *anchors: str) -> Asked:
    """The first question over the anchors: the Join of one hop, and nothing else."""
    space = lattice(f)
    first = next(iter(space.enumerate(anchors, max_hops=1))).skeleton
    names = {name: f"a{i}" for i, name in enumerate(first.anchors, 1)}
    return Asked(space, first, names)


AGG_FN = ("SUM", "COUNT", "AVG", "MIN", "MAX", "PROD")


def _functions(asked: Asked, measure: str, by: tuple[str, ...] = ()) -> Any:
    found = [(f,) for f in AGG_FN if asked.offers((f, measure), by=by)]
    return _table("function:text", found)


@asks("ADDITIVITY/additive")
def _(f: Fixture, asked: dict[str, Any]) -> Any:
    return _functions(asked_over(f, "OrderLine", "Product"), "OrderLine.revenue")


@asks("ADDITIVITY/non-additive")
def _(f: Fixture, asked: dict[str, Any]) -> Any:
    return _functions(asked_over(f, "OrderLine", "Product"), "OrderLine.unit_price")


@asks("ADDITIVITY/semi-additive")
def _(f: Fixture, asked: dict[str, Any]) -> Any:
    over = asked_over(f, "InventorySnapshot", "Product")
    return _functions(over, "InventorySnapshot.on_hand", ("Product.brand",))


def _properties(f: Fixture, *types: str) -> list[str]:
    return [f"{n.name}.{p}" for n in f.model.node_types if n.name in types
            for p in n.properties]  # fmt: skip


@asks("ADDITIVITY/factless")
def _(f: Fixture, asked: dict[str, Any]) -> Any:
    over = asked_over(f, "Carrier", "DeliveryEvent")
    arguments = ["DeliveryEvent", *_properties(f, "DeliveryEvent")]
    found = [(fn, x) for x in arguments for fn in AGG_FN if over.offers((fn, x))]
    return _table("function:text argument:text", found)


@asks("ADDITIVITY/bronze")
def _(f: Fixture, asked: dict[str, Any]) -> Any:
    over = asked_over(f, "Product", "Supplier")
    known = _properties(f, "Product", "Supplier")
    found = [(k,) for k in known if over.offers(("COUNT", "Product"), by=(k,))]
    return _table("key:text", found)


@asks("ADDITIVITY/conformed")
def _(f: Fixture, asked: dict[str, Any]) -> Any:
    space = lattice(f)
    anchors = space.space(("OrderLine", "ReturnLine"), max_hops=2).anchor_names
    through = (("Customer", "placed", "OrderLine", "-"),
               ("Customer", "returned", "ReturnLine", "+"))  # fmt: skip
    names = {"OrderLine": "a1", "ReturnLine": "a2", "Customer": "p2_1"}
    over = Asked(space, Skeleton(anchors, (("a1", through),)), names)
    counts = (("COUNT", "OrderLine"), ("COUNT", "ReturnLine"))
    found = [(k,) for k in _properties(f, *names) if over.offers(*counts, by=(k,))]
    return _table("key:text", found)


def _listed(over: Asked, fn: str, measure: str, by: str) -> Any:
    question = f"{fn} {measure} by {by}"
    if not over.offers((fn, measure), by=(by,)):
        return absent(f"{question}, among the questions of the lattice")
    return _table("question:text", [(question,)])


@asks("ENUMERATION/semi-additive-sum")
def _(f: Fixture, asked: dict[str, Any]) -> Any:
    fact = "InventorySnapshot"
    over = asked_over(f, "Date", fact)
    return _listed(over, "SUM", f"{fact}.on_hand", f"{fact}.snapshot_date")


@asks("ENUMERATION/non-additive-average")
def _(f: Fixture, asked: dict[str, Any]) -> Any:
    over = asked_over(f, "OrderLine", "Product")
    return _listed(over, "AVG", "OrderLine.unit_price", "Product.brand")


# --------------------------------------------------------------------------
# Questions that run
# --------------------------------------------------------------------------


def _run(
    f: Fixture, hops: int, words: str, columns: dict[str, str], values: Any = ()
) -> Any:
    """The offered question whose description starts and ends with *words*, and its
    rows.  *columns* names each column of the runtime as the question does."""
    known = {n.name: n.name for n in f.model.node_types}
    registry = GroundedEntityRegistry(SchemaVocabulary(f.model), known)
    refs = tuple(tuple(r.split(".")) for r in columns.values())
    space = LatticeQuestionSpace(
        registry, max_anchors=DEFAULT_POLICY.max_anchors, max_hops=hops
    )
    offered = space.questions(Grounding(1, refs, {}, values=tuple(values)))  # type: ignore[arg-type]
    start, _, end = words.partition(" … ")
    hits = [
        q for q in offered
        if q.description.startswith(start) and q.description.endswith(end)
    ]  # fmt: skip
    if not hits:
        return absent(f"among the {len(list(offered))} questions offered: {words}")
    (question,) = hits
    ir = decode_spec(question.spec).ir
    found = f.con.execute(ExportPlan.from_ir(ir, QueryTarget.SQL_DUCKDB).query_text)
    head = found.description or []
    order = _order([d[0] for d in head], columns)
    rows = [tuple(r[i] for i in order) for r in found.fetchall()]
    return answer(list(columns), [_kind(head[i][1]) for i in order], rows)


def _order(names: list[str], columns: dict[str, str]) -> list[int]:
    """The place of each asked column: the runtime calls an aggregate ``sum_x``."""
    plain = [re.sub(r"^sum_", "", n) for n in names]
    return [plain.index(ref.partition(".")[2]) for ref in columns.values()]


@asks("RUN-QUESTION/measure-by-key")
def _(f: Fixture, asked: dict[str, Any]) -> Any:
    words = "Total OrderLine revenue … through Product ordered_in OrderLine"
    many = GroundedValue("OrderLine", "quantity", ">", "1", 1)
    columns = {"brand": "Product.brand", "revenue": "OrderLine.revenue"}
    return _run(f, 1, words, columns, [many])


@asks("RUN-QUESTION/shared-instance")
def _(f: Fixture, asked: dict[str, Any]) -> Any:
    words = "Total OrderLine quantity … through Carrier carries ShipmentLine, "
    words += "OrderLine fulfilled_by ShipmentLine"
    return _run(f, 2, words, {"name": "Carrier.name", "ordered": "OrderLine.quantity"})


@asks("RUN-QUESTION/versioned")
def _(f: Fixture, asked: dict[str, Any]) -> Any:
    words = "Total OrderLine revenue … through Customer placed OrderLine"
    columns = {"region": "Customer.region", "revenue": "OrderLine.revenue"}
    return _run(f, 1, words, columns)


def _two_facts(f: Fixture, hops: int) -> Any:
    words = "Total ReturnLine refund and total OrderLine revenue … "
    words += "through Product ordered_in OrderLine, Product returned_in ReturnLine"
    columns = {"brand": "Product.brand", "revenue": "OrderLine.revenue",
               "refunded": "ReturnLine.refund"}  # fmt: skip
    return _run(f, hops, words, columns)


@asks("RUN-QUESTION/two-facts")
def _(f: Fixture, asked: dict[str, Any]) -> Any:
    return _two_facts(f, 3)


@asks("RUN-QUESTION/two-facts-near")
def _(f: Fixture, asked: dict[str, Any]) -> Any:
    return _two_facts(f, 2)


# --------------------------------------------------------------------------
# Suggestions of the annotations
# --------------------------------------------------------------------------

_LINES: tuple[tuple[str, tuple[tuple[str, str], ...]], ...] = (
    (r"^Suppress (\w+) aggregation", (("withheld", r"\1"),)),
    (r"^Use LAST instead of SUM", (("offered", "LATEST"),)),
    (r"^Use AVG|^Average", (("offered", "AVG"),)),
    (r"^Consider Q_delta", (("offered", "Q_delta"),)),
    (r"^Drill-down/roll-up", (("offered", "drill-down"), ("offered", "roll-up"))),
    (r"^GroupBy\(([\w.]+)\)", (("offered", r"GroupBy \1"),)),
    (r"^Add ScalarPred\(([\w.]+)\)", (("offered", r"ScalarPred \1"),)),
)
"""What each line of the recommender withholds or offers.  A line that is not here is
an error of the adapter."""


def _said(text: str) -> list[tuple[str, str]]:
    for pattern, says in _LINES:
        if hit := re.search(pattern, text):
            return [(action, hit.expand(what)) for action, what in says]
    raise ValueError(f"a suggestion the adapter cannot read: {text}")


def _suggested(f: Fixture, annotation: Any) -> Any:
    assert annotation in f.model.sigma
    lines = DGMRecommender(sigma=AnnotationSigma([annotation])).run_annotation_rules()
    return _table("action:text what:text", [r for s in lines for r in _said(s.text)])


@asks("RULES/suppressed")
def _(f: Fixture, asked: dict[str, Any]) -> Any:
    return _suggested(f, Grain("InventorySnapshot", GrainKind.PERIOD))


@asks("RULES/hierarchy")
def _(f: Fixture, asked: dict[str, Any]) -> Any:
    (declared,) = (a for a in f.model.sigma if isinstance(a, Hierarchy))
    return _suggested(f, declared)


@asks("RULES/degenerate")
def _(f: Fixture, asked: dict[str, Any]) -> Any:
    return _suggested(f, Degenerate("order_number", fact="OrderLine"))


@asks("RULES/runnable")
def _(f: Fixture, asked: dict[str, Any]) -> Any:
    return absent("a query in a suggestion: it has a kind, a band and a text")


# --------------------------------------------------------------------------
# From a result
# --------------------------------------------------------------------------


def _alias(name: str) -> str:
    return "t_" + re.sub(r"(?<!^)(?=[A-Z])", "_", name).lower()


def _ref(name: str) -> dict[str, str]:
    type_, _, prop = name.partition(".")
    return {"alias": _alias(type_), "prop": prop}


def result_of(
    f: Fixture, key: str, measure: str, above: tuple[str, int] | None = None
) -> ToolCallResult:
    """A real result of ``dgm_query``: the total of *measure* by *key*."""
    values = []
    if above:
        prop, value = above
        values = [{"ref": _ref(prop), "op": ">", "words": str(value), "value": value}]
    grounded = {
        "resolved": [_ref(key), _ref(measure)],
        "values": values,
        "unresolved": [],
        "node_aliases": {},
        "functions": [{"fn": "SUM", **_ref(measure), "words": "total"}],
    }
    words = " ".join(["total", key, measure, *(f"over {v['value']}" for v in values)])
    tool = ContractQueryTool(script(entity=lambda _prompt: grounded).model)
    asked = step(
        "q", "dgm_query", {"dataset": "shop", "utterance": words}, fraction=1.0
    )
    bound, errors = bind_plan(plan(asked))
    assert not errors
    ctx = tool_context(auth(GRANTS, tenant=TENANT), _Source(f))  # type: ignore[arg-type]
    result = asyncio.run(execute_tool(bound.steps[0], {"dgm_query": tool}, ctx))
    _data(result)
    return result


COST, PARCELS = "ShipmentLine.freight_cost", "ShipmentLine.quantity"
_ASCII = {"≠": "!=", "≤": "<=", "≥": ">="}


def _move(skeleton: Skeleton) -> tuple[str, str]:
    """What a neighbour changes in the total freight by carrier, without a filter."""
    name = dict(zip(("a1", "a2"), skeleton.anchors, strict=True))
    if atoms := skeleton.where[0]:
        (atom,) = atoms
        if atom[0] == "path":
            return "add filter", " ".join(map(str, atom[1:]))
        _, (_, alias, prop), op, other = atom
        assert other[0] == "param"
        return "add filter", f"{name[alias]}.{prop} {_ASCII.get(op, op)}"
    ((_, alias, prop),), ((_, fn, _),), _ = skeleton.band2  # type: ignore[misc]
    key = f"{name[alias]}.{prop}"
    return ("replace key", key) if key != "Carrier.name" else ("replace function", fn)


def _neighbours(f: Fixture, limit: int) -> list[tuple[str, str]]:
    source = result_of(f, "Carrier.name", COST)
    asked = {"source": "q", "limit": limit}
    data = _call(f, "dgm_explore_from", asked, source=source)
    if not data["complete"]:
        raise ValueError("the list was cut by its limit")
    skeletons = [json.dumps(s["skeleton"]) for s in data["suggestions"]]
    return [_move(Skeleton.from_json(s)) for s in skeletons]


@asks("EXPLORE/neighbours")
def _(f: Fixture, asked: dict[str, Any]) -> Any:
    return _table("move:text to:text", _neighbours(f, asked["limit"]))


@asks("EXPLORE/unplanned")
def _(f: Fixture, asked: dict[str, Any]) -> Any:
    found = _neighbours(f, DEFAULT_POLICY.max_explore)
    on_path = [m for m in found if m[1].startswith("EXISTS")]
    if not on_path:
        return absent("a suggestion with a condition on the path: it is only counted")
    return _table("move:text to:text", on_path)


def _swept(f: Fixture, asked: dict[str, Any], source: ToolCallResult, by: str) -> Any:
    data = _call(f, "dgm_sensitivity_sweep", asked | {"source": "q"}, source=source)
    return [(p[by], *row.values()) for p in data["points"] for row in p["rows"]]


@asks("SWEEP/threshold", "SWEEP/outside-domain")
def _(f: Fixture, asked: dict[str, Any]) -> Any:
    source = result_of(f, "Carrier.name", COST, above=(PARCELS, 1))
    rows = _swept(f, asked, source, "value")
    return _table("above:integer name:text freight:decimal", rows)


@asks("SWEEP/instants")
def _(f: Fixture, asked: dict[str, Any]) -> Any:
    source = result_of(f, "Customer.region", "OrderLine.revenue")
    rows = _swept(f, asked, source, "value")
    return _table("as_of:timestamp region:text revenue:decimal", rows)


# --------------------------------------------------------------------------
# Stored findings
# --------------------------------------------------------------------------


def _freight(over: Asked, fn: str = "SUM", by: str = "Carrier.name", many: bool = True):
    slot = ("cmp", over.ref(PARCELS), ">", ("param", "Int"))
    band2 = ((over.ref(by),), (("agg", fn, over.ref(COST)),), TRUE_FILTER)
    where = ((slot,), (0, False, True)) if many else TRUE_FILTER
    return dataclasses.replace(over.top, where=where, band2=band2)


def _related(f: Fixture, *names: str, configured: bool = True) -> Any:
    over = asked_over(f, "Carrier", "ShipmentLine")
    known = {
        "far": (_freight(over, "AVG", PARCELS), {f"{PARCELS} >": 1}),
        "without the filter": (_freight(over, many=False), {}),
        "other threshold": (_freight(over), {f"{PARCELS} >": 5}),
        "same question": (_freight(over), {f"{PARCELS} >": 1}),
    }
    index, kb = SkeletonIndex(), SQLiteKnowledgeBase()
    told = {}
    try:
        for name in names:
            skeleton, parameters = known[name]
            assert over.space.contains(skeleton)
            key = over.space.key(skeleton)
            index.put(key, skeleton)
            row = kb.store(TENANT, name, question_key=key, parameters=parameters,
                           datasets=["shop"], content=name)  # fmt: skip
            told[row.finding_id] = name
        index.put(over.space.key(_freight(over)), _freight(over))
        moves = LatticeMoveGraph(lambda _dataset: f.model, index)
        registry = (
            build_registry(kb=kb, moves=moves) if configured else build_registry()
        )
        asked = {"dataset": "shop", "question_key": over.space.key(_freight(over)),
                 "parameters": {f"{PARCELS} >": 1}, "k": 1}  # fmt: skip
        data = _call(f, "dgm_retrieve_related", asked, registry,
                     kb=tenant_handle(kb, TENANT))  # fmt: skip
    finally:
        index.close()
        kb.close()
    return _table(
        "position:integer finding:text d_S:integer d_P:integer",
        [(i, told[r["finding_id"]], r["d_S"], r["d_P"])
         for i, r in enumerate(data["findings"], 1)],
    )  # fmt: skip


@asks("RELATED/order")
def _(f: Fixture, asked: dict[str, Any]) -> Any:
    return _related(f, "far", "without the filter", "other threshold", "same question")


@asks("RELATED/none-near")
def _(f: Fixture, asked: dict[str, Any]) -> Any:
    return _related(f, "far")


@asks("RELATED/default-configuration")
def _(f: Fixture, asked: dict[str, Any]) -> Any:
    return _related(f, "same question", configured=False)


# --------------------------------------------------------------------------
# One case
# --------------------------------------------------------------------------


def observe(case: Case) -> Any:
    """How the runtime ends one case, on a database that no other case has seen."""
    fixture = fixtures.build(case.fixture)
    with fixture.con:
        try:
            build = BUILDERS[f"{case.capability.removeprefix('DIS-')}/{case.need}"]
            stated = case.input.arguments if case.input.kind == "request" else {}
            return build(fixture, dict(stated))
        except Exception as exc:
            return _outcome(exc)
