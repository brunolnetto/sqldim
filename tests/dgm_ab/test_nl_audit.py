"""What the natural-language layer does today (issue #214, AB-13.1).

These tests describe the behaviour; they do not say it is right.  Each one is
the evidence of a finding in ``docs/reference/nl-interpretation-audit.md``.
When one fails because a gap was closed, change the page with it.

The language model is always scripted, so nothing here shows how well a real
model reads a question.  Everything else outside :class:`TestDemo` is what
production runs: the host, the graph, the lattice, the gate and DuckDB.
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import re
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import Any

import duckdb
import pytest

from sqldim.application.ask import build_registry_from_schema, make_default_budget
from sqldim.application.nl_host import MeteredBackend, open_session
from sqldim.core.query.dgm.annotations import (
    Additivity,
    AdditivityKind,
    Grain,
    GrainKind,
    MedallionLayer,
    MedallionLayerKind,
    SCDKind,
    SCDType,
)
from sqldim.core.query.dgm.lattice import QuestionLattice, Skeleton
from sqldim.core.query.dgm.model import (
    DGMModel,
    EdgeKind,
    EdgeType,
    ForeignKey,
    Holder,
    NodeKind,
    NodeTable,
    NodeType,
    PropType,
    Reference,
)
from sqldim.core.query.dgm.nl import _node_impls
from sqldim.core.query.dgm.nl._agent_types import (
    DGMContext,
    EntityResolutionResult,
    NLInterfaceState,
)
from sqldim.core.query.dgm.nl._graph import build_nl_graph
from sqldim.core.query.dgm.nl.pipeline import TurnOutcome
from sqldim.core.query.dgm.nl.supervisor._auth import Action
from sqldim.core.query.dgm.nl.supervisor._dispatch import execute_tool
from sqldim.core.query.dgm.nl.supervisor._graph import run_supervisor
from sqldim.core.query.dgm.nl.supervisor._planner import PlannerView, _render_view
from sqldim.core.query.dgm.nl.supervisor._tools_query import ContractQueryTool
from sqldim.core.query.dgm.nl.supervisor._types import (
    CallStatus,
    Outcome,
    SupervisorPlan,
    SupervisorState,
    ToolCallResult,
    ToolErrorKind,
)
from sqldim.core.query.dgm.planner._gate import ExecutionBudget
from sqldim.core.query.dgm.planner._targets import CostEstimate
from tests.dgm_ab import evidence
from tests.query._nl_pipeline_fixtures import Script
from tests.supervisor._fakes import (
    ScriptedPlanner,
    auth,
    plan,
    registry,
    runtime,
    step,
)
from tests.supervisor.test_query_tool import context, everyone, host

STRING, REAL = PropType("String"), PropType("Real")
READ = {"shop": {Action.READ}}

# ---------------------------------------------------------------------------
# A model in which one question has two readings
# ---------------------------------------------------------------------------

CUSTOMERS = "('C1', 'North'), ('C2', 'South')"
#: id, who bought, who paid, revenue, unit price, year
SALES = "('S1','C1','C2',100,10,'2023'), ('S2','C1','C1',20,2,'2024')"
#: One price for a region is the lowest and the highest.
TWO_PRICES = SALES + ", ('S3','C1','C1',5,7,'2024')"
#: North bought and paid 20; who bought and who paid differ in the South.
ONLY_NORTH_AGREES = "('S1','C2',NULL,100,10,'2023'), ('S2','C1','C1',20,2,'2024')"
PAID_BY_THE_BUYER = "('S1','C1','C1',100,10,'2023'), ('S2','C2','C2',20,2,'2024')"


def _node(name: str, kind: NodeKind, *versions: str, **props: PropType) -> NodeType:
    columns = {"id": STRING, **props}
    table = NodeTable(name.lower(), ("id",), {c: c for c in columns}, *versions)
    return NodeType(name, kind, columns, table)


def _edge(column: str, label: str) -> EdgeType:
    held = ForeignKey(Holder.TARGET, (column,), Reference.ENTITY_KEY)
    return EdgeType("Customer", "Sale", label, EdgeKind.VERB, mapping=held)


CUSTOMER = _node("Customer", NodeKind.DIM, region=STRING)
VERSIONS = ("vk", "valid_from", "valid_to")
VERSIONED = _node("Customer", NodeKind.DIM, *VERSIONS, region=STRING)
SALE = _node("Sale", NodeKind.FACT, revenue=REAL, unit_price=REAL, year=STRING)
SIGMA = (
    Grain("Sale", GrainKind.EVENT),
    Additivity("Sale", "unit_price", AdditivityKind.NON_ADDITIVE),
)
KINDS = {"Additivity", "BridgeSemantics", "Conformed", "Degenerate", "FactlessFact"}
KINDS |= {"Grain", "MedallionLayer", "RolePlaying", "SCDType"}


def model(customer: NodeType = CUSTOMER, *sigma: Any) -> DGMModel:
    """Customers placed sales, and customers paid for sales."""
    edges = (_edge("buyer", "placed"), _edge("payer", "paid for"))
    return DGMModel((customer, SALE), edges, (*SIGMA, *sigma), frozenset(KINDS))


class Shop:
    """The dataset, as the production host opens it."""

    def __init__(self, declared: DGMModel | None = None, sales: str = SALES) -> None:
        self._model = declared or model()
        self._sales = sales

    def dgm_model(self) -> DGMModel:
        return self._model

    def setup(self) -> None:
        self._con = duckdb.connect()
        self._con.execute(
            "CREATE TABLE customer (id VARCHAR, region VARCHAR);"
            f"INSERT INTO customer VALUES {CUSTOMERS};"
            "CREATE TABLE sale (id VARCHAR, buyer VARCHAR, payer VARCHAR, "
            "revenue DOUBLE, unit_price DOUBLE, year VARCHAR);"
            f"INSERT INTO sale VALUES {self._sales}"
        )

    def get_connection(self) -> Any:
        return self._con

    def teardown(self) -> None:
        self._con.close()


class OneRoute(Shop):
    """Only who paid is declared, so a question has one route to a sale."""

    def __init__(self, declared: DGMModel | None = None, sales: str = SALES) -> None:
        paid = (_edge("payer", "paid for"),)
        only = DGMModel((CUSTOMER, SALE), paid, SIGMA, frozenset(KINDS))
        super().__init__(declared or only, sales)


# ---------------------------------------------------------------------------
# Asking
# ---------------------------------------------------------------------------


def entity(
    *refs: str, values: Any = (), unresolved: Any = (), **aliases: str
) -> dict[str, Any]:
    """What the entity agent says: ``Type.prop`` read, *aliases* by word."""
    props = [r.split(".") for r in refs]
    return {
        "resolved": [{"alias": f"t_{t.lower()}", "prop": p} for t, p in props],
        "values": list(values),
        "unresolved": list(unresolved),
        "node_aliases": aliases,
    }


def region(words: str, op: str = "=") -> dict[str, Any]:
    ref = {"alias": "t_customer", "prop": "region"}
    return {"ref": ref, "op": op, "words": words, "value": words}


REVENUE = entity("Sale.revenue", customers="t_customer")
BY_REGION = entity("Sale.revenue", "Customer.region")


def mention(fn: str, words: str, prop: str | None = "revenue") -> dict[str, Any]:
    """A function that the entity agent says the words state."""
    return {"fn": fn, "alias": "t_sale", "prop": prop, "words": words}


TOTAL = {"functions": [mention("SUM", "total")]}


def reversed_order(prompt: str) -> dict[str, Any]:
    ids = _ids(prompt)[::-1]
    return {"order": ids, "confidence": [0.0] * len(ids)}


def _ids(prompt: str) -> list[str]:
    return list(json.loads(prompt.split("Candidates: ", 1)[1]))


def answer(
    utterance: str,
    reading: dict[str, Any],
    shop: Shop | None = None,
    budget: ExecutionBudget | None = None,
    **replies: Any,
) -> ToolCallResult:
    """``dgm_query``: the question answered with nobody to ask."""
    tool = ContractQueryTool(Script(entity=reading, **replies).model)
    arguments = {"dataset": "shop", "utterance": utterance}
    asked = step("q", arguments=arguments, fraction=1.0).model_copy(
        update={"datasets": ["shop"], "idempotency_key": "k"}
    )
    ctx = context(shop or OneRoute(), grants=READ, budget=budget)
    return asyncio.run(execute_tool(asked, {"dgm_query": tool}, ctx))


def answered(*args: Any, **kw: Any) -> dict[str, Any]:
    result = answer(*args, **kw)
    assert result.status is CallStatus.SUCCEEDED, result.error
    assert result.is_contract_success
    data: dict[str, Any] = result.data
    return data


def question_back(*args: Any, **kw: Any) -> dict[str, Any]:
    """What ``dgm_query`` asks instead of answering."""
    result = answer(*args, **kw)
    assert result.status is CallStatus.REJECTED and result.error is not None
    assert result.error.kind is ToolErrorKind.NEEDS_CLARIFICATION, result.error
    return result.error.context


def aggregate(data: dict[str, Any]) -> list[str]:
    """The aggregate function of every computed column of the answer."""
    columns = data["question"]["columns"].values()
    return [c["aggregate"] for c in columns if "aggregate" in c]


def taken(data: dict[str, Any]) -> str:
    text: str = data["explanation"].split("Question taken: ")[1]
    return re.split(r"\. (?:Assumed|These words|Other readings)", text)[0]


@contextmanager
def session(script: Script, shop: Shop | None = None) -> Iterator[Any]:
    """The conversation behind ``sqldim nl ask --dataset``."""
    with open_session(
        shop or Shop(),
        dataset="shop",
        auth=auth(READ),
        model=script.model,
        budget=make_default_budget(),
    ) as opened:
        yield opened


@pytest.fixture
def statements(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Every statement that production sends to the database."""
    seen: list[str] = []
    run = MeteredBackend.execute

    def execute(self: Any, sql: str, datasets: frozenset[str]) -> Any:
        seen.append(sql)
        return run(self, sql, datasets)

    monkeypatch.setattr(MeteredBackend, "execute", execute)
    return seen


# ---------------------------------------------------------------------------
# Nothing resolved, and what a candidate is
# ---------------------------------------------------------------------------


class TestGrounding:
    def test_nothing_resolved_proposes_nothing(self, statements: list[str]) -> None:
        result = answer("what is the weather in Lisbon", entity())
        assert result.status is CallStatus.FAILED and statements == []
        assert result.error is not None
        assert result.error.kind is ToolErrorKind.INVALID_ARGUMENTS
        # The agent listed no term, and the answer cannot say which failed.
        assert result.error.context["unresolved"] == []

    def test_one_unresolved_term_stops_the_question(
        self, statements: list[str]
    ) -> None:
        reading = {**REVENUE, "unresolved": ["churn"]}
        result = answer("revenue of customers by churn", reading)
        assert result.error is not None and statements == []
        assert result.error.context["unresolved"] == ["churn"]

    async def test_a_candidate_is_a_question_of_the_model(self) -> None:
        lattice = QuestionLattice(model(), max_anchors=4, max_hops=2)
        with session(Script(entity=BY_REGION)) as s:
            await s.ask("revenue by region")
            options = (await _state(s))["options"]["items"]
        assert options
        for option in options:
            skeleton = _skeleton(option)
            assert lattice.contains(skeleton)
            assert "SELECT" not in option["description"].upper()

    async def test_bands_and_cost_do_not_tell_readings_apart(self) -> None:
        """Same bands and same cost, and two different answers."""
        rows = []
        with session(Script(entity=BY_REGION)) as s:
            for i in (0, 1):
                shown = await s.ask("revenue by region")
                chosen = shown["options"][i]
                state = await s.answer(
                    action="select",
                    option_set_version=shown["option_set_version"],
                    candidate_id=chosen["candidate_id"],
                )
                assert state.selected.band_coverage == ["B1", "B2"]
                rows.append((state.selected.cost_estimate, state.final_result.rows))
        (one_cost, one), (other_cost, other) = rows
        assert one_cost == other_cost and sorted(one) != sorted(other)


async def _state(s: Any) -> dict[str, Any]:
    from sqldim.core.query.dgm.nl.pipeline import thread_config

    snapshot = await s.app.aget_state(thread_config(s.runtime, s.thread_id))
    values: dict[str, Any] = snapshot.values
    return values


def _skeleton(option: dict[str, Any]) -> Skeleton:
    return Skeleton.from_json(json.dumps(option["point"]["skeleton"]))


def second_first(prompt: str) -> dict[str, Any]:
    first, second, *rest = _ids(prompt)
    order = [second, first, *rest]
    return {"order": order, "confidence": [1.0] * len(order)}


# ---------------------------------------------------------------------------
# Several readings
# ---------------------------------------------------------------------------


class TestSeveralReadings:
    def test_different_answers_are_asked_back(self, statements: list[str]) -> None:
        """G1: no reading is taken for the user, whatever its rank."""
        asked = question_back("revenue by region", BY_REGION, Shop())
        assert len(statements) == 2  # both ran, and neither is the answer
        assert (asked["reason"], asked["about"]) == ("ANSWERS_DIFFER", "relation")
        ends = {o["description"].split("through ")[1] for o in asked["options"]}
        assert ends == {"Customer paid for Sale", "Customer placed Sale"}
        assert "rows" not in asked

    @pytest.mark.parametrize("sales", [SALES, ONLY_NORTH_AGREES], ids=str)
    def test_the_trace_has_every_query(self, sales: str, statements: list[str]) -> None:
        """Also those that ran only to be compared, and in an answer or not."""
        trace = answer("revenue by region", BY_REGION, Shop(sales=sales)).trace
        assert trace is not None
        ran = [*trace["compared"], *([trace["executed"]] if trace["executed"] else [])]
        assert [q["query_text"] for q in ran] == statements != []

    def test_equal_answers_are_an_answer(self, statements: list[str]) -> None:
        data = answered("revenue by region", BY_REGION, Shop(sales=PAID_BY_THE_BUYER))
        assert len(statements) == 2  # each reading ran once
        assert _rows(data) == {"North": 100.0, "South": 20.0}
        readings = data["readings"]
        assert (readings["total"], readings["complete"]) == (2, True)
        assert readings["agree"] is True and len(readings["descriptions"]) == 1
        assert "Other readings, with the same answer today: " in data["explanation"]

    def test_one_reading_says_nothing_of_others(self, statements: list[str]) -> None:
        data = answered("revenue by region", BY_REGION)
        assert len(statements) == 1
        assert (data["readings"]["total"], data["readings"]["agree"]) == (1, None)
        assert "Other readings" not in data["explanation"]

    def test_the_sum_of_the_costs_must_fit(self, statements: list[str]) -> None:
        """Each reading fits the budget, and both together do not."""
        shop = Shop(sales=PAID_BY_THE_BUYER)
        room = CostEstimate(40, 20)  # one is estimated at (36, 10)
        small = dataclasses.replace(
            make_default_budget(),
            max_estimated_cost=room,
            streaming_threshold=room,
            async_threshold=room,
        )
        assert answered("revenue by region", BY_REGION, budget=small)["rows"]
        statements.clear()
        asked = question_back("revenue by region", BY_REGION, shop, budget=small)
        assert asked["reason"] == "TOO_EXPENSIVE" and statements == []

    async def test_the_readings_after_the_first_page_count_too(
        self, statements: list[str]
    ) -> None:
        with session(Script(entity=BY_REGION)) as s:
            shown = await s.ask("revenue by region")
            more = await s.answer(action="more")
            every = await s.readings()
        assert (len(shown["options"]), len(more["options"])) == (5, 3)
        assert (shown["total"], more["total"], len(every)) == (8, 8, 8)
        shop = Routes(KEYS[:7])  # every key is empty: the seven agree
        data = await asyncio.to_thread(answered, "revenue of customers", REVENUE, shop)
        assert len(statements) == 7
        assert data["readings"]["total"] == 7 and data["readings"]["agree"]
        assert len(data["readings"]["descriptions"]) == 4
        assert "; and 2 more." in data["explanation"]

    async def test_a_reading_that_is_not_listed_is_not_compared(
        self, statements: list[str]
    ) -> None:
        """Nine edges join the two types, and eight are offered."""
        offered, last = await _all_options(KEYS)
        assert len({d.split("; through ")[1] for d in offered}) == 8
        assert "Only the shortest routes" in last and "others may exist" in last
        shop = Routes(KEYS)
        asked = await asyncio.to_thread(
            question_back, "revenue of customers", REVENUE, shop
        )
        assert asked["reason"] == "NOT_COMPARED" and statements == []

    async def test_two_routes_with_one_plan_are_one_reading(self) -> None:
        """The only equivalence that is known: the same plan, not the same rows."""
        offered, last = await _all_options(["key_0", "key_0"])
        assert len({d.split("; through ")[1] for d in offered}) == 1
        assert last == "There are no more options for this question."

    async def test_an_open_grain_or_measure_is_not_asked_about(self) -> None:
        """No option groups by region, none sums revenue, and nothing says so."""
        with session(Script(entity=entity(customers="t_customer", s="t_sale"))) as s:
            shown = await s.ask("how are customers doing with their sales")
        texts = [o["description"] for o in shown["options"]]
        assert texts and all(d.startswith("Number of ") for d in texts)
        assert not any("for each" in d for d in texts)
        assert shown["error"] is None

    def test_a_route_that_cannot_run_is_not_ignored(
        self, statements: list[str]
    ) -> None:
        """It is a reading too, so the one that runs is not the answer."""
        lent = EdgeType("Customer", "Sale", "lent", EdgeKind.VERB)  # in no column
        edges = (_edge("payer", "paid for"), lent)
        declared = DGMModel((CUSTOMER, SALE), edges, SIGMA, frozenset(KINDS))
        asked = question_back("revenue by region", BY_REGION, Shop(declared))
        assert asked["reason"] == "NOT_COMPARED" and statements == []

    def test_a_rank_selects_nothing(self) -> None:
        """The order and the confidence of the agent change no answer."""
        bad = {"order": ["invented"], "confidence": [1.0]}
        for ranking in (reversed_order, bad):
            asked = question_back(
                "revenue by region", BY_REGION, Shop(), ranking=ranking
            )
            assert asked["reason"] == "ANSWERS_DIFFER"
        agree = Shop(sales=PAID_BY_THE_BUYER)
        data = answered("revenue by region", BY_REGION, agree, ranking=bad)
        assert data["readings"]["ranking_discarded"]

    async def test_the_user_is_asked_in_every_case(self, statements: list[str]) -> None:
        """Interactively nothing is picked, whether the readings agree or not."""
        asked = []
        for sales in (SALES, PAID_BY_THE_BUYER):
            with session(Script(entity=BY_REGION), Shop(sales=sales)) as s:
                shown = await s.ask("revenue by region")
            asked.append(
                (shown["prompt"], [o["description"] for o in shown["options"]])
            )
        assert asked[0] == asked[1] and statements == []


KEYS = [f"key_{i}" for i in range(9)]


class Routes(Shop):
    """One edge from Customer to Sale for each of *keys*, a column of Sale."""

    def __init__(self, keys: list[str]) -> None:
        edges = tuple(_edge(key, f"route {i}") for i, key in enumerate(keys))
        super().__init__(DGMModel((CUSTOMER, SALE), edges, SIGMA, frozenset(KINDS)))
        self._keys = sorted(set(keys))

    def setup(self) -> None:
        super().setup()
        for key in self._keys:
            self._con.execute(f"ALTER TABLE sale ADD COLUMN {key} VARCHAR")


async def _all_options(keys: list[str]) -> tuple[list[str], str]:
    """Every option, page after page, and what is said when there are no more."""
    offered: list[str] = []
    with session(Script(entity=REVENUE), Routes(keys)) as s:
        shown = await s.ask("revenue of customers")
        while not shown["error"]:
            offered += [o["description"] for o in shown["options"]]
            shown = await s.answer(action="more")
    return offered, shown["error"]


def _rows(data: dict[str, Any]) -> dict[str, float]:
    return {r["region"]: r["sum_revenue"] for r in data["rows"]}


# ---------------------------------------------------------------------------
# Words and defaults
# ---------------------------------------------------------------------------


PRICE_SUMMED = entity("Sale.unit_price", "Customer.region") | {
    "functions": [mention("SUM", "total", "unit_price")]
}


class TestWords:
    def test_words_that_no_agent_reports_are_disclosed(self) -> None:
        said = {"explanation": "Average for 2024.", "follow_up_suggestions": []}
        question = "revenue by region in 2024, top 1 only"
        data = answered(question, BY_REGION, explanation=said)
        assert data["unresolved"] == []
        assert data["unused_words"] == ["2024", "top", "1", "only"]
        assert _rows(data) == {"North": 20.0, "South": 100.0}  # 2023 is in it
        assert "no filter" in taken(data)
        # The text of the agent is not compared with the query either.
        assert data["explanation"].startswith("Average for 2024.")

    def test_a_term_that_is_not_in_the_question_is_accepted(self) -> None:
        reading = entity("Sale.revenue", wholesalers="t_customer")
        assert answered("revenue", reading)["rows"]

    def test_the_comparison_is_the_agents_word(self) -> None:
        reading = entity("Sale.revenue", values=[region("North")])
        data = answered("revenue outside North", reading)
        assert data["question"]["parameters"] == {"Customer.region =": "North"}

    def test_a_value_the_data_lacks_is_not_reported(self) -> None:
        reading = entity("Sale.revenue", values=[region("Atlantis")])
        data = answered("revenue of Atlantis", reading)
        assert data["rows"] == [{"sum_revenue": None}]
        assert "Warning" not in data["explanation"]

    def test_an_invalid_reading_is_refused(self) -> None:
        """A price cannot be summed, and no other aggregate answers instead."""
        result = answer("total unit price by region", PRICE_SUMMED)
        assert result.error is not None and result.data is None
        assert "NON_ADDITIVE" in result.error.message
        assert result.error.context["cause"] == "REJECTED"
        assert result.error.context["rule"] == "AD3"

    async def test_the_user_is_told_that_a_reading_was_invalid(self) -> None:
        with session(Script(entity=PRICE_SUMMED)) as s:
            end = await s.ask("total unit price by region")
        assert end.outcome is TurnOutcome.FAILED
        assert "SUM of Sale.unit_price breaks a rule" in end.error.message

    def test_a_time_pattern_is_refused_at_any_confidence(self) -> None:
        window = {"window_type": "YTD", "confidence": 0.0}
        result = answer("revenue this year", REVENUE, temporal=window)
        assert result.error is not None
        assert result.error.kind is ToolErrorKind.UNSUPPORTED

    def test_the_default_budget_allows_no_substitution(self) -> None:
        assert make_default_budget().substitutions == frozenset()


# ---------------------------------------------------------------------------
# Refusals and questions back
# ---------------------------------------------------------------------------

TWO_VALUES = entity("Sale.revenue", values=[region("North"), region("South")])
BRONZE = model(CUSTOMER, MedallionLayer("Customer", MedallionLayerKind.BRONZE))
HISTORY = model(VERSIONED, SCDType("Customer", SCDKind.SCD2))


class TestQuestionsBack:
    @pytest.mark.parametrize(
        ("reading", "declared", "cause", "rule", "why"),
        [
            (entity(unresolved=["churn"]), None, "UNINTERPRETABLE", None, "unresolved"),
            (entity(customers="t_customer"), None, "UNSUPPORTED", None, "two anchors"),
            (TWO_VALUES, None, "UNSUPPORTED", None, "two values"),
            (BY_REGION, BRONZE, "REJECTED", "MedallionLayer", "BRONZE"),
            (BY_REGION, HISTORY, "UNSUPPORTED", None, "versioned"),
        ],
        ids=["no-reading", "one-type", "two-values", "breaks-a-rule", "unsupported"],
    )
    def test_the_cause_of_a_refusal_is_stated(
        self,
        reading: dict[str, Any],
        declared: DGMModel | None,
        cause: str,
        rule: str | None,
        why: str,
    ) -> None:
        """One code, and a cause that tells the five apart."""
        shop = OneRoute(declared)
        result = answer("customers of North or South, churn", reading, shop)
        assert result.error is not None
        context = result.error.context
        assert context["code"] == "NO_CANDIDATES"
        assert (context["cause"], context["rule"]) == (cause, rule)
        assert why in result.error.message
        unsupported = result.error.kind is ToolErrorKind.UNSUPPORTED
        assert unsupported == (cause == "UNSUPPORTED")
        assert unsupported or result.error.kind is ToolErrorKind.INVALID_ARGUMENTS
        assert result.trace is not None
        stage = "GROUNDING" if cause == "UNINTERPRETABLE" else "INTERPRETATION"
        assert (result.trace["ending"], result.trace["stopped_at"]) == (cause, stage)
        assert result.trace["executed"] is None

    async def test_an_unresolved_term_is_asked_and_the_question_goes_on(self) -> None:
        """G7: the user explains the term and repeats nothing."""
        replies = {"churn": entity(unresolved=["churn"]), "total": BY_REGION | TOTAL}
        script = Script(entity=lambda p: replies[p.split()[0]])
        with session(script) as s:
            asked = await s.ask("churn by region")
            assert (asked["type"], asked["term"]) == ("term", "churn")
            shown = await s.answer(action="explain", text="total revenue")
        assert shown["question"] == "total revenue by region"
        assert all(
            "for each Customer region" in o["description"] for o in shown["options"]
        )

    def test_a_question_too_expensive_is_refused_without_options(self) -> None:
        """The local host has no refinement to offer, so it never clarifies."""
        least, none = CostEstimate(1, 1), CostEstimate(0, 0)
        tiny = dataclasses.replace(
            make_default_budget(),
            max_estimated_cost=least,
            streaming_threshold=none,
            async_threshold=least,
        )
        for shop in (OneRoute(), Shop()):  # no reading of either would run
            result = answer("revenue of customers", REVENUE, shop, budget=tiny)
            assert result.status is CallStatus.REJECTED and result.error is not None
            assert result.error.kind is ToolErrorKind.BUDGET_REJECTED
            assert "Narrow the query scope" in result.error.message


# ---------------------------------------------------------------------------
# The supervisor
# ---------------------------------------------------------------------------


def supervise(
    goal: str,
    tool: ContractQueryTool,
    *plans: Callable[[PlannerView], SupervisorPlan] | SupervisorPlan,
    history: list[dict[str, str]] | None = None,
    shop: Shop | None = None,
) -> SupervisorState:
    run = runtime(
        registry(tool),
        ScriptedPlanner(*plans),
        the_auth=auth(READ),
        opener=lambda _dataset: shop or OneRoute(),  # type: ignore[arg-type]
    )
    run = dataclasses.replace(run, budget=make_default_budget())
    return run_supervisor(goal, run, history=history)


def query(utterance: str, fraction: float = 1.0) -> SupervisorPlan:
    arguments = {"dataset": "shop", "utterance": utterance}
    return plan(step("q", arguments=arguments, fraction=fraction))


class TestSupervisor:
    def test_a_value_the_planner_added_is_disclosed(self) -> None:
        """It still runs, because a planner may rewrite; the reply says so."""
        reading = entity("Sale.revenue", values=[region("North")]) | TOTAL
        state = supervise(
            "total revenue of my customers",
            ContractQueryTool(Script(entity=reading).model),
            query("total revenue of my North customers"),
        )
        assert state.outcome is Outcome.COMPLETE
        parameters = state.results["q"].data["question"]["parameters"]
        assert parameters == {"Customer.region =": "North"}
        assert state.results["q"].data["unstated_values"] == ["North"]
        assert state.synthesis is not None
        assert "Asked as: 'total revenue of my North customers'" in state.synthesis
        assert "a value that is not in your words: 'North'" in state.synthesis

    @pytest.mark.parametrize(
        ("history", "unstated"),
        [
            ([{"role": "user", "content": "revenue in North"}], []),
            ([{"role": "assistant", "content": "North: 20"}], ["North"]),
        ],
        ids=["the-user-said-it-before", "only-the-reply-said-it"],
    )
    def test_the_words_may_come_from_an_earlier_question(
        self, history: list[dict[str, str]], unstated: list[str]
    ) -> None:
        reading = entity("Sale.revenue", values=[region("North")]) | TOTAL
        state = supervise(
            "and the total there?",
            ContractQueryTool(Script(entity=reading).model),
            query("total revenue in North"),
            history=history,
        )
        assert state.results["q"].data["unstated_values"] == unstated
        assert "Asked as: " in str(state.synthesis)

    def test_nothing_is_disclosed_when_the_words_are_the_users(self) -> None:
        reading = entity("Sale.revenue", values=[region("North")]) | TOTAL
        asked = "total revenue in North"
        tool = ContractQueryTool(Script(entity=reading).model)
        state = supervise(asked, tool, query(asked))
        assert state.results["q"].data["unstated_values"] == []
        assert "Asked as: " not in str(state.synthesis)
        assert "not in your words" not in str(state.synthesis)

    def test_the_options_of_a_clarification_are_shown(self) -> None:
        prompts: list[str] = []

        def give_up(view: PlannerView) -> SupervisorPlan:
            assert view.rejection is not None and view.rejection.error is not None
            assert view.rejection.error.context["options"]
            prompts.append(_render_view(view))
            return plan(version=view.version)

        tool = ContractQueryTool(everyone().model, open_session=host())
        state = supervise("customers", tool, query("customers"), give_up)
        assert "pick one of the options" in prompts[0]
        assert "    option: Only US customers" in prompts[0]
        assert state.outcome is Outcome.FAILED and state.synthesis is not None
        assert "q was too expensive as asked" in state.synthesis
        assert "  - Only US customers" in state.synthesis

    def test_a_reading_picked_by_a_later_plan_is_not_hidden(self) -> None:
        """The planner may ask again in other words; the user learns of it."""
        prompts: list[str] = []

        def pick(view: PlannerView) -> SupervisorPlan:
            prompts.append(_render_view(view))
            return query("North", 0.5).model_copy(update={"version": view.version})

        north = entity("Sale.revenue", values=[region("North")]) | {"functions": []}
        script = Script(entity=lambda p: north if p.startswith("North") else BY_REGION)
        tool = ContractQueryTool(script.model)
        shop = Shop(sales=ONLY_NORTH_AGREES)
        state = supervise(
            "revenue by region", tool, query("revenue by region"), pick, shop=shop
        )
        assert "through Customer placed Sale" in prompts[0]
        assert state.outcome is Outcome.COMPLETE and state.synthesis is not None
        assert "was not answered as asked: the question has several" in state.synthesis
        assert "through Customer placed Sale" in state.synthesis
        assert "Asked as: 'North'" in state.synthesis

    def test_an_aborted_run_still_holds_the_options(self) -> None:
        tool = ContractQueryTool(everyone().model, open_session=host())
        state = supervise("customers", tool, query("customers"))
        assert state.outcome is Outcome.ABORTED and state.synthesis is not None
        assert "  - Only US customers" in state.synthesis


# ---------------------------------------------------------------------------
# Demo tests (D47): the heuristic graph behind ``--demo``
# ---------------------------------------------------------------------------


def demo_context() -> DGMContext:
    con = duckdb.connect()
    con.execute("CREATE TABLE accounts (opened_date DATE, amount DOUBLE)")
    con.execute("INSERT INTO accounts VALUES (DATE '2024-01-01', 1), (NULL, 2)")
    con.execute("CREATE TABLE customers (id INTEGER)")
    con.execute("INSERT INTO customers VALUES (1)")
    known = build_registry_from_schema(con, ["accounts", "customers"])
    return DGMContext(entity_registry=known, budget=make_default_budget(), con=con)


def demo(utterance: str) -> dict[str, Any]:
    graph = build_nl_graph(context=demo_context(), demo=True)
    config = {"configurable": {"thread_id": "t"}}
    state: dict[str, Any] = graph.invoke({"utterance": utterance}, config=config)
    assert state["demo"] is True and state.get("error") is None
    return state


class TestDemo:
    def test_nothing_resolved_means_every_table(self) -> None:
        state = demo("what is the weather in Lisbon")
        assert [c.description for c in state["candidates"]] == [
            "SELECT from accounts (opened_date, amount)",
            "SELECT from customers (id)",
        ]
        assert "FROM accounts" in state["q_current"]
        assert state["result"]["count"] == 2

    def test_the_first_table_answers_a_question_about_another(self) -> None:
        state = demo("how many customers are there")
        assert (state["confirmed"], state["user_selection"]) == (True, 0)
        assert state["q_current"] == "SELECT COUNT(*) AS total_count FROM accounts"
        assert state["result"]["rows"] == [["2"]]  # there is one customer

    def test_an_unresolved_term_is_dropped(self) -> None:
        nodes = _node_impls.make_operational_nodes(demo_context())
        unread = EntityResolutionResult(unresolved=["churn"])
        out = nodes["candidate_generation"](
            NLInterfaceState(utterance="churn", entity_result=unread)
        )
        assert len(out["candidates"]) == 2 and "error" not in out

    def test_bands_and_cost_are_made_up(self) -> None:
        candidates = demo("list customers")["candidates"]
        assert [c.band_coverage for c in candidates] == [["B1"], ["B1"]]
        assert [c.cost_estimate for c in candidates] == [2.0, 1.0]  # columns

    def test_missing_numbers_are_filled_in_silence(self) -> None:
        rolling = demo("total amount over a rolling window")
        assert "INTERVAL '30 days'" in rolling["q_current"]
        assert "LIMIT 10" in demo("top amounts")["q_current"]

    def test_the_clarification_names_nothing(self) -> None:
        nodes = _node_impls.make_operational_nodes(demo_context())
        out = nodes["clarification"](NLInterfaceState(utterance="x"))
        assert out["error"]["message"] == "the question needs clarification"

    def test_with_a_model_the_confirmed_candidate_is_not_what_runs(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        class Agent:
            def run_sync(self, *_a: Any, **_kw: Any) -> Any:
                return type("Reply", (), {"output": "SELECT id FROM customers"})

        monkeypatch.setattr(_node_impls, "make_sql_agent", lambda _model: Agent())
        nodes = _node_impls.make_operational_nodes(demo_context(), model=object())
        state = NLInterfaceState(utterance="x")
        state = state.model_copy(update=nodes["candidate_generation"](state))
        state = state.model_copy(update=nodes["confirmation_loop"](state))
        assert state.user_selection == 0
        assert "accounts" in state.candidates[0].description
        assert "customers" in nodes["dag_construction"](state)["q_current"]


# ---------------------------------------------------------------------------
# The page
# ---------------------------------------------------------------------------


def test_every_test_that_the_page_names_exists() -> None:
    """``Class::test`` is a test of this file; others are named with their path."""
    page = evidence.ROOT / "docs" / "reference" / "nl-interpretation-audit.md"
    named = re.findall(
        r"`(tests/\S+?\.py::)?((?:Test\w+::)?test_\w+)`", page.read_text()
    )
    here = "tests/dgm_ab/test_nl_audit.py::"
    assert named
    refs = {f"test:{path or here}{name}" for path, name in named}
    problems = {r: evidence.problem(r, True) for r in refs}
    assert {r: p for r, p in problems.items() if p} == {}
