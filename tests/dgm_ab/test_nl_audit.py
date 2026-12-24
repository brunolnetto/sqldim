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
    ctx = context(shop or Shop(), grants=READ, budget=budget)
    return asyncio.run(execute_tool(asked, {"dgm_query": tool}, ctx))


def answered(*args: Any, **kw: Any) -> dict[str, Any]:
    result = answer(*args, **kw)
    assert result.status is CallStatus.SUCCEEDED, result.error
    assert result.is_contract_success
    data: dict[str, Any] = result.data
    return data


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


def _swapped(shop: Shop | None = None) -> dict[str, Any]:
    """The answer of the reading that the other calls name second."""
    return answered("revenue by region", BY_REGION, shop, ranking=second_first)


# ---------------------------------------------------------------------------
# Several readings
# ---------------------------------------------------------------------------


class TestSeveralReadings:
    def test_different_answers_are_still_a_success(self, statements: list[str]) -> None:
        data = answered("revenue by region", BY_REGION)
        assert len(statements) == 1  # the other readings are never run
        assert taken(data).endswith("through Customer paid for Sale")
        assert taken(_swapped()).endswith("through Customer placed Sale")
        assert _rows(data) == {"North": 20.0, "South": 100.0}
        assert _rows(_swapped()) == {"North": 120.0}
        # The result says so: there are two readings, and which the other is.
        readings = data["readings"]
        assert (readings["total"], readings["complete"]) == (2, True)
        assert taken(_swapped()) in readings["descriptions"]
        assert "Other readings, not run: " in data["explanation"]
        assert set(data) == {
            "question_key",
            "decision",
            "question",
            "rows",
            "job",
            "explanation",
            "unresolved",
            "utterance",
            "readings",
            "unstated_values",
            "assumed",
            "unused_words",
        }

    def test_equal_answers_look_the_same_as_different_ones(self) -> None:
        agree = Shop(sales=PAID_BY_THE_BUYER)
        data = answered("revenue by region", BY_REGION, agree)
        assert _rows(data) == _rows(_swapped(agree))
        differ = answered("revenue by region", BY_REGION)
        assert data["explanation"] == differ["explanation"]

    async def test_the_readings_after_the_first_page_are_counted(self) -> None:
        with session(Script(entity=BY_REGION)) as s:
            shown = await s.ask("revenue by region")
            more = await s.answer(action="more")
        assert (len(shown["options"]), len(more["options"])) == (5, 3)
        assert (shown["total"], more["total"]) == (8, 8)
        data = await asyncio.to_thread(
            answered, "revenue of customers", REVENUE, Routes(KEYS)
        )
        assert data["readings"]["total"] == 8
        assert len(data["readings"]["descriptions"]) == 4
        assert all(d in data["explanation"] for d in data["readings"]["descriptions"])
        assert "; and 3 more." in data["explanation"]

    async def test_routes_beyond_the_limit_are_left_out(self) -> None:
        """Nine edges join the two types; eight are offered, and this is said."""
        offered, last = await _all_options(KEYS)
        assert len({d.split("; through ")[1] for d in offered}) == 8
        assert "Only the shortest routes" in last and "others may exist" in last
        data = await asyncio.to_thread(
            answered, "revenue of customers", REVENUE, Routes(KEYS)
        )
        assert data["readings"]["complete"] is False
        assert "Not every route" in data["explanation"]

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

    def test_no_confidence_stops_an_answer(self) -> None:
        data = answered("revenue by region", BY_REGION, ranking=reversed_order)
        assert taken(data).endswith("through Customer placed Sale")  # the last one

    def test_a_discarded_ranking_is_reported(self) -> None:
        """The order of the code stands."""
        bad = {"order": ["invented"], "confidence": [1.0]}
        data = answered("revenue by region", BY_REGION, ranking=bad)
        assert taken(data).endswith("through Customer paid for Sale")
        assert data["readings"]["ranking_discarded"]
        assert "could not be ranked" in data["explanation"]
        ranked = _swapped()
        assert not ranked["readings"]["ranking_discarded"]
        assert "could not be ranked" not in ranked["explanation"]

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
        result = answer("customers of North or South, churn", reading, Shop(declared))
        assert result.error is not None
        context = result.error.context
        assert context["code"] == "NO_CANDIDATES"
        assert (context["cause"], context["rule"]) == (cause, rule)
        assert why in result.error.message
        unsupported = result.error.kind is ToolErrorKind.UNSUPPORTED
        assert unsupported == (cause == "UNSUPPORTED")
        assert unsupported or result.error.kind is ToolErrorKind.INVALID_ARGUMENTS

    async def test_an_unresolved_term_ends_the_turn(self) -> None:
        """Nothing waits for the term; the next question starts from nothing."""
        replies = {"churn": entity(unresolved=["churn"]), "revenue": REVENUE}
        script = Script(entity=lambda p: replies[p.split()[0]])
        with session(script) as s:
            state = await s.ask("churn of customers")
            assert state.outcome is TurnOutcome.FAILED
            assert state.error.code == "NO_CANDIDATES" and state.options is None
            shown = await s.ask("revenue is what I meant")
        assert shown["type"] == "candidates"
        assert script.prompts("entity")[1] == "revenue is what I meant"

    def test_a_question_too_expensive_is_refused_without_options(self) -> None:
        """The local host has no refinement to offer, so it never clarifies."""
        least, none = CostEstimate(1, 1), CostEstimate(0, 0)
        tiny = dataclasses.replace(
            make_default_budget(),
            max_estimated_cost=least,
            streaming_threshold=none,
            async_threshold=least,
        )
        result = answer("revenue of customers", REVENUE, budget=tiny)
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
) -> SupervisorState:
    run = runtime(
        registry(tool),
        ScriptedPlanner(*plans),
        the_auth=auth(READ),
        opener=lambda _dataset: Shop(),  # type: ignore[arg-type]
    )
    run = dataclasses.replace(run, budget=make_default_budget())
    return run_supervisor(goal, run, history=history)


def query(utterance: str) -> SupervisorPlan:
    arguments = {"dataset": "shop", "utterance": utterance}
    return plan(step("q", arguments=arguments, fraction=1.0))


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
