"""``dgm_correlate``, the contract tool (§12.3; D54; #133).

The data and the expected rows are the worked example of §5.2.2, plus a
customer without a region.  Both answers come from real ``dgm_query`` calls;
only the language model is scripted.
"""

from __future__ import annotations

import asyncio
import dataclasses
from functools import cache
from typing import Any

import duckdb
import pytest
from pydantic_ai.messages import ModelMessage, ModelResponse, ToolCallPart
from pydantic_ai.models.function import AgentInfo, FunctionModel

from sqldim.application.ask import make_default_budget
from sqldim.core.query.dgm.annotations import (
    Additivity,
    Conformed,
    Degenerate,
    FactlessFact,
    Grain,
    GrainKind,
    MedallionLayer,
    RolePlaying,
)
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
from sqldim.core.query.dgm.nl.supervisor._auth import Action
from sqldim.core.query.dgm.nl.supervisor._dispatch import execute_tool
from sqldim.core.query.dgm.nl.supervisor._graph import make_runtime, run_supervisor
from sqldim.core.query.dgm.nl.supervisor._schemas import CorrelateOutput
from sqldim.core.query.dgm.nl.supervisor._tools import build_registry
from sqldim.core.query.dgm.nl.supervisor._tools_correlate import CorrelateTool
from sqldim.core.query.dgm.nl.supervisor._tools_query import ContractQueryTool
from sqldim.core.query.dgm.nl.supervisor._types import (
    CallStatus,
    Outcome,
    ToolCallRequest,
    ToolCallResult,
    ToolContext,
    ToolErrorKind,
)
from tests.supervisor._fakes import auth
from tests.supervisor.test_query_tool import context, error, script

STRING, REAL = PropType("String"), PropType("Real")
SCHEMA = """
CREATE TABLE customer (id VARCHAR, region VARCHAR);
INSERT INTO customer VALUES ('C1','N'), ('C2','N'), ('C3','S'), ('C4',NULL);
CREATE TABLE sale (id VARCHAR, customer_id VARCHAR, revenue DOUBLE, channel VARCHAR);
INSERT INTO sale VALUES ('S1','C1',100,'web'), ('S2','C1',200,'shop'),
                        ('S3','C2',50,'web'), ('S4','C2',70,'web'), ('S5','C4',7,'web');
CREATE TABLE refund (id VARCHAR, customer_id VARCHAR, amount DOUBLE, channel VARCHAR);
INSERT INTO refund VALUES ('R1','C1',10,'web'), ('R2','C1',20,'web'),
                          ('R3','C1',30,'web'), ('R4','C3',5,'web'), ('R5','C4',1,'web');
CREATE TABLE visit (id VARCHAR, customer_id VARCHAR, minutes DOUBLE);
INSERT INTO visit VALUES ('V1','C1',9);
"""


def _type(name: str, kind: NodeKind, **props: PropType) -> NodeType:
    columns = {"id": STRING, **props}
    table = NodeTable(name.lower(), ("id",), {c: c for c in columns})
    return NodeType(name, kind, columns, table)


def _of_customer(fact: str, label: str) -> EdgeType:
    held = ForeignKey(Holder.TARGET, ("customer_id",), Reference.ENTITY_KEY)
    return EdgeType("Customer", fact, label, EdgeKind.VERB, mapping=held)


KINDS = {
    k.__name__
    for k in (
        Additivity,
        Conformed,
        Degenerate,
        FactlessFact,
        Grain,
        MedallionLayer,
        RolePlaying,
    )
} | {"SCDType", "BridgeSemantics"}


def model(kinds: set[str] = KINDS) -> DGMModel:
    facts = ("Sale", "Refund", "Visit")
    shared = [Conformed("Customer", {"Sale", "Refund"})] if "Conformed" in kinds else []
    return DGMModel(
        (
            _type("Customer", NodeKind.DIM, region=STRING),
            _type("Sale", NodeKind.FACT, revenue=REAL, channel=STRING),
            _type("Refund", NodeKind.FACT, amount=REAL, channel=STRING),
            _type("Visit", NodeKind.FACT, minutes=REAL),
        ),
        (
            _of_customer("Sale", "placed"),
            _of_customer("Refund", "claimed"),
            _of_customer("Visit", "made"),
        ),
        (*(Grain(f, GrainKind.EVENT) for f in facts), *shared),
        frozenset(kinds),
    )


class Shop:
    """The example of §5.2.2 as a dataset."""

    def __init__(self, declared: DGMModel | None = None) -> None:
        self._model = declared or model()
        self.setups = 0

    def dgm_model(self) -> DGMModel:
        return self._model

    def setup(self) -> None:
        self.setups += 1
        self._con = duckdb.connect()
        self._con.execute(SCHEMA)

    def get_connection(self) -> Any:
        return self._con

    def teardown(self) -> None:
        self._con.close()


ALIGN = {Action.READ, Action.CORRELATE}
GRANTS = {"shop": ALIGN}


def grounded(*refs: str, us: str = "") -> dict[str, Any]:
    """``Type.prop`` is grounded, ``Type`` is named; *us* filters the region."""
    props = [r.split(".") for r in refs if "." in r]
    region = {"alias": "t_customer", "prop": "region"}
    values = [{"ref": region, "op": "=", "words": us, "value": us}] if us else []
    return {
        "resolved": [{"alias": f"t_{t.lower()}", "prop": p} for t, p in props],
        "values": values,
        "unresolved": [],
        "node_aliases": {t: f"t_{t.lower()}" for t in refs if "." not in t},
        "functions": [
            {"fn": "COUNT", "alias": f"t_{t.lower()}", "prop": None, "words": t}
            for t in refs
            if t in ("Sale", "Refund", "Visit")
        ],
    }


@cache
def ask(call_id: str, *refs: str, us: str = "") -> ToolCallResult:
    """A real ``dgm_query`` over the example."""
    words = f"{' '.join(refs)} {us}"
    asked = ToolCallRequest(
        call_id=call_id,
        tool_name="dgm_query",
        arguments={"dataset": "shop", "utterance": words},
        budget_fraction=1.0,
        datasets=["shop"],
        idempotency_key="k",
    )
    tool = ContractQueryTool(script(entity=grounded(*refs, us=us)).model)
    ctx = context(Shop(), grants=GRANTS)
    result = asyncio.run(execute_tool(asked, {"dgm_query": tool}, ctx))
    assert result.status is CallStatus.SUCCEEDED, result.error
    return result


def correlate(
    left: ToolCallResult,
    right: ToolCallResult,
    keys: list[str],
    *,
    shop: Any = None,
    ctx: ToolContext | None = None,
) -> ToolCallResult:
    asked = ToolCallRequest(
        call_id="c",
        tool_name="dgm_correlate",
        arguments={"left": left.call_id, "right": right.call_id, "keys": keys},
        depends_on=[left.call_id, right.call_id],
        budget_fraction=1.0,
        datasets=sorted({*left.datasets, *right.datasets}),
        idempotency_key="k",
    )
    ctx = dataclasses.replace(
        ctx or context(shop or Shop(), grants=GRANTS),
        results={r.call_id: r for r in (left, right)},
    )
    registry = {"dgm_correlate": CorrelateTool()}
    return asyncio.run(execute_tool(asked, registry, ctx))


def rows(result: ToolCallResult) -> list[dict[str, Any]]:
    assert result.status is CallStatus.SUCCEEDED, result.error
    return CorrelateOutput.model_validate(result.data).rows


def refused(
    result: ToolCallResult, rule: str, status: CallStatus = CallStatus.FAILED
) -> dict[str, Any]:
    assert result.status is status
    kind, message = error(result)
    assert kind is ToolErrorKind.INVALID_ARGUMENTS and message.startswith(f"{rule}: ")
    assert result.error is not None and result.error.context["rule"] == rule
    return result.error.context


def by_id(found: list[dict[str, Any]]) -> dict[Any, tuple[Any, ...]]:
    out = {}
    for row in found:
        key, *measures = row.values()
        out[key] = tuple(measures)
    return out


class TestAligned:
    def test_the_worked_example_of_the_specification(self) -> None:
        sold, returned = (
            ask("s", "Customer.id", "Sale.revenue"),
            ask("r", "Customer.id", "Refund"),
        )
        result = correlate(sold, returned, ["Customer.id"])
        found = rows(result)
        assert list(found[0]) == ["Customer.id", "s.sum_revenue", "r.count_refund"]
        assert by_id(found) == {
            "C1": (300, 3),
            "C2": (120, 0),  # DA4: no return is a COUNT of 0
            "C3": (None, 1),  # DA4: no sale is a SUM of NULL
            "C4": (7, 1),
        }
        assert result.data["question_keys"] == {
            "s": sold.data["question_key"],
            "r": returned.data["question_key"],
        }
        assert result.datasets == ["shop"] and result.is_contract_success
        assert result.cost_actual.cpu_ops == result.cost_actual.io_ops == 0

    def test_the_sides_may_be_swapped(self) -> None:
        a, b = (
            ask("s", "Customer.id", "Sale.revenue"),
            ask("r", "Customer.id", "Refund"),
        )
        there = by_id(rows(correlate(a, b, ["Customer.id"])))
        back = by_id(rows(correlate(b, a, ["Customer.id"])))
        assert back == {k: v[::-1] for k, v in there.items()}

    def test_a_null_key_meets_a_null_key(self) -> None:
        a = ask("s", "Customer.region", "Sale.revenue")
        b = ask("r", "Customer.region", "Refund.amount")
        found = by_id(rows(correlate(a, b, ["Customer.region"])))
        assert found == {"N": (420, 60), "S": (None, 5), None: (7, 1)}

    def test_two_keys_in_any_order(self) -> None:
        refs = ("Customer.id", "Customer.region")
        a, b = ask("s", *refs, "Sale.revenue"), ask("r", *refs, "Refund")
        found = rows(correlate(a, b, ["Customer.region", "Customer.id"]))
        assert {tuple(r.values()) for r in found} == {
            ("N", "C1", 300, 3),
            ("N", "C2", 120, 0),
            ("S", "C3", None, 1),
            (None, "C4", 7, 1),
        }

    def test_each_measure_keeps_the_filter_of_its_own_question(self) -> None:
        southern = ask("s", "Customer.id", "Refund", us="S")
        everywhere = ask("r", "Customer.id", "Refund.amount")
        found = by_id(rows(correlate(southern, everywhere, ["Customer.id"])))
        assert found == {"C3": (1, 5), "C1": (0, 60), "C4": (0, 1)}

    def test_two_empty_answers_are_an_empty_success(self) -> None:
        a = ask("s", "Customer.id", "Sale.revenue", us="nowhere")
        b = ask("r", "Customer.id", "Refund", us="nowhere")
        result = correlate(a, b, ["Customer.id"])
        assert rows(result) == [] and result.is_contract_success


class TestRefused:
    SOLD = ("s", "Customer.id", "Sale.revenue")

    def test_keys_that_are_not_the_grouping_of_both(self) -> None:
        sold, by_region = ask(*self.SOLD), ask("r", "Customer.region", "Refund")
        for keys in (["Customer.id"], ["Customer.region"], ["Refund.channel"]):
            found = refused(correlate(sold, by_region, keys), "DA2")
            assert found["group_by"] == {"s": ["Customer.id"], "r": ["Customer.region"]}

    def test_a_wrong_name_of_the_keys_can_be_planned_again(self) -> None:
        """A planner sees no question, so it is told the keys (D72)."""
        a, b = ask(*self.SOLD), ask("r", "Customer.id", "Refund.amount")
        result = correlate(a, b, ["id"])
        refused(result, "DA2", CallStatus.REJECTED)
        assert result.error is not None
        assert "s groups by Customer.id and r groups by Customer.id" in (
            result.error.message
        )
        assert rows(correlate(a, b, ["Customer.id"]))

    def test_a_coarser_key_than_one_side(self) -> None:
        fine = ask("r", "Customer.id", "Customer.region", "Refund")
        refused(correlate(ask(*self.SOLD), fine, ["Customer.id"]), "DA2")
        fine_too = ask("s", "Customer.id", "Customer.region", "Sale.revenue")
        coarser = correlate(fine_too, fine, ["Customer.id"])
        refused(coarser, "DA2", CallStatus.REJECTED)  # both have the same two keys

    def test_a_dimension_not_conformed_for_both_facts(self) -> None:
        visits = ask("v", "Customer.id", "Visit.minutes")
        found = refused(correlate(ask(*self.SOLD), visits, ["Customer.id"]), "DA2")
        assert found["keys"] == ["Customer.id"] and found["facts"] == ["Sale", "Visit"]

    def test_a_key_that_belongs_to_a_fact(self) -> None:
        a = ask("s", "Customer", "Sale.channel", "Sale.revenue")
        b = ask("t", "Customer", "Sale.channel", "Sale")
        assert refused(correlate(a, b, ["Sale.channel"]), "DA2")["keys"] == [
            "Sale.channel"
        ]

    def test_a_question_that_measures_no_fact(self) -> None:
        sold = ask(*self.SOLD)
        question = {**sold.data["question"]}
        anchors, _join, *rest = question["skeleton"]
        question["skeleton"] = [anchors, [], *rest]
        bare = sold.model_copy(
            update={"call_id": "b", "data": {**sold.data, "question": question}}
        )
        refused(correlate(sold, bare, ["Customer.id"]), "DA1")

    def test_a_result_with_itself(self) -> None:
        refused(correlate(ask(*self.SOLD), ask(*self.SOLD), ["Customer.id"]), "DA1")

    def test_two_datasets(self) -> None:
        other = ask("r", "Customer.id", "Refund").model_copy(
            update={"datasets": ["shop2"]}
        )
        grants = {"shop": ALIGN, "shop2": ALIGN}
        ctx = context(Shop(), grants=grants)
        result = correlate(ask(*self.SOLD), other, ["Customer.id"], ctx=ctx)
        assert refused(result, "DA2")["datasets"] == ["shop", "shop2"]

    def test_reading_the_data_is_not_a_grant_to_correlate_it(self) -> None:
        ctx = context(Shop(), grants={"shop": {Action.READ}})
        pair = ask(*self.SOLD), ask("r", "Customer.id", "Refund")
        result = correlate(*pair, ["Customer.id"], ctx=ctx)
        assert error(result)[0] is ToolErrorKind.UNAUTHORIZED

    def test_an_answer_that_is_still_a_job(self) -> None:
        sold = ask(*self.SOLD)
        job = {**sold.data, "decision": "ASYNC", "rows": None, "job": {"job_id": "j"}}
        waiting = sold.model_copy(update={"call_id": "w", "data": job})
        kind, message = error(correlate(sold, waiting, ["Customer.id"]))
        assert kind is ToolErrorKind.UNSUPPORTED and message.startswith("w ")

    def test_a_model_that_does_not_state_conformed(self) -> None:
        shop = Shop(model(KINDS - {"Conformed"}))
        pair = ask(*self.SOLD), ask("r", "Customer.id", "Refund")
        kind, message = error(correlate(*pair, ["Customer.id"], shop=shop))
        assert kind is ToolErrorKind.UNSUPPORTED and "Conformed" in message

    @pytest.mark.parametrize("damage", ["lost column", "repeated key"])
    def test_rows_that_are_not_the_answer_to_the_question(self, damage: str) -> None:
        sold = ask(*self.SOLD)
        found = list(sold.data["rows"])
        if damage == "lost column":
            found[0] = {"id": "C1"}
        else:
            found.append(found[0])
        broken = sold.model_copy(
            update={"call_id": "b", "data": {**sold.data, "rows": found}}
        )
        result = correlate(sold, broken, ["Customer.id"])
        assert error(result)[0] is ToolErrorKind.INVALID_OUTPUT

    def test_nothing_is_loaded(self) -> None:
        shop = Shop()
        pair = ask(*self.SOLD), ask("r", "Customer.id", "Refund")
        rows(correlate(*pair, ["Customer.id"], shop=shop))
        assert shop.setups == 0


class TestRegistration:
    def test_it_is_available_with_dgm_query(self) -> None:
        tool = build_registry()["dgm_correlate"]
        assert not tool.capability_schema.available
        assert "language model" in getattr(tool, "missing")
        tool = build_registry(model=script().model)["dgm_correlate"]
        assert isinstance(tool, CorrelateTool) and tool.capability_schema.available


def planning() -> FunctionModel:
    """The scripted agents, and a plan that aligns the answers of two steps."""
    refs = {"sold": ("Customer.id", "Sale.revenue"), "back": ("Customer.id", "Refund")}

    def entity(prompt: str) -> dict[str, Any]:
        return grounded(*refs["sold" if "sold" in prompt else "back"])

    agents = script(entity=entity)

    async def reply(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        tool = info.output_tools[0]
        if "steps" not in tool.parameters_json_schema["properties"]:
            return await agents._reply(messages, info)
        steps: list[dict[str, Any]] = [
            {
                "call_id": c,
                "tool_name": "dgm_query",
                "arguments": {
                    "dataset": "shop",
                    "utterance": f"{c} Refund by customer",
                },
                "budget_fraction": 0.4,
            }
            for c in refs
        ]
        steps.append(
            {
                "call_id": "both",
                "tool_name": "dgm_correlate",
                "arguments": {"left": "sold", "right": "back", "keys": ["Customer.id"]},
                "depends_on": ["sold", "back"],
                "budget_fraction": 0.2,
            }
        )
        plan = {"steps": steps, "confidence": 0.9, "reasoning": "ask twice, align"}
        return ModelResponse(parts=[ToolCallPart(tool.name, plan)])

    return FunctionModel(reply)


class TestSupervisor:
    def test_a_run_aligns_two_earlier_answers(self) -> None:
        runtime = make_runtime(
            auth(GRANTS),
            lambda _dataset: Shop(),
            make_default_budget(),
            model=planning(),
        )
        state = run_supervisor("sales and returns by customer", runtime, thread_id="t")
        assert state.outcome is Outcome.COMPLETE, state.results
        assert by_id(rows(state.results["both"])) == {
            "C1": (300, 3),
            "C2": (120, 0),
            "C3": (None, 1),
            "C4": (7, 1),
        }
        assert state.synthesis is not None and "back.count_refund" in state.synthesis
