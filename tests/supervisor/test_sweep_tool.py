"""``dgm_sensitivity_sweep``, the contract tool (§12.3; D53; #134).

The source is a real ``dgm_query`` result over the bundled ``commerce``
dataset; only its language model is scripted.  Expected rows come from SQL
written by hand for each value.
"""

from __future__ import annotations

import asyncio
import dataclasses
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import timedelta
from typing import Any

import pytest
from pydantic_ai.messages import ModelMessage, ModelResponse, ToolCallPart
from pydantic_ai.models.function import AgentInfo, FunctionModel

from sqldim.application.ask import make_default_budget
from sqldim.application.nl_host import MeteredBackend, open_dataset
from sqldim.application.supervisor_host import open_local_dataset
from sqldim.core.query.dgm.nl.supervisor._auth import Action
from sqldim.core.query.dgm.nl.supervisor._dispatch import execute_tool
from sqldim.core.query.dgm.nl.supervisor._graph import make_runtime, run_supervisor
from sqldim.core.query.dgm.nl.supervisor._schemas import SensitivitySweepOutput
from sqldim.core.query.dgm.nl.supervisor._tools import build_registry
from sqldim.core.query.dgm.nl.supervisor._tools_invariants import CostNotEstimated
from sqldim.core.query.dgm.nl.supervisor._tools_query import ContractQueryTool
from sqldim.core.query.dgm.nl.supervisor._tools_sweep import SensitivitySweepTool
from sqldim.core.query.dgm.nl.supervisor._types import (
    CallStatus,
    Outcome,
    ToolCallRequest,
    ToolCallResult,
    ToolContext,
    ToolErrorKind,
)
from sqldim.core.query.dgm.planner._gate import (
    AsyncTarget,
    BudgetDecisionKind,
    ExecutionBudget,
    ExecutionGate,
    Substitution,
)
from sqldim.core.query.dgm.planner._targets import CostEstimate, SinkTarget
from sqldim.core.query.dgm.runtime import JobTicket
from tests.supervisor._fakes import auth
from tests.supervisor.test_query_tool import (
    Shared,
    cancel_when,
    context,
    error,
    request,
    script,
)

UTTERANCE = "total quantity of US customers in orders of more than 1 unit"
COUNTRY = "Customer.country_code ="
QUANTITY = "Order.quantity >"
HOURS = "SELECT SUM(a.range * b.range) FROM range(10000000) a, range(1000000) b"


def expected(con: Any, country: str = "US", above: int = 1) -> Any:
    return con.execute(
        "SELECT SUM(quantity) FROM orders WHERE quantity > ? AND customer_id IN "
        "(SELECT customer_id FROM customers WHERE country_code = ?)",
        [above, country],
    ).fetchone()[0]


def grounded(_prompt: str) -> dict[str, Any]:
    country = {"alias": "t_customer", "prop": "country_code"}
    quantity = {"alias": "t_order", "prop": "quantity"}
    return {
        "resolved": [quantity],
        "functions": [
            {"fn": "SUM", "alias": "t_order", "prop": "quantity", "words": "total"}
        ],
        "values": [
            {"ref": country, "op": "=", "words": "US", "value": "US"},
            {"ref": quantity, "op": ">", "words": "1", "value": 1},
        ],
        "unresolved": [],
        "node_aliases": {},
    }


@pytest.fixture(scope="module")
def loaded() -> Iterator[Any]:
    source = open_local_dataset("commerce")
    source.setup()
    yield source
    source.teardown()


@pytest.fixture(scope="module")
def answered(loaded: Any) -> ToolCallResult:
    """The result of the ``dgm_query`` every sweep here starts from."""
    ask = request().model_copy(
        update={"arguments": {"dataset": "commerce", "utterance": UTTERANCE}}
    )
    tools = {"dgm_query": ContractQueryTool(script(entity=grounded).model)}
    result = asyncio.run(execute_tool(ask, tools, context(Shared(loaded))))
    assert result.status is CallStatus.SUCCEEDED, result.error
    return result


@pytest.fixture
def commerce(loaded: Any) -> Shared:
    return Shared(loaded)


@pytest.fixture
def ran(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """The SQL of every statement the backend is given."""
    seen: list[str] = []
    run = MeteredBackend.execute

    def execute(self: Any, sql: str, datasets: frozenset[str]) -> Any:
        seen.append(sql)
        return run(self, sql, datasets)

    monkeypatch.setattr(MeteredBackend, "execute", execute)
    return seen


def sweep(
    ctx: ToolContext,
    source: ToolCallResult | None,
    values: list[Any],
    parameter: str = COUNTRY,
    *,
    opener: Any = open_dataset,
) -> ToolCallResult:
    asked = ToolCallRequest(
        call_id="s",
        tool_name="dgm_sensitivity_sweep",
        arguments={"source": "q", "parameter": parameter, "values": values},
        depends_on=["q"],
        budget_fraction=1.0,
        datasets=["commerce"],
        idempotency_key="k",
    )
    ctx = dataclasses.replace(ctx, results={"q": source} if source else {})
    tools = {"dgm_sensitivity_sweep": SensitivitySweepTool(open_dataset=opener)}
    return asyncio.run(execute_tool(asked, tools, ctx))


def points(result: ToolCallResult) -> list[Any]:
    assert result.status is CallStatus.SUCCEEDED, result.error
    return SensitivitySweepOutput.model_validate(result.data).points


def only_value(rows: list[dict[str, Any]]) -> Any:
    ((value,),) = [tuple(r.values()) for r in rows]
    return value


def limited(cpu_ops: int, **changes: Any) -> ExecutionBudget:
    limit = CostEstimate(cpu_ops=cpu_ops, io_ops=0)
    return dataclasses.replace(
        make_default_budget(),
        streaming_threshold=limit,
        async_threshold=limit,
        max_estimated_cost=limit,
        **changes,
    )


class TestAnswer:
    def test_every_value_is_answered_in_the_order_given(
        self, commerce: Shared, loaded: Any, answered: ToolCallResult, ran: list[str]
    ) -> None:
        values = ["DE", "US", "nowhere", "US"]
        result = sweep(context(commerce), answered, values)
        got = points(result)
        con = loaded.get_connection()
        assert [p.value for p in got] == values
        assert [only_value(p.rows) for p in got] == [expected(con, v) for v in values]
        assert only_value(got[2].rows) is None  # reported, not left out
        assert len(ran) == len(values)
        assert result.is_contract_success and result.datasets == ["commerce"]
        assert result.decision is BudgetDecisionKind.PROCEED
        assert (commerce.setups, commerce.teardowns) == (1, 1)

    def test_the_result_says_which_question_each_point_is(
        self, commerce: Shared, answered: ToolCallResult
    ) -> None:
        assert answered.data["question"]["parameters"] == {COUNTRY: "US", QUANTITY: 1}
        result = sweep(context(commerce), answered, ["US", "DE"])
        same, other = points(result)
        assert result.data["source_key"] == answered.data["question_key"]
        assert result.data["parameter"] == COUNTRY
        assert same.question_key == answered.data["question_key"]
        assert same.rows == answered.data["rows"]
        assert other.question_key != same.question_key

    def test_only_the_parameter_named_changes(
        self, commerce: Shared, loaded: Any, answered: ToolCallResult
    ) -> None:
        got = points(sweep(context(commerce), answered, [0, 2], QUANTITY))
        con = loaded.get_connection()
        want = [expected(con, "US", n) for n in (0, 2)]
        assert [only_value(p.rows) for p in got] == want
        assert want[0] != want[1]

    def test_the_cost_is_the_measured_sum(
        self, commerce: Shared, answered: ToolCallResult
    ) -> None:
        one = sweep(context(commerce), answered, ["US"]).cost_actual
        two = sweep(context(commerce), answered, ["US", "US"]).cost_actual
        assert one.io_ops > 0
        assert (two.cpu_ops, two.io_ops) == (2 * one.cpu_ops, 2 * one.io_ops)


class TestArguments:
    @pytest.mark.parametrize(
        "name", ["Customer.country_code", "Customer.country_code !=", "Order.placed_at"]
    )
    def test_a_name_that_is_no_parameter_of_the_question(
        self, commerce: Shared, answered: ToolCallResult, name: str
    ) -> None:
        result = sweep(context(commerce), answered, ["US"], name)
        assert error(result)[0] is ToolErrorKind.INVALID_ARGUMENTS
        assert result.error is not None
        assert result.error.context["parameters"] == [COUNTRY, QUANTITY]
        assert commerce.setups == 0

    @pytest.mark.parametrize(
        "name",
        ["as_of", "node_resolution", "edge_resolution", "scd_resolution", "time_zone"],
    )
    def test_a_parameter_of_time_is_unsupported_and_not_invalid(
        self, commerce: Shared, answered: ToolCallResult, name: str
    ) -> None:
        """#309, #384: §8.15 lists it, so the request is not wrong."""
        result = sweep(context(commerce), answered, ["2024-06-30"], name)
        assert error(result)[0] is ToolErrorKind.UNSUPPORTED
        assert result.error is not None
        assert result.error.context["parameters"] == [COUNTRY, QUANTITY]
        assert commerce.setups == 0

    def test_every_value_outside_the_domain_is_named(
        self, commerce: Shared, answered: ToolCallResult, ran: list[str]
    ) -> None:
        bad = [2.5, "3", True, None, [1], float("nan")]
        result = sweep(context(commerce), answered, [1, *bad, 2], QUANTITY)
        kind, message = error(result)
        assert kind is ToolErrorKind.INVALID_ARGUMENTS
        assert result.error is not None
        named = [v["value"] for v in result.error.context["invalid_values"]]
        assert [repr(v) for v in named] == [repr(v) for v in bad]
        assert all(repr(v) in message for v in bad)
        assert ran == [] and result.cost_actual.cpu_ops == 0
        assert commerce.teardowns == 1

    def test_more_values_than_the_policy_admits(
        self, commerce: Shared, answered: ToolCallResult
    ) -> None:
        result = sweep(context(commerce), answered, ["US"] * 51)
        assert error(result)[0] is ToolErrorKind.INVALID_ARGUMENTS
        assert commerce.setups == 0


class TestSource:
    def test_a_result_the_call_does_not_have(self, commerce: Shared) -> None:
        result = sweep(context(commerce), None, ["US"])
        assert error(result)[0] is ToolErrorKind.DEPENDENCY_NOT_MET

    def test_a_result_that_holds_no_question(
        self, commerce: Shared, answered: ToolCallResult
    ) -> None:
        bare = answered.model_copy(update={"data": {**answered.data, "question": None}})
        result = sweep(context(commerce), bare, ["US"])
        assert error(result)[0] is ToolErrorKind.INVALID_ARGUMENTS

    def test_a_model_that_changed_since_the_source(
        self, commerce: Shared, answered: ToolCallResult, ran: list[str]
    ) -> None:
        data = {**answered.data, "question_key": "another schema"}
        old = answered.model_copy(update={"data": data})
        kind, message = error(sweep(context(commerce), old, ["US"]))
        assert kind is ToolErrorKind.TOOL_FAILURE
        assert "no longer gives the source question" in message
        assert ran == []

    def test_a_dataset_without_a_grant_is_never_opened(
        self, commerce: Shared, answered: ToolCallResult
    ) -> None:
        ctx = context(commerce, grants={"sales": {Action.READ}})
        assert error(sweep(ctx, answered, ["US"]))[0] is ToolErrorKind.UNAUTHORIZED
        assert commerce.setups == 0


class TestBudget:
    def test_the_gate_decides_once_on_the_total(
        self,
        commerce: Shared,
        answered: ToolCallResult,
        ran: list[str],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        asked: list[tuple[Any, ExecutionBudget]] = []
        gate = ExecutionGate.gate

        def once(self: Any, plan: Any, budget: ExecutionBudget) -> Any:
            asked.append((plan.cost_estimate, budget))
            return gate(self, plan, budget)

        monkeypatch.setattr(ExecutionGate, "gate", once)
        allowed = frozenset({Substitution.SAMPLE})
        budget = limited(10**9, substitutions=allowed)
        points(sweep(context(commerce, budget=budget), answered, ["US"]))
        ((single, _),) = asked
        one = single.cpu_ops + single.io_ops
        asked.clear()
        ran.clear()

        # Any one point fits this budget; the three together do not.
        budget = limited(int(one * 1.5), substitutions=allowed)
        result = sweep(context(commerce, budget=budget), answered, ["US", "DE", "FR"])
        assert result.status is CallStatus.REJECTED
        assert error(result)[0] is ToolErrorKind.BUDGET_REJECTED
        assert len(asked) == 1 and ran == []
        assert result.cost_actual.cpu_ops == result.cost_actual.io_ops == 0
        assert asked[0][1].substitutions == frozenset()  # nothing may be replaced
        assert result.error is not None
        total = result.error.context["total_cost"]
        assert total["cpu_ops"] + total["io_ops"] > 1.5 * one
        assert result.error.context["points"] == 3

        points(sweep(context(commerce, budget=budget), answered, ["US"]))


class TestPartial:
    def test_a_point_that_fails_keeps_the_completed_ones(
        self,
        commerce: Shared,
        loaded: Any,
        answered: ToolCallResult,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        run, calls = MeteredBackend.execute, []

        def second_fails(self: Any, sql: str, datasets: frozenset[str]) -> Any:
            calls.append(sql)
            if len(calls) == 2:
                sql = "SELECT error('disk full')"
            return run(self, sql, datasets)

        monkeypatch.setattr(MeteredBackend, "execute", second_fails)
        result = sweep(context(commerce), answered, ["US", "DE", "FR"])
        assert result.status is CallStatus.FAILED and result.data is None
        assert error(result)[0] is ToolErrorKind.TOOL_FAILURE
        assert result.error is not None
        (kept,) = result.error.context["completed"]
        assert kept["value"] == "US"
        assert only_value(kept["rows"]) == expected(loaded.get_connection())
        assert result.error.context["stopped_at"] == "DE"
        assert len(calls) == 2  # the third is not run after a failure
        assert result.cost_actual.io_ops > 0
        assert commerce.teardowns == 1

    @pytest.fixture
    def second_endless(self, monkeypatch: pytest.MonkeyPatch) -> threading.Event:
        """Makes the second point run for hours; set once it has been started."""
        running, run = threading.Event(), MeteredBackend.execute
        calls: list[str] = []

        def slow(self: Any, sql: str, datasets: frozenset[str]) -> Any:
            calls.append(sql)
            if len(calls) == 2:
                running.set()
                sql = HOURS
            return run(self, sql, datasets)

        monkeypatch.setattr(MeteredBackend, "execute", slow)
        return running

    def test_the_token_stops_it(
        self,
        commerce: Shared,
        answered: ToolCallResult,
        second_endless: threading.Event,
    ) -> None:
        ctx = context(commerce)
        cancel_when(ctx, second_endless)
        result = sweep(ctx, answered, ["US", "DE"])
        assert result.status is CallStatus.CANCELLED
        assert result.error is not None
        assert [p["value"] for p in result.error.context["completed"]] == ["US"]
        assert commerce.teardowns == 1

    def test_the_time_limit_stops_it(
        self,
        commerce: Shared,
        answered: ToolCallResult,
        second_endless: threading.Event,
    ) -> None:
        budget = dataclasses.replace(
            make_default_budget(), max_wall_time=timedelta(seconds=4)
        )
        result = sweep(context(commerce, budget=budget), answered, ["US", "DE"])
        assert error(result)[0] is ToolErrorKind.TIMEOUT
        assert second_endless.is_set()
        assert result.error is not None and result.error.retryable
        assert [p["value"] for p in result.error.context["completed"]] == ["US"]


class Sink:
    dataset_id = "results"

    def __init__(self) -> None:
        self.submissions: list[str] = []

    async def enqueue(self, job: Any) -> JobTicket:
        self.submissions.append(job.submission_id)
        return JobTicket(f"job-{len(self.submissions)}", "QUEUED")


class TestJobs:
    def test_a_host_with_a_queue_gets_one_job_per_value(
        self, commerce: Shared, answered: ToolCallResult, ran: list[str]
    ) -> None:
        sink = Sink()

        @contextmanager
        def queued(*args: Any, **kwargs: Any) -> Iterator[Any]:
            with open_dataset(*args, **kwargs) as opened:
                rt = opened.runtime
                rt.executor._sinks[SinkTarget.DUCKDB.value] = sink
                zero = CostEstimate(cpu_ops=0, io_ops=0)
                budget = dataclasses.replace(
                    rt.budget, streaming_threshold=zero, async_threshold=zero
                )
                target = AsyncTarget(SinkTarget.DUCKDB, "https://host.invalid/done")
                gate = ExecutionGate(async_target=target)
                yield dataclasses.replace(
                    opened, runtime=dataclasses.replace(rt, gate=gate, budget=budget)
                )

        grants = {"commerce": {Action.READ}, "results": {Action.READ, Action.WRITE}}
        ctx = context(commerce, grants=grants)
        result = sweep(ctx, answered, ["US", "US"], opener=queued)
        got = points(result)
        assert result.decision is BudgetDecisionKind.ASYNC
        assert [p.job["job_id"] for p in got] == ["job-1", "job-2"]
        assert all(p.rows is None for p in got) and ran == []
        assert len(set(sink.submissions)) == 2
        first = list(sink.submissions)
        sweep(ctx, answered, ["US", "US"], opener=queued)
        assert sink.submissions[2:] == first  # a repeated call repeats no job


class TestRegistration:
    def test_it_is_available_with_dgm_query(self) -> None:
        tool = build_registry()["dgm_sensitivity_sweep"]
        assert not tool.capability_schema.available
        assert "language model" in getattr(tool, "missing")
        assert not build_registry(demo=True, model=script().model)[
            "dgm_sensitivity_sweep"
        ].capability_schema.available
        tool = build_registry(model=script().model)["dgm_sensitivity_sweep"]
        assert isinstance(tool, SensitivitySweepTool)
        assert tool.capability_schema.available

    def test_no_cost_is_guessed(self, commerce: Shared) -> None:
        with pytest.raises(CostNotEstimated):
            SensitivitySweepTool().cost_estimate({}, context(commerce))


def planning() -> FunctionModel:
    """The scripted agents, and a plan that sweeps the answer of its first step."""
    agents = script(entity=grounded)

    async def reply(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        tool = info.output_tools[0]
        if "steps" not in tool.parameters_json_schema["properties"]:
            return await agents._reply(messages, info)
        steps = [
            {
                "call_id": "ask",
                "tool_name": "dgm_query",
                "arguments": {"dataset": "commerce", "utterance": UTTERANCE},
                "budget_fraction": 0.5,
            },
            {
                "call_id": "vary",
                "tool_name": "dgm_sensitivity_sweep",
                "arguments": {
                    "source": "ask",
                    "parameter": COUNTRY,
                    "values": ["US", "DE"],
                },
                "depends_on": ["ask"],
                "budget_fraction": 0.5,
            },
        ]
        plan = {"steps": steps, "confidence": 0.9, "reasoning": "ask, then vary"}
        return ModelResponse(parts=[ToolCallPart(tool.name, plan)])

    return FunctionModel(reply)


class TestSupervisor:
    def test_a_run_sweeps_the_answer_of_an_earlier_step(
        self, commerce: Shared, loaded: Any
    ) -> None:
        runtime = make_runtime(
            auth({"commerce": {Action.READ}}),
            lambda _dataset: commerce,
            make_default_budget(),
            model=planning(),
        )
        state = run_supervisor(UTTERANCE, runtime, thread_id="t")
        assert state.outcome is Outcome.COMPLETE, state.results
        con = loaded.get_connection()
        got = points(state.results["vary"])
        want = [expected(con, "US"), expected(con, "DE")]
        assert [only_value(p.rows) for p in got] == want
        assert state.synthesis is not None
        for country, total in zip(("US", "DE"), want, strict=True):
            at = state.synthesis.index(f"{COUNTRY} '{country}'")
            assert str(total) in state.synthesis[at:]
