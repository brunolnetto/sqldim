"""``dgm_query``, the contract tool (§12.2, §12.3; #153).

Only the language model is scripted.  The data is the bundled ``commerce``
dataset, loaded once; the graph, the gate, the executor and DuckDB are real.
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from typing import Any

import pytest
from pydantic_ai.messages import ModelMessage, ModelResponse, ToolCallPart
from pydantic_ai.models.function import AgentInfo, FunctionModel

from sqldim.application.ask import make_default_budget
from sqldim.application.nl_host import MeteredBackend, open_session
from sqldim.application.supervisor_host import open_local_dataset
from sqldim.core.query.dgm.lattice import schema_version
from sqldim.core.query.dgm.nl.pipeline import AgentUnavailable
from sqldim.core.query.dgm.nl.supervisor import _tool_call
from sqldim.core.query.dgm.nl.supervisor._auth import Action, DataAccess
from sqldim.core.query.dgm.nl.supervisor._dispatch import execute_tool
from sqldim.core.query.dgm.nl.supervisor._graph import make_runtime, run_supervisor
from sqldim.core.query.dgm.nl.supervisor._schemas import NLTurnResult
from sqldim.core.query.dgm.nl.supervisor._tools import build_registry
from sqldim.core.query.dgm.nl.supervisor._tools_invariants import CostNotEstimated
from sqldim.core.query.dgm.nl.supervisor._tools_query import ContractQueryTool
from sqldim.core.query.dgm.nl.supervisor._types import (
    CallStatus,
    CancelToken,
    Outcome,
    ToolCallRequest,
    ToolCallResult,
    ToolContext,
    ToolErrorKind,
)
from sqldim.core.query.dgm.planner._gate import BudgetDecisionKind, ExecutionBudget
from sqldim.core.query.dgm.runtime import JobTicket, NotConfigured
from sqldim.core.query.dgm.runtime._recommender import DeclaredQuestion
from tests.query._nl_pipeline_fixtures import (
    Costs,
    Script,
    q_customers,
    spec_of,
    world,
)
from tests.supervisor._fakes import auth

QUESTION = "total quantity of US customers"
EXPECTED = (
    "SELECT SUM(quantity) FROM orders WHERE customer_id IN "
    "(SELECT customer_id FROM customers WHERE country_code = 'US')"
)


def entity(unresolved: tuple[str, ...] = ()) -> dict[str, Any]:
    country = {"alias": "t_customer", "prop": "country_code"}
    return {
        "resolved": [{"alias": "t_order", "prop": "quantity"}],
        "values": [{"ref": country, "op": "=", "words": "US", "value": "US"}],
        "functions": [
            {"fn": "SUM", "alias": "t_order", "prop": "quantity", "words": "total"}
        ],
        "unresolved": list(unresolved),
        "node_aliases": {},
    }


class Shared:
    """A loaded source as each call opens it: counts opens, keeps the data."""

    def __init__(self, source: Any, on_setup: Callable[[], None] | None = None):
        self._source = source
        self._on_setup = on_setup
        self.setups = self.teardowns = 0

    def dgm_model(self) -> Any:
        return self._source.dgm_model()

    def setup(self) -> None:
        if self._on_setup is not None:
            self._on_setup()
        self.setups += 1

    def get_connection(self) -> Any:
        return self._source.get_connection()

    def teardown(self) -> None:
        self.teardowns += 1


@pytest.fixture(scope="module")
def loaded() -> Iterator[Any]:
    source = open_local_dataset("commerce")
    source.setup()
    yield source
    source.teardown()


@pytest.fixture
def commerce(loaded: Any) -> Shared:
    return Shared(loaded)


def script(**replies: Any) -> Script:
    return Script(**{"entity": lambda _p: entity(), **replies})


def context(
    source: Any,
    *,
    budget: ExecutionBudget | None = None,
    seconds: float = 60,
    grants: dict[str, set[Action]] | None = None,
) -> ToolContext:
    who = auth(grants if grants is not None else {"commerce": {Action.READ}})
    return ToolContext(
        auth=who,
        budget=budget or make_default_budget(),
        deadline=datetime.now(timezone.utc) + timedelta(seconds=seconds),
        cancel=CancelToken(),
        data=DataAccess(who, lambda _dataset: source),
    )


def request(fraction: float = 1.0, utterance: str = QUESTION) -> ToolCallRequest:
    return ToolCallRequest(
        call_id="q",
        tool_name="dgm_query",
        arguments={"dataset": "commerce", "utterance": utterance},
        budget_fraction=fraction,
        datasets=["commerce"],
        idempotency_key="k",
    )


def call(
    ctx: ToolContext,
    s: Script | None = None,
    *,
    fraction: float = 1.0,
    opener: Any = open_session,
    utterance: str = QUESTION,
) -> ToolCallResult:
    tool = ContractQueryTool((s or script()).model, open_session=opener)
    asked = request(fraction, utterance)
    return asyncio.run(execute_tool(asked, {"dgm_query": tool}, ctx))


def error(result: ToolCallResult) -> tuple[ToolErrorKind, str]:
    assert result.error is not None and result.data is None
    return result.error.kind, result.error.message


class TestAnswer:
    def test_the_result_is_the_exact_answer(
        self, commerce: Shared, loaded: Any
    ) -> None:
        result = call(context(commerce))
        assert result.status is CallStatus.SUCCEEDED, result.error
        turn = NLTurnResult.model_validate(result.data)
        want = loaded.get_connection().execute(EXPECTED).fetchone()[0]
        assert turn.rows is not None and len(turn.rows) == 1
        assert want in turn.rows[0].values()
        assert (turn.decision, turn.job, turn.unresolved) == ("PROCEED", None, [])
        assert turn.question_key
        assert result.is_contract_success
        assert result.decision is BudgetDecisionKind.PROCEED
        assert (commerce.setups, commerce.teardowns) == (1, 1)

    def test_a_rank_does_not_pick_between_readings_that_differ(
        self, commerce: Shared
    ) -> None:
        # No function is stated: orders are counted, or else customers.
        counted = entity() | {"resolved": [], "functions": []}
        counted["node_aliases"] = {"orders": "t_order"}
        sure = {"ranking": lambda p: {"order": list(_ids(p)), "confidence": [1.0] * 2}}
        result = call(
            context(commerce),
            script(entity=counted, **sure),
            utterance="orders of US customers",
        )
        assert result.status is CallStatus.REJECTED
        assert error(result)[0] is ToolErrorKind.NEEDS_CLARIFICATION
        assert result.error is not None
        asked = result.error.context
        assert (asked["reason"], asked["about"]) == ("ANSWERS_DIFFER", "function")
        assert len(result.offered) == 2
        assert result.cost_actual.io_ops > 0  # both were run

    def test_the_cost_is_the_measured_one(self, commerce: Shared, loaded: Any) -> None:
        cost = call(context(commerce)).cost_actual
        tables = loaded.get_connection().execute(
            "SELECT (SELECT COUNT(*) FROM orders) + (SELECT COUNT(*) FROM customers)"
        )
        assert 0 < cost.io_ops <= tables.fetchone()[0]
        assert cost.cpu_ops > 0
        assert "measured" in cost.note

    def test_an_explanation_that_failed_does_not_hide_the_answer(
        self, commerce: Shared
    ) -> None:
        bad = script(explanation={"explanation": " ", "follow_up_suggestions": []})
        result = call(context(commerce), bad)
        assert result.status is CallStatus.SUCCEEDED, result.error
        assert result.data["explanation"].startswith("The result could not be put")
        assert result.data["rows"]
        assert result.trace is not None
        assert (result.trace["ending"], result.trace["stopped_at"]) == (
            "ANSWERED",
            "ANSWER",
        )

    def test_the_trace_leads_from_the_words_to_the_query(
        self, commerce: Shared, loaded: Any
    ) -> None:
        result = call(context(commerce))
        trace = result.trace
        assert trace is not None and result.data is not None
        assert json.loads(json.dumps(trace)) == trace
        assert (trace["utterance"], trace["ending"]) == (QUESTION, "ANSWERED")
        assert trace["question_key"] == result.data["question_key"]
        assert trace["schema_version"] == schema_version(loaded.dgm_model())
        executed = trace["executed"]
        assert executed["datasets"] == ["commerce"]
        again = loaded.get_connection().execute(executed["query_text"]).fetchall()
        assert [tuple(r.values()) for r in result.data["rows"]] == again


class TestRefusals:
    def test_a_term_that_is_not_grounded(self, commerce: Shared) -> None:
        s = script(entity=entity(("churn propensity",)))
        result = call(context(commerce), s)
        assert error(result)[0] is ToolErrorKind.INVALID_ARGUMENTS
        assert result.error is not None
        assert result.error.context["unresolved"] == ["churn propensity"]
        assert result.cost_actual.cpu_ops == result.cost_actual.io_ops == 0
        assert commerce.teardowns == 1

    def test_the_child_budget_decides(self, commerce: Shared) -> None:
        result = call(context(commerce), fraction=0.0)
        assert result.status is CallStatus.REJECTED
        assert error(result)[0] in (
            ToolErrorKind.BUDGET_REJECTED,
            ToolErrorKind.NEEDS_CLARIFICATION,
        )
        assert result.cost_actual.cpu_ops == 0

    def test_a_dataset_without_a_grant_is_never_opened(self, commerce: Shared) -> None:
        result = call(context(commerce, grants={"sales": {Action.READ}}))
        assert error(result)[0] is ToolErrorKind.UNAUTHORIZED
        assert commerce.setups == 0

    def test_a_dataset_that_declares_no_model(self) -> None:
        result = call(context(object()))
        assert error(result)[0] is ToolErrorKind.UNSUPPORTED

    def test_the_model_cannot_be_reached(self, commerce: Shared) -> None:
        result = call(
            context(commerce), script(entity=AgentUnavailable("connection refused"))
        )
        assert error(result) == (ToolErrorKind.TOOL_FAILURE, "connection refused")
        assert result.error is not None and result.error.retryable
        assert result.trace is not None
        assert (result.trace["ending"], result.trace["stopped_at"]) == (
            "INCONCLUSIVE",
            "GROUNDING",
        )
        assert "trace" not in result.error.context

    def test_a_load_that_fails(self, loaded: Any) -> None:
        def boom() -> None:
            raise OSError("disk full")

        result = call(context(Shared(loaded, boom)))
        assert error(result)[0] is ToolErrorKind.TOOL_FAILURE
        assert result.error is not None
        assert result.error.context["detail"] == "disk full"
        assert result.trace is None

    def test_columns_of_one_name_are_not_merged(
        self, commerce: Shared, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        run = MeteredBackend.execute

        def twice(self: Any, sql: str, datasets: frozenset[str]) -> Any:
            return run(self, 'SELECT 1 AS "n", 2 AS "n"', datasets)

        monkeypatch.setattr(MeteredBackend, "execute", twice)
        assert error(call(context(commerce)))[0] is ToolErrorKind.INVALID_OUTPUT


# ---------------------------------------------------------------------------
# Decisions of the gate, on a host with a sink
# ---------------------------------------------------------------------------


class Sink:
    dataset_id = "results"

    def __init__(self, refuses: bool = False) -> None:
        self.refuses = refuses
        self.accepted: list[Any] = []

    async def enqueue(self, job: Any) -> JobTicket:
        if self.refuses:
            raise ConnectionError("the queue is down")
        self.accepted.append(job)
        return JobTicket("job-1", "QUEUED")


def host(
    sink: Sink | None = None,
    questions: Any = (DeclaredQuestion(spec_of(q_customers()), "All customers"),),
    **costs: Any,
) -> Any:
    """An ``open_session`` whose runtime is the pipeline tests' own."""

    @contextmanager
    def opener(source: Any, **kwargs: Any) -> Iterator[Any]:
        with open_session(source, **kwargs) as session:
            w = world(
                costs=Costs(**costs),
                sink=sink,
                async_target=sink is not None,
                questions=questions,
            )
            yield dataclasses.replace(session, runtime=w.runtime)

    return opener


def everyone(**replies: Any) -> Script:
    return Script(
        ranking=lambda p: {
            "order": sorted(_ids(p), key=lambda i: "All" not in _ids(p)[i]),
            "confidence": [0.5] * len(_ids(p)),
        },
        **replies,
    )


def _ids(prompt: str) -> dict[str, str]:
    import json

    found: dict[str, str] = json.loads(prompt.split("Candidates: ", 1)[1])
    return found


EVERYONE = {"utterance": "customers by region"}


class TestDecisions:
    def test_clarify_is_rejected_with_its_options(self, commerce: Shared) -> None:
        result = call(context(commerce), everyone(), opener=host(), **EVERYONE)
        assert result.status is CallStatus.REJECTED
        assert result.decision is BudgetDecisionKind.CLARIFY
        assert error(result)[0] is ToolErrorKind.NEEDS_CLARIFICATION
        assert result.error is not None
        options = result.error.context["options"]
        assert "Only US customers" in [o["description"] for o in options]

    def test_async_carries_the_job_and_no_rows(self, commerce: Shared) -> None:
        sink = Sink()
        opener = host(sink, everyone=5_000)
        result = call(context(commerce), everyone(), opener=opener, **EVERYONE)
        assert result.status is CallStatus.SUCCEEDED, result.error
        assert result.decision is BudgetDecisionKind.ASYNC
        assert result.data["job"] == {"job_id": "job-1", "status": "QUEUED"}
        assert result.data["rows"] is None
        assert len(sink.accepted) == 1

    def test_a_refused_job_is_not_run_in_its_place(self, commerce: Shared) -> None:
        opener = host(Sink(refuses=True), everyone=5_000)
        result = call(context(commerce), everyone(), opener=opener, **EVERYONE)
        assert result.status is CallStatus.FAILED
        assert result.decision is BudgetDecisionKind.ASYNC
        kind, message = error(result)
        assert kind is ToolErrorKind.TOOL_FAILURE
        assert "the queue is down" in message


# ---------------------------------------------------------------------------
# Time and cancellation
# ---------------------------------------------------------------------------


@pytest.fixture
def endless(monkeypatch: pytest.MonkeyPatch) -> threading.Event:
    """Makes the query run for hours; set once DuckDB has been given it."""
    running = threading.Event()
    run = MeteredBackend.execute

    def slow(self: Any, sql: str, datasets: frozenset[str]) -> Any:
        running.set()
        return run(
            self,
            "SELECT SUM(a.range * b.range) FROM range(10000000) a, range(1000000) b",
            datasets,
        )

    monkeypatch.setattr(MeteredBackend, "execute", slow)
    return running


def cancel_when(ctx: ToolContext, event: threading.Event) -> None:
    def wait() -> None:
        if event.wait(30):
            ctx.cancel.cancel()

    threading.Thread(target=wait, daemon=True).start()


class TestStopping:
    def test_the_token_stops_the_query(
        self, commerce: Shared, endless: threading.Event
    ) -> None:
        ctx = context(commerce)
        cancel_when(ctx, endless)
        result = call(ctx)
        assert result.status is CallStatus.CANCELLED
        assert error(result)[0] is ToolErrorKind.CANCELLED
        assert result.trace is not None
        assert (result.trace["ending"], result.trace["stopped_at"]) == (
            "INCONCLUSIVE",
            "EXECUTION",
        )
        assert result.trace["planned_query"] and result.trace["executed"] is None
        assert commerce.teardowns == 1

    def test_the_time_limit_stops_the_query(
        self,
        commerce: Shared,
        endless: threading.Event,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """The call ends itself; the limit of the dispatcher is far away, so a busy
        machine that takes long to stop DuckDB changes nothing (#371)."""
        monkeypatch.setattr(_tool_call, "_time_limit", lambda ctx: 3.6)
        short = dataclasses.replace(
            make_default_budget(), max_wall_time=timedelta(seconds=60)
        )
        result = call(context(commerce, budget=short))
        assert error(result) == (
            ToolErrorKind.TIMEOUT,
            "no answer within the time limit",
        )
        assert result.error is not None and result.error.retryable
        assert endless.is_set()
        assert commerce.teardowns == 1

    @pytest.mark.parametrize(("allowed", "used"), [(4, 3.6), (60, 59.5)])
    def test_the_call_keeps_time_to_stop(
        self, commerce: Shared, allowed: float, used: float
    ) -> None:
        budget = dataclasses.replace(
            make_default_budget(), max_wall_time=timedelta(seconds=allowed)
        )
        limit = _tool_call._time_limit(context(commerce, budget=budget))
        assert limit == pytest.approx(used)

    def test_a_dataset_still_loading_is_closed_when_it_has_loaded(
        self, loaded: Any
    ) -> None:
        loading = threading.Event()

        def slow_load() -> None:
            loading.set()
            time.sleep(0.5)

        source = Shared(loaded, slow_load)
        ctx = context(source)
        cancel_when(ctx, loading)
        result = call(ctx)  # asyncio.run ends after its worker threads
        assert result.status is CallStatus.CANCELLED
        assert (source.setups, source.teardowns) == (1, 1)

    def test_the_caller_is_cancelled(
        self, commerce: Shared, endless: threading.Event
    ) -> None:
        async def run() -> None:
            tools = {"dgm_query": ContractQueryTool(script().model)}
            task = asyncio.create_task(
                execute_tool(request(), tools, context(commerce))
            )
            assert await asyncio.to_thread(endless.wait, 30)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

        asyncio.run(run())
        assert commerce.teardowns == 1


# ---------------------------------------------------------------------------
# Registration, and a whole supervisor run
# ---------------------------------------------------------------------------


class TestRegistration:
    def test_without_a_model_it_stays_unavailable(self) -> None:
        tool = build_registry()["dgm_query"]
        assert not tool.capability_schema.available
        assert "language model" in getattr(tool, "missing")
        with pytest.raises(NotConfigured):
            ContractQueryTool(None)

    def test_with_a_model_it_is_the_contract_tool(self) -> None:
        tool = build_registry(model=script().model)["dgm_query"]
        assert isinstance(tool, ContractQueryTool)
        assert tool.capability_schema.available
        assert "+demo" not in tool.capability_schema.version

    def test_no_cost_is_guessed(self, commerce: Shared) -> None:
        with pytest.raises(CostNotEstimated):
            ContractQueryTool(script().model).cost_estimate({}, context(commerce))


def planning(s: Script, *calls: str) -> FunctionModel:
    """*s*, which also plans one ``dgm_query`` step per name in *calls*."""

    async def reply(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        tool = info.output_tools[0]
        if "steps" not in tool.parameters_json_schema["properties"]:
            return await s._reply(messages, info)
        steps = [
            {
                "call_id": c,
                "tool_name": "dgm_query",
                "arguments": {"dataset": "commerce", "utterance": QUESTION},
                "budget_fraction": 1 / len(calls),
            }
            for c in calls
        ]
        plan = {"steps": steps, "confidence": 0.9, "reasoning": "one question"}
        return ModelResponse(parts=[ToolCallPart(tool.name, plan)])

    return FunctionModel(reply)


class TestSupervisor:
    def test_a_run_completes_without_demo(self, commerce: Shared, loaded: Any) -> None:
        runtime = make_runtime(
            auth({"commerce": {Action.READ}}),
            lambda _dataset: commerce,
            make_default_budget(),
            model=planning(script(), "a", "b"),
        )
        state = run_supervisor(QUESTION, runtime, thread_id="t")
        assert state.outcome is Outcome.COMPLETE, state.results
        assert not runtime.demo
        want = loaded.get_connection().execute(EXPECTED).fetchone()[0]
        for r in state.results.values():
            assert r.is_contract_success
            assert want in r.data["rows"][0].values()
        assert state.spent == sum(
            r.cost_actual.cpu_ops + r.cost_actual.io_ops for r in state.results.values()
        )
        assert commerce.teardowns == 2
