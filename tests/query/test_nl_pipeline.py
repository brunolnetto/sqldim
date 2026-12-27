"""§11.10 end to end (#221, #222): the contract graph on the real runtime APIs.

Conformance tests: no demo mode, no network.  See ``_nl_pipeline_fixtures``.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any

import pytest
from langgraph.checkpoint.memory import InMemorySaver

from sqldim.core.query.dgm.nl.pipeline import (
    AgentTimeout,
    AgentUnavailable,
    DGMRuntime,
    NLInterfaceState,
    TurnOutcome,
    build_nl_pipeline,
)
from sqldim.core.query.dgm.planner import ExportPlan
from sqldim.core.query.dgm.planner._gate import (
    RewriteCandidate,
    SamplingPlan,
    Substitution,
)
from sqldim.core.query.dgm.runtime import (
    DeclaredQuestion,
    InMemoryQuestionStore,
    NotConfigured,
)
from sqldim.core.query.dgm.nl._types import CompositionOp
from sqldim.core.query.dgm.nl.pipeline._words import explained
from tests.query._nl_pipeline_fixtures import (
    QUESTIONS,
    Conversation,
    Costs,
    Script,
    World,
    world,
)
from tests.query._runtime_fixtures import (
    RecordingSink,
    alg_except,
    cost,
    database,
    plan_of,
    q_eu,
    q_sales,
    spec_of,
)

EU, ALL, REVENUE = (q.description for q in QUESTIONS)


async def _run(w: World, pick: str = EU, **kw: Any) -> tuple[Conversation, Any]:
    c = Conversation(w, **kw)
    return c, await c.pick(await c.ask(), pick)


@dataclass
class Rewrites:
    """DEPTH_LIMIT rewrites any unfiltered plan to *query*'s plan."""

    query: Any
    rows: int = 10

    def candidates(self, plan: ExportPlan) -> list[RewriteCandidate]:
        target = plan_of(self.query)
        target.cost_estimate, target.estimated_rows = cost(50), self.rows
        return [RewriteCandidate(target, Substitution.DEPTH_LIMIT, "Depth limited")]


# ---------------------------------------------------------------------------
# Confirmation (§11.5)
# ---------------------------------------------------------------------------


class TestConfirmation:
    async def test_nothing_runs_before_the_user_picks(self) -> None:
        w = world()
        c = Conversation(w)
        shown = await c.ask()
        assert [o["description"] for o in shown["options"]] == [EU, ALL, REVENUE]
        assert shown["type"] == "candidates" and w.backend.statements == []
        s = await c.pick(shown, EU)
        assert s.outcome is TurnOutcome.ANSWERED and s.error is None
        assert s.final_result.rows == [[i, "EU"] for i in (0, 2, 4, 6, 8)]
        assert len(w.backend.statements) == 1
        assert s.explanation == "Done."

    async def test_stale_version_and_unknown_id_are_rejected(self) -> None:
        w = world()
        c = Conversation(w)
        first = await c.ask()
        wanted = first["options"][0]["candidate_id"]
        again = await c.answer(
            action="select", option_set_version=99, candidate_id=wanted
        )
        assert "not in the list" in again["error"]
        assert again["options"] == first["options"]
        again = await c.answer(
            action="select",
            option_set_version=first["option_set_version"],
            candidate_id="c_ffff",
        )
        assert "not in the list" in again["error"] and w.backend.statements == []
        s = await c.pick(again, EU)
        assert s.outcome is TurnOutcome.ANSWERED and s.invalid_picks == 0

    @pytest.mark.parametrize(
        "payload",
        [{"action": "select"}, {"action": "refine", "text": " "}, {"action": "go"}],
    )
    async def test_malformed_answer_is_asked_again(self, payload: Any) -> None:
        c = Conversation(world())
        await c.ask()
        again = await c.answer(**payload)
        assert "not valid" in again["error"]
        assert (await c.pick(again, EU)).outcome is TurnOutcome.ANSWERED

    async def test_gives_up_after_three_invalid_answers(self) -> None:
        w = world()
        c = Conversation(w)
        await c.ask()
        for _ in range(2):
            assert "error" in await c.answer(action="nope")
        s = await c.answer(action="nope")
        assert s.outcome is TurnOutcome.ABANDONED
        assert w.backend.statements == [] and s.plan is None

    async def test_ranking_reorders_and_versions_the_list(self) -> None:
        def reverse(prompt: str) -> dict[str, Any]:
            import json

            ids = list(json.loads(prompt.split("Candidates: ")[1]))
            return {"order": ids[::-1], "confidence": [0.5] * len(ids)}

        c = Conversation(world(), Script(ranking=reverse))
        shown = await c.ask()
        assert [o["description"] for o in shown["options"]] == [REVENUE, ALL, EU]
        assert shown["option_set_version"] == 2

    async def test_ranking_cannot_add_or_drop_a_candidate(self) -> None:
        reply = {"order": ["invented"], "confidence": [1.0]}
        c = Conversation(world(), Script(ranking=reply))
        shown = await c.ask()
        assert [o["description"] for o in shown["options"]] == [EU, ALL, REVENUE]


class TestRefinement:
    async def test_new_text_restarts_at_entity_resolution(self) -> None:
        def entity(prompt: str) -> dict[str, Any]:
            alias = "s" if "sales" in prompt else "c"
            return {
                "resolved": [],
                "values": [],
                "unresolved": [],
                "node_aliases": {"x": alias},
            }

        c = Conversation(world(), Script(entity=entity))
        assert len((await c.ask("customers"))["options"]) == 3
        c.visited.clear()
        shown = await c.answer(action="refine", text="sales")
        assert c.visited[1:3] == ["apply_refinement", "entity_resolution"]
        assert [o["description"] for o in shown["options"]] == [REVENUE]
        s = await c.state()
        assert (s.utterance, s.utterance_version) == ("sales", 1)
        for r in (s.entity_result, s.temporal_result, s.compositional):
            assert r is not None and r.utterance_version == 1
        for agent in ("entity", "temporal", "compositional"):
            assert c.script.prompts(agent) == ["customers", "sales"]

    async def test_more_pages_without_resolving_again(self, monkeypatch: Any) -> None:
        monkeypatch.setattr("sqldim.core.query.dgm.nl.pipeline._nodes.PAGE_K", 2)
        c = Conversation(world())
        await c.ask()
        page = await c.answer(action="more")
        assert [o["description"] for o in page["options"]] == [REVENUE]
        assert len(c.script.prompts("entity")) == 1
        past = await c.answer(action="more")
        assert "no more options" in past["error"]
        assert past["options"] == page["options"]
        assert (await c.pick(past, REVENUE)).outcome is TurnOutcome.ANSWERED


# ---------------------------------------------------------------------------
# A term the model has no counterpart for (D59)
# ---------------------------------------------------------------------------


def _terms(*unknown: str) -> Any:
    """An entity agent that leaves each of *unknown* unresolved while it is there."""

    def entity(prompt: str) -> dict[str, Any]:
        left = [t for t in unknown if t in prompt]
        return {
            "resolved": [],
            "values": [],
            "unresolved": left,
            "node_aliases": {} if left else {"x": "c"},
        }

    return entity


class TestPeriods:
    """A period without dates is asked; the answer takes its place (D67)."""

    WORDS = {"window_type": "PERIOD", "words": "in the period", "confidence": 1.0}

    def _script(self) -> Script:
        nothing = {"confidence": 0.0}
        return Script(
            temporal=lambda p: self.WORDS if "in the period" in p else nothing
        )

    async def test_the_dates_continue_the_same_question(self) -> None:
        c = Conversation(world(), self._script())
        asked = await c.ask("customers in the period")
        assert (asked["type"], asked["reason"]) == ("missing", "MISSING_PART")
        assert (asked["about"], asked["missing"]) == ("period", ["period"])
        assert (asked["term"], asked["question"]) == (
            "in the period",
            "customers in the period",
        )
        assert (await c.state()).outcome is TurnOutcome.PENDING
        shown = await c.answer(action="explain", text="of 2024")
        assert (shown["type"], shown["question"]) == ("candidates", "customers of 2024")

    async def test_another_question_may_be_asked_instead(self) -> None:
        c = Conversation(world(), self._script())
        await c.ask("customers in the period")
        shown = await c.answer(action="refine", text="all customers")
        assert (shown["type"], shown["question"]) == ("candidates", "all customers")

    async def test_an_invalid_answer_does_not_advance(self) -> None:
        c = Conversation(world(), self._script())
        await c.ask("customers in the period")
        again = await c.answer(action="more")
        assert again["missing"] == ["period"] and "not valid" in again["error"]
        await c.answer(action="more")
        s = await c.answer(action="more")
        assert s.outcome is TurnOutcome.ABANDONED and s.options is None


class TestComposition:
    """The words that join two questions are quoted and checked (D71)."""

    @staticmethod
    async def _read(*replies: dict[str, Any]) -> tuple[Any, int]:
        """What is kept of the agent's *replies*, and how many it was asked for."""
        left = [{"confidence": 1.0, **r} for r in replies]
        script = Script(compositional=lambda _: left.pop(0) if left[1:] else left[0])
        c = Conversation(world(), script)
        await c.ask("customers that left the EU and also came back")
        s = await c.state()
        kept = s.compositional and s.compositional.operation
        return kept or s.outcome, len(script.prompts("compositional"))

    async def test_words_that_join_are_accepted(self) -> None:
        said = {"operation": "INTERSECT", "words": "And also"}
        assert await self._read(said) == (CompositionOp.INTERSECT, 1)

    @pytest.mark.parametrize("words", ["", "together with", "that left"])
    async def test_an_impression_is_sent_back(self, words: str) -> None:
        said = {"operation": "INTERSECT", "words": words}
        assert await self._read(said, {}) == (TurnOutcome.PENDING, 2)

    async def test_words_that_code_does_not_know_are_questioned_once(self) -> None:
        said = {"operation": "CHAIN", "words": "that left"}
        assert await self._read(said) == (CompositionOp.CHAIN, 2)

    async def test_words_that_are_not_in_the_question_never_count(self) -> None:
        said = {"operation": "UNION", "words": "or"}
        assert await self._read(said) == (TurnOutcome.FAILED, 3)


class TestTerms:
    async def test_the_meaning_continues_the_same_question(self) -> None:
        c = Conversation(world(), Script(entity=_terms("churn")))
        asked = await c.ask("churn of the EU")
        assert (asked["type"], asked["reason"]) == ("term", "UNKNOWN_WORD")
        assert (asked["term"], asked["about"]) == ("churn", "word")
        assert (await c.state()).outcome is TurnOutcome.PENDING
        assert c.script.prompts("temporal") == []  # the question is not read yet
        shown = await c.answer(action="explain", text="  customers ")
        assert (shown["type"], shown["question"]) == (
            "candidates",
            "customers of the EU",
        )
        assert c.script.prompts("entity") == ["churn of the EU", "customers of the EU"]
        s = await c.pick(shown, EU)
        assert s.outcome is TurnOutcome.ANSWERED and s.utterance_version == 1

    async def test_one_term_is_asked_at_a_time(self) -> None:
        c = Conversation(world(), Script(entity=_terms("churn", "ARR")))
        first = await c.ask("churn and ARR")
        assert (first["term"], first["other_terms"]) == ("churn", ["ARR"])
        second = await c.answer(action="explain", text="customers")
        assert (second["term"], second["other_terms"]) == ("ARR", [])
        assert second["question"] == "customers and ARR"
        shown = await c.answer(action="explain", text="revenue")
        assert shown["question"] == "customers and revenue"

    async def test_another_question_may_be_asked_instead(self) -> None:
        c = Conversation(world(), Script(entity=_terms("churn")))
        await c.ask("churn of the EU")
        shown = await c.answer(action="refine", text="all customers")
        assert (shown["type"], shown["question"]) == ("candidates", "all customers")

    @pytest.mark.parametrize(
        "answer",
        [
            {"action": "more"},
            {"action": "explain"},
            {"action": "explain", "text": " "},
            {"action": "select", "option_set_version": 1, "candidate_id": "x"},
        ],
    )
    async def test_an_invalid_answer_does_not_advance(
        self, answer: dict[str, Any]
    ) -> None:
        c = Conversation(world(), Script(entity=_terms("churn")))
        await c.ask("churn")
        again = await c.answer(**answer)
        assert again["term"] == "churn" and "not valid" in again["error"]
        await c.answer(**answer)
        s = await c.answer(**answer)
        assert s.outcome is TurnOutcome.ABANDONED
        assert len(c.script.prompts("entity")) == 1 and s.options is None

    async def test_an_option_cannot_be_explained(self) -> None:
        c = Conversation(world())
        shown = await c.ask()
        again = await c.answer(action="explain", text="customers")
        assert "not valid" in again["error"] and again["options"] == shown["options"]

    async def test_a_new_turn_does_not_inherit_the_term(self) -> None:
        c = Conversation(world(), Script(entity=_terms("churn")))
        await c.ask("churn")
        shown = await c.ask("all customers")
        assert (shown["type"], shown["error"]) == ("candidates", None)


@pytest.mark.parametrize(
    ("utterance", "term", "meaning", "want"),
    [
        ("Churn  Rate by region", "churn rate", "revenue", "revenue by region"),
        ("churners and churn", "churn", "loss", "churners and loss"),
        ("total in the period", "the period", r"2023 \1", r"total in 2023 \1"),
        ("revenue of whales", "big customers", "tier A", "revenue of whales, tier A"),
        ("what is C++ worth", "C++", "price", "what is price worth"),
    ],
    ids=["spacing", "whole-word", "not-a-pattern", "not-quoted", "symbols"],
)
def test_the_meaning_takes_the_place_of_the_term(
    utterance: str, term: str, meaning: str, want: str
) -> None:
    assert explained(utterance, term, meaning) == want


# ---------------------------------------------------------------------------
# Gate and delivery (§6.3, §11.9)
# ---------------------------------------------------------------------------


class TestDelivery:
    @pytest.mark.parametrize(
        ("costs", "mode"),
        [
            (Costs(eu=500), "STREAM"),
            (Costs(rows=5_000), "PAGINATE"),
            (Costs(rows=None), "PAGINATE"),
        ],
    )
    async def test_every_row_is_delivered(self, costs: Costs, mode: str) -> None:
        c, s = await _run(world(costs=costs))
        assert s.budget_decision.runs_as == mode == s.final_result.mode
        assert [r[0] for r in s.final_result.rows] == [0, 2, 4, 6, 8]
        assert [r for e in c.streamed for r in e["rows"]] == s.final_result.rows
        if mode == "STREAM":
            assert [len(e["rows"]) for e in c.streamed] == [2, 2, 1]

    async def test_no_rows_is_empty_not_failed(self) -> None:
        con = database()
        con.execute("DELETE FROM dim_customer")
        _, s = await _run(world(con=con))
        assert s.outcome is TurnOutcome.EMPTY and s.error is None

    async def test_reject_runs_nothing(self) -> None:
        w = world(costs=Costs(eu=1e9))
        _, s = await _run(w)
        assert s.outcome is TurnOutcome.REJECTED
        assert "ceiling" in s.budget_decision.reason and w.backend.statements == []

    async def test_clarify_offers_refinements_and_gates_the_choice(self) -> None:
        w = world()
        c = Conversation(w)
        shown = await c.pick(await c.ask(), ALL)
        assert shown["type"] == "clarifications" and w.backend.statements == []
        assert [o["kind"] for o in shown["options"]] == ["REFINEMENT"]
        s = await c.pick(shown, "Only US customers")
        assert {r[1] for r in s.final_result.rows} == {"US"} and s.gate_rounds == 2

    async def test_gate_rounds_are_bounded(self, monkeypatch: Any) -> None:
        monkeypatch.setattr(
            "sqldim.core.query.dgm.nl.pipeline._nodes.MAX_GATE_ROUNDS", 1
        )
        w = world()
        c = Conversation(w)
        s = await c.pick(await c.pick(await c.ask(), ALL), "Only US customers")
        assert s.outcome is TurnOutcome.REJECTED and w.backend.statements == []


class TestRewrite:
    async def test_allowed_rewrite_runs_once_without_a_second_gate(self) -> None:
        r = Rewrites(q_eu())
        allowed = frozenset({Substitution.DEPTH_LIMIT})
        w = world(gate_rewrites=r, dag_rewrites=r, substitutions=allowed)
        c, s = await _run(w, ALL)
        assert s.plan.applied_rewrites == ["DEPTH_LIMIT"] and s.plan.plan_version == 1
        assert (
            c.visited.count("budget_gate") == c.visited.count("dag_construction") == 1
        )
        assert {row[1] for row in s.final_result.rows} == {"EU"}
        assert s.final_result.warning == "Depth limited"

    async def test_rewrite_the_dag_cannot_rebuild_is_not_run(self) -> None:
        allowed = frozenset({Substitution.DEPTH_LIMIT})
        w = world(
            gate_rewrites=Rewrites(q_eu()),
            dag_rewrites=Rewrites(q_sales()),
            substitutions=allowed,
        )
        _, s = await _run(w, ALL)
        assert (s.error.code, s.error.node) == ("UNSUPPORTED", "budget_gate")
        assert s.outcome is TurnOutcome.FAILED and w.backend.statements == []

    async def test_substitution_is_offered_with_its_warning(self) -> None:
        r = Rewrites(q_eu())
        w = world(gate_rewrites=r, dag_rewrites=r)
        c = Conversation(w)
        shown = await c.pick(await c.ask(), ALL)
        option = next(o for o in shown["options"] if o["kind"] == "SUBSTITUTION")
        assert option["warning"] == "Depth limited" and w.backend.statements == []
        s = await c.pick(shown, option["description"])
        assert s.final_result.warning == "Depth limited"

    async def test_sample_is_never_replaced_by_the_full_query(self) -> None:
        class Sampling:
            def sampling_plan(self, plan: ExportPlan, budget: Any) -> SamplingPlan:
                sampled = plan_of(q_eu())
                sampled.cost_estimate = cost(50)
                return SamplingPlan(sampled, 0.1)

        allowed = frozenset({Substitution.SAMPLE})
        w = world(sampling=Sampling(), substitutions=allowed)
        _, s = await _run(w, ALL)
        assert s.error.code == "NOT_IMPLEMENTED" and w.backend.statements == []


class TestAsync:
    async def test_accepted_job_has_a_ticket_and_no_rows(self) -> None:
        w = world(costs=Costs(eu=5_000))
        c, s = await _run(w)
        assert s.outcome is TurnOutcome.QUEUED
        assert (s.job.job_id, s.job.status) == ("j_1", "QUEUED")
        assert s.final_result is None and w.backend.statements == []
        assert w.sink.requests[0].callback == "https://host/callback"
        assert '"job_id": "j_1"' in c.script.prompts("explanation")[0]

    async def test_refused_submission_is_reported_not_run(self) -> None:
        sink = RecordingSink(fail=RuntimeError("queue full"))
        w = world(costs=Costs(eu=5_000), sink=sink)
        _, s = await _run(w)
        assert s.outcome is TurnOutcome.NOT_QUEUED and s.job is None
        assert "queue full" in s.submission_error and w.backend.statements == []

    async def test_without_an_async_target_the_turn_fails(self) -> None:
        w = world(costs=Costs(eu=5_000), async_target=False)
        _, s = await _run(w)
        assert (s.error.code, s.error.node) == ("NOT_CONFIGURED", "budget_gate")
        assert w.backend.statements == []


# ---------------------------------------------------------------------------
# Failures
# ---------------------------------------------------------------------------


class TestFailures:
    @pytest.mark.parametrize(
        ("agent", "reply", "node"),
        [
            (
                "entity",
                {
                    "resolved": [{"alias": "c", "prop": "salary"}],
                    "values": [],
                    "unresolved": [],
                    "node_aliases": {},
                },
                "entity_resolution",
            ),
            (
                "entity",
                {
                    "resolved": [],
                    "values": [],
                    "unresolved": [],
                    "node_aliases": {"x": "zz"},
                },
                "entity_resolution",
            ),
            (
                "temporal",
                {"window_type": "FORTNIGHT", "confidence": 1.0},
                "temporal_classification",
            ),
            (
                "compositional",
                {"operation": "JOIN", "confidence": 1.0},
                "compositional_detection",
            ),
            (
                "compositional",
                {
                    "operation": "JOIN",
                    "join_key": {"alias": "c", "prop": "nope"},
                    "confidence": 1.0,
                },
                "compositional_detection",
            ),
            ("ranking", {"order": ["a"], "confidence": []}, "candidate_ranking"),
        ],
    )
    async def test_invalid_agent_output_ends_the_turn(
        self, agent: str, reply: Any, node: str
    ) -> None:
        w = world()
        c = Conversation(w, Script(**{agent: reply}))
        s = await c.ask()
        assert (s.error.code, s.error.node) == ("AGENT_OUTPUT", node)
        assert s.outcome is TurnOutcome.FAILED and s.explanation == "Done."
        assert c.visited[-2:] == [node, "explanation_rendering"]
        assert len(c.script.prompts(agent)) == 3  # one call and two retries
        assert w.backend.statements == []

    async def test_failed_explanation_keeps_the_result(self) -> None:
        bad = {"explanation": " ", "follow_up_suggestions": []}
        _, s = await _run(world(), script=Script(explanation=bad))
        assert s.outcome is TurnOutcome.ANSWERED and s.explanation is None
        assert (s.error.code, s.error.node) == ("AGENT_OUTPUT", "explanation_rendering")

    async def test_a_question_without_decomposition_is_still_explained(self) -> None:
        question = DeclaredQuestion(spec_of(alg_except()), "Not EU")
        c, s = await _run(
            world(costs=Costs(everyone=50), questions=(question,)), "Not EU"
        )
        assert {r[1] for r in s.final_result.rows} == {"US"} and s.error is None
        prompt = c.script.prompts("explanation")[0]
        assert "defines no explanation for a EXCEPT" in prompt

    async def test_first_failure_survives_a_failed_explanation(self) -> None:
        bad: dict[str, Any] = {"explanation": "", "follow_up_suggestions": []}
        script = Script(temporal={"confidence": 7}, explanation=bad)
        s = await Conversation(world(), script).ask()
        assert s.error.node == "temporal_classification" and s.explanation is None

    async def test_unresolved_terms_without_a_user_end_the_turn(self) -> None:
        c = Conversation(world(), Script(entity=_terms("churn")))
        s = await c.send({"utterance": "churn", "use_defaults": True})
        assert (s.error.code, s.options) == ("NO_CANDIDATES", None)
        assert '"unresolved_terms": ["churn"]' in c.script.prompts("explanation")[0]

    async def test_missing_grant_is_not_an_empty_result(self) -> None:
        w = world(read=("sales",))
        _, s = await _run(w)
        assert (s.error.code, s.error.node) == ("UNAUTHORIZED", "execution")
        assert s.final_result is None and w.backend.statements == []

    async def test_backend_failure_is_typed(self) -> None:
        con = database()
        w = world(con=con)
        con.execute("DROP TABLE dim_customer")
        _, s = await _run(w)
        assert s.error.code == "EXECUTION" and "dim_customer" in s.error.message
        assert s.outcome is TurnOutcome.FAILED

    async def test_timeout_stops_before_the_step_and_can_be_resumed(self) -> None:
        slow = [True]

        def temporal(prompt: str) -> Any:
            async def reply() -> dict[str, Any]:
                if slow:
                    slow.clear()
                    await asyncio.sleep(30)
                return {"confidence": 0.0}

            return reply()

        script, saver = Script(temporal=temporal), InMemorySaver()
        c = Conversation(world(), script, saver, timeout_s=2)
        with pytest.raises(AgentTimeout):
            await c.ask()
        snapshot = await c.app.aget_state(c.config)
        assert snapshot.next == ("temporal_classification",)
        shown = await Conversation(world(), script, saver, timeout_s=30).send(None)
        assert shown["type"] == "candidates"
        assert len(script.prompts("entity")) == 1

    async def test_unreachable_model_raises(self) -> None:
        from pydantic_ai.exceptions import ModelHTTPError

        c = Conversation(world(), Script(entity=ModelHTTPError(503, "m")))
        with pytest.raises(AgentUnavailable):
            await c.ask()

    async def test_cancelling_interrupts_until_the_statement_has_ended(self) -> None:
        """An interrupt sent before the statement starts is lost."""
        import threading

        w = world()
        started, stopped, ended = (threading.Event() for _ in range(3))
        interrupt = w.backend.interrupt

        def deaf_at_first() -> None:
            interrupt()
            if w.backend.interrupts == 3:
                stopped.set()

        def blocked(sql: str, datasets: frozenset[str]) -> Any:
            started.set()
            stopped.wait(10)
            ended.set()
            raise RuntimeError("interrupted")

        w.backend.interrupt = deaf_at_first  # type: ignore[method-assign]
        w.backend.execute = blocked  # type: ignore[method-assign]
        c = Conversation(w)
        shown = await c.ask()
        task = asyncio.create_task(c.pick(shown, EU))
        assert await asyncio.to_thread(started.wait, 10)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert ended.is_set()
        assert w.backend.interrupts == 3


# ---------------------------------------------------------------------------
# Startup, context and state
# ---------------------------------------------------------------------------


class TestStartup:
    def test_model_and_checkpointer_have_no_default(self) -> None:
        with pytest.raises(NotConfigured, match="model"):
            build_nl_pipeline(model=None, checkpointer=InMemorySaver())
        with pytest.raises(NotConfigured, match="checkpointer"):
            build_nl_pipeline(model=Script().model, checkpointer=None)

    @pytest.mark.parametrize("name", list(DGMRuntime.__dataclass_fields__))
    def test_missing_runtime_component_is_named(self, name: str) -> None:
        parts = {**vars(world().runtime), name: None}
        with pytest.raises(NotConfigured, match=name):
            DGMRuntime(**parts)

    async def test_no_context_is_an_error(self) -> None:
        c = Conversation(world())
        with pytest.raises(NotConfigured, match="context="):
            await c.app.ainvoke({"utterance": "x"}, c.config)
        assert c.script.calls == []


class TestState:
    async def test_a_resume_works_on_rebuilt_runtime_objects(self) -> None:
        store, saver, con = InMemoryQuestionStore(), InMemorySaver(), database()
        first = Conversation(world(store=store, con=con), saver=saver)
        shown = await first.pick(await first.ask(), ALL)
        second = Conversation(world(store=store, con=con), saver=saver)
        s = await second.pick(shown, "Only US customers")
        assert s.outcome is TurnOutcome.ANSWERED
        assert first.world.backend.statements == []

    async def test_a_new_question_starts_a_clean_turn(self) -> None:
        w = world(costs=Costs(eu=1e9))
        c, s = await _run(w)
        assert s.outcome is TurnOutcome.REJECTED
        shown = await c.ask("revenue")
        s = await c.state()
        assert s.outcome is TurnOutcome.PENDING and s.gate_rounds == 0
        assert s.budget_decision is None and s.plan is None and s.explanation is None
        assert s.entity_result.utterance_version == s.utterance_version == 1
        assert (await c.pick(shown, REVENUE)).outcome is TurnOutcome.ANSWERED

    async def test_checkpoint_holds_plain_data(self) -> None:
        c, s = await _run(world())
        values = (await c.app.aget_state(c.config)).values
        allowed = (dict, list, str, int, float, bool, type(None))

        def check(v: Any) -> None:
            assert type(v) in allowed, type(v)
            for x in (
                v.values() if isinstance(v, dict) else v if isinstance(v, list) else ()
            ):
                check(x)

        check(values)
        assert NLInterfaceState.model_validate_json(s.model_dump_json()) == s
