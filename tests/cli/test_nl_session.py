"""``sqldim nl ask --dataset`` through the §11.10 pipeline (#143).

Only the language model is scripted.  The command, the host, the bundled
dataset, the lattice, the gate, the executor and DuckDB are the real ones.
"""

from __future__ import annotations

from collections.abc import Iterator
from types import SimpleNamespace
from typing import Any

import duckdb
import pytest

from sqldim.application.ask import load_dataset, make_default_budget
from sqldim.application.nl_host import (
    DuckDBCostModel,
    alias_of,
    local_runtime,
    open_session,
)
from sqldim.application.supervisor_host import local_auth_context, open_local_dataset
from sqldim.cli import main
from sqldim.cli import nl_session
from sqldim.core.query.dgm.model import ModelNotDeclared
from sqldim.core.query.dgm.planner._gate import Zone, zone
from sqldim.core.query.dgm.runtime import NotConfigured, PlanRef, Unauthorized
from tests.query._nl_pipeline_fixtures import Script

QUESTION = "total quantity of US customers"


def _entity(prompt: str) -> dict[str, Any]:
    country = {"alias": "t_customer", "prop": "country_code"}
    words = "CA" if "CA" in prompt else "US"
    return {
        "resolved": [{"alias": "t_order", "prop": "quantity"}],
        "values": [{"ref": country, "op": "=", "words": words, "value": words}],
        "functions": [
            {"fn": "SUM", "alias": "t_order", "prop": "quantity", "words": "total"}
        ],
        "unresolved": [],
        "node_aliases": {},
    }


class Terminal:
    """Answers the prompts in order; then end of input."""

    def __init__(self, *answers: str) -> None:
        self.answers = list(answers)

    def __call__(self, prompt: str) -> str:
        if not self.answers:
            raise EOFError
        return self.answers.pop(0)


def ask(
    monkeypatch: pytest.MonkeyPatch,
    *answers: str,
    script: Script | None = None,
    question: str = QUESTION,
) -> tuple[int, Script]:
    script = script or Script(entity=_entity)
    monkeypatch.setattr(
        "sqldim.application.ask.make_model", lambda *a, **kw: script.model
    )
    monkeypatch.setattr("builtins.input", Terminal(*answers))
    argv = ["nl", "ask", question, "--dataset", "commerce"]
    return main([*argv, "--model-provider", "ollama"]), script


@pytest.fixture(scope="module")
def commerce() -> Iterator[Any]:
    source = open_local_dataset("commerce")
    source.setup()
    yield source
    source.teardown()


def _quantity(con: Any, country: str) -> Any:
    return con.execute(
        "SELECT SUM(quantity) FROM orders WHERE customer_id IN "
        "(SELECT customer_id FROM customers WHERE country_code = ?)",
        [country],
    ).fetchone()[0]


class TestConversation:
    def test_the_picked_question_runs(
        self, monkeypatch: Any, capsys: Any, commerce: Any
    ) -> None:
        rc, _ = ask(monkeypatch, "1")
        out = capsys.readouterr().out
        assert rc == 0
        shown = "Total Order quantity; only where Customer country code = 'US'"
        assert f"1. {shown}" in out
        total = _quantity(commerce.get_connection(), "US")
        assert out.index("Which of these") < out.index("sum_quantity")
        assert total and f"  {total}\n" in out
        assert "demo" not in out

    def test_a_rephrased_question_is_read_again(
        self, monkeypatch: Any, capsys: Any, commerce: Any
    ) -> None:
        rc, script = ask(monkeypatch, "", "9", QUESTION.replace("US", "CA"), "1")
        out = capsys.readouterr().out
        assert rc == 0 and "There is no option 9" in out
        assert "country code = 'CA'" in out.split("Which of these")[-1]
        assert len(script.prompts("entity")) == 2

    @pytest.mark.parametrize("answers", [(), ("quit",), ("more", "q")])
    def test_leaving_runs_nothing(
        self, monkeypatch: Any, capsys: Any, answers: tuple[str, ...]
    ) -> None:
        rc, _ = ask(monkeypatch, *answers)
        out = capsys.readouterr().out
        assert rc == 1 and "nothing was run" in out and "row(s)" not in out
        assert ("There are no more options" in out) == ("more" in answers)

    @pytest.mark.parametrize(
        "answers",
        [("", "US", "1"), ("new", "", QUESTION, "1")],
        ids=["explained", "another-question"],
    )
    def test_an_unknown_term_is_asked(
        self, monkeypatch: Any, capsys: Any, commerce: Any, answers: tuple[str, ...]
    ) -> None:
        def entity(prompt: str) -> dict[str, Any]:
            if "home" not in prompt:
                return _entity(prompt)
            return (
                _entity(prompt)
                | {"resolved": [], "values": [], "functions": []}
                | {"unresolved": ["home"]}
            )

        asked = "total quantity of home customers"
        rc, _ = ask(monkeypatch, *answers, script=Script(entity=entity), question=asked)
        out = capsys.readouterr().out
        assert rc == 0 and "'home' is not in the data" in out
        assert f"Question: {QUESTION}" in out
        assert f"  {_quantity(commerce.get_connection(), 'US')}\n" in out

    def test_the_dates_of_a_period_are_asked(
        self, monkeypatch: Any, capsys: Any
    ) -> None:
        def temporal(prompt: str) -> dict[str, Any]:
            if "in the period" not in prompt:
                return {"confidence": 0.0}
            words = {"window_type": "PERIOD", "words": "in the period"}
            return words | {"confidence": 1.0}

        script = Script(entity=_entity, temporal=temporal)
        asked = f"{QUESTION} in the period"
        rc, _ = ask(monkeypatch, "new", QUESTION, "1", script=script, question=asked)
        out = capsys.readouterr().out
        assert rc == 0 and "Which dates are 'in the period'?" in out
        assert "from 2024-04-01 and before 2024-07-01" in out

    @pytest.mark.parametrize("answers", [(), ("quit",), ("new",), ("new", "q")])
    def test_leaving_an_unknown_term_runs_nothing(
        self, monkeypatch: Any, capsys: Any, answers: tuple[str, ...]
    ) -> None:
        reply = {
            "resolved": [],
            "values": [],
            "unresolved": ["churn"],
            "node_aliases": {},
        }
        rc, _ = ask(monkeypatch, *answers, script=Script(entity=reply))
        out = capsys.readouterr().out
        assert rc == 1 and "churn" in out and "nothing was run" in out

    def test_the_agent_is_told_the_declared_aliases(self, commerce: Any) -> None:
        from sqldim.core.query.dgm.nl.pipeline._agents import _declared_aliases

        ctx: Any = SimpleNamespace(deps=_runtime(commerce))
        assert "t_daily_sales (DailySales)" in _declared_aliases(ctx)


class TestSetup:
    def test_no_model_is_chosen_for_the_user(self, capsys: Any) -> None:
        assert main(["nl", "ask", QUESTION, "--dataset", "commerce"]) == 2
        out = capsys.readouterr().out
        assert "NOT_CONFIGURED" in out and "model" in out

    def test_an_unreachable_model_fails_the_step(
        self, monkeypatch: Any, capsys: Any
    ) -> None:
        from pydantic_ai.exceptions import ModelHTTPError

        rc, _ = ask(monkeypatch, script=Script(entity=ModelHTTPError(503, "m")))
        assert rc == 1 and "AGENT_UNAVAILABLE" in capsys.readouterr().out

    def test_interrupting_is_not_a_result(self, monkeypatch: Any, capsys: Any) -> None:
        async def interrupted(*a: Any) -> int:
            raise KeyboardInterrupt

        monkeypatch.setattr(nl_session, "converse", interrupted)
        assert ask(monkeypatch)[0] == 1
        assert "Interrupted" in capsys.readouterr().out

    def test_a_dataset_without_a_model_is_not_loaded(self, capsys: Any) -> None:
        class Undeclared:
            def dgm_model(self) -> Any:
                raise ModelNotDeclared("dataset 'x' declares no DGM model")

            def setup(self) -> None:
                raise AssertionError("nothing may be loaded")

        rc = nl_session.run_nl_question(
            "q", Undeclared(), dataset="commerce", model=Script().model
        )
        assert rc == 2 and "UNSUPPORTED: dataset 'x'" in capsys.readouterr().out

    def test_other_sources_need_demo(self, capsys: Any) -> None:
        argv = ["nl", "ask", "q", "--dataset", "x", "--source", "medallion"]
        assert main(argv) == 2
        assert "NOT_IMPLEMENTED" in capsys.readouterr().out

    def test_the_source_is_closed_when_setup_fails(self) -> None:
        closed = []

        class Broken:
            def dgm_model(self) -> Any:
                return load_dataset("commerce").model()  # type: ignore[misc]

            def setup(self) -> None: ...

            def get_connection(self) -> Any:
                raise NotConfigured("no connection")

            def teardown(self) -> None:
                closed.append(True)

        with pytest.raises(NotConfigured):
            with open_session(
                Broken(),
                dataset="commerce",
                auth=local_auth_context(["commerce"]),
                model=Script().model,
                budget=make_default_budget(),
            ):
                raise AssertionError("not reached")
        assert closed == [True]


# ---------------------------------------------------------------------------
# Host
# ---------------------------------------------------------------------------


def _runtime(source: Any, granted: str = "commerce") -> Any:
    return local_runtime(
        source.dgm_model(),
        source.get_connection(),
        dataset="commerce",
        auth=local_auth_context([granted]),
        budget=make_default_budget(),
    )


def _ref(rt: Any) -> Any:
    neutral = {"utterance_version": 0, "confidence": 0.0}
    q = rt.recommender.top_k_candidates(
        entity_result={"utterance_version": 0, **_entity("US")},
        temporal_result=neutral,
        compositional=neutral,
        k=1,
    )[0]
    key = rt.query_dag.question_key(rt.query_dag.make_from_spec(q.spec))
    return PlanRef(key)


def _plan(rt: Any) -> Any:
    return rt.query_dag.plan_for(_ref(rt))


class TestHost:
    def test_the_executor_acts_for_the_principal(self, commerce: Any) -> None:
        plan = _plan(_runtime(commerce))
        assert _runtime(commerce).executor.run(plan, "PROCEED").columns
        with pytest.raises(Unauthorized):
            _runtime(commerce, granted="growth").executor.run(plan, "PROCEED")

    def test_results_are_unversioned(self, commerce: Any) -> None:
        rt = _runtime(commerce)
        assert not rt.query_dag.result_key(_ref(rt)).versioned

    def test_nothing_is_deferred_without_a_job_sink(self, commerce: Any) -> None:
        budget = _runtime(commerce).budget
        assert zone(budget.max_estimated_cost, budget) is Zone.STREAMING
        assert budget.hard_ceiling == make_default_budget().hard_ceiling

    @pytest.mark.parametrize(
        ("name", "alias"),
        [
            ("Customer", "customer"),
            ("DailySales", "daily_sales"),
            ("D1Mart", "d1_mart"),
        ],
    )
    def test_alias(self, name: str, alias: str) -> None:
        assert alias_of(name) == alias


class TestCostModel:
    def _estimate(self, sql: str) -> Any:
        con = duckdb.connect()
        con.execute("CREATE TABLE big AS SELECT range AS a FROM range(10000)")
        con.execute("CREATE TABLE small AS SELECT range AS a FROM range(10)")
        plan: Any = SimpleNamespace(query_text=sql)
        return DuckDBCostModel(con).estimate(plan)

    def test_a_larger_scan_costs_more(self) -> None:
        big, small = (self._estimate(f"SELECT a FROM {t}") for t in ("big", "small"))
        assert big.cost.io_ops == big.rows == 10_000
        assert small.cost.io_ops == small.rows == 10
        assert big.cost.cpu_ops >= big.cost.io_ops

    def test_a_scan_of_unknown_size_has_no_cost(self) -> None:
        plan = {
            "name": "PROJECTION",
            "extra_info": {"Estimated Cardinality": "1"},
            "children": [{"name": "SEQ_SCAN", "children": [], "extra_info": {}}],
        }

        import json

        class Con:
            def cursor(self) -> Any:
                return self

            def execute(self, sql: str) -> Any:
                return self

            def fetchone(self) -> Any:
                return ("physical_plan", json.dumps([plan]))

        text: Any = SimpleNamespace(query_text="SELECT 1")
        assert DuckDBCostModel(Con()).estimate(text).cost is None


def test_long_results_say_how_much_is_hidden(capsys: Any) -> None:
    n = nl_session.MAX_ROWS_SHOWN + 5
    state: Any = SimpleNamespace(
        selected=SimpleNamespace(description="Q"),
        final_result=SimpleNamespace(
            warning="sampled", columns=["a", "b"], rows=[[i, None] for i in range(n)]
        ),
    )
    nl_session._show_result(state)
    out = capsys.readouterr().out
    assert "5 more rows not shown" in out and f"{n} row(s)" in out
    assert "Warning: sampled" in out and "  3 | \n" in out


def test_an_option_shows_its_warning(capsys: Any) -> None:
    option = {"candidate_id": "x", "description": "d", "warning": "approximate"}
    shown = {"error": None, "options": [option], "total": 1, "complete": True}
    nl_session._show_options(shown | {"unused_words": []})
    out = capsys.readouterr().out
    assert "Warning: approximate" in out and "readings" not in out


@pytest.mark.parametrize(
    ("complete", "text"), [(True, "has 8 readings"), (False, "has at least 8 readings")]
)
def test_the_options_say_how_many_there_are(
    capsys: Any, complete: bool, text: str
) -> None:
    option = {"candidate_id": "x", "description": "d", "warning": None}
    shown = {"error": None, "options": [option], "total": 8, "complete": complete}
    nl_session._show_options(shown | {"unused_words": ["top", "3"]})
    out = capsys.readouterr().out
    assert text in out
    assert "These words changed nothing in the options: 'top', '3'." in out
