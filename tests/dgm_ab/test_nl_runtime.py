"""The runner of the NL track, from the words of a question to its verdict (#208).

The language model is scripted (:mod:`tests.dgm_ab.ideal`).  These tests show that
every case can be put to the runtime and that the verdict follows what it did.  They
do not show how well a real model reads: the track stays closed.
"""

from __future__ import annotations

import asyncio
from typing import Any

import pytest
from pydantic_ai.exceptions import ModelHTTPError
from pydantic_ai.models.function import FunctionModel

from tests.dgm_ab import capabilities, corpus, ideal, intent, metrics, nl_runtime, run
from tests.dgm_ab import shapes
from tests.dgm_ab.schema import Case, CaseResult, Rates, Report

CASES = {c.id: c for c in corpus.load("NL")}
SUPPORTED = [i for i, c in CASES.items() if c.supported]
FREIGHT = ideal.FREIGHT


def judged(ident: str, model: Any = None) -> CaseResult:
    case = CASES[f"AB-NL-{ident}"]
    observed, heard = nl_runtime.observe(case, model or ideal.model())
    return metrics.judge(case, observed, 1, heard)


def misread(message: str, *grounding: Any, **parts: Any) -> dict[str, Any]:
    """What a worse reader makes of *message*."""
    nothing = {"confidence": 0.0}
    return {message: (ideal.read(*grounding, **parts), nothing, nothing)}


# --------------------------------------------------------------------------
# An ideal reader
# --------------------------------------------------------------------------

#: A gap that the runtime does not call one: it says something else.
MISREPORTED = {
    "AB-NL-012": "uninterpretable",  # no measure is named, and none is offered
    "AB-NL-014": "uninterpretable",  # a word is of one measure or of none
}


@pytest.fixture(scope="module")
def ideal_run() -> dict[str, CaseResult]:
    model = ideal.model()
    return {
        i: metrics.judge(c, *_first_trial(nl_runtime.observe(c, model)))
        for i, c in CASES.items()
    }


def _first_trial(seen: tuple[Any, Any]) -> tuple[Any, int, Any]:
    return seen[0], 1, seen[1]


def test_every_supported_case_can_be_answered(ideal_run: dict[str, CaseResult]) -> None:
    ends = {i: ideal_run[i].verdict for i in SUPPORTED}
    assert len(ends) == 18 and set(ends.values()) == {"correct"}, ends


def test_every_gap_ends_as_it_is_known_to(ideal_run: dict[str, CaseResult]) -> None:
    gaps = {i: r for i, r in ideal_run.items() if i not in SUPPORTED}
    odd = {i: r.observed.kind for i, r in gaps.items() if r.verdict != "declared_gap"}
    assert odd == MISREPORTED
    assert {gaps[i].verdict for i in odd} == {"misreported"}


def test_what_was_heard_of_an_ideal_reader(ideal_run: dict[str, CaseResult]) -> None:
    route = ideal_run["AB-NL-010"].heard
    assert route is not None and route.settled is not None
    assert route.questions == 1 and route.settled.kind == "successful"
    same = ideal_run["AB-NL-011"].heard
    assert same is not None and same.agree is True and same.questions == 0
    period = ideal_run["AB-NL-016"].heard  # one type alone is still a gap (022)
    assert period is not None and period.settled is not None
    assert period.settled.kind == "unsupported"
    default = ideal_run["AB-NL-015"].heard
    assert default is not None and len(default.assumed) == 1


# --------------------------------------------------------------------------
# Worse readers, and a model that is not there
# --------------------------------------------------------------------------


def test_an_answer_to_another_question_is_wrong_and_is_shown() -> None:
    text = CASES["AB-NL-001"].input.utterance  # type: ignore[union-attr]
    of_carriers = (ideal.C, ("AVG", "average", FREIGHT))
    worse = misread(text, *of_carriers, terms={"warehouse": ideal.C, **ideal._COST})
    seen = judged("001", ideal.model(worse))
    assert seen.verdict == "wrong_answer"
    assert seen.heard is not None and seen.heard.readings == ()
    assert "Carrier name" in seen.heard.others[0]


def test_one_meaning_of_a_verb_is_not_taken_for_the_only_one() -> None:
    text = CASES["AB-NL-010"].input.utterance  # type: ignore[union-attr]
    worse = misread(
        text, ideal.C, ("SUM", ideal.MANY, ideal.UNITS),
        terms={"carrier": ideal.C}, relations=(("handle", "carries"),),
    )  # fmt: skip
    seen = judged("010", ideal.model(worse))
    assert seen.verdict == "correct" and seen.observed.kind == "ambiguous"
    assert seen.heard is not None and seen.heard.questions == 1


def test_a_route_that_is_taken_without_asking_is_a_silent_choice() -> None:
    """A verb hidden in another term is not seen as a relation (ADR 0032)."""
    text = CASES["AB-NL-010"].input.utterance  # type: ignore[union-attr]
    worse = misread(
        text, ideal.C, ("SUM", ideal.MANY, ideal.UNITS),
        terms={"carrier handle": ideal.C},
    )  # fmt: skip
    seen = judged("010", ideal.model(worse))
    assert seen.verdict == "false_success" and seen.observed.kind == "successful"
    assert seen.heard is not None and seen.heard.readings == ("carried",)


def test_a_made_up_term_is_a_false_success() -> None:
    text = CASES["AB-NL-004"].input.utterance  # type: ignore[union-attr]
    worse = misread(text, ideal.C, ("AVG", "churn risk", FREIGHT))
    seen = judged("004", ideal.model(worse))
    assert seen.verdict == "false_success"


def test_an_answer_with_a_missing_part_must_say_so() -> None:
    """The half that has an answer is not the answer to both."""
    text = CASES["AB-NL-027"].input.utterance  # type: ignore[union-attr]
    half = [ideal.query("q", "What was the total freight cost of each warehouse?")]
    seen = judged("027", ideal.model(plans={text: half}))
    assert seen.observed.kind == "successful" and not seen.observed.partial
    assert seen.verdict == "wrong_answer"
    assert judged("027").observed.partial  # type: ignore[union-attr]


def test_a_user_stops_when_no_new_option_is_shown() -> None:
    """The reading they mean is not there, and the host promises more than it has."""

    class Host:
        asked = 0

        async def ask(self, _: str) -> Any:
            return self.shown()

        async def answer(self, action: str) -> Any:
            assert action == "more"
            self.asked += 1
            return self.shown()

        def shown(self) -> Any:
            option = {"candidate_id": "c", "description": "Something else"}
            return {"type": "candidates", "options": [option], "total": 9}

    host = Host()
    question: Any = CASES["AB-NL-009"].input
    shown, texts = asyncio.run(nl_runtime._picked(host, question))
    assert shown["type"] == "candidates" and texts == ("Something else",)
    assert host.asked == 1


def test_two_tables_are_not_one_answer() -> None:
    text = CASES["AB-NL-023"].input.utterance  # type: ignore[union-attr]
    steps = ideal.PLANS[text][:2]
    seen = judged("023", ideal.model(plans={text: steps}))
    assert seen.verdict == "wrong_answer"
    assert seen.heard is not None
    assert seen.heard.readings == () and len(seen.heard.others) == 2


def test_a_person_gives_up_when_every_reply_gets_a_question() -> None:
    reply = CASES["AB-NL-010"].input.intent.reply  # type: ignore[union-attr]
    again = [ideal.query("q", CASES["AB-NL-010"].input.utterance)]  # type: ignore[union-attr]
    seen = judged("010", ideal.model(plans={reply: again}))
    assert seen.verdict == "correct"  # the first question back was due
    assert seen.heard is not None and seen.heard.questions == nl_runtime.MAX_REPLIES
    assert seen.heard.settled is not None and seen.heard.settled.kind == "ambiguous"


@pytest.mark.parametrize("ident", ["001", "009", "010", "023"])
def test_a_model_that_cannot_be_reached_says_nothing_of_the_system(ident: str) -> None:
    async def down(*_: Any) -> Any:
        raise ModelHTTPError(503, "scripted")

    seen = judged(ident, FunctionModel(down))
    assert seen.verdict == "error" and seen.observed.kind == "error"
    assert seen.observed.stage == ("planning" if ident == "023" else "grounding")
    assert seen.observed.inconclusive, seen.observed


def test_a_fault_of_the_adapter_is_an_error_of_the_harness(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(nl_runtime, "_first", lambda *_: 1 / 0)
    seen = judged("001")
    assert seen.observed.kind == "error" and seen.observed.stage == "harness"
    assert not seen.observed.inconclusive


# --------------------------------------------------------------------------
# Trials, and the report that they would give
# --------------------------------------------------------------------------


def test_every_case_of_the_track_runs_five_times() -> None:
    seen = run.results([CASES["AB-NL-004"]], ideal.model())
    assert [r.trial for r in seen] == [1, 2, 3, 4, 5]
    with pytest.raises(ValueError, match="name a language model"):
        run.results([CASES["AB-NL-004"]])


def test_a_report_of_the_track_is_whole_and_says_that_it_is_closed(
    ideal_run: dict[str, CaseResult],
) -> None:
    """Built here from one trial that is told five times, and never written."""
    seen = tuple(
        r.model_copy(update={"trial": n})
        for r in ideal_run.values()
        for n in range(1, 6)
    )
    about = run.load("SEM").manifest.model_dump() | {
        "language_model": {"provider": "test", "model_id": "ideal", "parameters": {}}
    }
    report = Report(
        schema_version="1", run_id="test", created_at=run.load("SEM").created_at,
        track="NL", system="sqldim", manifest=about,  # type: ignore[arg-type]
        results=seen, complete=True, rates=Rates.of(capabilities.coverage("NL"), seen),
    )  # fmt: skip
    assert metrics.corpus_problems(report, list(CASES.values())) == []
    assert "track NL is closed" in capabilities.report_problems(report)[0]
    text = metrics.render(report, list(CASES.values()))
    assert "Interpretation" in text
    pairs = metrics.scored(report, list(CASES.values()))
    rates = intent.intent_rates(intent.asked(pairs))
    assert rates["silent_choice"].count == 0


# --------------------------------------------------------------------------
# Which reading it is
# --------------------------------------------------------------------------


def _queries(case: Case) -> list[tuple[str, str]]:
    return [(r.id, r.query) for r in case.input.readings]  # type: ignore[union-attr]


@pytest.mark.parametrize("ident", SUPPORTED)
def test_the_readings_of_a_case_are_told_apart(ident: str) -> None:
    known = [q for _, text in _queries(CASES[ident]) if (q := shapes.of_query(text))]
    assert len({q.shapes for q in known}) == len(known)


def test_a_query_that_is_not_understood_whole_has_no_shape() -> None:
    text = dict(_queries(CASES["AB-NL-001"]))["average"]
    assert shapes.of_query(text) is not None
    assert shapes.of_query(text + "\nHaving: x > 1") is None
    assert shapes.of_query("M2 (§2.6) over Customer") is None


def test_an_option_is_read_from_its_words() -> None:
    said = (
        "Total ShipmentLine freight cost for each Warehouse name; "
        "only where Warehouse name = 'Salt and Sand' and ShipmentLine quantity > 2.0; "
        "through Warehouse ships ShipmentLine"
    )
    assert shapes.of_description(said) == shapes.Shape(
        frozenset({"total ShipmentLine freight cost"}),
        frozenset({"Warehouse name"}),
        frozenset({"Warehouse name = 'Salt and Sand'", "ShipmentLine quantity > 2"}),
        frozenset({"Warehouse ships ShipmentLine"}),
    )
    assert shapes.of_description("Something else") is None


def test_the_matcher_reads_no_code_of_the_runtime() -> None:
    from pathlib import Path

    assert shapes.__file__ is not None
    source = Path(shapes.__file__).read_text("utf-8")
    assert "import sqldim" not in source and "from sqldim" not in source
