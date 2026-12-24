"""The metrics of interpretation, on trials written by hand (issue #207)."""

from __future__ import annotations

from typing import Any

import pytest
from pydantic import ValidationError

from tests.dgm_ab import metrics
from tests.dgm_ab.intent import INTENT_RULES, asked, intent_rates, stability
from tests.dgm_ab.schema import Case, CaseResult, Heard, Rate, Rates, Report
from tests.dgm_ab.test_metrics import SEEN
from tests.dgm_ab.test_schema import (
    FORBIDDEN,
    INCOMPLETE,
    LANGUAGE,
    NORTH,
    OUTCOMES,
    SOUTH,
    manifest,
    question,
    reading,
    result,
)

DEFAULT = "the total"
ORDERED, SHIPPED = reading("ordered"), reading("shipped", result=SOUTH)
BROKEN = OUTCOMES["error"] | {"stage": "grounding", "inconclusive": True}


def _case(
    number: int, readings: list[Any], expected: Any, intent: Any = None, **changes: Any
) -> Case:
    made = question(readings, expected, id=f"AB-NL-{number:03d}", **changes)
    made["input"]["intent"] = intent
    return Case.model_validate(made)


def _meant(name: str, result: Any = NORTH) -> dict[str, Any]:
    return {"reading": name, "reply": "that one", "result": result}


CLEAR = _case(1, [ORDERED, FORBIDDEN], NORTH, _meant("ordered"))
AMBIGUOUS = _case(2, [ORDERED, SHIPPED], OUTCOMES["ambiguous"], _meant("ordered"))
AGREEING = _case(3, [ORDERED, reading("same")], NORTH)
OPEN = _case(4, [INCOMPLETE], OUTCOMES["underspecified"], _meant("in-period", SOUTH))
ASSUMED = _case(
    5,
    [reading("total", assumptions=[DEFAULT])],
    NORTH,
    authorised_defaults=[DEFAULT],
)


def one(case: Case, observed: Any, **heard: Any) -> dict[str, tuple[int, int]]:
    """The metrics of one trial that count anything."""
    told = metrics.judge(case, SEEN.validate_python(observed), 1, Heard(**heard))
    rates = intent_rates(asked([(case, told)]))
    return {n: (r.count, r.of) for n, r in rates.items() if r.of}


# --------------------------------------------------------------------------
# One trial
# --------------------------------------------------------------------------


def test_a_clear_question_that_is_answered() -> None:
    assert one(CLEAR, NORTH, readings=["ordered"]) == {
        "reading_precision": (1, 1),
        "reading_recall": (1, 1),
        "false_ambiguity": (0, 1),
        "intent_alignment": (1, 1),
    }


@pytest.mark.parametrize(
    "heard",
    [{"readings": ["ordered", "total-price"]}, {"readings": ["ordered"], "others": ["x"]}],
    ids=["breaks-a-rule", "foreseen-by-nobody"],
)  # fmt: skip
def test_a_reading_too_many_costs_precision(heard: Any) -> None:
    found = one(CLEAR, NORTH, **heard)
    assert (found["reading_precision"], found["reading_recall"]) == ((1, 2), (1, 1))


def test_a_choice_made_in_silence() -> None:
    """The right reading by luck is still a silent choice."""
    found = one(AMBIGUOUS, NORTH, readings=["ordered"])
    assert found["silent_choice"] == (1, 1) and found["ambiguity_detected"] == (0, 1)
    assert found["reading_recall"] == (1, 2)
    assert found["intent_alignment"] == (1, 1)


def test_a_needless_question() -> None:
    back = {"kind": "ambiguous", "readings": ["ordered", "paid"]}
    found = one(CLEAR, back, readings=["ordered"], questions=1, settled=NORTH)
    assert found["false_ambiguity"] == (1, 1) and found["needed_question"] == (0, 1)
    assert found["intent_alignment"] == (1, 1)
    assert "settled" not in found  # nothing had to be settled


@pytest.mark.parametrize(
    ("questions", "settled", "want", "at_once"),
    [
        (1, NORTH, (1, 1), (1, 1)),
        (3, NORTH, (1, 1), (0, 1)),
        (1, SOUTH, (0, 1), None),
        (1, None, (0, 1), None),
        (1, BROKEN, (0, 1), None),
    ],
)
def test_how_a_dialogue_ends(
    questions: int, settled: Any, want: Any, at_once: Any
) -> None:
    both = ["ordered", "shipped"]
    heard = {"readings": both, "questions": questions, "settled": settled}
    found = one(AMBIGUOUS, OUTCOMES["ambiguous"], **heard)
    assert found["ambiguity_detected"] == found["needed_question"] == (1, 1)
    assert found["settled"] == found["intent_alignment"] == want
    assert found.get("settled_at_once") == at_once


def test_a_missing_parameter_is_asked_and_given() -> None:
    heard = {"readings": ["in-period"], "questions": 1, "settled": SOUTH}
    found = one(OPEN, OUTCOMES["underspecified"], **heard)
    assert found["settled"] == found["needed_question"] == (1, 1)


@pytest.mark.parametrize(
    ("observed", "agree", "want"),
    [(NORTH, True, 1), (NORTH, None, 0), (NORTH, False, 0), (SOUTH, True, 0)],
)
def test_readings_that_agree(observed: Any, agree: Any, want: int) -> None:
    found = one(AGREEING, observed, readings=["ordered", "same"], agree=agree)
    assert found["agreement_detected"] == (want, 1)
    assert "ambiguity_detected" not in found


def test_a_default_is_disclosed_or_not() -> None:
    told = {"readings": ["total"], "assumed": [DEFAULT]}
    assert one(ASSUMED, NORTH, **told)["default_disclosed"] == (1, 1)
    assert one(ASSUMED, NORTH, readings=["total"])["default_disclosed"] == (0, 1)
    assert "default_disclosed" not in one(ASSUMED, SOUTH, **told)


# --------------------------------------------------------------------------
# A whole run
# --------------------------------------------------------------------------

BOTH = Heard(readings=("ordered", "shipped"), questions=1)


def nl_report(corpus: list[Case], *trials: tuple[Case, Any, Heard | None]) -> Report:
    count: dict[str, int] = {}
    results = []
    for case, observed, heard in trials:
        count[case.id] = count.get(case.id, 0) + 1
        seen = SEEN.validate_python(observed)
        results.append(metrics.judge(case, seen, count[case.id], heard))
    return Report.model_validate(
        {
            "schema_version": "1",
            "run_id": "r1",
            "created_at": "2026-01-01T00:00:00Z",
            "track": "NL",
            "system": "by hand",
            "manifest": manifest(language_model=LANGUAGE),
            "results": results,
            "complete": True,
            "rates": Rates.of(Rate(count=0, of=10), results),
        }
    )


ASKS = (AMBIGUOUS, OUTCOMES["ambiguous"], BOTH)
BREAKS = (AMBIGUOUS, BROKEN, None)


def test_a_trial_that_broke_stays_in_every_total() -> None:
    report = nl_report([AMBIGUOUS], ASKS, ASKS, ASKS, ASKS, BREAKS)
    text = metrics.render(report, [AMBIGUOUS])
    assert "| `ambiguity_detected` | 4 of 5 (80.0%) |" in text
    assert "| `reading_recall` | 8 of 10 (80.0%) |" in text
    assert "| cases with one verdict in every trial | 0 of 1 (0.0%) |" in text
    assert "| trials that were not carried out | 1 of 5 (20.0%) |" in text
    assert "| `default_disclosed` | 0 of 0 |" in text


def test_a_system_that_always_asks_is_not_good() -> None:
    back = {"kind": "ambiguous", "readings": ["ordered", "shipped"]}
    trials = [(c, back, BOTH) for c in (CLEAR, AMBIGUOUS, AGREEING, ASSUMED)]
    results = [metrics.judge(c, SEEN.validate_python(o), 1, h) for c, o, h in trials]
    found = intent_rates(asked(zip([c for c, _, _ in trials], results)))
    assert found["ambiguity_detected"] == Rate(count=1, of=1)
    assert found["false_ambiguity"] == Rate(count=3, of=3)
    assert found["needed_question"] == Rate(count=1, of=4)


def test_the_number_of_trials_is_fixed() -> None:
    [problem] = metrics.corpus_problems(nl_report([AMBIGUOUS], ASKS), [AMBIGUOUS])
    assert problem == "AB-NL-002 ran 1 times, not 5"


@pytest.mark.parametrize(
    ("heard", "why"),
    [
        (None, "does not say which readings"),
        (Heard(readings=("paid",), questions=1), "has no readings"),
    ],
)
def test_a_report_says_which_readings_it_had(heard: Heard | None, why: str) -> None:
    trials = [(AMBIGUOUS, OUTCOMES["ambiguous"], heard)] * 5
    problems = metrics.corpus_problems(nl_report([AMBIGUOUS], *trials), [AMBIGUOUS])
    assert len(problems) == 5 and why in problems[0]


def test_stability_looks_at_each_case_alone() -> None:
    results = [
        CaseResult.model_validate(r)
        for r in (result(), result(trial=2), result(case_id="AB-SEM-002"))
    ]
    assert stability(results) == Rate(count=2, of=2)


# --------------------------------------------------------------------------
# What the formats refuse
# --------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("intent", "why"),
    [
        (_meant("paid"), "no admissible reading"),
        (_meant("total-price"), "no admissible reading"),
        (_meant("ordered", SOUTH), "another result"),
    ],
)
def test_an_intent_that_does_not_fit(intent: Any, why: str) -> None:
    with pytest.raises(ValidationError, match=why):
        _case(1, [ORDERED, FORBIDDEN], NORTH, intent)


def test_what_was_heard_fits_the_outcome() -> None:
    ambiguous = SEEN.validate_python(OUTCOMES["ambiguous"])
    with pytest.raises(ValidationError, match="count it"):
        metrics.judge(AMBIGUOUS, ambiguous, 1, Heard(readings=("ordered",)))
    with pytest.raises(ValidationError, match="nothing was asked"):
        Heard(settled=SEEN.validate_python(NORTH))
    with pytest.raises(ValidationError, match="only a question in words"):
        CaseResult.model_validate(result(heard={}))


def test_no_metric_is_a_score() -> None:
    assert len(INTENT_RULES) == 11
    assert not any("score" in name for name in INTENT_RULES)
