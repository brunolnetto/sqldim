"""The interpretation contract agrees with the schema, the model and the code."""

from __future__ import annotations

import pytest

from tests.dgm_ab import interpretation, model
from tests.dgm_ab.interpretation import EXAMPLES, FIELDS, SUM_DEFAULT, Example
from tests.dgm_ab.schema import QuestionInput


def test_the_page_is_current() -> None:
    assert interpretation.committed() == interpretation.render()


@pytest.mark.parametrize("e", EXAMPLES, ids=lambda e: f"{e.about}: {e.words}")
def test_an_example_reads_the_reference_model(e: Example) -> None:
    built = model.build_model()
    known = {n.name for n in built.node_types} | {x.label for x in built.edge_types}
    assert set(e.uses.split()) <= known


def test_a_question_is_asked_exactly_when_the_outcome_needs_one() -> None:
    asks = {"ambiguous", "underspecified", "uninterpretable"}
    for e in EXAMPLES:
        assert bool(e.ask) == (e.outcome in asks), e.words


def test_an_example_assumes_only_the_authorised_default() -> None:
    for e in EXAMPLES:
        QuestionInput(
            utterance=e.words, authorised_defaults=(SUM_DEFAULT,), readings=e.readings
        )
    assert [e.words for e in EXAMPLES if any(r.assumptions for r in e.readings)] == [
        "revenue by region"
    ]


def test_every_outcome_and_every_subject_has_an_example() -> None:
    assert {e.outcome for e in EXAMPLES} == {
        "successful", "ambiguous", "underspecified", "rejected", "uninterpretable",
    }  # fmt: skip
    subjects = {e.about for e in EXAMPLES}
    assert {"measure", "grain", "path", "time", "composition", "context"} <= subjects


@pytest.mark.parametrize(
    "place", [p for _, places, _, _ in FIELDS for p in places], ids=str
)
def test_a_type_that_the_mapping_names_exists(place: str) -> None:
    interpretation.resolve(place)


def test_a_field_that_does_not_exist_is_noticed() -> None:
    with pytest.raises(AttributeError):
        interpretation.resolve(interpretation._PIPE + "QueryCandidate.nope")


def test_the_mapping_states_what_is_missing_exactly_when_something_is() -> None:
    for what, places, state, gap in FIELDS:
        assert state in {"reuse", "partial", "contract gap", "implementation gap"}
        assert bool(gap) == (state != "reuse"), what
        assert places or gap, what
