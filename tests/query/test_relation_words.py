"""The words that a schema declares for its relations (§11.3, D68)."""

from __future__ import annotations

from dataclasses import replace

import pytest

from sqldim.core.query.dgm.lattice._space import schema_version
from sqldim.core.query.dgm.model import DGMModel, ModelDeclarationError
from sqldim.core.query.dgm.nl.pipeline._schemas import RelationMention
from sqldim.core.query.dgm.nl.pipeline._words import _is_vague, says_something
from sqldim.core.query.dgm.runtime import (
    GroundedEntityRegistry,
    SchemaVocabulary,
    UnknownIdentifier,
    roots,
)
from tests.dgm_ab.model import build_model

MODEL = build_model()
TERMS = {"scan": "reports", "came back": "returned_in"}


def _with(**words: tuple[str, ...]) -> DGMModel:
    """The shop, with *words* declared for each label."""
    edges = [replace(e, words=words.get(e.label, ())) for e in MODEL.edge_types]
    return replace(MODEL, edge_types=tuple(edges))


@pytest.mark.parametrize(
    ("words", "labels", "vague"),
    [
        ("carry", "carries", False),
        ("carried", "carries", False),
        ("shipped", "ships", False),
        ("the date on the order", "ordered_on promised_on", False),
        ("scan", "reports", False),
        ("were scanned by", "reports", False),
        ("came back", "returned_in", False),
        ("handle", "carries", True),
        ("handle", "carries reports", True),
        ("left", "ships", True),
        ("came", "returned_in", True),  # only a part of the declared words
        ("scan", "carries", True),  # declared for another relation
        ("of", "ordered_in", False),  # grammar states nothing
        ("placed on", "ordered_on", True),  # "on" is no name
    ],
)
def test_whose_meaning_is_known(words: str, labels: str, vague: bool) -> None:
    mention = RelationMention(labels=labels.split(), words=words)
    assert _is_vague(mention, TERMS) is vague


@pytest.mark.parametrize(
    ("words", "labels", "vague"),
    [
        ("the date on the order", "ordered_on", True),
        ("the date on the Orders", "ordered_on", True),
        ("ordered", "ordered_on", False),
        ("the day the order was ordered", "ordered_on", False),
        ("scan", "reports", False),  # the schema declares it
        ("of", "ordered_in", False),
    ],
)
def test_the_name_of_a_record_is_no_name_of_a_relation(
    words: str, labels: str, vague: bool
) -> None:
    """ "Order" and "ordered" have one root, and only the form tells them apart."""
    mention = RelationMention(labels=labels.split(), words=words)
    assert _is_vague(mention, TERMS, {"order", "line", "scan"}) is vague


@pytest.mark.parametrize(
    ("words", "labels", "says"),
    [
        ("by", "ordered_on", False),
        ("of each", "ships", False),
        ("have", "stocks", False),
        ("of", "part_of", False),  # only a part of the name
        ("by", "", False),
        ("has", "has", True),  # the whole name
        ("with", "reports", True),  # declared
        ("handled by", "carries", True),
    ],
)
def test_words_of_the_grammar_state_no_relation(
    words: str, labels: str, says: bool
) -> None:
    mention = RelationMention.model_construct(labels=labels.split(), words=words)
    assert says_something(mention, {"with": "reports"}) is says


def test_the_forms_of_a_verb_have_one_root() -> None:
    for forms in (
        "carry carries carried",
        "ship ships shipped shipping",
        "place placed",
    ):
        assert len(roots(forms)) == 1, forms
    assert not roots("scan") & roots("ship")


def test_the_registry_starts_with_the_declared_words() -> None:
    registry = GroundedEntityRegistry(SchemaVocabulary(_with(reports=("scan",))), {})
    assert registry.verb_terms == {"scan": "reports"}
    registry.register_verb("deliver", "carries")
    with pytest.raises(UnknownIdentifier, match="'teleports'"):
        registry.register_verb("beam", "teleports")


@pytest.mark.parametrize("words", [("",), (" ",), "scan"])
def test_words_is_a_list_of_words(words: object) -> None:
    with pytest.raises(ModelDeclarationError, match="list of non-empty words"):
        _with(reports=words)  # type: ignore[arg-type]


def test_a_word_states_one_relation() -> None:
    with pytest.raises(ModelDeclarationError, match="two relations"):
        _with(reports=("handle",), carries=("Handle",))


def test_the_words_do_not_change_the_version_of_the_schema() -> None:
    versions = {schema_version(m) for m in (_with(), _with(reports=("scan",)))}
    assert len(versions) == 1
