"""The relation a question states between two kinds of records (§11.6, D65).

The entity agent quotes the words that state a relation, with every edge label
that they could mean.  Code then says what the words do not support in a route:

* a type on the way that is no anchor and that no stated relation reaches;
* a stated relation that the route does not use.

A direct edge between two anchors needs no words: the question names both ends.
"""

from __future__ import annotations

import re
from collections.abc import Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass

from sqldim.core.query.dgm.lattice._context import PathJoin
from sqldim.core.query.dgm.runtime._values import occurs

__all__ = [
    "GroundedRelation",
    "declared_labels",
    "relation_problems",
    "roots",
    "states",
    "unsaid",
]


@dataclass(frozen=True)
class GroundedRelation:
    """The user's *words*, and the edge labels that they could mean."""

    labels: tuple[str, ...]
    words: str


def _root(word: str) -> str:
    """What the forms of an English verb share: "carried" and "carries"."""
    word = re.sub(r"(ies|ied)$", "y", word)
    word = re.sub(r"(ing|ed|es|s)$", "", word)
    return re.sub(r"(.)\1$", r"\1", word).removesuffix("e")


def roots(text: str) -> set[str]:
    """The root of each word of *text*; a label such as ``ordered_on`` has two."""
    return {_root(w) for w in re.findall(r"[^\W_]+", text.casefold())}


def declared_labels(words: str, terms: Mapping[str, str]) -> set[str]:
    """The relations that *words* state by a declared word of *terms*."""
    said = roots(words)
    return {label for term, label in terms.items() if roots(term) <= said}


def relation_problems(
    utterance: str,
    relations: Iterable[tuple[Sequence[str], str]],  # (labels, words)
    declared: Collection[str],
    terms: Mapping[str, str],  # declared word → label
) -> list[str]:
    """What is wrong with the stated *relations*."""
    problems = []
    for labels, words in relations:
        if unknown := sorted(set(labels) - set(declared)):
            problems.append(f"{', '.join(unknown)} is not a declared relation")
        if not occurs(words, utterance):
            problems.append(f"{words!r} does not occur in the utterance")
        stated = declared_labels(words, terms)
        if stated and stated != set(labels):
            problems.append(
                f"{words!r} states {', '.join(sorted(stated))} and no other"
            )
    return problems


def _edges(join: Iterable[PathJoin]) -> dict[tuple[str, str, str], None]:
    """``(source, label, target)`` of every hop, once and in order."""
    return dict.fromkeys(
        (source, label, target) for _, hops in join for source, label, target, _ in hops
    )


def _ends(edges: Iterable[tuple[str, str, str]]) -> dict[str, None]:
    """The types that *edges* connect, once and in order."""
    return dict.fromkeys(t for source, _, target in edges for t in (source, target))


def _reached(
    edges: Iterable[tuple[str, str, str]], relations: Iterable[GroundedRelation]
) -> dict[str, None]:
    """The types at an end of an edge that the words state."""
    stated = {label for r in relations for label in r.labels}
    return _ends(e for e in edges if e[1] in stated)


def states(join: Iterable[PathJoin], relations: Iterable[GroundedRelation]) -> bool:
    """Whether the route uses every stated relation."""
    used = {label for _, label, _ in _edges(join)}
    return all(used & set(r.labels) for r in relations)


def unsaid(
    join: Sequence[PathJoin],
    anchors: Collection[str],
    relations: Sequence[GroundedRelation],
) -> tuple[str, ...]:
    """What the route needs and the question does not say; empty if nothing."""
    edges = _edges(join)
    named = {*anchors, *_reached(edges, relations)}
    through = [t for t in _ends(edges) if t not in named]
    unused = [r.words for r in relations if not states(join, [r])]
    return (
        *(f"it goes through {t}, which the question does not name" for t in through),
        *(f"it does not use the relation in {words!r}" for words in unused),
    )
