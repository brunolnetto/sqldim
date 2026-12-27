"""Which words of a question changed nothing in the query (§11.3).

Code computes this; the language model is not asked to confess it.  A word is
used if the entity agent quoted it, if the description of a question shown
names it, or if it belongs to the grammar of a question (``PLAIN``).  A word
that compares ("more than", "not") is used only with an operator it states.

The lists are English.  In another language more words are reported, never
fewer.
"""

from __future__ import annotations

import re
from collections.abc import Collection, Iterable, Iterator, Sequence

from sqldim.core.query.dgm.nl.pipeline._schemas import (
    EntityResolutionResult,
    QueryCandidate,
    TemporalClassificationResult,
)
from sqldim.core.query.dgm.runtime._periods import (
    is_dated,
    period_words,
    stated_filters,
)

__all__ = ["explained", "supported", "unused_words"]

PLAIN = frozenset(
    """a an the of by per for each every in on at to with and all is are was were
    be do does did has have had how much many what which who whose where when show
    me give list tell get find us our my your their its it that this these those
    there i we you please can could would want know see compute calculate"""
    .split()
)  # fmt: skip
_COMPARES = {
    "=": "exactly equal equals",
    "!=": "not except excluding outside other than without",
    ">": "more greater over above after exceeding than",
    ">=": "at least from since or more",
    "<": "less fewer under below before than",
    "<=": "at most up until or less fewer",
}
_WORD = re.compile(r"\w+(?:[.,:/-]\w+)*")


def _quoted(e: EntityResolutionResult) -> Iterator[str]:
    yield from (v.words for v in e.values)
    yield from (f.words for f in e.functions)
    yield from e.prop_terms
    yield from e.node_aliases
    yield from e.unresolved


def _route(description: str) -> str:
    return description.rpartition("; through ")[2]


def _uses(e: EntityResolutionResult, reading: QueryCandidate) -> bool:
    """Whether the route of *reading* uses every relation that the words state."""
    used = {*_route(reading.description).split()}
    return all(used & {*r.labels} for r in e.relations)


def _stated_relations(
    e: EntityResolutionResult, descriptions: Collection[str]
) -> Iterator[str]:
    """The words of each relation that a question described goes through."""
    used = {word for d in descriptions for word in _route(d).split()}
    yield from (r.words for r in e.relations if used & set(r.labels))


def _stem(word: str) -> str:
    return word.removesuffix("s")


def _named(description: str) -> Iterator[str]:
    """The words of a description, without its filter: values are quoted."""
    computed, *_ = description.split(";")
    for part in (computed, _route(description)):
        yield from (_stem(w) for w in re.findall(r"[^\W_]+", part.casefold()))


def _pattern(term: str) -> str:
    """Matches *term* standing on its own, whatever its spacing."""
    words = r"\s+".join(map(re.escape, term.split()))
    return rf"(?<!\w){words}(?!\w)"


def _without(text: str, terms: Iterable[str]) -> str:
    """*text* with each of *terms* blanked out, the longest first."""
    for term in sorted(terms, key=len, reverse=True):
        if term.strip():
            text = re.sub(_pattern(term.casefold()), " ; ", text)
    return text


def explained(utterance: str, term: str, meaning: str) -> str:
    """*utterance* with *meaning* where *term* stood; the rest is kept.

    A term that the entity agent did not quote exactly is not replaced: the
    meaning is added at the end.
    """
    text, found = re.subn(
        _pattern(term), lambda _: meaning, utterance, flags=re.IGNORECASE
    )
    return text if term.strip() and found else f"{utterance}, {meaning}"


def _of_a_dated_period(
    e: EntityResolutionResult, temporal: TemporalClassificationResult | None
) -> set[str]:
    period = period_words(temporal) or ""
    dated = is_dated(period, stated_filters(e.values))
    return {"period"} if dated and "period" in period.casefold() else set()


def unused_words(
    utterance: str,
    e: EntityResolutionResult,
    descriptions: Collection[str],
    temporal: TemporalClassificationResult | None = None,
) -> list[str]:
    """The words of *utterance* that no question described uses, in order.

    The word "period" is used if the words of the period give it its dates.
    """
    used = {_stem(w) for v in e.values for w in _COMPARES[v.op].split()}
    used |= _of_a_dated_period(e, temporal)
    used |= {w for d in descriptions for w in _named(d)}
    text = re.sub(r"['’]s\b", "", utterance.casefold())
    quoted = [*_quoted(e), *_stated_relations(e, descriptions)]
    rest = _WORD.findall(_without(text, quoted))
    return [w for w in dict.fromkeys(rest) if w not in PLAIN and _stem(w) not in used]


def _accounting(
    utterance: str,
    e: EntityResolutionResult,
    readings: list[QueryCandidate],
    temporal: TemporalClassificationResult | None,
) -> list[QueryCandidate]:
    """Those with a route that the words name, if they account for every word."""
    said = [r for r in readings if not r.unsaid]
    unused = unused_words(utterance, e, [r.description for r in said], temporal)
    return said if said and not unused else readings


def supported(
    utterance: str,
    e: EntityResolutionResult,
    readings: Sequence[QueryCandidate],
    temporal: TemporalClassificationResult | None = None,
) -> tuple[list[QueryCandidate], list[QueryCandidate]]:
    """The *readings* that the words support, and those that they do not (D65).

    A route that does not use a relation that the words state contradicts them,
    and is set aside (D66).  A route through a type that no word names is set
    aside only if another reading accounts for every word: a word that is left
    over may be the one that names it.
    """
    using = [r for r in readings if _uses(e, r)]
    kept = _accounting(utterance, e, using, temporal)
    kept = kept or list(readings)
    return kept, [r for r in readings if r not in kept]
