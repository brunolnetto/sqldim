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
from collections.abc import Iterable, Iterator

from sqldim.core.query.dgm.nl.pipeline._schemas import EntityResolutionResult

__all__ = ["unused_words"]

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


def _stem(word: str) -> str:
    return word.removesuffix("s")


def _named(description: str) -> Iterator[str]:
    """The words of a description, without its filter: values are quoted."""
    computed, *_ = description.split(";")
    route = description.rpartition("; through ")[2]
    for part in (computed, route):
        yield from (_stem(w) for w in re.findall(r"[^\W_]+", part.casefold()))


def _without(text: str, terms: Iterable[str]) -> str:
    """*text* with each of *terms* blanked out, the longest first."""
    for term in sorted(terms, key=len, reverse=True):
        words = r"\s+".join(map(re.escape, term.casefold().split()))
        if words:
            text = re.sub(rf"(?<!\w){words}(?!\w)", " ; ", text)
    return text


def unused_words(
    utterance: str, e: EntityResolutionResult, descriptions: Iterable[str]
) -> list[str]:
    """The words of *utterance* that no question described uses, in order."""
    used = {_stem(w) for v in e.values for w in _COMPARES[v.op].split()}
    used |= {w for d in descriptions for w in _named(d)}
    text = re.sub(r"['’]s\b", "", utterance.casefold())
    rest = _WORD.findall(_without(text, _quoted(e)))
    return [w for w in dict.fromkeys(rest) if w not in PLAIN and _stem(w) not in used]
