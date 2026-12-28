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
from collections.abc import Collection, Iterable, Iterator, Mapping, Sequence

from sqldim.core.query.dgm.annotations import Additivity
from sqldim.core.query.dgm.model import AnnotationNotDeclared, DGMModel, EdgeKind
from sqldim.core.query.dgm.nl.pipeline._schemas import (
    EntityResolutionResult,
    QueryCandidate,
    RelationMention,
    TemporalClassificationResult,
)
from sqldim.core.query.dgm.runtime._comparisons import stated_operators
from sqldim.core.query.dgm.runtime._periods import (
    is_dated,
    period_words,
    stated_filters,
)
from sqldim.core.query.dgm.runtime._relations import declared_labels, roots
from sqldim.core.query.dgm.runtime._values import occurs

__all__ = [
    "explained",
    "is_of_several_facts",
    "says_something",
    "supported",
    "unused_words",
]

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
_GRAMMAR = roots(" ".join(PLAIN))
_WORD = re.compile(r"\w+(?:[.,:/-]\w+)*")


def _quoted(e: EntityResolutionResult) -> Iterator[str]:
    yield from (v.words for v in e.values)
    yield from (v.comparison for v in e.values if stated_operators(v.comparison))
    yield from (f.words for f in e.functions)
    yield from e.prop_terms
    yield from e.node_aliases
    yield from e.unresolved


def _route(description: str) -> str:
    return description.rpartition("; through ")[2]


def _words(text: str) -> list[str]:
    return re.findall(r"[^\W_]+", text.casefold())


def says_something(relation: RelationMention, terms: Mapping[str, str]) -> bool:
    """Whether the words of *relation* are more than grammar.

    "By" and "of" stand between any two records, so a relation that the language
    model reads into them is its own guess.  They count if the schema declares them
    for a relation, or if they are the whole name of one.
    """
    said = roots(relation.words)
    whole = any(roots(label) <= said for label in relation.labels)
    return (
        bool(said - _GRAMMAR) or whole or bool(declared_labels(relation.words, terms))
    )


def _name_of(model: DGMModel, fact: str) -> set[str]:
    """The roots of the words that name *fact*: those of its type, and of the
    relations that connect it to a dimension ("returned" for a return)."""
    verbs = (e for e in model.edge_types if e.kind is EdgeKind.VERB)
    labels = [e.label for e in verbs if fact in (e.source, e.target)]
    parts = re.findall(r"[A-Z]?[a-z]+|[A-Z]+|\d+", fact)
    return roots(" ".join([*parts, *labels])) - _GRAMMAR


def _with_measure(model: DGMModel, name: str) -> set[str]:
    try:
        return {a.fact for a in model.annotations(Additivity) if a.key == name}
    except AnnotationNotDeclared:
        return set()  # the lattice refuses the question for that


def _others(
    model: DGMModel, measured: tuple[str, str], beside: Collection[str]
) -> list[str]:
    """The other facts with that measure that are related to every type of *beside*."""
    fact, measure = measured
    pairs = {frozenset((e.source, e.target)) for e in model.edge_types}
    others = _with_measure(model, measure) - {fact}
    return [o for o in others if all(frozenset((o, t)) in pairs for t in beside)]


def is_of_several_facts(
    utterance: str,
    model: DGMModel,
    measured: tuple[str, str],  # (fact, measure)
    beside: Collection[str],
    terms: Mapping[str, str],
) -> bool:
    """Whether another fact has the measure too, and no word says which is meant.

    Only the user's word for the measure is looked at, and only if it is the name of
    it.  Another fact counts if it is related to every one of *beside*, the types
    that the result is grouped or filtered by: a longer way needs words (D65).
    """
    fact, measure = measured
    if not occurs(measure.replace("_", " "), utterance):
        return False
    others = _others(model, measured, beside)
    own = _name_of(model, fact) - set().union(*(_name_of(model, o) for o in others))
    labels = {e.label for e in model.edge_types if fact in (e.source, e.target)}
    named = roots(utterance) & own or declared_labels(utterance, terms) & labels
    return bool(others) and not named


def _is_vague(
    relation: RelationMention, terms: Mapping[str, str], records: Collection[str] = ()
) -> bool:
    """Whether only the language model says what the words of *relation* mean.

    They are not the name of the relation ("carry" for ``carries``), and the
    schema does not declare them for it.  Words of the grammar alone are no
    relation, and are left out before (``says_something``).

    *records* are words that name a kind of record.  In "the date on the order"
    the order is one, and not the relation ``ordered_on``; "ordered" is.
    """
    said = roots(relation.words) - _GRAMMAR
    others = (w for w in _words(relation.words) if _stem(w) not in records)
    named = set().union(*map(roots, relation.labels)) - _GRAMMAR
    declared = declared_labels(relation.words, terms) & {*relation.labels}
    return bool(said) and not roots(" ".join(others)) & named and not declared


def _certain(
    e: EntityResolutionResult, terms: Mapping[str, str]
) -> list[RelationMention]:
    """The relations whose meaning does not come from the language model alone."""
    records = {_stem(w) for term in e.node_aliases for w in _words(term)}
    return [r for r in e.relations if not _is_vague(r, terms, records)]


def _uses(relations: Iterable[RelationMention], reading: QueryCandidate) -> bool:
    """Whether the route of *reading* uses every one of *relations*."""
    used = {*_route(reading.description).split()}
    return all(used & {*r.labels} for r in relations)


def picks_another(
    message: str, picked: str, readings: Collection[str], terms: Mapping[str, str]
) -> bool:
    """Whether *message* states a relation of other *readings* and none of *picked*.

    Only the words that the schema declares count (D68), and only for a relation
    that tells the readings apart.
    """
    routes = {r: {*_route(r).split()} for r in readings}
    shared = set.intersection(*routes.values())
    said = declared_labels(message, terms) & set().union(*routes.values()) - shared
    return bool(said) and not said & routes[picked]


def _functions(text: str, terms: Mapping[str, str]) -> set[str]:
    """The functions that *text* names by a word of *terms*."""
    return {f for w, f in terms.items() if re.search(_pattern(w), text.casefold())}


def lacks_function(message: str, picked: str, terms: Mapping[str, str]) -> bool:
    """Whether *message* names a function, and the reading *picked* has another."""
    said = _functions(message, terms)
    return bool(said) and not said & _functions(picked.split(";")[0], terms)


def other_numbers(message: str, number: int) -> list[str]:
    """The numbers in *message*, a year for one, besides that of the reading."""
    found = re.findall(r"\d[\d.,/:-]*(?<=\d)", message)
    return [n for n in found if n != str(number)]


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
        yield from map(_stem, _words(part))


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


def _record_names(
    e: EntityResolutionResult, types: Mapping[str, str]
) -> dict[str, set[str]]:
    """The words that name the records of each type: its own name, and the user's."""
    names = {
        t: {" ".join(re.findall(r"[A-Z]?[a-z]+|[A-Z]+|\d+", t)).casefold()}
        for t in types.values()
    }
    for term, alias in e.node_aliases.items():
        if alias in types and term.strip():
            names[types[alias]].add(term.casefold())
    return names


def _belonging(
    utterance: str, e: EntityResolutionResult, types: Mapping[str, str]
) -> list[frozenset[str]]:
    """The pairs of types that "the date on the order" or "of the order" joins."""
    named = {
        t: "|".join(rf"{_pattern(_stem(' '.join(n.split())))[:-6]}s?" for n in names)
        for t, names in _record_names(e, types).items()
    }
    between = r"\s+(?:on|of)\s+(?:(?:the|a|an|each|every|this|that|these|those)\s+)?"
    text = utterance.casefold()
    return [
        frozenset({one, other})
        for one, first in named.items()
        for other, second in named.items()
        if one != other and re.search(rf"(?:{first}){between}(?:{second})(?!\w)", text)
    ]


def _connects(reading: QueryCandidate, pair: frozenset[str]) -> bool:
    """Whether one edge of the route of *reading* connects *pair*."""
    hops = (hop.split() for hop in _route(reading.description).split(", "))
    return any({hop[0], hop[-1]} == pair for hop in hops if hop)


def _direct(
    readings: list[QueryCandidate], pairs: Iterable[frozenset[str]]
) -> list[QueryCandidate]:
    """*readings* without the detours between two records of which the user says that
    one belongs to the other (D74); all of them if no edge connects the two."""
    for pair in pairs:
        readings = [r for r in readings if _connects(r, pair)] or readings
    return readings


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
    terms: Mapping[str, str] | None = None,
    types: Mapping[str, str] | None = None,
) -> tuple[list[QueryCandidate], list[QueryCandidate]]:
    """The *readings* that the words support, and those that they do not (D65).

    A route that does not use a relation that the words state contradicts them,
    and is set aside (D66).  A route through a type that no word names is set
    aside only if another reading accounts for every word: a word that is left
    over may be the one that names it.  A detour between two records that the words
    join, "the date on the order", is set aside whatever is left over (D74).

    *terms* are the declared words of the relations.  A word whose meaning only
    the language model gives sets nothing aside: it may have others (D68).  *types*
    is the node type of each alias.
    """
    certain = _certain(e, terms or {})
    using = [r for r in readings if _uses(certain, r)]
    using = _direct(using, _belonging(utterance, e, types or {}))
    if len(certain) == len(e.relations):
        using = _accounting(utterance, e, using, temporal)
    kept = using or list(readings)
    return kept, [r for r in readings if r not in kept]
