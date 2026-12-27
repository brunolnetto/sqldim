"""The aggregate function a question states (§11.3, D58).

The entity agent quotes the words that state a function; code checks them:

* the words occur in the utterance, and state that function if they are in the
  registry's ``agg_terms``;
* a word of ``agg_terms`` that occurs in the utterance is accounted for, as a
  function or as part of another quoted term.

So a question whose words state a function never gets another one, and the
default for an unstated function (:func:`is_additive`) is used only when there
is no such word.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass

from sqldim.core.query.dgm.annotations import AdditivityKind
from sqldim.core.query.dgm.lattice._space import DEGENERATE, NUMERIC, Space
from sqldim.core.query.dgm.runtime._errors import (
    NoCandidates,
    Refusal,
    UnsupportedOperation,
)
from sqldim.core.query.dgm.runtime._values import occurs

__all__ = [
    "AGG_TERMS",
    "GroundedFunction",
    "function_problems",
    "groups_by",
    "is_additive",
    "may_rank",
    "refuse_function",
]

#: The words that state a function, unless the host registers others.
AGG_TERMS: Mapping[str, str] = {
    "total": "SUM",
    "sum": "SUM",
    "average": "AVG",
    "mean": "AVG",
    "lowest": "MIN",
    "minimum": "MIN",
    "highest": "MAX",
    "maximum": "MAX",
    "number of": "COUNT",
    "how many": "COUNT",
    "count": "COUNT",
}


_EXTREMES = ("MIN", "MAX")
_GROUP = re.compile(r"\b(?:each|every|per|by)\b", re.IGNORECASE)


@dataclass(frozen=True)
class GroundedFunction:
    """``fn`` over ``alias.prop``, or the count of the records of ``alias``."""

    alias: str
    prop: str | None
    fn: str
    words: str


def _leads(term: str, fn: str, functions: Iterable[tuple[str, str]], text: str) -> bool:
    """Whether *term* stands right before the words of a function that it states,
    as in "how many units" for the total of a quantity whose words are "units"."""
    return any(
        (stated == fn or (stated, fn) == ("SUM", "COUNT"))
        and occurs(f"{term} {words}", text)
        for stated, words in functions
    )


def function_problems(
    utterance: str,
    functions: Iterable[tuple[str, str]],  # (fn, words)
    quoted: Iterable[str],
    terms: Mapping[str, str],
) -> list[str]:
    """What is wrong with the stated *functions*; *quoted* are the other terms."""
    problems, said, functions = [], list(quoted), list(functions)
    known = {term.casefold(): fn for term, fn in terms.items()}
    for fn, words in functions:
        said.append(words)
        stated = known.get(" ".join(words.split()).casefold(), fn)
        if not occurs(words, utterance):
            problems.append(f"{words!r} does not occur in the utterance")
        elif stated != fn:
            problems.append(
                f"{words!r} alone states {stated}, not {fn}; if the user's phrase "
                "is longer, quote all of it"
            )
    for term, fn in known.items():
        used = not occurs(term, utterance) or any(occurs(term, w) for w in said)
        if not used and not _leads(term, fn, functions, utterance):
            problems.append(f"{term!r} is in the utterance and was not used")
    return problems


def groups_by(utterance: str, term: str) -> bool:
    """Whether *utterance* says "each", "every", "per" or "by" right before *term*,
    in the singular or the plural."""
    words = r"\s+".join(map(re.escape, term.casefold().removesuffix("s").split()))
    found = rf"{_GROUP.pattern}\s+{words}s?\b"
    return bool(words) and re.search(found, utterance.casefold()) is not None


def may_rank(utterance: str, functions: Iterable[tuple[str, str]]) -> list[str]:
    """The words that state MIN or MAX, or that rank the results.

    "The highest sale of each shop" is a MAX.  With no word that names a group,
    "highest" may as well pick the one shop.  Only words of ``AGG_TERMS`` count:
    the group words are English too.
    """
    extremes = {fn: [t for t, f in AGG_TERMS.items() if f == fn] for fn in _EXTREMES}
    if _GROUP.search(utterance):
        return []
    stated = ((words, extremes.get(fn, ())) for fn, words in functions)
    return [words for words, terms in stated if any(occurs(t, words) for t in terms)]


def is_additive(space: Space, type_: str, prop: str) -> bool:
    """Whether a measure may be summed under any GroupBy (AD1)."""
    return space.measures.get((type_, prop)) == AdditivityKind.ADDITIVE.value


def _rule(space: Space, type_: str, prop: str) -> tuple[str, str]:
    """The rule by which ``type_.prop`` admits only some functions, and why."""
    if space.factless(type_):
        return "FactlessFact", f"{type_} is a FactlessFact and has no measure"
    kind = space.measures.get((type_, prop))
    if kind is None:
        return "§2.4", "a dimension attribute is never summed"
    if kind == DEGENERATE:
        return "Degenerate", f"{type_}.{prop} is Degenerate, not a measure"
    rule = "AD3" if kind == AdditivityKind.NON_ADDITIVE.value else "AD2"
    return rule, f"{type_}.{prop} is {kind}"


#: Valid under a condition or with a warning (AD2, AD3), and not offered here.
_NOT_OFFERED = {
    (AdditivityKind.SEMI_ADDITIVE.value, "SUM"),
    (AdditivityKind.NON_ADDITIVE.value, "AVG"),
}


def refuse_function(space: Space, type_: str, prop: str, fn: str) -> None:
    """Raise if *fn* cannot be computed over ``type_.prop``; no other is taken."""
    what = f"{fn} of {type_}.{prop}"
    if space.prop_type(type_, prop) not in NUMERIC:
        if fn in ("SUM", "AVG"):
            raise NoCandidates(
                f"{what}: the property is not a number", Refusal.REJECTED, "§4.2"
            )
        raise UnsupportedOperation(f"{what}: only numbers are measured here")
    admitted = space.agg_fns(type_, prop) or frozenset()
    if fn in admitted and not space.factless(type_):
        return
    rule, why = _rule(space, type_, prop)
    if (space.measures.get((type_, prop)), fn) in _NOT_OFFERED:
        raise UnsupportedOperation(
            f"{what} is not offered: {why}, so it needs a condition or a warning "
            f"that this build does not add ({rule})"
        )
    raise NoCandidates(f"{what} breaks a rule: {why} ({rule})", Refusal.REJECTED, rule)
