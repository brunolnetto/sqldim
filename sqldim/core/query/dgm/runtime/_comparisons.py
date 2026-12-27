"""The comparison that the user's words state for a value (§11.3, D69).

"More than 1000" states ``>``.  Code reads it from the words next to the value,
and from the words that the entity agent quoted if there are none it knows.  An
operator that those words do not state is refused: it would change the question.

The phrases are English.  Words that are not on the list are trusted if the
agent quotes them, as those of a function are, and are disclosed as unused.
"""

from __future__ import annotations

import re
from collections.abc import Iterator

from sqldim.core.query.dgm.model import PropType
from sqldim.core.query.dgm.runtime._values import around, occurs

__all__ = ["comparison_problem", "stated_operators"]

Operators = frozenset[str]

_PHRASES = {
    ">": """> | more than | greater than | higher than | larger than | bigger than
        | longer than | later than | over | above | after | exceeding | beyond""",
    ">=": """>= | ≥ | at least | no less than | not less than | no fewer than
        | not under | not below | not before | since | starting | starting from
        | minimum | from | between""",
    "<": """< | less than | fewer than | lower than | smaller than | shorter than
        | earlier than | under | below | before | prior to""",
    "<=": """<= | ≤ | at most | no more than | not more than | not over | not above
        | not after | no later than | up to | until | till | to | through | maximum
        | by""",
    "=": "= | equal to | equals | exactly | from | by",
    "!=": """!= | ≠ | not | not equal to | except | except for | excluding
        | other than | without""",
}
_AFTER = {
    ">=": """or more | or above | or over | or later | or higher | or greater
        | or longer | and above | and later | and up | onwards | onward""",
    "<=": """or less | or fewer | or below | or under | or earlier | or lower
        | or shorter | and below | and earlier""",
}


def _table(phrases: dict[str, str]) -> dict[str, Operators]:
    table: dict[str, Operators] = {}
    for op, listed in phrases.items():
        for phrase in listed.split("|"):
            key = " ".join(phrase.split())
            table[key] = table.get(key, frozenset()) | {op}
    return table


BEFORE, AFTER = _table(_PHRASES), _table(_AFTER)
_LONGEST = max(len(p.split()) for p in BEFORE)
_FILLER = frozenset("the a an in on at of".split())
_TOKEN = re.compile(r"[<>=!≤≥≠]+|[^\W_]+(?:['’-][^\W_]+)*")
_SECOND_END = re.compile(r"\bbetween\s+(?:\S+\s+){1,4}?and\s*$")
_ORDERED = ("Integer", "Real", "Date", "Timestamp")


def _ending(tokens: list[str]) -> Operators | None:
    """What the longest phrase at the end of *tokens* states."""
    for n in range(min(_LONGEST, len(tokens)), 0, -1):
        if found := BEFORE.get(" ".join(tokens[-n:])):
            return found
    return None


def _before(text: str) -> Operators | None:
    """What the words just before a value state; articles do not count."""
    if _SECOND_END.search(text):
        return frozenset({"<="})
    tokens = _TOKEN.findall(text)
    while tokens:
        if found := _ending(tokens):
            return found
        if tokens.pop() not in _FILLER:
            return None
    return None


def _after(text: str) -> Operators | None:
    """What the words just after a value state, with room for one unit."""
    tokens = _TOKEN.findall(text)[:4]
    for start in (0, 1):
        for n in (2, 1):
            found = AFTER.get(" ".join(tokens[start : start + n]))
            if found and tokens[start + n : start + n + 1] != ["than"]:
                return found
    return None


def _beside(words: str, utterance: str) -> Iterator[Operators | None]:
    """What stands beside each place of *utterance* that holds the value."""
    for before, after in around(words, utterance):
        ends = [ops for ops in (_before(before), _after(after)) if ops is not None]
        yield frozenset.intersection(*ends) if ends else None


def stated_operators(phrase: str) -> Operators | None:
    """The operators that *phrase* can state; ``None`` if it has no known words."""
    tokens, found = _TOKEN.findall(phrase.casefold()), []
    while tokens:
        n = min(_LONGEST, len(tokens))
        while n and " ".join(tokens[:n]) not in BEFORE:
            n -= 1
        if n:
            found.append(BEFORE[" ".join(tokens[:n])])
        tokens = tokens[n or 1 :]
    return frozenset.intersection(*found) if found else None


def _allows(declared: PropType, op: str, stated: Operators) -> bool:
    """Whether words that state *stated* allow *op*: "from Lyon" is no limit."""
    named = op == "=" and declared.name not in _ORDERED
    return op in stated or (named and stated != {"!="})


def _beside_allow(
    declared: PropType, op: str, words: str, utterance: str
) -> bool | None:
    """Whether the words beside the value allow *op*; ``None`` if they are unknown."""
    beside = list(_beside(words, utterance))
    known = [ops for ops in beside if ops is not None]
    if any(_allows(declared, op, ops) for ops in known):
        return True
    return False if known and len(known) == len(beside) else None


def comparison_problem(
    declared: PropType, op: str, words: str, quoted: str, utterance: str
) -> str | None:
    """Why the user's words do not state *op* for the value *words*, if so.

    *quoted* are the words that the agent took for the comparison.  The reason
    does not name the operator that they state: the agent would take it.
    """
    if quoted and not occurs(quoted, utterance):
        return f"comparison: {quoted!r} does not occur in the utterance"
    allowed = _beside_allow(declared, op, words, utterance)
    if allowed is False:
        return f"the words beside {words!r} do not state {op}"
    if allowed or (op == "=" and not quoted):
        return None
    if not quoted:
        return f"comparison: quote the words that state {op} for {words!r}"
    stated = stated_operators(quoted)
    if stated is None or _allows(declared, op, stated):
        return None
    return f"{quoted!r} does not state {op}"
