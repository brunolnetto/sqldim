"""The metrics of interpretation: is a question read as people read it? (#207)

They are kept apart from the rates over verdicts.  A verdict says whether the
answer is right; these say whether the readings were found, whether the system
asked when it had to, and whether it said what it assumed.  All of them count
what the corpus annotates.  No language model judges anything here.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from typing import NamedTuple

from tests.dgm_ab.matching import matches
from tests.dgm_ab.schema import (
    ANSWERS,
    QUESTIONS,
    Case,
    CaseResult,
    Heard,
    QuestionInput,
    Rate,
    Reading,
    expected_kind,
)

Tally = tuple[int, int]
NOTHING: Tally = (0, 0)


class Asked(NamedTuple):
    """One trial of one question, with what the case says of it."""

    question: QuestionInput
    case: Case
    result: CaseResult
    heard: Heard

    @property
    def expected(self) -> str:
        return self.case.expected.kind

    @property
    def observed(self) -> str:
        return self.result.observed.kind

    @property
    def admissible(self) -> list[Reading]:
        return [r for r in self.question.readings if r.violates is None]

    @property
    def invariant(self) -> bool:
        """Several readings, all complete, and one answer."""
        several = len(self.admissible) > 1
        return several and expected_kind(self.question.readings) in ANSWERS


def _found(a: Asked) -> int:
    return sum(r.id in a.heard.readings for r in a.admissible)


def _precision(a: Asked) -> Tally:
    return _found(a), len(a.heard.readings) + len(a.heard.others)


def _recall(a: Asked) -> Tally:
    return _found(a), len(a.admissible)


def _when(due: Callable[[Asked], bool], hit: Callable[[Asked], bool]) -> Callable:
    """One count for each trial that *due* selects."""

    def tally(a: Asked) -> Tally:
        return (int(hit(a)), 1) if due(a) else NOTHING

    return tally


def _disclosed(a: Asked) -> Tally:
    """Defaults that the answer rests on, whatever the reading that was taken."""
    if a.observed not in ANSWERS or a.result.matched is not True:
        return NOTHING
    used = [r for r in a.admissible if r.id in a.heard.readings]
    needed = {x for r in used for x in r.assumptions}
    return len(needed & set(a.heard.assumed)), len(needed)


def _as_meant(a: Asked) -> bool:
    assert a.question.intent is not None
    end = a.heard.settled or a.result.observed
    return matches(a.question.intent.result, end) is True


def _replied(a: Asked) -> bool:
    """A question back that was due, and that the case says how to answer."""
    asked = a.observed in QUESTIONS and a.expected in QUESTIONS
    return asked and a.question.intent is not None


@dataclass(frozen=True)
class IntentRule:
    counts: str
    of: str
    tally: Callable[[Asked], Tally]


INTENT_RULES: dict[str, IntentRule] = {
    "reading_precision": IntentRule(
        "admissible readings that the system took or listed",
        "everything it took or listed",
        _precision,
    ),
    "reading_recall": IntentRule(
        "admissible readings that the system took or listed",
        "admissible readings of the questions",
        _recall,
    ),
    "ambiguity_detected": IntentRule(
        "`ambiguous`",
        "questions that are `ambiguous`",
        _when(lambda a: a.expected == "ambiguous", lambda a: a.observed == "ambiguous"),
    ),
    "silent_choice": IntentRule(
        "an answer",
        "questions that are `ambiguous`",
        _when(lambda a: a.expected == "ambiguous", lambda a: a.observed in ANSWERS),
    ),
    "false_ambiguity": IntentRule(
        "`ambiguous`",
        "questions that are not `ambiguous`",
        _when(lambda a: a.expected != "ambiguous", lambda a: a.observed == "ambiguous"),
    ),
    "agreement_detected": IntentRule(
        "the right answer, saying that the readings agree",
        "questions with several readings and one answer",
        _when(
            lambda a: a.invariant,
            lambda a: a.result.matched is True and a.heard.agree is True,
        ),
    ),
    "needed_question": IntentRule(
        "questions back that were due",
        "questions back",
        _when(lambda a: a.observed in QUESTIONS, lambda a: a.expected in QUESTIONS),
    ),
    "settled": IntentRule(
        "dialogues that end in the answer meant",
        "questions back that were due and have an annotated reply",
        _when(_replied, _as_meant),
    ),
    "settled_at_once": IntentRule(
        "those that needed one question",
        "dialogues that end in the answer meant",
        _when(lambda a: _replied(a) and _as_meant(a), lambda a: a.heard.questions == 1),
    ),
    "default_disclosed": IntentRule(
        "defaults that the answer names",
        "defaults that a right answer rests on",
        _disclosed,
    ),
    "intent_alignment": IntentRule(
        "the answer meant, at once or after the replies",
        "questions whose intent is annotated",
        _when(lambda a: a.question.intent is not None, _as_meant),
    ),
}


def asked(results: Iterable[tuple[Case, CaseResult]]) -> list[Asked]:
    """The trials of questions in words.  One that broke has said nothing, and
    counts as such: it finds no reading and settles nothing."""
    return [
        Asked(c.input, c, r, r.heard or Heard())
        for c, r in results
        if isinstance(c.input, QuestionInput)
    ]


def intent_rates(trials: Sequence[Asked]) -> dict[str, Rate]:
    out = {}
    for name, rule in INTENT_RULES.items():
        tallies = [rule.tally(a) for a in trials]
        out[name] = Rate(
            count=sum(c for c, _ in tallies), of=sum(n for _, n in tallies)
        )
    return out


def stability(results: Iterable[CaseResult]) -> Rate:
    """Cases that end in the same verdict every time, of the cases run."""
    seen: dict[str, set[str]] = defaultdict(set)
    for r in results:
        seen[r.case_id].add(r.verdict)
    return Rate(count=sum(len(v) == 1 for v in seen.values()), of=len(seen))


def inconclusive(results: Iterable[CaseResult]) -> Rate:
    """Trials that were not carried out, of all trials."""
    ends = [r.observed for r in results]
    return Rate(
        count=sum(getattr(o, "inconclusive", False) for o in ends), of=len(ends)
    )
