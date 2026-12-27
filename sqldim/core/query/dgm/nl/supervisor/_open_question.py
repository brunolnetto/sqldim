"""A question that was asked back, and the user's answer to it (§12.4, D70).

``dgm_query`` leaves an :class:`~._types.OpenQuestion` when it needs the user to
say which reading is meant, or what one term means.  With the next message a
language model says only whether it answers, and which reading it picks.  Code
continues the same question, with the user's own words:

* a term is replaced by the message, and the question is read again;
* a reading is found again by its id, in the interpretation that was kept.

The pick is refused if the message says what that reading does not:

* a relation of other readings, by a word that the model declares for it (D68);
* another function, such as "the maximum" for a total;
* a number, such as a year, which no reading can take up.
"""

from __future__ import annotations

from typing import Any

from sqldim.core.query.dgm.nl.pipeline import NLInterfaceState
from sqldim.core.query.dgm.nl.pipeline._nodes import missing_period
from sqldim.core.query.dgm.nl.pipeline._words import (
    explained,
    lacks_function,
    other_numbers,
    picks_another,
)
from sqldim.core.query.dgm.nl.supervisor._tool_call import CallFailed
from sqldim.core.query.dgm.runtime import GroundedEntityRegistry
from sqldim.core.query.dgm.nl.supervisor._types import (
    OpenQuestion,
    ToolContext,
    ToolError,
    ToolErrorKind,
)

__all__ = ["about_a_term", "about_readings", "answered_question", "open_of", "pick"]


def about_readings(
    dataset: str, asked: CallFailed, read: dict[str, Any]
) -> OpenQuestion:
    """The question that *asked* gives back, with how it was *read*."""
    error = ToolError(kind=asked.kind, message=asked.message, context=asked.context)
    return OpenQuestion(
        dataset=dataset, utterance=read["utterance"], error=error, read=read
    )


def about_a_term(
    dataset: str, end: NLInterfaceState, error: CallFailed
) -> OpenQuestion | None:
    """The question that lacks the meaning of one term, or the dates of a period.

    ``None`` if it ended for another reason, or lacks more than one: nobody can
    say which of them a message explains.
    """
    if error.context.get("cause") not in ("UNINTERPRETABLE", "UNDERSPECIFIED"):
        return None
    terms = end.entity_result.unresolved if end.entity_result else []
    period = missing_period(end)
    if period is None and len(terms) != 1:
        return None
    why = ToolError(kind=error.kind, message=error.message, context=error.context)
    return OpenQuestion(
        dataset=dataset, utterance=end.utterance, error=why, term=period or terms[0]
    )


def open_of(ctx: ToolContext, dataset: str) -> OpenQuestion:
    """The open question of the conversation, if it is about *dataset*."""
    asked = ctx.open_question
    if asked is None or not ctx.user_text:
        raise CallFailed(
            ToolErrorKind.INVALID_ARGUMENTS,
            "continues: no question was asked back in the last turn",
        )
    if asked.dataset != dataset:
        raise CallFailed(
            ToolErrorKind.INVALID_ARGUMENTS,
            f"continues: the question asked back is about {asked.dataset!r}",
        )
    return asked


def answered_question(asked: OpenQuestion, message: str) -> str:
    """The question with the user's *message* where the term stood."""
    assert asked.term is not None
    return explained(asked.utterance, asked.term, message.strip().rstrip(".!"))


def _against(
    message: str, number: int, described: list[str], words: GroundedEntityRegistry
) -> str | None:
    """What *message* says that reading *number* does not."""
    picked = described[number - 1]
    if picks_another(message, picked, described, words.verb_terms):
        return f"the relation in the answer is not that of {number}"
    if lacks_function(message, picked, words.agg_terms):
        return f"the function in the answer is not that of {number}"
    if more := other_numbers(message, number):
        return f"the answer adds {', '.join(more)}; ask that as a whole question"
    return None


def pick(
    asked: OpenQuestion,
    number: int | None,
    message: str,
    words: GroundedEntityRegistry,
) -> str:
    """The id of reading *number*, or the question back if *message* does not
    pick it or says more.  *words* are those that the model declares."""
    shown = asked.readings
    if number is None or number > len(shown):
        raise _again(asked, "the answer does not say which of them is meant")
    described = [str(r["description"]) for r in shown]
    if why := _against(message, number, described, words):
        raise _again(asked, why)
    return str(shown[number - 1]["candidate_id"])


def _again(asked: OpenQuestion, why: str) -> CallFailed:
    """What was asked, once more.  The call has failed and is not planned again:
    only the user can say what they mean."""
    e = asked.error
    return CallFailed(e.kind, f"{e.message}; {why}", **e.context)
