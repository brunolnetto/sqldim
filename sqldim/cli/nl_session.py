"""The conversation behind ``sqldim nl ask`` without ``--demo`` (§11.5, §11.10).

The options are printed, the user picks one, and only then a query runs.  End
of input is not a pick: nothing runs.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import Any

from sqldim.application.nl_host import NLSession, open_session
from sqldim.core.query.dgm.nl.pipeline import NLInterfaceState, TurnOutcome
from sqldim.exceptions import SqldimError

__all__ = ["MAX_ROWS_SHOWN", "converse", "run_nl_question"]

MAX_ROWS_SHOWN = 50
PREFIX = "[sqldim ask]"
_PROMPT = "Pick a number, type 'more' or 'quit', or rephrase the question: "
_LEAVE = ("quit", "q", "exit")

Read = Callable[[str], str]


def _show_options(shown: dict[str, Any]) -> None:
    if shown["error"]:
        print(f"{PREFIX} {shown['error']}")
    print(f"{PREFIX} Which of these do you mean?")
    for i, option in enumerate(shown["options"], 1):
        print(f"  {i}. {option['description']}")
        if option["warning"]:
            print(f"     Warning: {option['warning']}")
    total = shown["total"]
    if total is not None and total > len(shown["options"]):
        at_least = "" if shown["complete"] else "at least "
        print(f"{PREFIX} The question has {at_least}{total} readings.")
    if shown["unused_words"]:
        words = ", ".join(repr(w) for w in shown["unused_words"])
        print(f"{PREFIX} These words changed nothing in the options: {words}.")


def _selection(shown: dict[str, Any], read: Read) -> dict[str, Any] | None:
    """The user's answer as a §11.5 selection; ``None`` when they leave."""
    options = shown["options"]
    while True:
        try:
            text = read(_PROMPT).strip()
        except EOFError:
            return None
        if text.lower() in _LEAVE:
            return None
        if text.lower() == "more":
            return {"action": "more"}
        if not text.isdigit():
            if text:
                return {"action": "refine", "text": text}
            continue
        if 1 <= int(text) <= len(options):
            return {
                "action": "select",
                "option_set_version": shown["option_set_version"],
                "candidate_id": options[int(text) - 1]["candidate_id"],
            }
        print(f"{PREFIX} There is no option {text}.")


def _line(read: Read, prompt: str) -> str | None:
    """What the user types, asked until there is something; ``None`` to leave."""
    while True:
        try:
            text = read(prompt).strip()
        except EOFError:
            return None
        if text:
            return None if text.lower() in _LEAVE else text


def _meaning(shown: dict[str, Any], read: Read) -> dict[str, Any] | None:
    """What the unknown term means or which dates the period has, or another
    question; ``None`` to leave."""
    if shown["error"]:
        print(f"{PREFIX} {shown['error']}")
    if shown["type"] == "missing":
        print(f"{PREFIX} {shown['prompt']}")
    else:
        print(f"{PREFIX} {shown['term']!r} is not in the data. What does it mean here?")
    text = _line(read, "Explain it, or type 'new' for another question or 'quit': ")
    action = "explain"
    if text is not None and text.lower() == "new":
        action, text = "refine", _line(read, "Question: ")
    return None if text is None else {"action": action, "text": text}


def _show_result(s: NLInterfaceState) -> None:
    result = s.final_result
    if result is None:
        return
    assert s.selected is not None
    print(f"{PREFIX} {s.selected.description}")
    if result.warning:
        print(f"{PREFIX} Warning: {result.warning}")
    print("  " + " | ".join(result.columns))
    for row in result.rows[:MAX_ROWS_SHOWN]:
        print("  " + " | ".join("" if v is None else str(v) for v in row))
    hidden = len(result.rows) - MAX_ROWS_SHOWN
    if hidden > 0:
        print(f"  ... {hidden} more rows not shown")
    print(f"{PREFIX} {len(result.rows)} row(s).")


def _finish(s: NLInterfaceState) -> int:
    """Print how the turn ended; 0 only when the query ran."""
    _show_result(s)
    if s.explanation:
        print(s.explanation)
    if s.error is not None:
        print(f"{PREFIX} {s.error.code} in {s.error.node}: {s.error.message}")
    done = s.outcome in (TurnOutcome.ANSWERED, TurnOutcome.EMPTY)
    if not done:
        print(f"{PREFIX} Outcome: {s.outcome.value}. No result was produced.")
    return 0 if done else 1


async def converse(session: NLSession, question: str, read: Read) -> int:
    """One question, from the options to the result."""
    shown = await session.ask(question)
    while not isinstance(shown, NLInterfaceState):
        if shown["question"] != question:
            question = shown["question"]
            print(f"{PREFIX} Question: {question}")
        # Blocking is fine here: the conversation waits for this answer only.
        if shown["type"] in ("term", "missing"):
            answer = _meaning(shown, read)
        else:
            _show_options(shown)
            answer = _selection(shown, read)
        if answer is None:
            print(f"{PREFIX} No option was picked; nothing was run.")
            return 1
        shown = await session.answer(**answer)
    return _finish(shown)


def run_nl_question(
    question: str, source: Any, *, dataset: str, model: Any, read: Read | None = None
) -> int:
    """Answer *question* over *source* for the local user.

    Returns ``0`` when the query ran, ``1`` when the turn ended without a
    result, and ``2`` when the pipeline cannot be set up.
    """
    from sqldim.application.ask import make_default_budget
    from sqldim.application.supervisor_host import local_auth_context
    from sqldim.core.query.dgm.model import ModelNotDeclared
    from sqldim.core.query.dgm.runtime import NotConfigured

    try:
        with open_session(
            source,
            dataset=dataset,
            auth=local_auth_context([dataset]),
            model=model,
            budget=make_default_budget(),
        ) as session:
            return asyncio.run(converse(session, question, read or input))
    except (NotConfigured, ModelNotDeclared) as exc:
        code = getattr(exc, "code", "UNSUPPORTED")
        print(f"{PREFIX} {code}: {exc}")
        return 2
    except SqldimError as exc:
        print(f"{PREFIX} {getattr(exc, 'code', 'FAILED')}: {exc}")
        return 1
    except KeyboardInterrupt:
        print(f"\n{PREFIX} Interrupted.")
        return 1
