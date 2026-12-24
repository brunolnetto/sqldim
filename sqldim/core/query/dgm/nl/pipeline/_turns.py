"""Threads and recovery: which turn a checkpoint holds and how it goes on.

A checkpoint is written after every step, so a failure leaves the thread just
before the step that did not finish.  :func:`resume_turn` runs that step again
with a new :class:`DGMRuntime`; every step may be repeated, because the only
one with an effect, ``enqueue_async``, sends the same ``submission_id``.
"""

from __future__ import annotations

from typing import Any

from sqldim.core.query.dgm.nl.pipeline._runtime import DGMRuntime
from sqldim.core.query.dgm.nl.pipeline._schemas import NLInterfaceState
from sqldim.core.query.dgm.nl.pipeline._topology import ENTRY
from sqldim.core.query.dgm.nl.supervisor._auth import owns_thread, thread_key
from sqldim.core.query.dgm.runtime import (
    InvalidRuntimeArgument,
    Unauthorized,
    UnknownIdentifier,
)

__all__ = ["resume_turn", "thread_config", "turn_result", "turn_state"]

_SCOPE = "dgm.nl"


def thread_config(runtime: DGMRuntime, thread_id: str) -> dict[str, Any]:
    """The LangGraph config of *thread_id* in the tenant *runtime* acts for."""
    key = thread_key(_SCOPE, runtime.executor.tenant_id, thread_id)
    return {"configurable": {"thread_id": key}}


def check_thread(runtime: DGMRuntime, key: object) -> str:
    """The thread key of a running step, refused if it is another tenant's."""
    owned = owns_thread(key, _SCOPE, runtime.executor.tenant_id)
    if owned is None:
        raise InvalidRuntimeArgument("build the config of a turn with thread_config()")
    if not owned:
        raise Unauthorized()
    return str(key)


def turn_result(out: dict[str, Any]) -> dict[str, Any] | NLInterfaceState:
    """What ``ainvoke`` returned: the options now shown, or the final state."""
    if "__interrupt__" in out:
        shown: dict[str, Any] = out["__interrupt__"][0].value
        return shown
    return NLInterfaceState.model_validate(out)


def _unfinished(snapshot: Any) -> list[str]:
    """The steps still to run.

    Read from ``tasks``: ``next`` leaves out a step that failed after it had
    received the user's answer.
    """
    return [t.name for t in snapshot.tasks]


def turn_state(snapshot: Any) -> NLInterfaceState:
    """The state of the current turn in a LangGraph ``StateSnapshot``.

    Until ``entity_resolution`` finishes, a checkpoint pairs a new question
    with the previous turn's answer.  Here the new turn has no answer yet.
    """
    state = NLInterfaceState.model_validate(snapshot.values)
    if ENTRY in _unfinished(snapshot) and state.holds_a_turn:
        version = state.utterance_version + 1
        return NLInterfaceState(
            utterance=state.utterance,
            utterance_version=version,
            use_defaults=state.use_defaults,
        )
    return state


async def resume_turn(
    app: Any, runtime: DGMRuntime, thread_id: str
) -> dict[str, Any] | NLInterfaceState:
    """Continue a thread after a failure, from its last checkpoint.

    Returns the options if the thread is waiting for an answer, and the state
    if its turn is over.  A finished turn runs nothing.
    """
    config = thread_config(runtime, thread_id)
    snapshot = await app.aget_state(config)
    if not snapshot.values:
        raise UnknownIdentifier(f"no turn is recorded for thread {thread_id!r}")
    if not _unfinished(snapshot):
        return turn_state(snapshot)
    return turn_result(await app.ainvoke(None, config, context=runtime))
