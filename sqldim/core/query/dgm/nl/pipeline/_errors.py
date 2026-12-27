"""Typed failures of the §11.10 NL pipeline.

Two kinds, by what a retry of the same step could change:

* **Recorded** — the step cannot succeed for this question (an agent whose
  output stayed invalid, no candidates, a missing grant, a query the backend
  refused).  The node writes a :class:`TurnError` and the turn ends in
  ``explanation_rendering``.
* **Raised** — the step was not carried out (:class:`AgentTimeout`,
  :class:`AgentUnavailable`) or the program is wrong.  The exception leaves
  the graph; the checkpoint stays before the failed step.
"""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict
from pydantic_ai.exceptions import UnexpectedModelBehavior, UsageLimitExceeded

from sqldim.core.query.dgm.planner._gate import AsyncNotConfigured
from sqldim.core.query.dgm.planner._ir import PlanIRError
from sqldim.core.query.dgm.runtime._errors import Refusal, RuntimeAPIError
from sqldim.exceptions import SqldimError

__all__ = [
    "AgentTimeout",
    "AgentUnavailable",
    "ExecutionFailed",
    "RECORDED",
    "TurnError",
    "turn_error",
]


class AgentTimeout(SqldimError, TimeoutError):
    """An agent call exceeded its timeout; the step failed (§11.10)."""

    code = "AGENT_TIMEOUT"


class AgentUnavailable(SqldimError):
    """The model behind an agent could not be reached or refused the request."""

    code = "AGENT_UNAVAILABLE"


class ExecutionFailed(RuntimeAPIError):
    """The backend refused or aborted the statement; there is no result."""

    code = "EXECUTION"


class TurnError(BaseModel):
    """The typed failure that ended a turn, as held in the state.

    ``cause`` and ``rule`` say why a question was refused; both are ``None``
    for a failure of another kind.  ``missing`` are the parts it has to state.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    code: str
    node: str
    message: str
    cause: Refusal | None = None
    rule: str | None = None
    missing: list[str] = []


#: Exceptions a node records in the state instead of raising.
RECORDED: tuple[type[Exception], ...] = (
    RuntimeAPIError,
    PlanIRError,
    AsyncNotConfigured,
    UnexpectedModelBehavior,
    UsageLimitExceeded,
)

_CODES: tuple[tuple[type[Exception], str], ...] = (
    (PlanIRError, "UNSUPPORTED"),
    (AsyncNotConfigured, "NOT_CONFIGURED"),
    (UnexpectedModelBehavior, "AGENT_OUTPUT"),
    (UsageLimitExceeded, "AGENT_OUTPUT"),
)


def turn_error(exc: Exception, node: str) -> TurnError:
    """The :class:`TurnError` of a :data:`RECORDED` exception."""
    code = exc.code if isinstance(exc, RuntimeAPIError) else ""
    for kind, name in _CODES:
        if not code and isinstance(exc, kind):
            code = name
    cause = getattr(exc, "cause", None)
    if code == "UNSUPPORTED":
        cause = Refusal.UNSUPPORTED
    rule = getattr(exc, "rule", None)
    return TurnError(
        code=code,
        node=node,
        message=str(exc),
        cause=cause,
        rule=rule,
        missing=list(getattr(exc, "missing", ())),
    )
