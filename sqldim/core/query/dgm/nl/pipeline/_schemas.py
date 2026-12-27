"""Schemas and state of the §11.10 NL pipeline.

Every value that crosses a node boundary is one of these models.  They hold
only serialisable data; live objects are in
:class:`~sqldim.core.query.dgm.nl.pipeline._runtime.DGMRuntime`, which is
never checkpointed.

``utterance_version`` ties an agent's result to the text it was derived from.
It is stamped by the node, not by the model: the field is absent from the
JSON schema the model sees, and an unstamped result carries
:data:`UNSTAMPED`, which candidate generation refuses.
"""

from __future__ import annotations

from enum import Enum
from typing import Annotated, Any, Literal, NewType

from pydantic import BaseModel, ConfigDict, Field, model_validator
from pydantic.json_schema import SkipJsonSchema

from sqldim.core.query.dgm.nl._types import CompositionOp
from sqldim.core.query.dgm.nl.pipeline._errors import TurnError
from sqldim.core.query.dgm.planner._gate import (
    AsyncDecision,
    BudgetDecision,
    BudgetDecisionKind,
    PaginateDecision,
    RejectDecision,
    RewriteDecision,
    SampleDecision,
)
from sqldim.core.query.dgm.runtime import QuestionCandidate

__all__ = [
    "UNSTAMPED",
    "BudgetDecisionModel",
    "CandidateId",
    "CandidateRankingResult",
    "CompositionalDetectionResult",
    "EntityResolutionResult",
    "ExplanationRenderResult",
    "FunctionMention",
    "RelationMention",
    "JobTicketModel",
    "NLInterfaceState",
    "OptionSet",
    "PlanRefModel",
    "PropRefModel",
    "QueryCandidate",
    "ResultPayload",
    "Selection",
    "TemporalClassificationResult",
    "TemporalModeEnum",
    "TemporalPropertyEnum",
    "TurnOutcome",
    "ValueMention",
    "WindowType",
]

UNSTAMPED = -1

CandidateId = NewType("CandidateId", str)
Confidence = Annotated[float, Field(ge=0.0, le=1.0)]
Stamp = SkipJsonSchema[int]
WindowType = Literal[
    "ROLLING", "TRAILING", "PERIOD", "YTD", "QTD", "MTD", "LATEST", "EARLIEST"
]


class TemporalModeEnum(str, Enum):
    EVENTUALLY = "EVENTUALLY"
    GLOBALLY = "GLOBALLY"
    NEXT = "NEXT"
    UNTIL = "UNTIL"
    SINCE = "SINCE"
    ONCE = "ONCE"
    PREVIOUSLY = "PREVIOUSLY"


class TemporalPropertyEnum(str, Enum):
    SAFETY = "SAFETY"
    LIVENESS = "LIVENESS"
    RESPONSE = "RESPONSE"
    PERSISTENCE = "PERSISTENCE"
    RECURRENCE = "RECURRENCE"


class _Contract(BaseModel):
    """Unknown fields are errors, never dropped."""

    model_config = ConfigDict(extra="forbid")


# ---------------------------------------------------------------------------
# Agent outputs (§11.2)
# ---------------------------------------------------------------------------


class PropRefModel(_Contract):
    alias: str
    prop: str

    def __str__(self) -> str:
        return f"{self.alias}.{self.prop}"


class ValueMention(_Contract):
    """A value the user stated: ``ref op value`` (§11.3, ADR 0015).

    ``words`` are the user's own words for the value; code reads the value
    from them (:func:`~sqldim.core.query.dgm.runtime.read_value`), and checks
    ``op`` against the words beside them or in ``comparison`` (D69).
    """

    ref: PropRefModel
    op: Literal["=", "!=", "<", "<=", ">", ">="]
    words: str = Field(
        min_length=1,
        pattern=r"\S",
        description="the user's exact words for the value alone, such as 'Lyon'",
    )
    comparison: str = Field(
        default="",
        description="the user's exact words that state op for the value, such as "
        "'more than'; empty if there are none, as in 'customers in Lyon'",
    )
    value: bool | int | float | str


class FunctionMention(_Contract):
    """A function the user stated (§11.3): ``fn`` over ``alias.prop``, or the
    number of records of ``alias``, which has no ``prop``.

    ``words`` are the user's own words for the function.
    """

    fn: Literal["SUM", "AVG", "MIN", "MAX", "COUNT"]
    alias: str
    prop: str | None = None
    words: str = Field(
        min_length=1,
        pattern=r"\S",
        description="the user's exact words for the function alone, such as 'average'",
    )

    @model_validator(mode="after")
    def _counts_records(self) -> FunctionMention:
        if (self.fn == "COUNT") != (self.prop is None):
            raise ValueError(
                "COUNT counts records and takes no prop; the rest need one"
            )
        return self


class RelationMention(_Contract):
    """How the user says that two kinds of records are connected (§11.6, D65).

    ``words`` are the user's own, such as "handled", and ``labels`` every
    declared relation that they could mean.
    """

    labels: list[str] = Field(
        min_length=1,
        description="every declared relation that the words could mean, each by its "
        "label alone, without its two ends",
    )
    words: str = Field(
        min_length=1,
        pattern=r"\S",
        description="the user's exact words for the relation, such as 'handled'",
    )


class EntityResolutionResult(_Contract):
    """Agent 1.  ``unresolved`` terms are asked back, never guessed."""

    utterance_version: Stamp = UNSTAMPED
    resolved: list[PropRefModel] = Field(
        description="the properties that are measured or grouped by"
    )
    values: list[ValueMention] = Field(description="the filters that the user states")
    unresolved: list[str] = Field(
        description="the user's words that stand for nothing the tools return"
    )
    node_aliases: dict[str, str] = Field(
        description="from the user's words for a kind of record to its alias: the "
        "words are the key, such as {'customers': 'c'}"
    )
    prop_terms: dict[str, str] = Field(
        default={},
        description="from the user's words for a property to its alias.prop: the "
        "words are the key, such as {'turnover': 's.revenue'}",
    )
    functions: list[FunctionMention] = Field(
        default=[], description="the functions that the user states"
    )
    relations: list[RelationMention] = Field(
        default=[],
        description="the words that say how two kinds of records are connected",
    )


class TemporalClassificationResult(_Contract):
    """Agent 2.  At most one of mode, property and window is set.

    ``words`` are the user's own words for it.
    """

    utterance_version: Stamp = UNSTAMPED
    mode: TemporalModeEnum | None = None
    property_: TemporalPropertyEnum | None = None
    window_type: WindowType | None = None
    words: str = ""
    confidence: Confidence

    @model_validator(mode="after")
    def _one_class(self) -> TemporalClassificationResult:
        named = [v for v in (self.mode, self.property_, self.window_type) if v]
        if len(named) > 1:
            raise ValueError("set at most one of mode, property_ and window_type")
        return self


class CompositionalDetectionResult(_Contract):
    """Agent 3.  ``JOIN`` names its shared key.

    ``words`` are the user's own words that join the questions, such as "and also".
    """

    utterance_version: Stamp = UNSTAMPED
    operation: CompositionOp | None = None
    words: str = Field(
        default="",
        description="the user's exact words that join two questions, such as 'and "
        "also'; empty if there is one question",
    )
    join_key: PropRefModel | None = None
    confidence: Confidence

    @model_validator(mode="after")
    def _join_key(self) -> CompositionalDetectionResult:
        if (self.operation is CompositionOp.JOIN) != (self.join_key is not None):
            raise ValueError("join_key is given exactly when operation is JOIN")
        return self


class CandidateRankingResult(_Contract):
    """Agent 4.  ``order`` is a permutation of the ids it was given."""

    order: list[CandidateId]
    confidence: list[Confidence]

    @model_validator(mode="after")
    def _lengths(self) -> CandidateRankingResult:
        if len(self.order) != len(self.confidence):
            raise ValueError("give one confidence per candidate id")
        return self


class ExplanationRenderResult(_Contract):
    """Agent 5."""

    explanation: str = Field(min_length=1, pattern=r"\S")
    follow_up_suggestions: list[str]


# ---------------------------------------------------------------------------
# Options and selection (§11.5)
# ---------------------------------------------------------------------------


class QueryCandidate(_Contract):
    """A question proposed by the recommender; it has no DAG id yet.

    ``kind``, ``substitution`` and ``warning`` describe a ``CLARIFY`` option:
    a substitution is always shown with its warning (§11.9).  ``point`` is the
    question's skeleton and parameters (§8.15), when the recommender knows them.
    ``assumed`` names what a default filled in (D58), and ``unsaid`` what the
    route needs that the words of the question do not state (D65).
    """

    candidate_id: CandidateId
    spec: dict[str, Any]
    description: str = Field(min_length=1)
    band_coverage: list[str]
    cost_estimate: float = Field(ge=0)
    kind: Literal["QUESTION", "REFINEMENT", "SUBSTITUTION"] = "QUESTION"
    substitution: str | None = None
    warning: str | None = None
    point: dict[str, Any] | None = None
    assumed: list[str] = []
    unsaid: list[str] = []

    @classmethod
    def of(cls, c: QuestionCandidate) -> QueryCandidate:
        return cls.model_validate(c.to_dict())


class OptionSet(_Contract):
    """The one collection shown to the user and read back.

    ``items`` is one page of ``total`` questions, when the recommender counts
    them.  ``complete`` is false when it stopped looking at a limit.
    ``ranking_discarded`` says that the ranking agent's order was not usable,
    so the order is the recommender's.
    """

    version: int = Field(ge=1)
    kind: Literal["candidates", "clarifications"]
    items: list[QueryCandidate] = Field(min_length=1)
    schema_version: str = Field(min_length=1)  # the schema the items are drawn from
    total: int | None = Field(default=None, ge=1)
    complete: bool = True
    ranking_discarded: bool = False

    @model_validator(mode="after")
    def _distinct(self) -> OptionSet:
        ids = [c.candidate_id for c in self.items]
        if len(set(ids)) != len(ids):
            raise ValueError("candidate ids in one option set are distinct")
        return self

    def get(self, candidate_id: str | None) -> QueryCandidate | None:
        return next((c for c in self.items if c.candidate_id == candidate_id), None)


class Selection(_Contract):
    """What the user sends back: ``select``, ``refine`` or ``more`` when options
    are shown, ``explain`` or ``refine`` when the meaning of a term is asked."""

    action: Literal["select", "refine", "more", "explain"]
    option_set_version: int | None = None
    candidate_id: CandidateId | None = None
    text: str | None = None

    @model_validator(mode="after")
    def _complete(self) -> Selection:
        if self.action == "select" and (
            self.option_set_version is None or self.candidate_id is None
        ):
            raise ValueError("select needs option_set_version and candidate_id")
        needs_text = self.action in ("refine", "explain")
        if needs_text and not (self.text and self.text.strip()):
            raise ValueError(f"{self.action} needs text")
        return self


# ---------------------------------------------------------------------------
# Plan, decision, job, result
# ---------------------------------------------------------------------------


class PlanRefModel(_Contract):
    """The persistent reference to a plan (a runtime ``PlanRefLike``)."""

    question_key: str = Field(min_length=1)
    plan_version: int = 0
    applied_rewrites: list[str] = []

    @model_validator(mode="after")
    def _versions(self) -> PlanRefModel:
        rules = self.applied_rewrites
        if self.plan_version != len(rules) or len(set(rules)) != len(rules):
            raise ValueError("plan_version counts the distinct applied rewrites")
        return self


DeliveryKind = Literal["PROCEED", "STREAM", "ASYNC", "PAGINATE"]
_REDUCED = (BudgetDecisionKind.REWRITE, BudgetDecisionKind.SAMPLE)
_NEEDS: dict[str, tuple[str, ...]] = {
    "REWRITE": ("delivery", "rewrite_rule", "warning"),
    "SAMPLE": ("delivery",),
    "REJECT": ("reason",),
    "ASYNC": ("sink", "callback", "ttl_s"),
    "PAGINATE": ("page_size",),
}


class BudgetDecisionModel(_Contract):
    """The serialisable form of a §6.3 ``BudgetDecision``."""

    type: BudgetDecisionKind
    delivery: DeliveryKind | None = None  # `then` of REWRITE / SAMPLE
    rewrite_rule: str | None = None
    warning: str | None = None
    reason: str | None = None
    sink: str | None = None
    callback: str | None = None
    ttl_s: int | None = Field(default=None, gt=0)
    page_size: int | None = Field(default=None, gt=0)

    @model_validator(mode="after")
    def _complete(self) -> BudgetDecisionModel:
        needed = _NEEDS.get(self.type.value, ()) + _NEEDS.get(self.delivery or "", ())
        missing = [f for f in needed if getattr(self, f) is None]
        if missing:
            raise ValueError(f"{self.type.value} needs {', '.join(missing)}")
        if self.delivery is not None and self.type not in _REDUCED:
            raise ValueError("only REWRITE and SAMPLE carry a delivery")
        return self

    @property
    def runs_as(self) -> str:
        """The delivery of the plan; the decision itself when it is one."""
        return self.delivery or self.type.value

    @classmethod
    def of(cls, d: BudgetDecision) -> BudgetDecisionModel:
        fields: dict[str, Any] = {"type": d.kind}
        inner = d
        if isinstance(d, (RewriteDecision, SampleDecision)):
            inner = d.then
            fields["delivery"] = inner.kind.value
        if isinstance(d, RewriteDecision):
            fields |= {"rewrite_rule": d.substitution.value, "warning": d.warning}
        if isinstance(d, RejectDecision):
            fields["reason"] = d.reason
        if isinstance(inner, AsyncDecision):
            fields |= {
                "sink": inner.sink.value,
                "callback": inner.callback,
                "ttl_s": int(inner.ttl.total_seconds()),
            }
        if isinstance(inner, PaginateDecision):
            fields["page_size"] = inner.page_size
        return cls(**fields)


class JobTicketModel(_Contract):
    """What the executor accepted; present only for an accepted job."""

    job_id: str = Field(min_length=1)
    status: str = Field(min_length=1)


class ResultPayload(_Contract):
    """A delivered result: every row, in order, whatever the delivery."""

    mode: Literal["PROCEED", "STREAM", "PAGINATE"]
    columns: list[str]
    rows: list[list[Any]]
    chunk_size: int | None = None
    warning: str | None = None
    query_text: str | None = None  # the statement that gave the rows
    datasets: list[str] = []  # what it read


# ---------------------------------------------------------------------------
# State
# ---------------------------------------------------------------------------


class TurnOutcome(str, Enum):
    """How a turn stands; each ending is distinct from every other."""

    PENDING = "PENDING"  # waiting for an answer, or between steps
    ANSWERED = "ANSWERED"
    EMPTY = "EMPTY"  # executed; the exact answer has no rows
    QUEUED = "QUEUED"
    NOT_QUEUED = "NOT_QUEUED"
    REJECTED = "REJECTED"
    ABANDONED = "ABANDONED"  # no valid selection after MAX_INVALID_PICKS
    FAILED = "FAILED"


class NLInterfaceState(_Contract):
    """The checkpointed state (§11.10); validated at every node boundary."""

    utterance: str = Field(min_length=1, pattern=r"\S")
    utterance_version: int = Field(default=0, ge=0)
    use_defaults: bool = False  # nobody is there to state an open part (D58)
    entity_result: EntityResolutionResult | None = None
    temporal_result: TemporalClassificationResult | None = None
    compositional: CompositionalDetectionResult | None = None
    options: OptionSet | None = None
    option_page: int = Field(default=0, ge=0)
    selection: Selection | None = None
    selection_error: str | None = None
    invalid_picks: int = Field(default=0, ge=0)
    selected: QueryCandidate | None = None
    plan: PlanRefModel | None = None
    gate_rounds: int = Field(default=0, ge=0)
    budget_decision: BudgetDecisionModel | None = None
    job: JobTicketModel | None = None
    submission_error: str | None = None
    final_result: ResultPayload | None = None
    explanation: str | None = None
    follow_up_suggestions: list[str] = []
    error: TurnError | None = None

    @model_validator(mode="after")
    def _one_ending(self) -> NLInterfaceState:
        endings = (self.job, self.submission_error, self.final_result)
        if sum(e is not None for e in endings) > 1:
            raise ValueError(
                "job, submission_error and final_result exclude each other"
            )
        ran_as = self.budget_decision.runs_as if self.budget_decision else None
        if (self.job or self.submission_error) and ran_as != "ASYNC":
            raise ValueError("a job comes only from an ASYNC decision")
        if self.final_result and ran_as != self.final_result.mode:
            raise ValueError("the result was not delivered as the gate decided")
        return self

    @property
    def holds_a_turn(self) -> bool:
        """Whether a turn has begun here, so new text starts another one."""
        begun = (self.entity_result, self.error, self.explanation)
        return any(x is not None for x in begun)

    @property
    def outcome(self) -> TurnOutcome:
        if self.final_result is not None:
            rows = self.final_result.rows
            return TurnOutcome.ANSWERED if rows else TurnOutcome.EMPTY
        if self.job is not None:
            return TurnOutcome.QUEUED
        if self.submission_error is not None:
            return TurnOutcome.NOT_QUEUED
        d = self.budget_decision
        if d is not None and d.type is BudgetDecisionKind.REJECT:
            return TurnOutcome.REJECTED
        if self.error is not None:
            return TurnOutcome.FAILED
        if self.explanation is None:
            return TurnOutcome.PENDING
        return TurnOutcome.ABANDONED
