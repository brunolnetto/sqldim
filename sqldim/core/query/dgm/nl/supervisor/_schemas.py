"""DGM Supervisor — per-tool argument and output schemas (§12.3, D43).

Each tool's ``input_schema`` / ``output_schema`` is the JSON Schema of the
Pydantic models below.  Arguments are validated against them before anything
runs (P3, ``execute_tool``) and ``data`` of a SUCCEEDED result is validated
against the output model (``INVALID_OUTPUT`` otherwise).

Requests above a policy bound are ``INVALID_ARGUMENTS``; nothing is truncated
silently (§12.3).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Literal

from pydantic import BaseModel, Field, model_validator

__all__ = ["SupervisorPolicy", "DEFAULT_POLICY", "TOOL_SCHEMAS", "ToolSchemas"]


@dataclass(frozen=True)
class SupervisorPolicy:
    """Policy constants of the deployment (§12.3–§12.5)."""

    max_enum_hops: int = 4
    max_enum_questions: int = 200
    max_anchors: int = 3
    max_explore: int = 50
    max_sweep_points: int = 50
    max_witnesses: int = 100
    max_attempts: int = 2
    max_replans: int = 2
    max_concurrent_calls: int = 4


DEFAULT_POLICY = SupervisorPolicy()

_STRICT = {"extra": "forbid", "frozen": True}

INVARIANTS = (
    "H1", "H2", "H3", "PARTITION",
    "M1", "M2", "M3", "M4", "M5", "M6", "M7",
    "PA1", "PA2", "PA3", "PA4",
)  # fmt: skip


# ---------------------------------------------------------------------------
# Arguments
# ---------------------------------------------------------------------------


class QueryArgs(BaseModel):
    """``utterance`` is a question; ``continues`` takes up the open one (D70)."""

    dataset: str = Field(min_length=1)
    utterance: str | None = Field(
        default=None,
        min_length=1,
        description="the question to ask; left out if continues is true",
    )
    continues: bool = Field(
        default=False,
        description="the user's message answers the question that was asked back; "
        "that question goes on with the message",
    )
    reading: int | None = Field(
        default=None,
        ge=1,
        description="with continues, the number of the reading that the message picks",
    )

    @model_validator(mode="after")
    def _one_question(self) -> "QueryArgs":
        if self.continues == (self.utterance is not None):
            raise ValueError("give either utterance, or continues without utterance")
        if self.reading is not None and not self.continues:
            raise ValueError("reading is only for a question that continues")
        return self

    model_config = _STRICT  # type: ignore[assignment, ty:invalid-assignment]


class WhatCanIAnswerArgs(BaseModel):
    dataset: str = Field(min_length=1)
    anchors: list[str] = Field(min_length=1)
    max_hops: int = Field(ge=0, le=DEFAULT_POLICY.max_enum_hops)
    limit: int = Field(ge=1, le=DEFAULT_POLICY.max_enum_questions)
    model_config = _STRICT  # type: ignore[assignment, ty:invalid-assignment]


class MapAnalyticalSpaceArgs(BaseModel):
    dataset: str = Field(min_length=1)
    utterance: str | None = None
    model_config = _STRICT  # type: ignore[assignment, ty:invalid-assignment]


class CorrelateArgs(BaseModel):
    left: str = Field(min_length=1, description="call_id of a dgm_query step")
    right: str = Field(min_length=1, description="call_id of a dgm_query step")
    keys: list[str] = Field(
        min_length=1,
        description=(
            "every key both questions group by, as '<NodeType>.<property>', for "
            "example 'Customer.region'; its type must be a conformed dimension"
        ),
    )
    model_config = _STRICT  # type: ignore[assignment, ty:invalid-assignment]


class ExploreFromArgs(BaseModel):
    source: str = Field(min_length=1, description="call_id of the source step")
    limit: int = Field(ge=1, le=DEFAULT_POLICY.max_explore)
    model_config = _STRICT  # type: ignore[assignment, ty:invalid-assignment]


class SensitivitySweepArgs(BaseModel):
    source: str = Field(min_length=1, description="call_id of the source step")
    parameter: str = Field(
        min_length=1,
        description=(
            "the filter to vary, as '<NodeType>.<property> <operator>', for example "
            "'Customer.country_code ='; one the source question already has"
        ),
    )
    values: list[Any] = Field(
        min_length=1,
        max_length=DEFAULT_POLICY.max_sweep_points,
        description="every value to run, in order; dates as 2024-03-01",
    )
    model_config = _STRICT  # type: ignore[assignment, ty:invalid-assignment]


class ValidateInvariantArgs(BaseModel):
    dataset: str = Field(min_length=1)
    invariant: Literal[INVARIANTS]  # type: ignore[valid-type, ty:invalid-type-form]
    max_witnesses: int = Field(ge=0, le=DEFAULT_POLICY.max_witnesses)
    model_config = _STRICT  # type: ignore[assignment, ty:invalid-assignment]


class Finding(BaseModel):
    question_key: str = Field(min_length=1)
    parameters: dict[str, Any] = Field(default_factory=dict)
    datasets: list[str] = Field(min_length=1)
    content: str = Field(min_length=1)
    model_config = _STRICT  # type: ignore[assignment, ty:invalid-assignment]


class StoreFindingArgs(BaseModel):
    finding: Finding
    model_config = _STRICT  # type: ignore[assignment, ty:invalid-assignment]


class RetrieveRelatedArgs(BaseModel):
    dataset: str = Field(min_length=1)
    question_key: str = Field(min_length=1)
    parameters: dict[str, Any] = Field(default_factory=dict)
    k: int = Field(default=2, ge=0)
    model_config = _STRICT  # type: ignore[assignment, ty:invalid-assignment]


# ---------------------------------------------------------------------------
# Outputs
# ---------------------------------------------------------------------------


class OtherReadings(BaseModel):
    """What the question could also mean (§12.2).

    ``descriptions`` are the other options of the page the answer came from,
    and ``total`` counts every reading, the one taken included.  ``complete``
    is false when more may exist than were counted.  ``agree`` says that all of
    them were run and gave this answer; ``None`` when there was one reading, or
    when the tool does not say.  ``set_aside`` are questions that were not run,
    each with what it needs and the words do not state (D65); they are not
    readings, and ``total`` leaves them out.
    """

    descriptions: list[str]
    total: int
    complete: bool
    ranking_discarded: bool
    agree: bool | None = None
    set_aside: list[str] = []


class NLTurnResult(BaseModel):
    """One non-interactive NL turn (§12.2, ``run_ask_from_source``).

    ``question`` is the answered question: its ``skeleton`` and ``parameters``
    (§8.15) and what each of its ``columns`` holds; ``None`` when the turn did
    not build one.  ``utterance`` is the text that was asked, and
    ``unstated_values`` the words of its filters that the user did not write:
    a planner may have put them there.  A tool that does not say leaves these
    and ``readings`` ``None``.
    """

    question_key: str | None
    decision: str
    question: dict[str, Any] | None = None
    rows: list[dict[str, Any]] | None
    job: dict[str, Any] | None
    explanation: str
    unresolved: list[str] = Field(default_factory=list)
    utterance: str | None = None
    readings: OtherReadings | None = None
    unstated_values: list[str] | None = None
    assumed: list[str] | None = None
    unused_words: list[str] | None = None

    @model_validator(mode="after")
    def _async_has_job_not_rows(self) -> "NLTurnResult":
        if self.decision == "ASYNC" and (self.job is None or self.rows is not None):
            raise ValueError("an ASYNC turn carries a job and no rows")
        return self


class QuestionSummary(BaseModel):
    question_key: str
    skeleton: str


class WhatCanIAnswerOutput(BaseModel):
    questions: list[QuestionSummary]
    complete: bool
    max_hops: int
    limit: int
    expr_depth: int
    pred_depth: int


class MapAnalyticalSpaceOutput(BaseModel):
    vocabularies: dict[str, list[str]]
    sizes: dict[str, int]
    anchor_sets: list[list[str]]
    grounding: dict[str, Any] | None = None

    @model_validator(mode="after")
    def _schema_has_nodes(self) -> "MapAnalyticalSpaceOutput":
        if not self.vocabularies.get("V_N"):
            raise ValueError("a dataset with a schema has non-empty V_N")
        return self


class CorrelateOutput(BaseModel):
    """``rows`` name a key as in ``keys`` and a measure ``<call_id>.<column>``."""

    question_keys: dict[str, str]  # call_id → the question it answered
    keys: list[str]
    rows: list[dict[str, Any]]


class Suggestion(BaseModel):
    """A valid question one structural move from the source (§8.16.6).

    ``skeleton`` and ``parameters`` reproduce it (§8.15).  A parameter named in
    ``needs`` is ``None``: the move added a filter and its value is the user's.
    """

    question_key: str = Field(min_length=1)
    question: str
    move: str
    skeleton: list[Any]
    parameters: dict[str, Any]
    needs: list[str]
    cost_estimate: float | None  # None while a value is needed
    reason: str


class ExploreFromOutput(BaseModel):
    """``complete`` when no suggestion was cut by ``limit``.

    ``not_offered`` counts the valid neighbours this build has no plan for.
    """

    source_key: str = Field(min_length=1)
    suggestions: list[Suggestion]
    complete: bool
    not_offered: int = Field(ge=0)


class SweepPoint(BaseModel):
    value: Any
    question_key: str = Field(min_length=1)
    rows: list[dict[str, Any]] | None = None
    job: dict[str, Any] | None = None

    @model_validator(mode="after")
    def _rows_or_job(self) -> "SweepPoint":
        if (self.rows is None) == (self.job is None):
            raise ValueError("a point carries its rows or its job")
        return self


class SensitivitySweepOutput(BaseModel):
    source_key: str = Field(min_length=1)
    parameter: str
    decision: str
    points: list[SweepPoint] = Field(min_length=1)


class ValidateInvariantOutput(BaseModel):
    holds: bool
    checked: int = Field(ge=0)
    violation_count: int = Field(ge=0)
    violations: list[dict[str, Any]]


class StoreFindingOutput(BaseModel):
    finding_id: str = Field(min_length=1)


class RelatedFinding(BaseModel):
    finding_id: str
    d_S: int = Field(ge=0)
    # d_P is defined only when the finding's skeleton is q' itself (ADR 0007).
    d_P: int | None = Field(default=None, ge=0)

    @model_validator(mode="after")
    def _d_p_only_at_origin(self) -> "RelatedFinding":
        if (self.d_P is None) != (self.d_S != 0):
            raise ValueError("d_P is present iff d_S = 0 (ADR 0007)")
        return self


class RetrieveRelatedOutput(BaseModel):
    findings: list[RelatedFinding]


# ---------------------------------------------------------------------------
# Catalogue (§12.3)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ToolSchemas:
    """Static facts of one tool: schemas and §12.3 table columns.

    ``reads`` are JSON pointers to argument fields that name datasets;
    ``references`` are argument fields holding the ``call_id`` of an earlier
    step, whose datasets the request inherits (§12.10, *Results*).
    """

    args: type[BaseModel]
    output: type[BaseModel]
    reads: tuple[str, ...]
    references: tuple[str, ...]
    writes_kb: bool
    idempotent: bool
    composable_with: tuple[str, ...]
    description: str


TOOL_SCHEMAS: dict[str, ToolSchemas] = {
    "dgm_query": ToolSchemas(
        QueryArgs,
        NLTurnResult,
        reads=("/dataset",),
        references=(),
        writes_kb=False,
        idempotent=True,
        composable_with=(
            "dgm_correlate",
            "dgm_explore_from",
            "dgm_sensitivity_sweep",
            "dgm_store_finding",
        ),
        description="One NL question against a dataset",
    ),
    "dgm_what_can_i_answer": ToolSchemas(
        WhatCanIAnswerArgs,
        WhatCanIAnswerOutput,
        reads=("/dataset",),
        references=(),
        writes_kb=False,
        idempotent=True,
        composable_with=("dgm_query",),
        description="List answerable questions from Q_valid, within bounds",
    ),
    "dgm_correlate": ToolSchemas(
        CorrelateArgs,
        CorrelateOutput,
        reads=(),
        references=("left", "right"),
        writes_kb=False,
        idempotent=True,
        composable_with=("dgm_explore_from", "dgm_store_finding"),
        description="Drill-across of two query results on conformed keys",
    ),
    "dgm_explore_from": ToolSchemas(
        ExploreFromArgs,
        ExploreFromOutput,
        reads=(),
        references=("source",),
        writes_kb=False,
        idempotent=True,
        composable_with=("dgm_store_finding",),
        description="Structural moves from a result to related valid questions",
    ),
    "dgm_sensitivity_sweep": ToolSchemas(
        SensitivitySweepArgs,
        SensitivitySweepOutput,
        reads=(),
        references=("source",),
        writes_kb=False,
        idempotent=True,
        composable_with=("dgm_store_finding",),
        description="Run a question at every listed parameter value",
    ),
    "dgm_validate_invariant": ToolSchemas(
        ValidateInvariantArgs,
        ValidateInvariantOutput,
        reads=("/dataset",),
        references=(),
        writes_kb=False,
        idempotent=True,
        composable_with=("dgm_store_finding",),
        description="Check one formal model invariant over its whole scope",
    ),
    "dgm_store_finding": ToolSchemas(
        StoreFindingArgs,
        StoreFindingOutput,
        reads=("/finding/datasets/*",),
        references=(),
        writes_kb=True,
        idempotent=True,
        composable_with=("dgm_retrieve_related",),
        description="Persist a finding to the tenant's knowledge base",
    ),
    "dgm_retrieve_related": ToolSchemas(
        RetrieveRelatedArgs,
        RetrieveRelatedOutput,
        reads=("/dataset",),
        references=(),
        writes_kb=False,
        idempotent=True,
        composable_with=("dgm_query",),
        description="Retrieve findings by move distance in the question lattice",
    ),
    "dgm_map_analytical_space": ToolSchemas(
        MapAnalyticalSpaceArgs,
        MapAnalyticalSpaceOutput,
        reads=("/dataset",),
        references=(),
        writes_kb=False,
        idempotent=True,
        composable_with=("dgm_query", "dgm_what_can_i_answer"),
        description="Vocabulary decomposition of a dataset and grounding check",
    ),
}
