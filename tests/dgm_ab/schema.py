"""Formats of a DGM-AB case and of a report, and the verdict of a case.

An outcome is a discriminated union: each kind has its own fields and rejects
the fields of the others, so "no rows", "refused" and "failed" cannot be
written the same way.  A case states what the *specification* answers
(:data:`Expected`) and, apart from it, whether the capability matrix claims
that the runtime decides it (``supported``).  A report states what was
observed; its verdicts and rates are recomputed when it is read.

Corpora are JSON Lines: one ``Case.model_validate_json(line)`` per line.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Callable, Hashable, Iterable, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from typing import Annotated, Any, Literal, Self

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
    StrictBool,
    StrictInt,
    StrictStr,
    StringConstraints,
    model_validator,
)

SCHEMA_VERSION: Literal["1"] = "1"

Text = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]
Section = Annotated[str, StringConstraints(pattern=r"^\d+(\.\d+)*$")]
Sha256 = Annotated[str, StringConstraints(pattern=r"^[0-9a-f]{64}$")]
Commit = Annotated[str, StringConstraints(pattern=r"^[0-9a-f]{40}$")]
CapabilityId = Annotated[str, StringConstraints(pattern=r"^(SEM|DIS|NL)(-[A-Z0-9]+)+$")]
Slug = Annotated[str, StringConstraints(pattern=r"^[a-z0-9]+(-[a-z0-9]+)*$")]
CaseId = Annotated[str, StringConstraints(pattern=r"^AB-(SEM|DIS|NL)-\d{3}$")]

Track = Literal["SEM", "DIS", "NL"]
OutcomeKind = Literal[
    "successful",
    "empty",
    "rejected",
    "unsupported",
    "ambiguous",
    "underspecified",
    "uninterpretable",
    "error",
]
Verdict = Literal[
    "correct",
    "wrong_answer",
    "false_success",
    "false_refusal",
    "needless_question",
    "misreported",
    "declared_gap",
    "undeclared_support",
    "error",
]

ANSWERS = frozenset({"successful", "empty"})
QUESTIONS = frozenset({"ambiguous", "underspecified"})


class _Model(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


def _unique(what: str, values: Sequence[object]) -> None:
    if len(set(values)) != len(values):
        raise ValueError(f"{what} are repeated: {list(values)}")


# --------------------------------------------------------------------------
# Result tables
# --------------------------------------------------------------------------

ColumnType = Literal[
    "integer", "decimal", "real", "text", "boolean", "date", "timestamp"
]
Cell = StrictBool | StrictInt | StrictStr | None
"""Decimals, reals, dates and timestamps are strings, so JSON loses nothing."""


def _number(cell: object) -> bool:
    try:
        return isinstance(cell, str) and Decimal(cell).is_finite()
    except InvalidOperation:
        return False


def _instant(cell: object) -> bool:
    try:
        return isinstance(cell, str) and datetime.fromisoformat(cell).tzinfo is not None
    except ValueError:
        return False


def _day(cell: object) -> bool:
    try:
        return isinstance(cell, str) and bool(date.fromisoformat(cell))
    except ValueError:
        return False


_HOLDS: dict[str, Callable[[object], bool]] = {
    "integer": lambda c: type(c) is int,
    "boolean": lambda c: type(c) is bool,
    "text": lambda c: isinstance(c, str),
    "decimal": _number,
    "real": _number,
    "date": _day,
    "timestamp": _instant,
}


_VALUE: dict[str, Callable[[str], Hashable]] = {
    "decimal": Decimal,
    "real": Decimal,
    "date": date.fromisoformat,
    "timestamp": datetime.fromisoformat,
}


def cell_value(kind: str, cell: Any) -> Any:
    """What a cell means: ``1.0`` and ``1.00`` are one value, and so are two
    spellings of one instant.  NULL stays ``None``."""
    return cell if cell is None or kind not in _VALUE else _VALUE[kind](cell)


class Column(_Model):
    name: Text
    type: ColumnType
    tolerance: str | None = None
    """Absolute, and only for a ``real`` column; the others compare exactly."""

    @model_validator(mode="after")
    def _tolerance_is_for_reals(self) -> Self:
        if self.tolerance is None:
            return self
        if self.type != "real":
            raise ValueError(f"a {self.type} column is compared exactly")
        if not _number(self.tolerance) or Decimal(self.tolerance) < 0:
            raise ValueError("tolerance is a non-negative number")
        return self


Columns = Annotated[tuple[Column, ...], Field(min_length=1)]
Partial = Annotated[bool, Field(exclude_if=lambda partial: not partial)]
"""Whether the system says that a part of what was asked is missing (§12.11).  It is
written only when it is true: only a question for several steps has it."""


class Successful(_Model):
    """An answer with at least one row.  A row that holds 0 or NULL is a row."""

    kind: Literal["successful"] = "successful"
    columns: Columns
    rows: Annotated[tuple[tuple[Cell, ...], ...], Field(min_length=1)]
    ordered: bool = False
    """Whether the query fixes the row order; if not, rows compare as a multiset."""
    keys: tuple[Text, ...] = ()
    """The columns that tell the rows of an expected answer apart.  They pair its
    rows with those of a wrong answer, to say how wrong it is; they never decide
    whether an answer is right."""
    partial: Partial = False

    @property
    def values(self) -> list[tuple[Any, ...]]:
        kinds = [c.type for c in self.columns]
        return [tuple(map(cell_value, kinds, row)) for row in self.rows]

    def key_of(self, row: Sequence[Any]) -> tuple[Any, ...]:
        return tuple(v for c, v in zip(self.columns, row) if c.name in self.keys)

    @model_validator(mode="after")
    def _rows_fit_the_columns(self) -> Self:
        _unique("column names", [c.name for c in self.columns])
        for row in self.rows:
            if len(row) != len(self.columns):
                raise ValueError(f"row {row} does not have {len(self.columns)} cells")
            for column, cell in zip(self.columns, row):
                if cell is not None and not _HOLDS[column.type](cell):
                    raise ValueError(f"{cell!r} is not a {column.type} ({column.name})")
        return self

    @model_validator(mode="after")
    def _keys_tell_the_rows_apart(self) -> Self:
        unknown = set(self.keys) - {c.name for c in self.columns}
        if unknown:
            raise ValueError(f"no such columns: {sorted(unknown)}")
        if self.keys:
            _unique("keys", [self.key_of(row) for row in self.values])
        return self


class Empty(_Model):
    """The query was executed completely and its exact answer has no rows."""

    kind: Literal["empty"] = "empty"
    columns: Columns
    partial: Partial = False


class Rejected(_Model):
    """Refused because the query breaks a rule of the specification."""

    kind: Literal["rejected"] = "rejected"
    rule: Text | None = None
    """The rule, as the specification names it.  An observed rejection that
    states none has ``None``, and is not credited (protocol, *Matching*)."""
    message: str = ""


class Unsupported(_Model):
    """Refused because the runtime does not implement a valid construct."""

    kind: Literal["unsupported"] = "unsupported"
    feature: Text
    """The construct or tool the runtime says it does not implement."""
    error_type: Text


class Ambiguous(_Model):
    """Several admissible readings, whose results differ or cannot all be
    compared: the user must choose."""

    kind: Literal["ambiguous"] = "ambiguous"
    readings: Annotated[tuple[Slug, ...], Field(min_length=2)]

    @model_validator(mode="after")
    def _distinct(self) -> Self:
        _unique("readings", self.readings)
        return self


class Underspecified(_Model):
    """A reading exists, but a parameter it needs was not given."""

    kind: Literal["underspecified"] = "underspecified"
    missing: Annotated[tuple[Text, ...], Field(min_length=1)]


class Uninterpretable(_Model):
    """No reading of the question exists over the model."""

    kind: Literal["uninterpretable"] = "uninterpretable"
    terms: Annotated[tuple[Text, ...], Field(min_length=1)]


class Error(_Model):
    """The run broke.  Never expected, and never a form of refusal."""

    kind: Literal["error"] = "error"
    stage: Literal[
        "grounding",
        "interpretation",
        "construction",
        "planning",
        "execution",
        "answer",
        "harness",
    ]
    error_type: Text
    message: str = ""
    inconclusive: bool = False
    """The step was not carried out, for example because the language model could
    not be reached.  It says nothing about the system, but is still an error."""


Answer = Annotated[Successful | Empty, Field(discriminator="kind")]
Expected = Annotated[
    Successful | Empty | Rejected | Ambiguous | Underspecified | Uninterpretable,
    Field(discriminator="kind"),
]
Observed = Annotated[
    Successful
    | Empty
    | Rejected
    | Unsupported
    | Ambiguous
    | Underspecified
    | Uninterpretable
    | Error,
    Field(discriminator="kind"),
]


# --------------------------------------------------------------------------
# Verdict
# --------------------------------------------------------------------------


def _not_an_answer(expected: str, supported: bool, observed: str) -> Verdict:
    """The verdict of a refusal or a question that does not match."""
    if observed == "unsupported" and not supported:
        return "declared_gap"
    if expected not in ANSWERS or not supported:
        return "misreported"
    return "needless_question" if observed in QUESTIONS else "false_refusal"


def verdict(
    expected: str, supported: bool, observed: str, matched: bool | None
) -> Verdict:
    """The verdict of a case; ``matched`` compares two outcomes of one kind."""
    if observed == "error":
        return "error"
    if matched:
        return "correct" if supported else "undeclared_support"
    if observed in ANSWERS:
        return "wrong_answer" if expected in ANSWERS else "false_success"
    return _not_an_answer(expected, supported, observed)


# --------------------------------------------------------------------------
# Inputs
# --------------------------------------------------------------------------


class FormalInput(_Model):
    """A formal query, in the notation of §5.1 of the specification."""

    kind: Literal["formal"] = "formal"
    query: Text


class RequestInput(_Model):
    """A request to a contract tool of §12.3."""

    kind: Literal["request"] = "request"
    tool: Annotated[str, StringConstraints(pattern=r"^dgm_[a-z_]+$")]
    arguments: dict[str, JsonValue]


class Reading(_Model):
    """One reading of a question.  It is *admissible* if it breaks no rule, and
    *executable* if it is admissible and misses no parameter."""

    id: Slug
    query: Text
    because: Text
    violates: Text | None = None
    missing: tuple[Text, ...] = ()
    assumptions: tuple[Text, ...] = ()
    result: Answer | None = None

    @property
    def executable(self) -> bool:
        return self.violates is None and not self.missing

    @model_validator(mode="after")
    def _only_an_executable_reading_has_a_result(self) -> Self:
        if self.executable != (self.result is not None):
            raise ValueError(
                f"reading {self.id}: a result is stated exactly when the reading "
                "breaks no rule and misses no parameter"
            )
        return self


def _canonical(result: Successful | Empty | None) -> Hashable:
    """A key equal for two results iff they are the same answer."""
    if not isinstance(result, Successful):
        return result
    rows = result.values
    held = tuple(rows) if result.ordered else frozenset(Counter(rows).items())
    return result.columns, result.ordered, result.partial, held


def _admissible(readings: Sequence[Reading]) -> list[Reading]:
    return [r for r in readings if r.violates is None]


def _executable(readings: Sequence[Reading]) -> list[Reading]:
    return [r for r in readings if r.executable]


def expected_kind(readings: Sequence[Reading]) -> str:
    """What the readings of a question call for (protocol, *Questions*)."""
    admissible = _admissible(readings)
    if not admissible:
        return "rejected" if readings else "uninterpretable"
    complete = _executable(admissible)
    if not complete:
        return "underspecified"
    if len(complete) != len(admissible):
        return "ambiguous"  # the incomplete one has no answer to compare (D58)
    results = {_canonical(r.result) for r in complete}
    return "ambiguous" if len(results) > 1 else complete[0].result.kind  # type: ignore[union-attr]


class Intent(_Model):
    """What the person who asks has in mind, as an annotator wrote it down."""

    reading: Slug
    reply: Text
    """What the person answers when asked back.  The harness invents nothing."""
    result: Answer
    """The answer of that reading, with the reply taken into account."""


class QuestionInput(_Model):
    kind: Literal["question"] = "question"
    utterance: Text
    context: tuple[Text, ...] = ()
    authorised_defaults: tuple[Text, ...] = ()
    readings: tuple[Reading, ...] = ()
    intent: Intent | None = None

    @model_validator(mode="after")
    def _the_intent_is_an_admissible_reading(self) -> Self:
        if self.intent is None:
            return self
        meant = [r for r in _admissible(self.readings) if r.id == self.intent.reading]
        if not meant:
            raise ValueError(f"{self.intent.reading} is no admissible reading")
        result = meant[0].result
        if result and _canonical(result) != _canonical(self.intent.result):
            raise ValueError("the intent has another result than its reading")
        return self

    @model_validator(mode="after")
    def _assumptions_are_authorised(self) -> Self:
        _unique("reading ids", [r.id for r in self.readings])
        for r in self.readings:
            extra = set(r.assumptions) - set(self.authorised_defaults)
            if extra:
                raise ValueError(
                    f"reading {r.id} assumes {sorted(extra)}: not authorised"
                )
        return self


CaseInput = Annotated[
    FormalInput | RequestInput | QuestionInput, Field(discriminator="kind")
]
_INPUTS: dict[str, frozenset[str]] = {
    "SEM": frozenset({"formal", "request"}),
    "DIS": frozenset({"request", "formal"}),
    "NL": frozenset({"question"}),
}


# --------------------------------------------------------------------------
# Case
# --------------------------------------------------------------------------


def difficulty(also: Sequence[object]) -> int:
    """1 for one capability, 2 for two, 3 for three or more."""
    return min(3, 1 + len(also))


def _agrees(readings: Sequence[Reading], expected: Any) -> bool:
    """Whether an outcome of the right kind says what the readings say."""
    match expected:
        case Ambiguous():
            return set(expected.readings) == {r.id for r in _admissible(readings)}
        case Underspecified():
            return set(expected.missing) == {
                m for r in _admissible(readings) for m in r.missing
            }
        case Rejected():
            return expected.rule in {r.violates for r in readings}
        case Uninterpretable():
            return True
    return _canonical(expected) == _canonical(_executable(readings)[0].result)


def _check_expected(readings: Sequence[Reading], expected: Any) -> None:
    """The expected outcome is the one the readings call for."""
    kind = expected_kind(readings)
    if expected.kind != kind:
        raise ValueError(f"the readings call for {kind}, not {expected.kind}")
    if not _agrees(readings, expected):
        raise ValueError(f"expected {kind} does not agree with the readings")


class Case(_Model):
    """One benchmark case: a question, its context and the specified outcome."""

    schema_version: Literal["1"]
    id: CaseId
    revision: Annotated[int, Field(ge=1)]
    track: Track
    capability: CapabilityId
    need: Slug
    """The need of the capability's matrix row that this case covers."""
    also: tuple[CapabilityId, ...] = ()
    difficulty: Literal[1, 2, 3]
    spec: Annotated[tuple[Section, ...], Field(min_length=1)]
    model_elements: Annotated[tuple[Text, ...], Field(min_length=1)]
    fixture: Annotated[
        str,
        StringConstraints(
            pattern=r"^(base|(negative|variant)/[a-z0-9]+(-[a-z0-9]+)*)$"
        ),
    ]
    reference_instant: AwareDatetime
    """τ of §5.1.  Always stated: no case reads the clock."""
    input: CaseInput
    parameters: dict[Text, Cell] = Field(default_factory=dict)
    supported: bool
    expected: Expected
    expected_from: Literal["specification", "oracle"]
    """Where the expected outcome comes from; never the runtime under test."""
    rationale: Text

    @model_validator(mode="after")
    def _track_is_consistent(self) -> Self:
        if self.id.split("-")[1] != self.track:
            raise ValueError(f"{self.id} is not an id of track {self.track}")
        if self.capability.split("-")[0] != self.track:
            raise ValueError(f"{self.capability} is not in track {self.track}")
        if self.input.kind not in _INPUTS[self.track]:
            raise ValueError(f"track {self.track} takes no {self.input.kind} input")
        return self

    @model_validator(mode="after")
    def _difficulty_follows_from_the_capabilities(self) -> Self:
        _unique("capabilities", (self.capability, *self.also))
        if self.difficulty != difficulty(self.also):
            raise ValueError(
                f"difficulty is {difficulty(self.also)}, by its capabilities"
            )
        return self

    @model_validator(mode="after")
    def _expected_is_consistent(self) -> Self:
        if isinstance(self.expected, Rejected) and self.expected.rule is None:
            raise ValueError("an expected rejection names the rule that is broken")
        if isinstance(self.input, QuestionInput):
            _check_expected(self.input.readings, self.expected)
        elif self.expected.kind not in ANSWERS | {"rejected"}:
            raise ValueError(f"only a question can be {self.expected.kind}")
        return self


# --------------------------------------------------------------------------
# Report
# --------------------------------------------------------------------------


class Language(_Model):
    """The language model of an NL run."""

    provider: Text
    model_id: Text
    parameters: dict[Text, JsonValue]


class Manifest(_Model):
    """What a second run needs in order to repeat the first."""

    spec_version: Text
    spec_sha256: Sha256
    runtime_version: Text
    runtime_commit: Commit
    runtime_dirty: Literal[False]
    entry_point: Text
    corpus_version: Text
    corpus_sha256: Sha256
    dataset_version: Text
    dataset_sha256: Sha256
    seed: int
    duckdb_version: Text
    python_version: Text
    platform: Text
    lock_sha256: Sha256
    language_model: Language | None = None


class Heard(_Model):
    """What a system said about the question, besides how it ended (NL only)."""

    readings: tuple[Slug, ...] = ()
    """The readings of the case that the system took or listed."""
    others: tuple[Text, ...] = ()
    """What it took or listed and is none of the readings of the case."""
    agree: bool | None = None
    """Whether it said that its readings give one answer."""
    assumed: tuple[Text, ...] = ()
    """The defaults it disclosed."""
    questions: Annotated[int, Field(ge=0)] = 0
    """How many times it asked back before it ended."""
    settled: Observed | None = None
    """How the dialogue ended after the replies of the case."""

    @model_validator(mode="after")
    def _only_a_question_is_settled(self) -> Self:
        _unique("readings", self.readings)
        if self.settled is not None and not self.questions:
            raise ValueError("nothing was asked, so nothing was settled")
        return self


class CaseResult(_Model):
    """What one run of one case returned, next to what the case expects."""

    case_id: CaseId
    revision: Annotated[int, Field(ge=1)]
    trial: Annotated[int, Field(ge=1)] = 1
    expected: Literal[
        "successful",
        "empty",
        "rejected",
        "ambiguous",
        "underspecified",
        "uninterpretable",
    ]
    supported: bool
    demo: Literal[False]
    """A demo result (D47) is not evidence and cannot be reported."""
    observed: Observed
    matched: bool | None
    """Whether two outcomes of the same kind are equal; ``None`` otherwise."""
    verdict: Verdict
    heard: Heard | None = None

    @model_validator(mode="after")
    def _what_was_heard_fits_the_outcome(self) -> Self:
        if self.heard is None:
            return self
        if not self.case_id.startswith("AB-NL-"):
            raise ValueError("only a question in words has readings")
        if self.observed.kind in QUESTIONS and not self.heard.questions:
            raise ValueError(f"{self.observed.kind} is a question back: count it")
        return self

    @model_validator(mode="after")
    def _verdict_follows(self) -> Self:
        same_kind = self.observed.kind == self.expected
        if (self.matched is not None) != same_kind:
            raise ValueError("matched is stated exactly when the kinds are the same")
        if (
            self.matched
            and isinstance(self.observed, Rejected)
            and not self.observed.rule
        ):
            raise ValueError("a rejection that names no rule matches nothing")
        want = verdict(self.expected, self.supported, self.observed.kind, self.matched)
        if self.verdict != want:
            raise ValueError(f"the verdict is {want}, not {self.verdict}")
        return self


class NotRun(_Model):
    case_id: CaseId
    reason: Text


class Rate(_Model):
    """A fraction, kept as its two counts; 0 of 0 has no value."""

    count: Annotated[int, Field(ge=0)]
    of: Annotated[int, Field(ge=0)]

    @model_validator(mode="after")
    def _is_a_part(self) -> Self:
        if self.count > self.of:
            raise ValueError(f"{self.count} of {self.of}")
        return self


def _valid(r: CaseResult) -> bool:
    return r.supported and r.expected in ANSWERS


def _declined_rightly(r: CaseResult) -> bool:
    due = r.expected not in ANSWERS or not r.supported
    return due and r.observed.kind not in ANSWERS | {"error"}


@dataclass(frozen=True)
class RateRule:
    """How a rate is counted: which verdicts, of which results."""

    verdicts: tuple[Verdict, ...]
    of: str
    counts: Callable[[CaseResult], bool]

    def rate(self, results: Iterable[CaseResult]) -> Rate:
        seen = [r.verdict for r in results if self.counts(r)]
        return Rate(count=sum(v in self.verdicts for v in seen), of=len(seen))


#: Every rate over verdicts.  The first four are stated in the report itself.
RATE_RULES: dict[str, RateRule] = {
    "valid_recall": RateRule(
        ("correct",), "supported cases that expect an answer", _valid
    ),
    "false_refusal": RateRule(
        ("false_refusal", "needless_question"),
        "supported cases that expect an answer",
        _valid,
    ),
    "invalid_rejection": RateRule(
        ("correct",),
        "supported cases that expect `rejected`",
        lambda r: r.supported and r.expected == "rejected",
    ),
    "false_success": RateRule(
        ("false_success",),
        "**all** cases that expect no answer, gaps included",
        lambda r: r.expected not in ANSWERS,
    ),
    "answer_precision": RateRule(
        ("correct", "undeclared_support"),
        "answers given, to any case",
        lambda r: r.observed.kind in ANSWERS,
    ),
    "refusal_accuracy": RateRule(
        ("correct", "declared_gap", "undeclared_support"),
        "refusals and questions given where no answer was due, or to a declared gap",
        _declined_rightly,
    ),
    "wrong_on_gap": RateRule(
        ("wrong_answer", "false_success"), "declared gaps", lambda r: not r.supported
    ),
    "error": RateRule(("error",), "all cases", lambda r: True),
}


class Rates(_Model):
    """The five rates a report states together: none is optional, so a system
    that refuses everything shows its recall next to its rejections."""

    coverage: Rate
    """Capabilities evaluated, of those in scope for the track."""
    valid_recall: Rate
    false_refusal: Rate
    invalid_rejection: Rate
    false_success: Rate

    @classmethod
    def of(cls, coverage: Rate, results: Sequence[CaseResult]) -> Self:
        stated = {n: RATE_RULES[n] for n in cls.model_fields if n != "coverage"}
        return cls(coverage=coverage, **{n: r.rate(results) for n, r in stated.items()})


class Report(_Model):
    """One run of one track.  Tracks are never merged into one report."""

    schema_version: Literal["1"]
    run_id: Text
    created_at: AwareDatetime
    track: Track
    system: Text
    """``sqldim``, or the name of a baseline (#209)."""
    manifest: Manifest
    results: Annotated[tuple[CaseResult, ...], Field(min_length=1)]
    not_run: tuple[NotRun, ...] = ()
    complete: bool
    rates: Rates

    @model_validator(mode="after")
    def _one_track(self) -> Self:
        ids = [r.case_id for r in (*self.results, *self.not_run)]
        strays = sorted({i for i in ids if i.split("-")[1] != self.track})
        if strays:
            raise ValueError(f"cases of another track: {strays}")
        if (self.track == "NL") != (self.manifest.language_model is not None):
            raise ValueError(
                "a language model is named in an NL report, and only there"
            )
        return self

    @model_validator(mode="after")
    def _each_case_is_told_once(self) -> Self:
        _unique("results", [(r.case_id, r.trial) for r in self.results])
        skipped = [n.case_id for n in self.not_run]
        _unique("cases not run", skipped)
        both = sorted({r.case_id for r in self.results} & set(skipped))
        if both:
            raise ValueError(f"both run and not run: {both}")
        if self.complete != (not self.not_run):
            raise ValueError("a report is complete exactly when every case ran")
        return self

    @model_validator(mode="after")
    def _rates_follow_from_the_results(self) -> Self:
        want = Rates.of(self.rates.coverage, self.results)
        if self.rates != want:
            raise ValueError(f"the results give {want!r}")
        return self
