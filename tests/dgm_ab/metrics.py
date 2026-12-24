"""The metrics of a run: its report read next to its corpus (issue #207).

A report holds verdicts, and the corpus says what each case is.  Together they
give every rate of :data:`~tests.dgm_ab.schema.RATE_RULES` for any part of the
corpus.  Nothing here is stored: a metric is recomputed from the two files, and
:func:`corpus_problems` refuses a report that does not follow from the corpus.
There is no aggregate score.
"""

from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import Any, NamedTuple

from tests.dgm_ab.capabilities import CAPABILITIES
from tests.dgm_ab.intent import asked, inconclusive, intent_rates, stability
from tests.dgm_ab.matching import Difference, difference, matches
from tests.dgm_ab.page import _table
from tests.dgm_ab.schema import (
    RATE_RULES,
    Case,
    CaseResult,
    Heard,
    QuestionInput,
    Rate,
    Report,
    Successful,
    verdict,
)

_FAMILY = {c.id: c.family for c in CAPABILITIES}


#: Runs of each case.  Only a language model can answer differently each time.
TRIALS = {"SEM": 1, "DIS": 1, "NL": 5}


def judge(
    case: Case, observed: Any, trial: int = 1, heard: Heard | None = None
) -> CaseResult:
    """The result of one run of *case*; nobody assigns a verdict by hand."""
    matched = matches(case.expected, observed)
    kind = case.expected.kind
    return CaseResult(
        case_id=case.id,
        revision=case.revision,
        trial=trial,
        expected=kind,
        supported=case.supported,
        demo=False,
        observed=observed,
        matched=matched,
        verdict=verdict(kind, case.supported, observed.kind, matched),
        heard=heard,
    )


# --------------------------------------------------------------------------
# Does a report follow from its corpus?
# --------------------------------------------------------------------------


def _heard_problem(case: Case, r: CaseResult) -> str | None:
    if not isinstance(case.input, QuestionInput) or r.observed.kind == "error":
        return None
    if r.heard is None:
        return f"{case.id}, trial {r.trial}, does not say which readings it had"
    unknown = set(r.heard.readings) - {x.id for x in case.input.readings}
    return f"{case.id} has no readings {sorted(unknown)}" if unknown else None


def _result_problem(cases: Mapping[str, Case], r: CaseResult) -> str | None:
    case = cases.get(r.case_id)
    if case is None:
        return f"{r.case_id} is not in the corpus"
    if judge(case, r.observed, r.trial, r.heard) != r:
        return f"{r.case_id}, trial {r.trial}, does not follow from its case"
    return _heard_problem(case, r)


def _trial_problems(report: Report) -> list[str]:
    due = TRIALS[report.track]
    ran = Counter(r.case_id for r in report.results)
    return [f"{i} ran {n} times, not {due}" for i, n in ran.items() if n != due]


def corpus_problems(report: Report, corpus: Sequence[Case]) -> list[str]:
    """What the report says that its corpus does not, and the cases it leaves out."""
    cases = {c.id: c for c in corpus}
    told = {r.case_id for r in report.results} | {n.case_id for n in report.not_run}
    due = {c.id for c in corpus if c.track == report.track}
    found = [_result_problem(cases, r) for r in report.results]
    silent = [f"{i} is neither run nor listed as not run" for i in sorted(due - told)]
    return [p for p in found if p] + _trial_problems(report) + silent


# --------------------------------------------------------------------------
# Parts of the corpus
# --------------------------------------------------------------------------


class Scored(NamedTuple):
    case: Case
    result: CaseResult


def scored(report: Report, corpus: Sequence[Case]) -> list[Scored]:
    problems = corpus_problems(report, corpus)
    if problems:
        raise ValueError("; ".join(problems))
    cases = {c.id: c for c in corpus}
    return [Scored(cases[r.case_id], r) for r in report.results]


def _holds_null(case: Case) -> bool:
    answer = case.expected
    return isinstance(answer, Successful) and any(None in row for row in answer.rows)


def _on_a_path(case: Case) -> bool:
    return any(_FAMILY[c] == "paths" for c in (case.capability, *case.also))


#: How a corpus is divided.  A case is in one part of each, or in none.
PARTS: dict[str, Callable[[Case], str | None]] = {
    "Family": lambda c: _FAMILY[c.capability],
    "Difficulty": lambda c: f"level {c.difficulty}",
    "Support": lambda c: "supported" if c.supported else "declared gap",
    "Paths": lambda c: "exercises a path" if _on_a_path(c) else None,
    "NULL": lambda c: "the answer holds a NULL" if _holds_null(c) else None,
}


def rates(results: Iterable[Scored]) -> dict[str, Rate]:
    seen = [s.result for s in results]
    return {name: rule.rate(seen) for name, rule in RATE_RULES.items()}


def by_part(results: Sequence[Scored], part: str) -> dict[str, dict[str, Rate]]:
    """The rates of each part of the corpus, in the order of the cases."""
    groups: dict[str, list[Scored]] = defaultdict(list)
    for s in results:
        name = PARTS[part](s.case)
        if name is not None:
            groups[name].append(s)
    return {name: rates(group) for name, group in groups.items()}


def confusion(results: Iterable[Scored]) -> Counter[tuple[str, str]]:
    """How often each expectation met each outcome.  A declared gap is due
    ``unsupported``, whatever the specification answers."""
    return Counter(
        (r.expected if r.supported else "unsupported", r.observed.kind)
        for _, r in results
    )


def wrong_answers(
    results: Iterable[Scored],
) -> list[tuple[Scored, Difference | None]]:
    """Each wrong answer to a valid question, and how far it is."""
    return [
        (s, difference(s.case.expected, s.result.observed))  # type: ignore[arg-type]
        for s in results
        if s.result.verdict == "wrong_answer"
    ]


# --------------------------------------------------------------------------
# The report in words
# --------------------------------------------------------------------------


def _shown(rate: Rate) -> str:
    share = f" ({100 * rate.count / rate.of:.1f}%)" if rate.of else ""
    return f"{rate.count} of {rate.of}{share}"


def _rate_table(title: str, groups: Mapping[str, Mapping[str, Rate]]) -> list[str]:
    rows = [(name, *map(_shown, group.values())) for name, group in groups.items()]
    return [*_table((title, *(f"`{r}`" for r in RATE_RULES)), rows), ""]


def _confusion_table(results: Sequence[Scored]) -> list[str]:
    seen = confusion(results)
    due, got = (list(dict.fromkeys(pair[i] for pair in seen)) for i in (0, 1))
    rows = [(f"`{d}`", *(seen[d, g] for g in got)) for d in due]
    return [*_table(("Due", *(f"got `{g}`" for g in got)), rows), ""]


def _distance_row(s: Scored, d: Difference | None) -> tuple[object, ...]:
    if d is None:
        return (s.case.id, s.result.trial, "the rows cannot be paired", *["—"] * 4)
    rows = f"{d.missing_rows} missing, {d.extra_rows} extra"
    if d.only_the_order:
        rows = "all there, in the wrong order"
    nulls = f"{d.nulls_lost} lost, {d.nulls_added} added"
    errors = ("—" if e is None else f"{e:.6g}" for e in (d.absolute, d.relative))
    return (s.case.id, s.result.trial, rows, d.wrong_cells, nulls, *errors)


def _interpretation(results: Sequence[Scored]) -> list[str]:
    seen = [s.result for s in results]
    found = {f"`{n}`": r for n, r in intent_rates(asked(results)).items()}
    found["cases with one verdict in every trial"] = stability(seen)
    found["trials that were not carried out"] = inconclusive(seen)
    rows = [(name, _shown(rate)) for name, rate in found.items()]
    return ["## Interpretation", "", *_table(("Metric", "Value"), rows), ""]


def render(report: Report, corpus: Sequence[Case]) -> str:
    """The report as Markdown: every rate, whole and by part, and no score."""
    results = scored(report, corpus)
    ran = len({r.case_id for r in report.results})
    lines = [
        f"# {report.system}, track {report.track}, run {report.run_id}",
        "",
        f"{ran} cases run, {len(report.not_run)} not run. Coverage: "
        f"{_shown(report.rates.coverage)} capabilities in scope.",
        "",
        *_rate_table("Rates", {"all": rates(results)}),
    ]
    for part in PARTS:
        lines += _rate_table(part, by_part(results, part))
    lines += ["## What was due, and what came", "", *_confusion_table(results)]
    wrong = wrong_answers(results)
    if wrong:
        head = ("Case", "Trial", "Rows", "Wrong cells", "NULLs",
                "Largest absolute error", "Largest relative error")  # fmt: skip
        rows = [_distance_row(s, d) for s, d in wrong]
        lines += ["## Wrong answers", "", *_table(head, rows), ""]
    if report.track == "NL":
        lines += _interpretation(results)
    if report.not_run:
        rows = [(n.case_id, n.reason) for n in report.not_run]
        lines += ["## Not run", "", *_table(("Case", "Reason"), rows), ""]
    return "\n".join(lines)
