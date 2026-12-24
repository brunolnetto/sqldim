"""The formats of a case and of a report: what they accept and what they refuse."""

from __future__ import annotations

import json
from itertools import product
from typing import Any, get_args

import pytest
from pydantic import TypeAdapter, ValidationError

from tests.dgm_ab.capabilities import case_problems, coverage, report_problems
from tests.dgm_ab.schema import (
    ANSWERS,
    Case,
    CaseResult,
    Column,
    Expected,
    Observed,
    OutcomeKind,
    Rate,
    Rates,
    Report,
    Successful,
    Verdict,
    verdict,
)

COLUMNS = [{"name": "region", "type": "text"}, {"name": "v", "type": "decimal"}]
NORTH = {"kind": "successful", "columns": COLUMNS, "rows": [["North", "10.50"]]}
SOUTH = {"kind": "successful", "columns": COLUMNS, "rows": [["South", "10.50"]]}
OUTCOMES: dict[str, dict[str, Any]] = {
    "successful": NORTH,
    "empty": {"kind": "empty", "columns": COLUMNS},
    "rejected": {"kind": "rejected", "rule": "AD3"},
    "unsupported": {"kind": "unsupported", "feature": "Monitor", "error_type": "E"},
    "ambiguous": {"kind": "ambiguous", "readings": ["ordered", "shipped"]},
    "underspecified": {"kind": "underspecified", "missing": ["period"]},
    "uninterpretable": {"kind": "uninterpretable", "terms": ["weather"]},
    "error": {"kind": "error", "stage": "execution", "error_type": "BinderException"},
}
KINDS = get_args(OutcomeKind)
OBSERVED: TypeAdapter[Any] = TypeAdapter(Observed)
EXPECTED: TypeAdapter[Any] = TypeAdapter(Expected)


def reading(name: str, **changes: Any) -> dict[str, Any]:
    base = {"id": name, "query": "Q", "because": "the words allow it", "result": NORTH}
    return base | changes


def formal(**changes: Any) -> dict[str, Any]:
    base = {
        "schema_version": "1",
        "id": "AB-SEM-001",
        "revision": 1,
        "track": "SEM",
        "capability": "SEM-AGGREGATE",
        "need": "sum-by-attribute",
        "difficulty": 1,
        "spec": ["4.2"],
        "model_elements": ["OrderLine", "Customer.region"],
        "fixture": "base",
        "reference_instant": "2024-06-30T00:00:00Z",
        "input": {"kind": "formal", "query": "GroupBy(c.region), Agg(v = SUM(o.v))"},
        "supported": True,
        "expected": NORTH,
        "expected_from": "oracle",
        "rationale": "one additive measure of one fact",
    }
    return base | changes


def question(readings: list[Any], expected: Any, **changes: Any) -> dict[str, Any]:
    defaults = changes.pop("authorised_defaults", [])
    asked = {"kind": "question", "utterance": "sales by date?", "readings": readings}
    base = formal(
        id="AB-NL-001",
        track="NL",
        capability="NL-AMBIGUITY",
        need="role",
        spec=["11.6"],
        supported=False,
        input=asked | {"authorised_defaults": defaults},
        expected=expected,
    )
    return base | changes


def result(**changes: Any) -> dict[str, Any]:
    base = {
        "case_id": "AB-SEM-001",
        "revision": 1,
        "expected": "successful",
        "supported": True,
        "demo": False,
        "observed": NORTH,
        "matched": True,
        "verdict": "correct",
    }
    return base | changes


REFUSAL = result(
    case_id="AB-SEM-002",
    observed=OUTCOMES["unsupported"],
    matched=None,
    verdict="false_refusal",
)
ACCEPTED_INVALID = result(
    case_id="AB-SEM-003",
    expected="rejected",
    supported=False,
    matched=None,
    verdict="false_success",
)
REJECTED_INVALID = result(
    case_id="AB-SEM-004", expected="rejected", observed=OUTCOMES["rejected"]
)


def manifest(**changes: Any) -> dict[str, Any]:
    digest = "0" * 64
    base = {
        "spec_version": "0.26",
        "spec_sha256": digest,
        "runtime_version": "0.1",
        "runtime_commit": "0" * 40,
        "runtime_dirty": False,
        "entry_point": "DGMPlanner.plan_query",
        "corpus_version": "1",
        "corpus_sha256": digest,
        "dataset_version": "1",
        "dataset_sha256": digest,
        "seed": 7,
        "duckdb_version": "2.0.1",
        "python_version": "3.11",
        "platform": "linux",
        "lock_sha256": digest,
    }
    return base | changes


def report(*results: dict[str, Any], **changes: Any) -> dict[str, Any]:
    results = results or (result(), REFUSAL, ACCEPTED_INVALID, REJECTED_INVALID)
    covered = coverage(changes.get("track", "SEM"))
    parsed = [CaseResult.model_validate(r) for r in results]
    base = {
        "schema_version": "1",
        "run_id": "r1",
        "created_at": "2026-01-01T00:00:00Z",
        "track": "SEM",
        "system": "sqldim",
        "manifest": manifest(),
        "results": list(results),
        "complete": True,
        "rates": Rates.of(covered, parsed).model_dump(),
    }
    return base | changes


# --------------------------------------------------------------------------
# Outcomes
# --------------------------------------------------------------------------


@pytest.mark.parametrize("kind", KINDS)
def test_every_outcome_round_trips(kind: str) -> None:
    seen = OBSERVED.validate_python(OUTCOMES[kind])
    assert seen.kind == kind
    assert OBSERVED.validate_json(OBSERVED.dump_json(seen)) == seen


@pytest.mark.parametrize(
    ("kind", "other"), [(a, b) for a, b in product(KINDS, KINDS) if a != b]
)
def test_no_outcome_can_be_read_as_another(kind: str, other: str) -> None:
    """The fields of one kind are not accepted under the name of another."""
    with pytest.raises(ValidationError):
        OBSERVED.validate_python(OUTCOMES[kind] | {"kind": other})


@pytest.mark.parametrize("kind", ["unsupported", "error"])
def test_the_specification_never_expects_a_shortfall(kind: str) -> None:
    with pytest.raises(ValidationError):
        EXPECTED.validate_python(OUTCOMES[kind])


@pytest.mark.parametrize(
    "outcome",
    [
        {**NORTH, "rows": []},  # no rows is `empty`
        {**NORTH, "rows": [["North"]]},
        {**NORTH, "rows": [["North", 10.5]]},  # a JSON float is not exact
        {**NORTH, "rows": [["North", "ten"]]},
        {**NORTH, "rows": [["North", "NaN"]]},
        {**NORTH, "rows": [[1, "10.50"]]},
        {**NORTH, "columns": [COLUMNS[0], COLUMNS[0]]},
        {"kind": "empty", "columns": []},
        {"kind": "ambiguous", "readings": ["ordered"]},
        {"kind": "ambiguous", "readings": ["ordered", "ordered"]},
        {"kind": "underspecified", "missing": []},
        {"kind": "uninterpretable", "terms": []},
        {"kind": "error", "stage": "somewhere", "error_type": "E"},
        {"kind": "unsupported", "feature": " ", "error_type": "E"},
        {"kind": "failed"},
        {"rows": []},
    ],
)
def test_malformed_outcomes(outcome: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        OBSERVED.validate_python(outcome)


@pytest.mark.parametrize(
    ("kind", "good", "bad"),
    [
        ("integer", 1, True),
        ("boolean", True, 1),
        ("text", "x", 1),
        ("decimal", "1.10", 1),
        ("real", "1e-3", "inf"),
        ("date", "2024-02-29", "2023-02-29"),
        ("timestamp", "2024-01-01T00:00:00+00:00", "2024-01-01T00:00:00"),
    ],
)
def test_cells_have_the_type_of_their_column(kind: str, good: Any, bad: Any) -> None:
    columns = [{"name": "x", "type": kind}]
    Successful.model_validate({"columns": columns, "rows": [[good], [None]]})
    with pytest.raises(ValidationError):
        Successful.model_validate({"columns": columns, "rows": [[bad]]})


def test_only_reals_have_a_tolerance() -> None:
    Column(name="x", type="real", tolerance="1e-9")
    for kind, tolerance in [("decimal", "0.01"), ("real", "-1"), ("real", "small")]:
        with pytest.raises(ValidationError):
            Column.model_validate({"name": "x", "type": kind, "tolerance": tolerance})


# --------------------------------------------------------------------------
# Cases
# --------------------------------------------------------------------------


def test_a_formal_case_round_trips() -> None:
    case = Case.model_validate(formal())
    assert Case.model_validate_json(case.model_dump_json()) == case
    assert case_problems(case) == []


@pytest.mark.parametrize(
    "changes",
    [
        {"schema_version": "2"},
        {"id": "AB-1"},
        {"id": "AB-DIS-001"},
        {"revision": 0},
        {"capability": "DIS-ANCHORS"},
        {"capability": "aggregate"},
        {"also": ["SEM-AGGREGATE"], "difficulty": 2},
        {"also": ["SEM-SCD"]},  # two capabilities are level 2
        {"difficulty": 3},
        {"spec": []},
        {"spec": ["§4.2"]},
        {"model_elements": []},
        {"fixture": "production"},
        {"reference_instant": None},
        {"reference_instant": "2024-06-30T00:00:00"},  # which zone?
        {"input": {"kind": "question", "utterance": "sales?"}},
        {"input": {"kind": "formal", "query": ""}},
        {"input": {"kind": "request", "tool": "DROP TABLE", "arguments": {}}},
        {"expected": {"kind": "rejected"}},  # which rule?
        {"expected": OUTCOMES["ambiguous"]},  # a formal query has one reading
        {"expected": OUTCOMES["unsupported"]},
        {"expected": OUTCOMES["error"]},
        {"expected_from": "runtime"},
        {"supported": None},
        {"rationale": "  "},
        {"note": "an unknown field"},
    ],
    ids=lambda c: json.dumps(c, ensure_ascii=False)[:60],
)
def test_invalid_cases(changes: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        Case.model_validate(formal(**changes))


def test_a_case_without_an_instant_is_invalid() -> None:
    case = formal()
    del case["reference_instant"]
    with pytest.raises(ValidationError, match="reference_instant"):
        Case.model_validate(case)


INCOMPLETE = reading("in-period", missing=["period"], result=None)
FORBIDDEN = reading("total-price", violates="AD3", result=None)


@pytest.mark.parametrize(
    ("readings", "expected"),
    [
        ([reading("one")], NORTH),
        ([reading("one", result=OUTCOMES["empty"])], OUTCOMES["empty"]),
        ([reading("one"), reading("two")], NORTH),  # same answer: not material
        ([reading("one"), FORBIDDEN], NORTH),  # an invalid reading is no reading
        ([FORBIDDEN, reading("one")], NORTH),
        (
            [reading("ordered"), reading("shipped", result=SOUTH)],
            OUTCOMES["ambiguous"],
        ),
        (  # one lacks a parameter, so its answer cannot be compared
            [reading("one"), INCOMPLETE],
            {"kind": "ambiguous", "readings": ["one", "in-period"]},
        ),
        ([INCOMPLETE], OUTCOMES["underspecified"]),
        ([FORBIDDEN], OUTCOMES["rejected"]),
        ([], OUTCOMES["uninterpretable"]),
    ],
)
def test_the_readings_give_the_expected_outcome(
    readings: list[Any], expected: Any
) -> None:
    Case.model_validate(question(readings, expected))
    for kind in set(KINDS) - {expected["kind"]}:
        with pytest.raises(ValidationError):
            Case.model_validate(question(readings, OUTCOMES[kind]))


@pytest.mark.parametrize(
    ("readings", "expected", "why"),
    [
        ([reading("one")], SOUTH, "does not agree"),
        ([FORBIDDEN], {"kind": "rejected", "rule": "AD2"}, "does not agree"),
        ([INCOMPLETE], {"kind": "underspecified", "missing": ["x"]}, "does not agree"),
        (
            [reading("a"), reading("b", result=SOUTH)],
            {"kind": "ambiguous", "readings": ["a", "c"]},
            "does not agree",
        ),
        ([reading("one"), INCOMPLETE], NORTH, "call for ambiguous"),
        ([reading("one"), reading("one")], NORTH, "repeated"),
        ([reading("one", result=None)], NORTH, "a result is stated exactly"),
        ([reading("one", missing=["period"])], NORTH, "a result is stated exactly"),
        ([reading("one", assumptions=["2024"])], NORTH, "not authorised"),
    ],
)
def test_readings_that_do_not_hold_together(
    readings: list[Any], expected: Any, why: str
) -> None:
    with pytest.raises(ValidationError, match=why):
        Case.model_validate(question(readings, expected))


def test_an_authorised_default_completes_a_reading() -> None:
    assumed = reading("this-year", assumptions=["period = 2024"])
    case = question([assumed], NORTH, authorised_defaults=["period = 2024"])
    Case.model_validate(case)


@pytest.mark.parametrize(
    "changes",
    [
        {"need": "nope"},
        {"supported": False},
        {"expected": OUTCOMES["empty"]},
        {"also": ["SEM-SCD"], "difficulty": 2},
        {"spec": ["3.2"]},
    ],
    ids=str,
)
def test_a_case_that_the_matrix_does_not_call_for(changes: dict[str, Any]) -> None:
    assert len(case_problems(Case.model_validate(formal(**changes)))) == 1


# --------------------------------------------------------------------------
# Verdicts and reports
# --------------------------------------------------------------------------


def test_the_verdict_of_every_pair() -> None:
    """Total, and never kinder than the outcome: only a match is correct."""
    seen = set()
    expected_kinds = set(KINDS) - {"unsupported", "error"}
    for want, claimed, got in product(expected_kinds, (True, False), KINDS):
        for matched in (True, False) if want == got else (None,):
            v = verdict(want, claimed, got, matched)
            seen.add(v)
            assert (v in ("correct", "undeclared_support")) == (matched is True)
            assert (v == "error") == (got == "error")
            assert (v == "false_success") == (got in ANSWERS and want not in ANSWERS)
    assert seen == set(get_args(Verdict))


def test_a_result_of_each_kind_is_accepted() -> None:
    for r in (result(), REFUSAL, ACCEPTED_INVALID, REJECTED_INVALID):
        CaseResult.model_validate(r)


@pytest.mark.parametrize(
    "changes",
    [
        {"demo": True},
        {"verdict": "wrong_answer"},
        {"matched": None},  # same kind: say whether it matches
        {"matched": False},  # then the verdict is wrong_answer
        {"observed": OUTCOMES["empty"]},  # another kind matches nothing
        {"observed": OUTCOMES["unsupported"], "matched": None},
        {"expected": "error", "observed": OUTCOMES["error"]},
        {"expected": "rejected", "observed": {"kind": "rejected"}},  # no rule
        {"trial": 0},
    ],
    ids=str,
)
def test_invalid_results(changes: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        CaseResult.model_validate(result(**changes))


def test_a_report_round_trips_and_agrees_with_the_matrix() -> None:
    parsed = Report.model_validate(report())
    assert Report.model_validate_json(parsed.model_dump_json()) == parsed
    assert report_problems(parsed) == []
    assert parsed.rates.valid_recall == Rate(count=1, of=2)
    assert parsed.rates.false_refusal == Rate(count=1, of=2)
    assert parsed.rates.invalid_rejection == Rate(count=1, of=1)
    assert parsed.rates.false_success == Rate(count=1, of=2)


def test_refusing_everything_is_not_a_good_report() -> None:
    refused = result(
        observed=OUTCOMES["rejected"], matched=None, verdict="false_refusal"
    )
    rates = Report.model_validate(report(refused, REJECTED_INVALID)).rates
    assert rates.invalid_rejection == Rate(count=1, of=1)
    assert rates.false_refusal == Rate(count=1, of=1)
    assert rates.valid_recall == Rate(count=0, of=1)


LANGUAGE = {"provider": "p", "model_id": "m", "parameters": {"temperature": 0}}
SKIPPED = {"case_id": "AB-SEM-009", "reason": "timeout"}


@pytest.mark.parametrize(
    "changes",
    [
        {"results": []},
        {"results": [result(), result()]},
        {"results": [result(case_id="AB-DIS-001")]},
        {"track": "DIS"},
        {"complete": False},
        {"not_run": [SKIPPED]},  # then it is not complete
        {"not_run": [SKIPPED | {"case_id": "AB-SEM-001"}], "complete": False},
        {"not_run": [SKIPPED | {"reason": ""}], "complete": False},
        {"manifest": manifest(runtime_dirty=True)},
        {"manifest": manifest(spec_sha256="v0.26")},
        {"manifest": manifest(language_model=LANGUAGE)},  # not an NL run
        {"score": 0.9},  # no aggregate score
    ],
    ids=lambda c: next(iter(c)),
)
def test_invalid_reports(changes: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        Report.model_validate(report(**changes))


@pytest.mark.parametrize("rate", Rates.model_fields)
def test_no_rate_can_be_left_out_or_altered(rate: str) -> None:
    rates = report()["rates"]
    without = {k: v for k, v in rates.items() if k != rate}
    with pytest.raises(ValidationError):
        Report.model_validate(report(rates=without))
    if rate != "coverage":  # the matrix, not the results, gives the coverage
        with pytest.raises(ValidationError):
            Report.model_validate(report(rates=rates | {rate: {"count": 0, "of": 9}}))


def test_a_report_covers_one_known_track() -> None:
    with pytest.raises(ValidationError):
        Report.model_validate(report() | {"track": "ALL"})


def test_a_report_may_be_partial_and_says_so() -> None:
    Report.model_validate(report(not_run=[SKIPPED], complete=False))


def test_coverage_is_the_one_of_the_matrix() -> None:
    rates = report()["rates"] | {"coverage": {"count": 1, "of": 1}}
    assert report_problems(Report.model_validate(report(rates=rates)))


def test_the_closed_track_has_no_report() -> None:
    told = result(case_id="AB-NL-001")
    nl = report(told, track="NL", manifest=manifest(language_model=LANGUAGE))
    assert "closed" in report_problems(Report.model_validate(nl))[0]
