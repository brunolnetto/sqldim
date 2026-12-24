"""The metrics on results written by hand (issue #207).

No case here is part of the corpus, and no number says anything about a runtime.
"""

from __future__ import annotations

import re
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from pydantic import TypeAdapter, ValidationError

from tests.dgm_ab import matching, metrics, schema
from tests.dgm_ab.matching import Difference, difference, matches
from tests.dgm_ab.schema import (
    RATE_RULES,
    Case,
    Observed,
    Rate,
    Rates,
    Report,
    Successful,
    expected_kind,
)
from tests.dgm_ab.test_schema import OUTCOMES, formal, manifest

SEEN: TypeAdapter[Any] = TypeAdapter(Observed)


def answer(*rows: Any, types: str = "text decimal", **state: Any) -> Successful:
    """Columns ``a``, ``b``, … of *types*; ``real~0.1`` has a tolerance."""
    columns = []
    for name, kind in zip("abcdef", types.split()):
        kind, _, tolerance = kind.partition("~")
        columns.append({"name": name, "type": kind, "tolerance": tolerance or None})
    held = {"columns": columns, "rows": rows, **state}
    return Successful.model_validate(held)


# --------------------------------------------------------------------------
# Matching
# --------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("kind", "a", "b", "same"),
    [
        ("decimal", "1.0", "1.00", True),
        ("decimal", "0", "-0.0", True),
        ("decimal", "1.00", "1.01", False),
        ("real", "1e2", "100", True),
        ("real", "1.0", "1.0000000001", False),  # no tolerance is stated
        ("real~0.1", "1.0", "1.1", True),
        ("real~0.1", "1.0", "1.11", False),
        ("real~0.1", None, "0", False),
        ("integer", 0, None, False),
        ("integer", None, None, True),
        ("text", "North", "north", False),
        ("timestamp", "2024-01-01T00:00:00Z", "2023-12-31T21:00:00-03:00", True),
        ("timestamp", "2024-01-01T00:00:00Z", "2024-01-01T00:00:00-03:00", False),
    ],
)
def test_cells_compare_by_value(kind: str, a: Any, b: Any, same: bool) -> None:
    expected, observed = answer([a], types=kind), answer([b], types=kind.split("~")[0])
    assert matches(expected, observed) is same


@pytest.mark.parametrize(
    ("rows", "ordered", "same"),
    [
        ([["N", "1"], ["S", "2"]], True, True),
        ([["S", "2"], ["N", "1"]], False, True),
        ([["S", "2"], ["N", "1"]], True, False),
        ([["N", "1"]], False, False),
        ([["N", "1"], ["S", "2"], ["S", "2"]], False, False),  # a repeated row counts
        ([["N", "1"], ["N", "1"]], False, False),
    ],
)
def test_rows_compare_in_order_only_if_the_query_fixes_it(
    rows: Any, ordered: bool, same: bool
) -> None:
    expected = answer(["N", "1"], ["S", "2"], ordered=ordered)
    assert matches(expected, answer(*rows)) is same


def test_near_rows_are_paired_the_only_way_that_works() -> None:
    expected = answer(["x", "1.1"], ["x", "1.0"], types="text real~0.1")
    assert matches(expected, answer(["x", "1.1"], ["x", "1.2"], types="text real"))
    assert not matches(expected, answer(["x", "1.2"], ["x", "1.2"], types="text real"))
    assert not matches(expected, answer(["x", "1.1"], ["y", "1.2"], types="text real"))


def test_other_columns_are_another_answer() -> None:
    expected = answer(["N", "1"])
    assert not matches(expected, answer(["N", 1], types="text integer"))
    renamed = expected.model_copy(update={"columns": expected.columns[::-1]})
    assert not matches(expected, renamed)
    empty = SEEN.validate_python(OUTCOMES["empty"])
    assert matches(empty, empty) and not matches(empty, SEEN.validate_python(
        {"kind": "empty", "columns": [{"name": "v", "type": "integer"}]}
    ))  # fmt: skip


@pytest.mark.parametrize(
    ("kind", "field", "same", "other"),
    [
        ("rejected", "rule", "AD3", "AD2"),
        ("rejected", "rule", "AD3", None),
        ("ambiguous", "readings", ["shipped", "ordered"], ["ordered", "paid"]),
        ("underspecified", "missing", ["period"], ["period", "region"]),
        ("uninterpretable", "terms", ["weather"], ["churn"]),
    ],
)
def test_a_refusal_matches_for_its_reason(
    kind: str, field: str, same: Any, other: Any
) -> None:
    expected = SEEN.validate_python(OUTCOMES[kind])
    right = SEEN.validate_python({"kind": kind, field: same})
    assert matches(expected, right)
    assert not matches(expected, SEEN.validate_python({"kind": kind, field: other}))


def test_two_kinds_are_not_compared() -> None:
    seen = {kind: SEEN.validate_python(o) for kind, o in OUTCOMES.items()}
    for kind, expected in seen.items():
        if kind not in ("unsupported", "error"):
            others = [o for k, o in seen.items() if k != kind]
            assert {matches(expected, o) for o in others} == {None}
    with pytest.raises(ValueError, match="never expected"):
        matches(seen["error"], seen["error"])


def test_readings_agree_by_value() -> None:
    """A different spelling of one number does not make a question ambiguous."""
    from tests.dgm_ab.schema import Reading

    a, b, c = (
        Reading(id=name, query="Q", because="w", result=answer(["N", value]))
        for name, value in [("a", "10.5"), ("b", "10.50"), ("c", "10.51")]
    )
    assert expected_kind([a, b]) == "successful"
    assert expected_kind([a, c]) == "ambiguous"


def test_the_comparison_does_not_use_the_runtime() -> None:
    for module in (matching, schema):
        source = Path(str(module.__file__)).read_text(encoding="utf-8")
        assert not re.search(r"^\s*(from|import) sqldim", source, re.M)


# --------------------------------------------------------------------------
# How wrong an answer is
# --------------------------------------------------------------------------

THREE = answer(["N", "10"], ["S", "0"], ["W", None], keys=["a"])


@pytest.mark.parametrize(
    ("rows", "want"),
    [
        (
            [["W", None], ["S", "0"], ["N", "12.5"]],
            {"wrong_cells": 1, "absolute": Decimal("2.5"), "relative": Decimal("0.25")},
        ),
        (  # an expected 0 has no relative error; that of N is 0
            [["N", "10"], ["S", "4"], ["W", None]],
            {"wrong_cells": 1, "absolute": Decimal(4), "relative": Decimal(0)},
        ),
        (
            [["N", None], ["S", "0"], ["W", "0"]],
            {"wrong_cells": 2, "nulls_lost": 1, "nulls_added": 1, "absolute": 0},
        ),
        (
            [["N", "10"], ["E", "1"]],
            {"missing_rows": 2, "extra_rows": 1, "absolute": 0, "relative": 0},
        ),
        (  # fan-out: neither N is the row of N
            [["N", "5"], ["N", "5"], ["S", "0"], ["W", None]],
            {"extra_rows": 1, "absolute": 0},
        ),
    ],
)
def test_the_difference_of_two_answers(rows: Any, want: dict[str, Any]) -> None:
    assert difference(THREE, answer(*rows)) == Difference(**want)


def test_the_difference_when_there_is_little_to_pair() -> None:
    empty = SEEN.validate_python(
        {"kind": "empty", "columns": [c.model_dump() for c in THREE.columns]}
    )
    assert difference(THREE, empty) == Difference(missing_rows=3)
    assert difference(empty, THREE) == Difference(extra_rows=3)
    one, two = answer(["N", "10"]), answer(["N", "9"], ["S", "1"])
    assert difference(one, answer(["N", "9"])) == Difference(
        wrong_cells=1, absolute=Decimal(1), relative=Decimal("0.1")
    )
    assert difference(one, two) is None  # no keys, and more than one row
    assert difference(one, answer(["N", 1], types="text integer")) is None


def test_rows_out_of_order_are_said_to_be_so() -> None:
    expected = answer(["N", "1"], ["S", "2"], keys=["a"], ordered=True)
    swapped = answer(["S", "2"], ["N", "1"])
    found = difference(expected, swapped)
    assert found is not None and found.only_the_order
    text = metrics.render(run([case(1, expected)], [swapped]), [case(1, expected)])
    assert "| all there, in the wrong order | 0 |" in text
    assert not Difference(wrong_cells=1).only_the_order


def test_keys_tell_the_rows_apart() -> None:
    for keys, why in [(["z"], "no such columns"), (["a"], "repeated")]:
        with pytest.raises(ValidationError, match=why):
            answer(["N", "1"], ["N", "2"], keys=keys)
    answer(["N", "1"], ["N", "2"], keys=["a", "b"])


# --------------------------------------------------------------------------
# Rates
# --------------------------------------------------------------------------

RIGHT = answer(["North", "10.50"], keys=["a"])
WRONG = answer(["North", "21.00"])
WITH_NULL = answer(["North", None])


def case(number: int, expected: Any = RIGHT, **changes: Any) -> Case:
    told = expected if isinstance(expected, dict) else expected.model_dump()
    return Case.model_validate(
        formal(id=f"AB-SEM-{number:03d}", expected=told, **changes)
    )


CORPUS = [
    case(1),
    case(2),
    case(3, WITH_NULL),
    case(4, capability="SEM-REPEAT"),
    case(5, OUTCOMES["rejected"]),
    case(6, OUTCOMES["rejected"]),
    case(7, supported=False),
    case(8, supported=False),
    case(9, OUTCOMES["rejected"], supported=False),
]
RUN = [
    RIGHT,  # correct
    WRONG,  # wrong_answer
    WITH_NULL,  # correct
    OUTCOMES["error"],
    OUTCOMES["rejected"],  # correct
    RIGHT,  # false_success
    OUTCOMES["unsupported"],  # declared_gap
    WRONG,  # wrong_answer on a gap
    OUTCOMES["unsupported"],  # declared_gap
]


def run(corpus: list[Case], outcomes: list[Any], **changes: Any) -> Report:
    seen = [SEEN.validate_python(o) if isinstance(o, dict) else o for o in outcomes]
    results = [metrics.judge(c, o) for c, o in zip(corpus, seen)]
    base = {
        "schema_version": "1",
        "run_id": "r1",
        "created_at": "2026-01-01T00:00:00Z",
        "track": "SEM",
        "system": "by hand",
        "manifest": manifest(),
        "results": results,
        "complete": True,
        "rates": Rates.of(Rate(count=1, of=2), results),
    }
    return Report.model_validate(base | changes)


def all_rates(corpus: list[Case], outcomes: list[Any]) -> dict[str, tuple[int, int]]:
    found = metrics.rates(metrics.scored(run(corpus, outcomes), corpus))
    return {name: (r.count, r.of) for name, r in found.items()}


def test_every_rate() -> None:
    assert all_rates(CORPUS, RUN) == {
        "valid_recall": (2, 4),
        "false_refusal": (0, 4),
        "invalid_rejection": (1, 2),
        "false_success": (1, 3),
        "answer_precision": (2, 5),
        "refusal_accuracy": (3, 3),
        "wrong_on_gap": (1, 3),
        "error": (1, 9),
    }


def test_the_report_states_the_same_rates() -> None:
    report = run(CORPUS, RUN)
    found = metrics.rates(metrics.scored(report, CORPUS))
    stated = {n: getattr(report.rates, n) for n in Rates.model_fields}
    del stated["coverage"]
    assert stated.items() <= found.items()


@pytest.mark.parametrize(
    ("outcome", "worst"),
    [
        (OUTCOMES["rejected"], ("valid_recall", (0, 4))),
        (OUTCOMES["unsupported"], ("valid_recall", (0, 4))),
        (RIGHT, ("false_success", (3, 3))),
        (OUTCOMES["error"], ("error", (9, 9))),
    ],
    ids=["reject-all", "decline-all", "answer-all", "break-always"],
)
def test_one_reply_to_everything_is_never_good(
    outcome: Any, worst: tuple[str, tuple[int, int]]
) -> None:
    found = all_rates(CORPUS, [outcome] * len(CORPUS))
    assert found[worst[0]] == worst[1]


def test_an_undeclared_success_is_a_right_answer_but_no_recall() -> None:
    found = all_rates([case(1, supported=False)], [RIGHT])
    assert found["answer_precision"] == (1, 1)
    assert found["valid_recall"] == (0, 0)


def test_a_refusal_for_the_wrong_reason_is_not_accurate() -> None:
    due = [case(1, OUTCOMES["rejected"]), case(2, supported=False)]
    wrong = [OUTCOMES["unsupported"], OUTCOMES["rejected"]]
    assert all_rates(due, wrong)["refusal_accuracy"] == (0, 2)
    assert all_rates(due, wrong[::-1])["refusal_accuracy"] == (2, 2)


def test_the_parts_of_a_corpus() -> None:
    results = metrics.scored(run(CORPUS, RUN), CORPUS)
    recall = {
        part: {
            name: (r["valid_recall"].count, r["valid_recall"].of)
            for name, r in metrics.by_part(results, part).items()
        }
        for part in metrics.PARTS
    }
    assert recall == {
        "Family": {"aggregation": (2, 3), "paths": (0, 1)},
        "Difficulty": {"level 1": (2, 4)},
        "Support": {"supported": (2, 4), "declared gap": (0, 0)},
        "Paths": {"exercises a path": (0, 1)},
        "NULL": {"the answer holds a NULL": (1, 1)},
    }


def test_a_case_that_also_uses_a_path_is_on_a_path() -> None:
    mixed = case(1, also=["SEM-REPEAT"], difficulty=2)
    parts = {name: part(mixed) for name, part in metrics.PARTS.items()}
    assert (parts["Family"], parts["Paths"]) == ("aggregation", "exercises a path")


def test_what_was_due_and_what_came() -> None:
    seen = metrics.confusion(metrics.scored(run(CORPUS, RUN), CORPUS))
    assert seen["rejected", "successful"] == 1
    assert seen["unsupported", "unsupported"] == 2
    assert sum(seen.values()) == len(CORPUS)


# --------------------------------------------------------------------------
# A report and its corpus
# --------------------------------------------------------------------------


def test_a_report_that_does_not_follow_from_its_corpus() -> None:
    report = run(CORPUS, RUN)
    assert metrics.corpus_problems(report, CORPUS) == []
    changed = [case(1, WRONG), *CORPUS[1:]]
    revised = [case(1, revision=2), *CORPUS[1:]]
    for corpus in (changed, revised):
        [problem] = metrics.corpus_problems(report, corpus)
        assert "AB-SEM-001, trial 1, does not follow" in problem
    [gone] = metrics.corpus_problems(report, CORPUS[1:])
    assert "not in the corpus" in gone
    [silent] = metrics.corpus_problems(report, [*CORPUS, case(10)])
    assert silent == "AB-SEM-010 is neither run nor listed as not run"
    with pytest.raises(ValueError, match="AB-SEM-010"):
        metrics.render(report, [*CORPUS, case(10)])


def test_a_case_that_was_not_run_is_shown() -> None:
    skipped = [{"case_id": "AB-SEM-010", "reason": "no fixture"}]
    report = run(CORPUS, RUN, not_run=skipped, complete=False)
    text = metrics.render(report, [*CORPUS, case(10)])
    assert "9 cases run, 1 not run" in text
    assert "| AB-SEM-010 | no fixture |" in text


def test_the_report_in_words() -> None:
    text = metrics.render(run(CORPUS, RUN), CORPUS)
    for name in RATE_RULES:
        assert f"`{name}`" in text
    assert "| all | 2 of 4 (50.0%) | 0 of 4 (0.0%) |" in text
    assert "| declared gap | 0 of 0 | 0 of 0 |" in text  # no rate, not 0%
    assert (
        "| AB-SEM-002 | 1 | 0 missing, 0 extra | 1 | 0 lost, 0 added | 10.50 | 1 |"
        in text
    )
    assert "score" not in text
