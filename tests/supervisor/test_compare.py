"""When two answers are equal, and what is asked when they are not (D58)."""

from __future__ import annotations

from decimal import Decimal
from typing import Any

import pytest

from sqldim.core.query.dgm.nl.pipeline._schemas import QueryCandidate, ResultPayload
from sqldim.core.query.dgm.nl.supervisor._compare import (
    AskReason,
    ask_back,
    same_answer,
    table,
)
from sqldim.core.query.dgm.nl.supervisor._types import CallStatus, ToolErrorKind

REGION, ID = {"key": "Customer.region"}, {"key": "Customer.id"}
TOTAL = {"aggregate": "SUM", "of": "Sale.revenue"}
MEAN = {"aggregate": "AVG", "of": "Sale.revenue"}


def answer(columns: dict[str, Any], *rows: list[Any]) -> Any:
    result = ResultPayload.model_validate(
        {"mode": "PROCEED", "columns": list(columns), "rows": rows, "chunk_size": None}
    )
    return table({"columns": columns}, result)


def by_region(*rows: list[Any]) -> Any:
    return answer({"region": REGION, "total": TOTAL}, *rows)


N, S = ["North", 1.0], ["South", 2.0]


class TestSameAnswer:
    @pytest.mark.parametrize(
        ("a", "b"),
        [
            (by_region(N, S), by_region(S, N)),
            (by_region(), by_region()),
            (by_region(["North", 0.1 + 0.2]), by_region(["North", 0.3])),
            (by_region(["North", None]), by_region(["North", None])),
            (by_region(["North", float("nan")]), by_region(["North", float("nan")])),
            (by_region(N), answer({"n": TOTAL, "r": REGION}, [1.0, "North"])),
            (by_region(N), answer({"region": REGION, "mean": MEAN}, N)),
        ],
        ids="order empty rounding null nan column-names function".split(),
    )
    def test_equal(self, a: Any, b: Any) -> None:
        assert same_answer(a, b) and same_answer(b, a)

    @pytest.mark.parametrize(
        ("a", "b"),
        [
            (by_region(N), by_region(N, S)),
            (by_region(N), by_region(["South", 1.0])),
            (by_region(["North", 1.0]), by_region(["North", 1.00000001])),
            (by_region(["North", 0.0]), by_region(["North", None])),
            (by_region(["North", 10**16]), by_region(["North", 10**16 + 1])),
            (
                by_region(["North", Decimal("1.00")]),
                by_region(["North", Decimal("1.01")]),
            ),
            (by_region(["North", 1]), by_region(["North", 1.0])),
            (by_region(N), answer({"id": ID, "total": TOTAL}, N)),
            (by_region(N), answer({"r": REGION, "a": TOTAL, "b": MEAN}, [*N, 1.0])),
            (by_region(N, N), by_region(N, N)),
        ],
        ids="rows key value null integer decimal type grouping width repeated".split(),
    )
    def test_different(self, a: Any, b: Any) -> None:
        assert not same_answer(a, b) and not same_answer(b, a)


def reading(
    fn: str = "SUM", route: str = "placed", key: str = "region", value: str = "N"
) -> QueryCandidate:
    point = {
        "skeleton": [["Customer", "Sale"], [route], [], [], None],
        "parameters": {"Customer.region =": value},
        "columns": {
            "k": {"key": f"Customer.{key}"},
            "v": {"aggregate": fn, "of": "Sale.revenue"},
        },
    }
    text = f"{fn} by {key} through {route} for {value}"
    return QueryCandidate(
        candidate_id=text,
        spec={},
        description=text,
        band_coverage=[],
        cost_estimate=1.0,
        point=point,
    )


class TestQuestionBack:
    @pytest.mark.parametrize(
        ("other", "about"),
        [
            (reading(fn="AVG"), "function"),
            (reading(route="paid"), "relation"),
            (reading(key="id"), "grouping"),
            (reading(value="S"), "value"),
            (reading(fn="AVG", route="paid"), "function"),  # the order on a tie
            (reading(), None),
        ],
    )
    def test_the_part_that_differs_is_asked(
        self, other: QueryCandidate, about: str | None
    ) -> None:
        asked = ask_back(AskReason.ANSWERS_DIFFER, [reading(), other])
        assert asked.context["about"] == about
        assert (about or "they differ in") in asked.message or about is None

    def test_the_answer_must_leave_the_fewest_readings(self) -> None:
        """Three routes and two functions: the route leaves two, not three."""
        every = [reading(fn, r) for fn in ("SUM", "AVG") for r in ("a", "b", "c")]
        assert ask_back(AskReason.ANSWERS_DIFFER, every).context["about"] == "relation"

    def test_it_carries_the_readings_and_no_rows(self) -> None:
        asked = ask_back(AskReason.NOT_COMPARED, [reading(), reading(fn="AVG")])
        assert asked.kind is ToolErrorKind.NEEDS_CLARIFICATION
        assert asked.status is CallStatus.REJECTED
        assert set(asked.context) == {"reason", "about", "options"}
        assert set(asked.context["options"][0]) == {
            "candidate_id",
            "description",
            "cost_estimate",
        }

    def test_a_reading_whose_parts_are_not_known(self) -> None:
        unknown = reading().model_copy(update={"point": None})
        asked = ask_back(AskReason.NOT_COMPARED, [unknown, reading()])
        assert asked.context["about"] is None
