"""A period that the question names, and the dates that it takes (§11.3, D67).

The temporal agent says that the words name a period and quotes them.  The dates
are values like any other: the entity agent quotes them, and code reads them.  So
code, and not a language model, says whether a period has its dates.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from typing import NamedTuple, Protocol

from sqldim.core.query.dgm.runtime._values import occurs, squash

__all__ = [
    "HOW_TO_STATE",
    "Filter",
    "is_dated",
    "is_grouping",
    "period_words",
    "stated_filters",
    "undated_period",
]

HOW_TO_STATE = (
    "state its first day and the day after its last, for example: "
    "from 2024-04-01 and before 2024-07-01"
)
"""The form that is exact for a date and for an instant."""

_GROUPS_BY = re.compile(r"(?:for )?(?:by|per|each|every) (.+)")
_DAY = re.compile(r"\d{4}-\d{2}-\d{2}(?!\d)")


class Filter(NamedTuple):
    """A value that the user stated for a property."""

    ref: str
    op: str
    words: str
    value: object


class _Value(Protocol):
    """A mention of the entity agent, or its grounded form."""

    @property
    def ref(self) -> object: ...
    @property
    def op(self) -> str: ...
    @property
    def words(self) -> str: ...
    @property
    def value(self) -> object: ...


def stated_filters(values: Iterable[_Value]) -> list[Filter]:
    return [Filter(str(v.ref), v.op, v.words, v.value) for v in values]


def _get(temporal: object, name: str) -> object:
    if isinstance(temporal, Mapping):
        return temporal.get(name)
    return getattr(temporal, name, None)


def period_words(temporal: object) -> str | None:
    """The words of the period that the question names; ``None`` if it names none."""
    if _get(temporal, "window_type") != "PERIOD":
        return None
    return str(_get(temporal, "words") or "the period")


def is_dated(period: str, filters: Iterable[Filter]) -> bool:
    """Whether the words of *period* hold some property between two dates, or at one.

    A date that stands elsewhere in the question is about something else.
    """
    ops: dict[str, set[str]] = {}
    for ref, op, words, value in filters:
        day = isinstance(value, str) and _DAY.match(value)
        if day and occurs(words, period):
            ops.setdefault(ref, set()).add(op)
    return any("=" in o or (o & {">", ">="} and o & {"<", "<="}) for o in ops.values())


def is_grouping(words: str, keys: Iterable[str]) -> bool:
    """Whether *words* only say that the result is grouped by one of *keys*.

    "By month" limits nothing.  "By month in the period" says more, and "the month"
    may be one month, so they stay the words of a period.
    """
    said = _GROUPS_BY.fullmatch(squash(words))
    return said is not None and said[1] in {squash(k) for k in keys}


def undated_period(temporal: object, filters: Iterable[Filter]) -> str | None:
    """The words of a period that has no dates; ``None`` if there is none."""
    period = period_words(temporal)
    return None if period is None or is_dated(period, filters) else period
