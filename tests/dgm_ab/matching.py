"""When an observed outcome is the expected one, and how far a wrong answer is.

The rules are those of *Matching* in ``docs/reference/dgm-benchmark.md``.  This
module compares two outcomes and nothing else: it does not import ``sqldim``.
"""

from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

from tests.dgm_ab.schema import (
    Ambiguous,
    Column,
    Empty,
    Rejected,
    Successful,
    Underspecified,
    Uninterpretable,
)

Row = tuple[Any, ...]

# --------------------------------------------------------------------------
# Equality
# --------------------------------------------------------------------------


def _same_columns(a: Successful | Empty, b: Successful | Empty) -> bool:
    return [(c.name, c.type) for c in a.columns] == [
        (c.name, c.type) for c in b.columns
    ]


def _near(column: Column, a: Any, b: Any) -> bool:
    if a is None or b is None or column.tolerance is None:
        return bool(a == b)
    return bool(abs(a - b) <= Decimal(column.tolerance))


def _pairs_up(near: Callable[[Row, Row], bool], a: list[Row], b: list[Row]) -> bool:
    """Whether each row of *a* has its own row of *b* (augmenting paths).

    Taking the first near row would be wrong.  With a tolerance of 0.1, the rows
    1.1 and 1.0 match 1.1 and 1.2, but not if 1.1 takes the only partner of 1.0.
    """
    taken: dict[int, int] = {}

    def place(i: int, tried: set[int]) -> bool:
        for j, row in enumerate(b):
            if j not in tried and near(a[i], row):
                tried.add(j)
                if j not in taken or place(taken[j], tried):
                    taken[j] = i
                    return True
        return False

    return len(a) == len(b) and all(place(i, set()) for i in range(len(a)))


def _same_rows(expected: Successful, observed: Successful) -> bool:
    a, b = expected.values, observed.values

    def near(x: Row, y: Row) -> bool:
        return all(map(_near, expected.columns, x, y))

    if expected.ordered:
        return len(a) == len(b) and all(map(near, a, b))
    exact = [i for i, c in enumerate(expected.columns) if c.tolerance is None]
    if len(exact) == len(expected.columns):
        return Counter(a) == Counter(b)
    groups: dict[Row, tuple[list[Row], list[Row]]] = defaultdict(lambda: ([], []))
    for side, rows in enumerate((a, b)):
        for row in rows:
            groups[tuple(row[i] for i in exact)][side].append(row)
    return all(_pairs_up(near, *both) for both in groups.values())


def matches(expected: Any, observed: Any) -> bool | None:
    """Whether two outcomes of one kind are equal; ``None`` if the kinds differ."""
    if expected.kind != observed.kind:
        return None
    if getattr(expected, "partial", False) != getattr(observed, "partial", False):
        return False
    match expected:
        case Successful():
            return _same_columns(expected, observed) and _same_rows(expected, observed)
        case Empty():
            return _same_columns(expected, observed)
        case Rejected():
            return expected.rule is not None and expected.rule == observed.rule
        case Ambiguous():
            return set(expected.readings) == set(observed.readings)
        case Underspecified():
            return set(expected.missing) == set(observed.missing)
        case Uninterpretable():
            return set(expected.terms) == set(observed.terms)
    raise ValueError(f"{expected.kind} is never expected")


# --------------------------------------------------------------------------
# Difference
# --------------------------------------------------------------------------

_NUMERIC = ("integer", "decimal", "real")


@dataclass(frozen=True)
class Difference:
    """How a wrong answer differs from the expected one, row by row.

    ``absolute`` and ``relative`` are the largest errors of any number in the
    paired rows, and ``None`` when no two numbers could be compared.  An
    expected 0 has no relative error.
    """

    missing_rows: int = 0
    extra_rows: int = 0
    wrong_cells: int = 0
    nulls_lost: int = 0  # NULL was expected, and a value was given
    nulls_added: int = 0
    absolute: Decimal | None = None
    relative: Decimal | None = None

    @property
    def only_the_order(self) -> bool:
        """Every row is there and right, so a wrong answer has them out of order."""
        return not (self.missing_rows or self.extra_rows or self.wrong_cells)


def _paired(
    expected: Successful, observed: Sequence[Row]
) -> tuple[list[tuple[Row, Row]], int, int] | None:
    """The pairs of rows with one key, the rows missing and the rows too many.

    Without keys only two single rows can be paired.  A key that the observed
    answer repeats is not compared, because no copy is *the* row.
    """
    if not expected.keys:
        both = expected.values, list(observed)
        single = len(both[0]) == len(both[1]) == 1
        return ([(both[0][0], both[1][0])], 0, 0) if single else None
    found: dict[Row, list[Row]] = defaultdict(list)
    for row in observed:
        found[expected.key_of(row)].append(row)
    wanted = {expected.key_of(row): row for row in expected.values}
    pairs = [
        (row, found[k][0]) for k, row in wanted.items() if len(found.get(k, ())) == 1
    ]
    missing = sum(k not in found for k in wanted)
    return pairs, missing, len(observed) - (len(wanted) - missing)


def _errors(
    columns: Sequence[Column], pairs: Sequence[tuple[Row, Row]]
) -> list[tuple[Decimal, Decimal | None]]:
    out = []
    for a, b in pairs:
        for column, x, y in zip(columns, a, b):
            if column.type in _NUMERIC and x is not None and y is not None:
                gap = abs(Decimal(y) - Decimal(x))
                out.append((gap, gap / abs(Decimal(x)) if x else None))
    return out


def _in_pairs(columns: Sequence[Column], pairs: Sequence[tuple[Row, Row]]) -> Any:
    """The cell-level fields of a :class:`Difference`."""
    cells = [(c, x, y) for a, b in pairs for c, x, y in zip(columns, a, b)]
    errors = _errors(columns, pairs)
    relative = [r for _, r in errors if r is not None]
    return {
        "wrong_cells": sum(not _near(c, x, y) for c, x, y in cells),
        "nulls_lost": sum(x is None and y is not None for _, x, y in cells),
        "nulls_added": sum(x is not None and y is None for _, x, y in cells),
        "absolute": max((a for a, _ in errors), default=None),
        "relative": max(relative, default=None),
    }


def difference(
    expected: Successful | Empty, observed: Successful | Empty
) -> Difference | None:
    """The difference of two answers; ``None`` if their rows cannot be paired."""
    if not _same_columns(expected, observed):
        return None
    rows = observed.values if isinstance(observed, Successful) else []
    if isinstance(expected, Empty):
        return Difference(extra_rows=len(rows))
    if not rows:
        return Difference(missing_rows=len(expected.rows))
    paired = _paired(expected, rows)
    if paired is None:
        return None
    pairs, missing, extra = paired
    cells = _in_pairs(expected.columns, pairs)
    return Difference(missing_rows=missing, extra_rows=extra, **cells)
