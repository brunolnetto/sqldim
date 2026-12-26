"""The rules of the specification, computed without the runtime (AB-05, #205).

An expected answer is computed here from the rows of a fixture and from nothing
else.  This module imports only the standard library: no ``sqldim``, no database
and no SQL, so it cannot repeat a mistake of the planner or of DuckDB.  A row is
a ``dict``, money is ``Decimal``, and an instant is a ``datetime`` in UTC.

Each function is one rule, and its docstring names the section.  The functions
of ``sem_cases.py`` apply them, one per case.

=================  =========================================================
Family             Rules
=================  =========================================================
time and versions  :func:`valid`, :func:`version`, :func:`at_event`
NULL               :func:`compare`, :func:`negated`, :func:`exists`, :func:`forall`
aggregates         :func:`total`, :func:`mean`, :func:`ratio`, :func:`once`
grain, drill       :func:`grouped`, :func:`drill_across`
paths              :func:`instances`, :func:`traces`, :func:`least`
modes              :func:`eventually`, :func:`globally`, :func:`until`
windows            :func:`ranks`
=================  =========================================================
"""

from __future__ import annotations

import operator
from collections import defaultdict
from collections.abc import Callable, Hashable, Iterable, Iterator, Mapping, Sequence
from datetime import datetime
from decimal import Decimal
from typing import Any, NamedTuple

Row = Mapping[str, Any]
Shop = Mapping[str, Sequence[Row]]
"""The rows of every table of a fixture, by table name."""
Truth = bool | None
"""TRUE, FALSE or UNKNOWN."""

# --------------------------------------------------------------------------
# Time and versions
# --------------------------------------------------------------------------


def valid(row: Row, t: datetime) -> bool:
    """``valid(e, t)`` of §2.6: a half-open window, in which a NULL bound is open."""
    start, end = row["valid_from"], row["valid_to"]
    return (start is None or start <= t) and (end is None or t < end)


def version(rows: Iterable[Row], entity: str, key: object, t: datetime) -> Row | None:
    """``version(T, key, t)`` of §2.6; ``None`` when the entity has none."""
    found = [r for r in rows if r[entity] == key and valid(r, t)]
    if len(found) > 1:
        raise ValueError(f"{key} has {len(found)} versions at {t}")
    return found[0] if found else None


def at_event(rows: Iterable[Row], entity: str, fact: Row, event: str) -> Row:
    """The version that an AS_WAS hop reads from a durable key (§2.5)."""
    found = version(rows, entity, fact[entity], fact[event])
    if found is None:
        raise ValueError(f"no version of {fact[entity]} at {fact[event]}")
    return found


# --------------------------------------------------------------------------
# NULL and UNKNOWN (§4.1)
# --------------------------------------------------------------------------

_OPS: dict[str, Callable[[Any, Any], bool]] = {
    "=": operator.eq, "<": operator.lt, "<=": operator.le,
    ">": operator.gt, ">=": operator.ge,
}  # fmt: skip


def compare(left: Any, op: str, right: Any) -> Truth:
    """UNKNOWN when an operand is NULL."""
    return None if left is None or right is None else _OPS[op](left, right)


def negated(truth: Truth) -> Truth:
    return None if truth is None else not truth


def exists(truths: Iterable[Truth]) -> bool:
    """EXISTS: some position is TRUE.  UNKNOWN is no witness."""
    return any(t is True for t in truths)


def forall(truths: Iterable[Truth], vacuous: bool = False) -> bool:
    """FORALL: every position is TRUE, so UNKNOWN counts against it.  Over no
    position it is false, unless the query says ``on_empty = VACUOUS``."""
    seen = list(truths)
    return all(t is True for t in seen) if seen else vacuous


# --------------------------------------------------------------------------
# Aggregates (§4.2)
# --------------------------------------------------------------------------


def total(values: Iterable[Any]) -> Any:
    """SUM: NULL is left out, and the sum of nothing is NULL."""
    known = [v for v in values if v is not None]
    return sum(known[1:], known[0]) if known else None


def mean(values: Iterable[Any]) -> Decimal | None:
    """AVG: NULL is in neither the sum nor the count."""
    known = [Decimal(v) for v in values if v is not None]
    return sum(known, Decimal(0)) / len(known) if known else None


def ratio(a: Any, b: Any) -> Decimal | None:
    """Division: NULL when an operand is NULL or the divisor is 0 (§4.1)."""
    return None if a is None or not b else Decimal(a) / Decimal(b)


def once(rows: Iterable[Row], key: str) -> list[Row]:
    """ENTITIES: each instance once, however many paths reach it."""
    return list({r[key]: r for r in rows}.values())


def grouped(
    rows: Iterable[Any], key: Callable[[Any], Hashable]
) -> dict[Any, list[Any]]:
    """GroupBy: the rows of each key."""
    out: dict[Any, list[Any]] = defaultdict(list)
    for r in rows:
        out[key(r)].append(r)
    return dict(out)


def drill_across(
    *branches: tuple[Mapping[Any, tuple[Any, ...]], tuple[Any, ...]],
) -> dict[Any, tuple[Any, ...]]:
    """§5.2.2: each branch was aggregated on its own fact; align them on the key.

    A branch is its aggregates by key and what stands for a key it does not have:
    0 for a COUNT and NULL for any other aggregate (DA4).
    """
    keys = list(dict.fromkeys(k for found, _ in branches for k in found))
    return {
        k: tuple(v for found, absent in branches for v in found.get(k, absent))
        for k in keys
    }


# --------------------------------------------------------------------------
# Paths (§3.2, §3.3)
# --------------------------------------------------------------------------


class Path(NamedTuple):
    """One path instance: its nodes in order, the start first."""

    nodes: tuple[Any, ...]

    @property
    def end(self) -> Any:
        return self.nodes[-1]

    @property
    def hops(self) -> tuple[tuple[Any, Any], ...]:
        return tuple(zip(self.nodes, self.nodes[1:]))


Edges = Sequence[tuple[Any, Any]]


def _may_take(path: Path, edge: tuple[Any, Any], mode: str) -> bool:
    if mode == "SIMPLE":
        return edge[1] not in path.nodes
    return mode == "WALK" or edge not in path.hops


def _steps(path: Path, edges: Edges, mode: str) -> list[Path]:
    onward = [e for e in edges if e[0] == path.end and _may_take(path, e, mode)]
    return [Path((*path.nodes, target)) for _, target in onward]


def instances(
    edges: Edges, start: Any, low: int, high: int | None, mode: str = "SIMPLE"
) -> Iterator[Path]:
    """``Repeat(hop, low, high, mode)`` from *start*: every instance, once."""
    if mode == "WALK" and high is None:
        raise ValueError("WALK needs a bound (R4)")
    frontier, n = [Path((start,))], 0
    while frontier and (high is None or n <= high):
        if n >= low:
            yield from frontier
        frontier = [p for path in frontier for p in _steps(path, edges, mode)]
        n += 1


def traces(edges: Edges, start: Any) -> list[tuple[Any, ...]]:
    """The evaluation positions of each maximal SIMPLE path of one hop or more
    (§4.1, *Path semantics*).  The start is not a position."""
    whole = [
        p for p in instances(edges, start, 1, None) if not _steps(p, edges, "SIMPLE")
    ]
    return [p.nodes[1:] for p in whole]


def least(
    keys: Iterable[tuple[Any, ...]],
    k: int = 1,
    weight: Callable[[Any], float] | None = None,
) -> list[tuple[Any, ...]]:
    """The *k* least paths of §3.3.  A path is given by its entity keys; the order
    is (length, keys), after the weight when the strategy is MIN_WEIGHT."""

    def order(p: tuple[Any, ...]) -> tuple[Any, ...]:
        return (weight(p) if weight else 0, len(p), p)

    return sorted(keys, key=order)[:k]


# --------------------------------------------------------------------------
# Temporal modes over one trace (§4.1)
# --------------------------------------------------------------------------

Test = Callable[[Any], Truth]


def eventually(trace: Sequence[Any], phi: Test) -> bool:
    return any(phi(x) is True for x in trace)


def globally(trace: Sequence[Any], phi: Test) -> bool:
    return all(phi(x) is True for x in trace)


def until(trace: Sequence[Any], phi: Test, psi: Test) -> bool:
    """Strong: psi comes at some position, and phi holds at every one before it."""
    for x in trace:
        if psi(x) is True:
            return True
        if phi(x) is not True:
            return False
    return False


# --------------------------------------------------------------------------
# Windows (§5.2.3)
# --------------------------------------------------------------------------


def ranks(values: Sequence[Any]) -> list[int]:
    """RANK by descending value: ties share a rank, and a gap follows them."""
    return [1 + sum(other > v for other in values) for v in values]
