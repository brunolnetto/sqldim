"""Which reading of a case is the one that a system took? (AB-08, #208)

A case writes its readings in the notation of §5.1, and a system says in its own
form which question it answered or offers.  Both are brought here to one
:class:`Shape`: what is computed, by what, under which filter and over which edges,
each as a phrase.  Two shapes are the same question exactly if they are equal.

A query that this module cannot read whole has no shape, and so matches nothing.
Nothing here imports ``sqldim``.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

_FN = {"SUM": "total", "AVG": "average", "MIN": "lowest", "MAX": "highest"}


@dataclass(frozen=True)
class Shape:
    aggregates: frozenset[str]
    keys: frozenset[str]
    filters: frozenset[str] = frozenset()
    edges: frozenset[str] = frozenset()


def aggregate(fn: str, of: str) -> str:
    """``SUM`` of ``OrderLine.revenue`` is “total OrderLine revenue”."""
    if fn == "COUNT" and "." not in of:
        return f"number of {of} records"
    return f"{_FN[fn]} {key(of)}" if fn in _FN else f"number of {key(of)} values"


def key(ref: str) -> str:
    return ref.replace(".", " ").replace("_", " ")


def _literal(value: object) -> str:
    if isinstance(value, bool):
        return str(value).lower()
    return f"'{value}'" if isinstance(value, str) else str(value)


_NUMBER = re.compile(r"-?\d+(\.\d+)?")


def _condition(text: str) -> str:
    """A filter with its number in one spelling: ``1000.0`` is ``1000``."""
    head, _, literal = text.rpartition(" ")
    if not _NUMBER.fullmatch(literal):
        return text
    return f"{head} {Decimal(literal).normalize():f}"


# --------------------------------------------------------------------------
# From the notation of a case
# --------------------------------------------------------------------------

_ANCHOR = re.compile(r"Anchor\((\w+), (\w+)\)")
_JOIN = re.compile(
    r"PathJoin\((\w+), (?:VerbHop|BridgeHop)(⁻¹)?\((\w+), '(\w+)', (\w+)\), (\w+)\)"
)
_WHERE = re.compile(r"Where: ScalarPred\(PropRef\((\w+)\.(\w+)\), \((\S+) (.+)\)\)")
_KEYS = re.compile(r"GroupBy: \[ (.+) \]")
_AGG = re.compile(r"(?:Agg: )?\w+ := ([A-Z]+)\((\w+)(?:\.(\w+))?\)")
_ALIGNED = re.compile(r"\naligned on [\w.]+ with\n")


class _Parsed:
    """One question of a query, line by line; ``KeyError`` for a free alias and
    ``ValueError`` for a line that is not understood."""

    def __init__(self, text: str) -> None:
        self.type_of: dict[str, str] = {}
        self.columns: list[str] = []
        self.aggregates: list[str] = []
        self.keys: list[str] = []
        self.filters: list[str] = []
        self.edges: list[str] = []
        for line in text.splitlines():
            self._read(line.strip())

    def _read(self, line: str) -> None:
        for pattern, take in (
            (_ANCHOR, self._anchor),
            (_JOIN, self._join),
            (_WHERE, self._where),
            (_KEYS, self._group),
            (_AGG, self._aggregate),
        ):
            if found := pattern.fullmatch(line):
                take(*found.groups())
                return
        raise ValueError(line)

    def _ref(self, alias: str, prop: str | None = None) -> str:
        return ".".join(filter(None, (self.type_of[alias], prop)))

    def _anchor(self, type_: str, alias: str) -> None:
        self.type_of[alias] = type_

    def _join(
        self, near: str, back: str | None, a: str, label: str, b: str, far: str
    ) -> None:
        self.type_of[far] = b
        self.edges.append(f"{b} {label} {a}" if back else f"{a} {label} {b}")

    def _where(self, alias: str, prop: str, op: str, value: str) -> None:
        where = f"{key(self._ref(alias, prop))} {op} {value}"
        self.filters.append(_condition(where))

    def _group(self, refs: str) -> None:
        self.keys += [key(self._ref(*r.split("."))) for r in refs.split(", ")]

    def _aggregate(self, fn: str, alias: str, prop: str | None) -> None:
        self.aggregates.append(aggregate(fn, self._ref(alias, prop)))

    @property
    def shape(self) -> Shape:
        sets = (self.aggregates, self.keys, self.filters, self.edges)
        return Shape(*map(frozenset, sets))


@dataclass(frozen=True)
class Query:
    """A query of a case: its questions, and what its columns hold, in order."""

    shapes: frozenset[Shape]
    columns: tuple[str, ...]


def of_query(text: str) -> Query | None:
    """The shapes of a query, or ``None`` if a part of it is not understood."""
    try:
        parts = [_Parsed(p) for p in _ALIGNED.split(text)]
    except (KeyError, ValueError):
        return None
    aggregates = [a for p in parts for a in p.aggregates]
    return Query(
        frozenset(p.shape for p in parts), (*parts[0].keys, *aggregates)
    )  # fmt: skip


# --------------------------------------------------------------------------
# From what the system says
# --------------------------------------------------------------------------


def held(columns: Mapping[str, Mapping[str, str]]) -> dict[str, str]:
    """What each result column of an answered question holds, as a phrase."""
    return {
        name: key(c["key"]) if "key" in c else aggregate(c["aggregate"], c["of"])
        for name, c in columns.items()
    }


def of_point(point: Mapping[str, Any]) -> Shape:
    """The question that a result says it answers (§8.15): ``(q, π)`` as data."""
    columns = point["columns"].items()
    phrases = held(point["columns"])
    hops = [hop for _, path in point["skeleton"][1] for hop in path]
    filters = []
    for slot, value in point["parameters"].items():
        ref, _, op = slot.rpartition(" ")
        filters.append(_condition(f"{key(ref)} {op} {_literal(value)}"))
    return Shape(
        frozenset(phrases[n] for n, c in columns if "key" not in c),
        frozenset(phrases[n] for n, c in columns if "key" in c),
        frozenset(filters),
        frozenset(f"{a} {label} {b}" for a, label, b, _ in hops),
    )


def _phrases(text: str) -> frozenset[str]:
    """The parts of “A and B”.  A literal in quotes is never cut."""
    parts, quoted = [""], False
    for piece in re.split(r"('| and )", text):
        quoted ^= piece == "'"
        if piece == " and " and not quoted:
            parts.append("")
        else:
            parts[-1] += piece
    return frozenset(filter(None, parts))


def of_description(text: str) -> Shape | None:
    """The question of an option, from the words that the user is shown."""
    head, _, rest = text.partition("; ")
    middle, found, route = rest.rpartition("; through ")
    if not found:
        return None
    computed, _, by = head.partition(" for each ")
    only = middle.removeprefix("only where ")
    return Shape(
        _phrases(computed[:1].lower() + computed[1:]),
        _phrases(by),
        frozenset(map(_condition, () if only == "no filter" else _phrases(only))),
        frozenset(route.split(", ")),
    )


def named(
    wanted: Iterable[tuple[str, str]], shapes: Iterable[Shape]
) -> str | None:  # fmt: skip
    """The id of the query in *wanted*, ``(id, text)``, that is these questions."""
    seen = frozenset(shapes)
    for ident, text in wanted:
        query = of_query(text)
        if query is not None and query.shapes == seen:
            return ident
    return None
