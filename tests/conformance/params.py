"""The algorithm of §8.15 *Parameter completeness*, for paths and orderings (#139).

:func:`characterize` reads a skeleton and ``Σ`` alone and returns what the
theorem promises: the finite list of slots, the domain of each, and conditions
whose conjunction holds exactly for ``Π_valid(q)``.  It never sees an assignment.
Written from the text of §8.15; nothing here imports ``sqldim``.

A skeleton is ``{"paths": [{"repeat": bool, "promote": bool}], "orderings":
[(fact, fact)]}`` and ``Σ`` is ``{"grain": {fact: kind}}``.  An assignment maps
slot names to values.  A slot that depends on another (§8.15 *Dependent slots*)
is in the assignment only where the other has the value that brings it.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any, NamedTuple

STRATEGIES = ("ALL", "SHORTEST", "K_SHORTEST", "MIN_WEIGHT")
MODES = ("SIMPLE", "TRAIL", "WALK")
POINT = ("BEFORE", "AFTER", "CONCURRENT")
ALLEN = tuple(
    "PRECEDES PRECEDED_BY MEETS MET_BY OVERLAPS OVERLAPPED_BY STARTS STARTED_BY "
    "DURING CONTAINS FINISHES FINISHED_BY EQUALS".split()
)

Assignment = Mapping[str, Any]
Condition = Callable[[Assignment], bool]


class Slot(NamedTuple):
    name: str
    domain: tuple | str
    """The values, or ``"nat"``, ``"nat or UNBOUNDED"``, ``"duration"``."""
    when: tuple[str, str] | None = None
    """``(slot, value)`` that brings this slot, or ``None``."""

    @property
    def finite(self) -> bool:
        return isinstance(self.domain, tuple)


def characterize(q: Mapping, sigma: Mapping) -> tuple[list[Slot], list[Condition]]:
    slots: list[Slot] = []
    conditions: list[Condition] = []
    for i, path in enumerate(q["paths"]):
        s, c = _path(f"p{i}", path)
        slots, conditions = slots + s, conditions + c
    for i, facts in enumerate(q["orderings"]):
        s, c = _ordering(f"o{i}", facts, sigma)
        slots, conditions = slots + s, conditions + c
    return slots, conditions


def _path(p: str, path: Mapping) -> tuple[list[Slot], list[Condition]]:
    kind, k = f"{p}.strategy", f"{p}.k"
    slots = [Slot(kind, STRATEGIES), Slot(k, "nat", (kind, "K_SHORTEST"))]
    conditions: list[Condition] = [lambda a: k not in a or a[k] >= 1]  # §3.3
    if path["promote"]:  # §3.5
        conditions.append(lambda a: a[kind] in ("SHORTEST", "MIN_WEIGHT"))
    if path["repeat"]:
        lo, hi, mode = (f"{p}.{s}" for s in ("min", "max", "mode"))
        slots += [Slot(lo, "nat"), Slot(hi, "nat or UNBOUNDED"), Slot(mode, MODES)]
        conditions += [
            lambda a: a[hi] is None or (a[hi] >= 1 and a[lo] <= a[hi]),  # R2
            lambda a: a[mode] != "WALK" or a[hi] is not None,  # R4
        ]
    return slots, conditions


def _ordering(o: str, facts: tuple, sigma: Mapping) -> tuple[list, list]:
    rel, tol = f"{o}.relation", f"{o}.tolerance"
    slots = [Slot(rel, POINT + ALLEN), Slot(tol, "duration", (rel, "CONCURRENT"))]
    conditions: list[Condition] = [lambda a: tol not in a or a[tol] >= 0]  # TO3
    if any(sigma["grain"][f] == "EVENT" for f in facts):  # Grain(f, EVENT)
        conditions.append(lambda a: a[rel] in POINT)
    return slots, conditions
