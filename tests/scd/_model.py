"""What a sequence of SCD loads must store, in plain Python.

Written from ``docs/reference/scd_processors.md`` and the decisions of #271,
#273, #275, #277, #279 and #288.  It imports nothing from ``sqldim``.

A dimension is a dict from the key to its versions, oldest first, and a version
is a dict of values.  Every row has the columns ``id``, ``a``, ``b``, ``n`` and
``seq``; ``seq`` is never tracked.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from typing import Any

Row = dict[str, Any]
Counts = tuple[int, int, int]
"""The keys inserted, changed and left as they were."""


class Refused(Exception):
    """The batch has a row without a key, or gives one key different rows.

    Nothing of it is stored.
    """


def _new(row: Row) -> Row:
    return dict(row)


def _overwrite(columns: Sequence[str]) -> Callable[[list[Row], Row], bool]:
    def apply(versions: list[Row], row: Row) -> bool:
        changed = [c for c in columns if versions[-1][c] != row[c]]
        versions[-1].update({c: row[c] for c in changed})
        return bool(changed)

    return apply


def _version(columns: Sequence[str]) -> Callable[[list[Row], Row], bool]:
    def apply(versions: list[Row], row: Row) -> bool:
        changed = any(versions[-1][c] != row[c] for c in columns)
        if changed:
            versions.append(dict(row))
        return changed

    return apply


def _rotate(versions: list[Row], row: Row) -> bool:
    now, changed = versions[-1], False
    for c in ("a", "b", "n"):
        if now[c] != row[c]:
            now[f"old_{c}"], now[c], changed = now[c], row[c], True
    return changed


def _new_with_previous(row: Row) -> Row:
    return {**row, "old_a": None, "old_b": None, "old_n": None}


def _hybrid(versions: list[Row], row: Row) -> bool:
    """``a`` is overwritten in the current version; ``b`` and ``n`` make one."""
    return _version("bn")(versions, row) or _overwrite("a")(versions, row)


def _new_bag(row: Row) -> Row:
    return {**{c: row[c] for c in ("id", "a", "b", "n")}, "was": None}


def _bag(versions: list[Row], row: Row) -> bool:
    """The attributes are one JSON; a version also holds the one before it."""
    old = {c: versions[-1][c] for c in "abn"}
    if all(old[c] == row[c] for c in "abn"):
        return False
    versions.append({**_new_bag(row), "was": old})
    return True


def _new_pointing(row: Row) -> Row:
    return {**row, "now": (row["b"], row["n"])}


def _pointing(versions: list[Row], row: Row) -> bool:
    """Type 5: the current version also points at the profile of the last load."""
    changed = _version("abn")(versions, row)
    versions[-1]["now"] = (row["b"], row["n"])
    return changed


RULES: dict[str, tuple[Callable[[Row], Row], Callable[[list[Row], Row], bool]]] = {
    "type1": (_new, _overwrite("abn")),
    "type2": (_new, _version("abn")),
    "metadata": (_new_bag, _bag),
    "type3": (_new_with_previous, _rotate),
    "type4": (_new, _version("abn")),
    "type5": (_new_pointing, _pointing),
    "type6": (_new, _hybrid),
}


class Model:
    def __init__(self, kind: str) -> None:
        self.new, self.apply = RULES[kind]
        # The metadata variant reads only the columns it stores, so two rows that
        # differ in ``seq`` are equal to it.  The other tables store ``seq``.
        self.unread = {"seq"} if kind == "metadata" else set()
        self.versions: dict[Any, list[Row]] = {}

    def load(self, rows: Sequence[Row]) -> Counts:
        """Apply one batch, or raise :class:`Refused` and change nothing."""
        batch: dict[Any, Row] = {}
        for given in rows:
            row = {c: v for c, v in given.items() if c not in self.unread}
            if row["id"] is None or batch.setdefault(row["id"], row) != row:
                raise Refused
        inserted = changed = 0
        for key, row in batch.items():
            if key not in self.versions:
                self.versions[key] = [self.new(row)]
                inserted += 1
            else:
                changed += self.apply(self.versions[key], row)
        return inserted, changed, len(batch) - inserted - changed


def latest(rows: Sequence[Row]) -> list[Row]:
    """``deduplicate_by="seq"``: the row of each key with the highest ``seq``."""
    kept: dict[Any, Row] = {}
    for row in rows:
        if row["id"] not in kept or kept[row["id"]]["seq"] < row["seq"]:
            kept[row["id"]] = row
    return list(kept.values())
