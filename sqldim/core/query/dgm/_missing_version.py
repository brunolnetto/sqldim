"""A fact whose entity has no version at the instant read (§2.5, D60).

``version(T, key, t)`` may not exist.  ``node_resolution`` says what happens to
the tuple: ``LAX`` drops it and ``STRICT`` rejects the query.  Neither is a
default.  While no version is missing the two agree, so a query that states
none is answered; when one is missing it is rejected and told to choose.

A fact whose reference is NULL refers to no entity: no version is missing, and
its tuple is kept with the dimension bound to NULL.

A tuple is *reached* when the conditions that do not read the dimension accept
it.  The check is one ``CASE`` over the whole condition: as a conjunct of its
own, it could be evaluated after the optimizer had dropped the tuple, because a
condition on the dimension discards the NULLs of an outer join.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Sequence
from dataclasses import dataclass

from sqldim.exceptions import SemanticError

__all__ = [
    "LAX",
    "STRICT",
    "MissingVersion",
    "VersionGuard",
    "guarded_where",
    "missing_version",
]

STRICT, LAX, UNSTATED = "STRICT", "LAX", "UNSTATED"


class MissingVersion(SemanticError):
    """A fact refers to an entity that has no version at the instant read."""

    def __init__(self, alias: str, policy: str) -> None:
        self.alias = alias
        self.policy = policy
        choice = (
            "node_resolution=STRICT rejects the query"
            if policy == STRICT
            else "state node_resolution='LAX' to leave those facts out, or 'STRICT' "
            "to reject the query; neither is a default"
        )
        super().__init__(
            f"{alias!r}: a fact refers to an entity that has no version at the "
            f"instant read (§2.5); {choice}"
        )


@dataclass(frozen=True)
class VersionGuard:
    """What to do when *reference* of the fact finds no *key* in the dimension."""

    alias: str
    reference: str
    key: str
    policy: str = UNSTATED

    @property
    def missing(self) -> str:
        return f"{self.reference} IS NOT NULL AND {self.key} IS NULL"

    @property
    def present(self) -> str:
        return f"({self.reference} IS NULL OR {self.key} IS NOT NULL)"

    @property
    def fail(self) -> str:
        """A cast that fails with a tag; it reads the row, so it is not folded."""
        tag = f"{_TAG}[{self.alias}|{self.policy}] "
        return f"CAST(concat('{tag}', {self.reference}) AS BOOLEAN)"


_TAG = "sqldim-missing-version"
_TAG_RE = re.compile(rf"{_TAG}\[(\w+)\|(\w+)\]")


def missing_version(exc: BaseException) -> MissingVersion | None:
    """The typed error behind a backend error raised by a :class:`VersionGuard`."""
    m = _TAG_RE.search(str(exc))
    return None if m is None else MissingVersion(m[1], m[2])


_STRING = re.compile(r"'(?:[^']|'')*'")
_QUALIFIED = re.compile(r"\b([A-Za-z_]\w*)\s*\.\s*[A-Za-z_]\w*")
_BARE = re.compile(r"\b[A-Za-z_]\w*\b(?!\s*\()")
_WORDS = frozenset(
    "AND OR NOT NULL IS LIKE ILIKE IN BETWEEN TRUE FALSE DATE TIMESTAMP".split()
)


def _independent(sql: str, aliases: frozenset[str]) -> bool:
    """*sql* certainly reads none of *aliases*.  An unqualified name may."""
    text = _STRING.sub("''", sql)
    if aliases & set(_QUALIFIED.findall(text)):
        return False
    rest = _QUALIFIED.sub("", text)
    return {w.upper() for w in _BARE.findall(rest)} <= _WORDS


def _split(
    conjuncts: Iterable[str], aliases: frozenset[str]
) -> tuple[list[str], list[str]]:
    """The conditions that do not read *aliases*, and the others."""
    out: tuple[list[str], list[str]] = ([], [])
    for c in conjuncts:
        out[0 if _independent(c, aliases) else 1].append(c)
    return out


def guarded_where(
    conjuncts: Sequence[str], guards: Sequence[VersionGuard]
) -> str | None:
    """The Where condition of *conjuncts* under *guards*; ``None`` if there is none."""
    lax = [g for g in guards if g.policy == LAX]
    checks = [g for g in guards if g.policy != LAX]
    aliases = frozenset(g.alias for g in (*lax, *checks))
    reach, rest = _split(conjuncts, aliases)
    reach += [g.present for g in lax]
    if checks:
        rest = [_checked(reach, checks, rest)]
    return " AND ".join(reach + rest) or None


def _checked(reach: list[str], checks: list[VersionGuard], rest: list[str]) -> str:
    whens = [f"WHEN {' AND '.join([*reach, g.missing])} THEN {g.fail}" for g in checks]
    return f"CASE {' '.join(whens)} ELSE {' AND '.join(rest) or 'TRUE'} END"
