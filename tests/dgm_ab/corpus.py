"""The corpus as data: ``corpora/<track>.jsonl``, one case per line (AB-06, #206).

The definitions of ``sem_cases.py`` and ``dis_cases.py`` say what is asked and why.  This module adds
what the capability matrix says of each need, computes the expected answers with
the oracle and writes the file.  Regenerate it with::

    PYTHONPATH=. python -m tests.dgm_ab.corpus --write

A test fails when the file is stale, when a need has no case, or when a case
changed and its ``revision`` did not.
"""

from __future__ import annotations

import hashlib
import sys
from collections.abc import Iterable, Sequence
from datetime import date, datetime, timezone
from decimal import Decimal
from functools import cache
from pathlib import Path
from typing import Any

from tests.dgm_ab import dis_cases, fixtures, sem_cases
from tests.dgm_ab.capabilities import CAPABILITIES, Need
from tests.dgm_ab.schema import Case, Column
from tests.dgm_ab.sem_cases import Definition

CORPORA = Path(__file__).parent / "corpora"
CASES = {"SEM": sem_cases.CASES, "DIS": dis_cases.CASES}
VERSION = {"SEM": "4", "DIS": "2"}
"""Rises when a case is added, withdrawn or gets a new revision, and when what the
specification promises about one changes."""

REVISIONS: dict[str, int] = {}
"""The revision of every case that is no longer at its first."""

_NEEDS: dict[tuple[str, str], Need] = {
    (c.id, n.slug): n for c in CAPABILITIES for n in c.needs
}


def column(text: str) -> Column:
    """``name:type``, or ``name:real~tolerance``."""
    name, _, kind = text.partition(":")
    kind, _, tolerance = kind.partition("~")
    return Column(name=name, type=kind, tolerance=tolerance or None)  # type: ignore[arg-type]


def cell(kind: str, value: Any) -> Any:
    """A value as the schema holds it.  An instant without a zone is in UTC."""
    if value is None or kind in ("integer", "boolean", "text"):
        return value
    if kind == "timestamp":
        return value.replace(tzinfo=value.tzinfo or timezone.utc).isoformat()
    if isinstance(value, date):
        return value.isoformat()
    return format(Decimal(repr(value) if isinstance(value, float) else value), "f")


@cache
def _rows(fixture: str) -> dict[str, list[Any]]:
    with fixtures.build(fixture).con as con:
        return fixtures.rows(con)


def _expected(d: Definition) -> dict[str, Any]:
    if d.answer is None:
        return {"kind": "rejected", "rule": d.rule}
    columns = [column(c) for c in d.columns.split()]
    found = d.answer(_rows(d.fixture), datetime.fromisoformat(d.at))
    out: dict[str, Any] = {"columns": [c.model_dump() for c in columns]}
    cells = [[cell(c.type, v) for c, v in zip(columns, r, strict=True)] for r in found]
    if not cells:
        return out | {"kind": "empty"}
    cells.sort(key=str)  # no question here fixes the order
    return out | {"kind": "successful", "rows": cells, "keys": d.keys.split()}


def build_case(d: Definition) -> Case:
    need = _NEEDS[d.capability, d.need]
    track = d.capability[:3]
    ident = f"AB-{track}-{d.number:03}"
    asked = (
        {"kind": "formal", "query": d.query}
        if isinstance(d.query, str)
        else {"kind": "request", "tool": d.tool, "arguments": d.query}
    )
    return Case.model_validate(
        {
            "schema_version": "1",
            "id": ident,
            "revision": REVISIONS.get(ident, 1),
            "track": track,
            "capability": d.capability,
            "need": d.need,
            "also": need.also,
            "difficulty": min(3, 1 + len(need.also)),
            "spec": d.spec.split(),
            "model_elements": d.elements.split(),
            "fixture": d.fixture,
            "reference_instant": f"{datetime.fromisoformat(d.at).isoformat()}Z",
            "input": asked,
            "supported": need.gap is None,
            "expected": _expected(d),
            "expected_from": "specification" if d.answer is None else "oracle",
            "rationale": d.why,
        }
    )


def build(track: str) -> list[Case]:
    return [build_case(d) for d in sorted(CASES[track], key=lambda d: d.number)]


def dumps(cases: Iterable[Case]) -> str:
    return "".join(c.model_dump_json(exclude_defaults=False) + "\n" for c in cases)


def path(track: str) -> Path:
    return CORPORA / f"{track.lower()}.jsonl"


def load(track: str) -> list[Case]:
    lines = path(track).read_text("utf-8").splitlines()
    return [Case.model_validate_json(line) for line in lines]


def sha256(track: str) -> str:
    return hashlib.sha256(path(track).read_bytes()).hexdigest()


def main(argv: Sequence[str]) -> int:
    texts = {track: dumps(build(track)) for track in CASES}
    if "--write" in argv:
        CORPORA.mkdir(exist_ok=True)
        for track, text in texts.items():
            path(track).write_text(text, "utf-8")
        return 0
    return int(any(path(t).read_text("utf-8") != text for t, text in texts.items()))


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
