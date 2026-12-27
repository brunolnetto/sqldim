"""The corpus as data: ``corpora/<track>.jsonl``, one case per line (AB-06, #206).

The definitions of ``sem_cases.py``, ``dis_cases.py`` and ``nl_cases.py`` say what is
asked and why.  This module adds what the capability matrix says of each need,
computes the expected answers with the oracle and writes the file.  The outcome of a
question in words is never stated: it is what its readings call for.  Regenerate it with::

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

from tests.dgm_ab import dis_cases, fixtures, nl_cases, sem_cases
from tests.dgm_ab.capabilities import CAPABILITIES, Need
from tests.dgm_ab.nl_cases import Asked, Meaning, Meant
from tests.dgm_ab.schema import ANSWERS, Case, Column, Reading, expected_kind
from tests.dgm_ab.sem_cases import Answer, Definition

CORPORA = Path(__file__).parent / "corpora"
CASES: dict[str, Sequence[Definition | Asked]] = {
    "SEM": sem_cases.CASES,
    "DIS": dis_cases.CASES,
    "NL": nl_cases.CASES,
}
VERSION = {"SEM": "4", "DIS": "2", "NL": "2"}
"""Rises when a case is added, withdrawn or gets a new revision, and when what the
specification promises about one changes."""

REVISIONS: dict[str, int] = {"AB-NL-027": 2}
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


def _answered(
    d: Definition | Asked, answer: Answer, names: str, keys: list[str]
) -> dict[str, Any]:
    """What the oracle answers, over the data and at the instant of *d*."""
    columns = [column(c) for c in names.split()]
    found = answer(_rows(d.fixture), datetime.fromisoformat(d.at))
    out: dict[str, Any] = {"columns": [c.model_dump() for c in columns]}
    cells = [[cell(c.type, v) for c, v in zip(columns, r, strict=True)] for r in found]
    if not cells:
        return out | {"kind": "empty"}
    cells.sort(key=str)  # no question here fixes the order
    return out | {"kind": "successful", "rows": cells, "keys": keys}


def _formal(d: Definition) -> dict[str, Any]:
    """The input of a query or of a request, and what is expected of it."""
    asked = (
        {"kind": "formal", "query": d.query}
        if isinstance(d.query, str)
        else {"kind": "request", "tool": d.tool, "arguments": d.query}
    )
    if d.answer is None:
        expected: dict[str, Any] = {"kind": "rejected", "rule": d.rule}
    else:
        expected = _answered(d, d.answer, d.columns, d.keys.split())
    return {"input": asked, "expected": expected}


# --------------------------------------------------------------------------
# Questions in words
# --------------------------------------------------------------------------


def _table_of(d: Asked, of: Meaning | Meant) -> dict[str, Any] | None:
    if of.answer is None:
        return None
    names = [c.partition(":")[0] for c in of.columns.split()]
    # one number has no key; in a table the first column tells the rows apart
    found = _answered(d, of.answer, of.columns, names[:1] if len(names) > 1 else [])
    return found | {"partial": isinstance(of, Meaning) and of.partial}


def _reading(d: Asked, m: Meaning) -> Reading:
    return Reading.model_validate(
        {
            "id": m.id,
            "query": m.query,
            "because": m.because,
            "violates": m.violates,
            "missing": m.missing,
            "assumptions": m.assumes,
            "result": _table_of(d, m),
        }
    )


def _called_for(d: Asked, readings: Sequence[Reading]) -> dict[str, Any]:
    """The outcome that the readings of *d* call for."""
    kind = expected_kind(readings)
    admissible = [r for r in readings if r.violates is None]
    said: dict[str, Any] = {
        "rejected": {"rule": next((r.violates for r in readings), None)},
        "uninterpretable": {"terms": d.unknown},
        "underspecified": {"missing": [m for r in admissible for m in r.missing]},
        "ambiguous": {"readings": [r.id for r in admissible]},
    }
    if kind in ANSWERS:
        return next(r.result for r in admissible if r.result).model_dump()
    return {"kind": kind, **said[kind]}


def _question(d: Asked) -> dict[str, Any]:
    readings = [_reading(d, m) for m in d.readings]
    intent = None
    if d.meant is not None:
        own = next(r.result for r in readings if r.id == d.meant.reading)
        intent = {
            "reading": d.meant.reading,
            "reply": d.meant.reply,
            "result": own.model_dump() if own else _table_of(d, d.meant),
        }
    return {
        "input": {
            "kind": "question",
            "utterance": d.utterance,
            "context": d.context,
            "authorised_defaults": [nl_cases.SUM_DEFAULT],
            "readings": [r.model_dump() for r in readings],
            "intent": intent,
        },
        "parameters": {
            "user_present": d.user_present,
            "queued_answers": d.queued_answers,
        },
        "expected": _called_for(d, readings),
    }


FROM_THE_ORACLE = ANSWERS | {"ambiguous"}
"""The outcomes that rest on computed answers: readings are ambiguous because
their answers differ.  The specification alone gives the others."""


def build_case(d: Definition | Asked) -> Case:
    need = _NEEDS[d.capability, d.need]
    track = d.capability.partition("-")[0]
    ident = f"AB-{track}-{d.number:03}"
    said = _question(d) if isinstance(d, Asked) else _formal(d)
    computed = said["expected"]["kind"] in FROM_THE_ORACLE
    return Case.model_validate(
        {
            **said,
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
            "supported": need.gap is None,
            "expected_from": "oracle" if computed else "specification",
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
