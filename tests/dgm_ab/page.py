"""The generated tables of ``docs/reference/dgm-benchmark.md``.

The protocol is written by hand; each table sits between its own two markers
and comes from ``schema.py`` or ``capabilities.py``.  ``test_matrix.py`` fails
when the committed tables differ.  Regenerate with::

    PYTHONPATH=. python -m tests.dgm_ab.page --write
"""

from __future__ import annotations

import re
import sys
from collections.abc import Callable, Iterable, Sequence
from typing import get_args

from tests.dgm_ab import evidence
from tests.dgm_ab.capabilities import (
    CAPABILITIES,
    TRACKS,
    Capability,
    Counts,
    Need,
    Status,
    count,
    coverage,
    in_track,
)
from tests.dgm_ab.intent import INTENT_RULES
from tests.dgm_ab.schema import RATE_RULES, OutcomeKind, Rates, difficulty, verdict

DOC = evidence.ROOT / "docs" / "reference" / "dgm-benchmark.md"
_BLOCK = re.compile(
    r"(?<=<!-- BEGIN GENERATED: tests/dgm_ab/page\.py )(\w+) -->\n"
    r"(.*?)(?=<!-- END GENERATED -->)",
    re.S,
)


def _table(head: Sequence[str], rows: Iterable[Sequence[object]]) -> list[str]:
    out = ["| " + " | ".join(head) + " |", "|" + "---|" * len(head)]
    # A bar inside a cell would end it, code spans included.
    cells = ([str(c).replace("|", "\\|") for c in row] for row in rows)
    return out + ["| " + " | ".join(row) + " |" for row in cells]


# --------------------------------------------------------------------------
# Verdicts
# --------------------------------------------------------------------------

_EXPECTED = (
    ("an answer (`successful`, `empty`)", "successful"),
    ("`rejected`", "rejected"),
    ("a question back, or `uninterpretable`", "ambiguous"),
)
_OBSERVED = (
    ("the expected outcome, matching", None),
    ("an answer that is not the expected one", "empty"),
    ("`rejected`", "rejected"),
    ("`unsupported`", "unsupported"),
    ("`ambiguous`, `underspecified`", "underspecified"),
    ("`uninterpretable`", "uninterpretable"),
    ("`error`", "error"),
)


def _verdict_cell(expected: str, supported: bool, observed: str | None) -> str:
    if observed is None:
        return f"`{verdict(expected, supported, expected, True)}`"
    return f"`{verdict(expected, supported, observed, None)}`"


def verdicts() -> list[str]:
    """Every expectation against every observation, from ``verdict()``."""
    lines: list[str] = []
    for supported, title in ((True, "Supported case"), (False, "Declared gap")):
        head = [f"{title}: observed", *(f"expects {name}" for name, _ in _EXPECTED)]
        rows = [
            (label, *(_verdict_cell(e, supported, seen) for _, e in _EXPECTED))
            for label, seen in _OBSERVED
        ]
        lines += [*_table(head, rows), ""]
    kinds = ", ".join(f"`{k}`" for k in get_args(OutcomeKind))
    return [f"The outcomes are {kinds}.", "", *lines[:-1]]


def rates() -> list[str]:
    """Every rate, and whether the report itself has to state it."""
    head = ("Rate", "Counts", "Of", "Stated in the report")
    cover = "capabilities evaluated (supported or partial, track open)"
    rows = [("`coverage`", cover, "capabilities in scope for the track", "yes")]
    for name, rule in RATE_RULES.items():
        told = "yes" if name in Rates.model_fields else "computed from it"
        counts = ", ".join(f"`{v}`" for v in rule.verdicts)
        rows.append((f"`{name}`", counts, rule.of, told))
    return _table(head, rows)


def intent() -> list[str]:
    head = ("Metric", "Counts", "Of")
    return _table(head, ((f"`{n}`", r.counts, r.of) for n, r in INTENT_RULES.items()))


# --------------------------------------------------------------------------
# Matrix
# --------------------------------------------------------------------------

_EVALUATED = {
    Status.SUPPORTED: "yes",
    Status.PARTIAL: "within its limit",
    Status.UNSUPPORTED: "no: listed as a gap",
    Status.OUT_OF_SCOPE: "no",
}


def _evaluated(c: Capability) -> str:
    if TRACKS[c.track].gate and c.status in (Status.SUPPORTED, Status.PARTIAL):
        return "not yet: track closed"
    return _EVALUATED[c.status]


def _cite(cited: str) -> str:
    kind, _, ref = cited.partition(":")
    if kind == "test":
        path, _, name = ref.partition("::")
        return f"`{path.rpartition('/')[2]}::{name}`"
    if kind == "tool":
        return f"tool `{ref}`"
    globs, _, backend = ref.partition("@")
    counts = evidence.case_counts(ref)
    told = ", ".join(
        f"{n} {name.lower().replace('_', ' ')}" for name, n in sorted(counts.items())
    )
    return f"cases `{globs}` on `{backend}`: {told}"


def _evidence(c: Capability) -> str:
    parts = [_cite(e) for e in c.support]
    if c.outside:
        parts += ["outside: " + "; ".join(_cite(e) for e in c.outside)]
    return "<br>".join(parts) or "—"


def matrix() -> list[str]:
    lines: list[str] = []
    for track, info in TRACKS.items():
        rows = in_track(track)
        cover = coverage(track)
        lines += [
            f"### Track {track}: {info.name}",
            "",
            f"{cover.of} capabilities in scope, {cover.count} evaluated.",
            "",
            *_table(
                ("Capability", "Family", "What it is", "Specification", "Status",
                 "Evaluated", "Limit, behaviour or reason", "Evidence"),
                (
                    (f"`{c.id}`", c.family, c.title,
                     ", ".join(f"§{s}" for s in c.spec), f"**{c.status.value}**",
                     _evaluated(c), c.note or "—", _evidence(c))
                    for c in rows
                ),
            ),
            "",
        ]  # fmt: skip
    return lines[:-1]


# --------------------------------------------------------------------------
# Totals and needs
# --------------------------------------------------------------------------


def _by_status() -> list[str]:
    def row(name: str, rows: Sequence[Capability]) -> tuple[object, ...]:
        sizes = [sum(c.status is s for c in rows) for s in Status]
        return (name, *sizes, len(rows))

    head = ("Track", *(s.value for s in Status), "Total")
    rows = [row(t, in_track(t)) for t in TRACKS]
    return _table(head, [*rows, row("**All**", CAPABILITIES)])


def _count_row(name: str, c: Counts) -> tuple[object, ...]:
    return (name, c.valid, c.invalid, c.gap_valid, c.gap_invalid, c.total)


def _by_family() -> list[str]:
    rows = []
    for track in TRACKS:
        scope = [c for c in in_track(track) if c.needs]
        for family in dict.fromkeys(c.family for c in scope):
            part = [c for c in scope if c.family == family]
            rows.append(_count_row(f"{track} · {family}", count(part)))
        rows.append(_count_row(f"**{track}**", count(scope)))
    head = ("Track · family", "Valid", "Invalid", "Gap, valid", "Gap, invalid", "Total")
    return _table(head, [*rows, _count_row("**All**", count(CAPABILITIES))])


def totals() -> list[str]:
    needs = [n for c in CAPABILITIES for n in c.needs]
    levels = [sum(difficulty(n.also) == level for n in needs) for level in (1, 2, 3)]
    return [
        "Capabilities by status:",
        "",
        *_by_status(),
        "",
        "Cases by family:",
        "",
        *_by_family(),
        "",
        "Cases by difficulty: " + ", ".join(
            f"{n} of level {level}" for level, n in enumerate(levels, 1)
        ) + ".",
    ]  # fmt: skip


def _need_row(c: Capability, n: Need) -> tuple[object, ...]:
    also = ", ".join(f"`{a}`" for a in n.also) or "—"
    gap = n.gap.value if n.gap else "—"
    return (f"`{c.id}`", f"`{n.slug}`", n.text, f"`{n.expects}`", gap, also)


def cases() -> list[str]:
    head = ("Capability", "Need", "Situation", "Specification answers",
            "Runtime falls short", "Also exercises")  # fmt: skip
    return _table(head, (_need_row(c, n) for c in CAPABILITIES for n in c.needs))


# --------------------------------------------------------------------------
# Page
# --------------------------------------------------------------------------

BLOCKS: dict[str, Callable[[], list[str]]] = {
    "verdicts": verdicts,
    "rates": rates,
    "intent": intent,
    "totals": totals,
    "matrix": matrix,
    "cases": cases,
}


def render() -> dict[str, str]:
    return {name: "\n" + "\n".join(make()) + "\n\n" for name, make in BLOCKS.items()}


def committed() -> dict[str, str]:
    return dict(_BLOCK.findall(DOC.read_text(encoding="utf-8")))


def write() -> None:
    text, blocks = DOC.read_text(encoding="utf-8"), render()

    def fill(m: re.Match[str]) -> str:
        return f"{m[1]} -->\n{blocks[m[1]]}"

    DOC.write_text(_BLOCK.sub(fill, text), encoding="utf-8")


if __name__ == "__main__":
    if "--write" in sys.argv:
        write()
    else:
        for part in render().values():
            sys.stdout.write(part)
