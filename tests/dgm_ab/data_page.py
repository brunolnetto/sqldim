"""The generated blocks of ``docs/reference/dgm-benchmark-data.md`` (#203).

Regenerate with::

    PYTHONPATH=. python -m tests.dgm_ab.data_page --write
"""

from __future__ import annotations

import re
import sys

from tests.dgm_ab import contract, evidence
from tests.dgm_ab.edge_data import EDGE_CASES, INVALID
from tests.dgm_ab.page import _table
from tests.dgm_ab.projection import NOT_SIMULATED, REFUSED

DOC = evidence.ROOT / "docs" / "reference" / "dgm-benchmark-data.md"
_BLOCK = re.compile(
    r"(?<=<!-- BEGIN GENERATED: tests/dgm_ab/data_page\.py )(\w+) -->\n"
    r"(.*?)(?=<!-- END GENERATED -->)",
    re.S,
)


def _codes(names: object) -> str:
    return ", ".join(f"`{n}`" for n in names)  # type: ignore[attr-defined]


def grains() -> list[str]:
    rows = [(f"`{t}`", _codes(key)) for t, key in contract.GRAINS.items()]
    return _table(("Table", "What identifies a row"), rows)


def nulls() -> list[str]:
    rows = [(f"`{c}`", meaning) for c, meaning in contract.NULLS.items()]
    return _table(("Column", "What NULL means"), rows)


def times() -> list[str]:
    rows = [
        (role, text, _codes(c for c, r in contract.TIMES.items() if r == role))
        for role, text in contract.TIME_ROLES.items()
    ]
    return _table(("Kind", "What it says", "Columns"), rows)


def rules() -> list[str]:
    rows = [(f"`{r.name}`", r.text) for r in contract.SHOP]
    return _table(("Rule", "What must hold"), rows)


def edge_cases() -> list[str]:
    rows = []
    for c in EDGE_CASES:
        data = _codes(d.partition(":")[2].rstrip("/") for d in c.data.split())
        needs = "; ".join(f"{cap} `{slug}`" for cap, slug in c.needs)
        where = ", ".join(f"§{s}" for s in c.spec)
        rows.append((f"`{c.slug}`", c.title, data, f"{c.rule} ({where})",
                     c.question, needs))  # fmt: skip
    head = ("Case", "Situation", "Rows", "Rule", "Question", "Serves")
    return _table(head, rows)


def invalid() -> list[str]:
    rows = [
        (f"`{name}`", i.text, _codes(sorted(i.breaks)),
         f"{i.need[0]} `{i.need[1]}`" if i.need else "—")
        for name, i in INVALID.items()
    ]  # fmt: skip
    return _table(("Fixture", "What is wrong", "Rules it breaks", "Serves"), rows)


def refused() -> list[str]:
    rows = [(f"`{name}`", why) for name, (why, _) in REFUSED.items()]
    return _table(("Record", "Why"), rows)


def not_simulated() -> list[str]:
    title = {c.slug: c.title for c in EDGE_CASES}
    rows = [(f"`{n}`", title[n], why) for n, why in NOT_SIMULATED.items()]
    return _table(("Case", "Situation", "Why the simulation has none"), rows)


BLOCKS = {
    f.__name__: f
    for f in (grains, nulls, times, rules, edge_cases, invalid, refused, not_simulated)
}


def render() -> dict[str, str]:
    return {name: "\n" + "\n".join(make()) + "\n\n" for name, make in BLOCKS.items()}


def committed() -> dict[str, str]:
    return dict(_BLOCK.findall(DOC.read_text(encoding="utf-8")))


def write() -> None:
    text, blocks = DOC.read_text(encoding="utf-8"), render()
    DOC.write_text(
        _BLOCK.sub(lambda m: f"{m[1]} -->\n{blocks[m[1]]}", text), encoding="utf-8"
    )


if __name__ == "__main__" and "--write" in sys.argv:
    write()
