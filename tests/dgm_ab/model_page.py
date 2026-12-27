"""The generated blocks of ``docs/reference/dgm-benchmark-model.md`` (#202).

The diagram and the tables come from ``model.py``; ``test_model.py`` fails when
the committed ones differ.  Regenerate with::

    PYTHONPATH=. python -m tests.dgm_ab.model_page --write
"""

from __future__ import annotations

import re
import sys

from sqldim.core.query.dgm.annotations import (
    Additivity,
    AdditivityKind,
    BridgeSemantics,
    Conformed,
    Grain,
    WeightConstraint,
)
from sqldim.core.query.dgm.model import (
    EdgeKind,
    EdgeType,
    ForeignKey,
    Holder,
    NodeKind,
    RelationTable,
)
from tests.dgm_ab import evidence, model
from tests.dgm_ab.capabilities import CAPABILITIES
from tests.dgm_ab.page import _table

DOC = evidence.ROOT / "docs" / "reference" / "dgm-benchmark-model.md"
_BLOCK = re.compile(
    r"(?<=<!-- BEGIN GENERATED: tests/dgm_ab/model_page\.py )(\w+) -->\n"
    r"(.*?)(?=<!-- END GENERATED -->)",
    re.S,
)
MODEL = model.build_model()


def _cardinality(e: EdgeType) -> str:
    """How many targets and sources one instance of the edge type allows."""
    if isinstance(e.mapping, ForeignKey):
        return "N:1" if e.mapping.holder is Holder.SOURCE else "1:N"
    return "N:N"


_ENDS = {"N:1": "}o--o|", "1:N": "|o--o{", "N:N": "}o--o{"}


def erd() -> list[str]:
    out = ["```mermaid", "erDiagram"]
    for n in MODEL.node_types:
        assert n.mapping is not None
        out.append(f"    {n.name} {{")
        out += [f"        Key {c}" for c in n.mapping.entity_key]
        out += [
            f"        {t.name} {k}"
            for k, t in n.properties.items()
            if k not in n.mapping.entity_key
        ]
        out.append("    }")
    for e in MODEL.edge_types:
        out.append(f"    {e.source} {_ENDS[_cardinality(e)]} {e.target} : {e.label}")
    return [*out, "```"]


def nodes() -> list[str]:
    grains = {g.fact: g.grain.value for g in MODEL.annotations(Grain)}
    rows = []
    for n in MODEL.node_types:
        assert n.mapping is not None
        fact = n.kind is NodeKind.FACT
        meaning = model.GRAIN[n.name] if fact else model.ENTITY[n.name]
        kind = f"fact, {grains[n.name]}" if fact else "dimension"
        keys = ", ".join(f"`{k}`" for k in n.mapping.entity_key)
        rows.append((f"`{n.name}`", kind, meaning, keys, f"`{n.mapping.relation}`"))
    return _table(("Type", "Kind", "One row is", "Key", "Relation"), rows)


def _stored(e: EdgeType) -> str:
    if isinstance(e.mapping, RelationTable):
        return f"table `{e.mapping.relation}`"
    assert isinstance(e.mapping, ForeignKey)
    holder = e.source if e.mapping.holder is Holder.SOURCE else e.target
    return f"column `{holder}.{e.mapping.columns[0]}`"


def edges() -> list[str]:
    sem = {a.bridge: a.sem.value for a in MODEL.annotations(BridgeSemantics)}
    weight = {a.bridge: a.constraint.value for a in MODEL.annotations(WeightConstraint)}
    rows = []
    for e in MODEL.edge_types:
        kind = "verb" if e.kind is EdgeKind.VERB else f"bridge, {sem[e.label]}"
        if e.weighted:
            kind += f", weighted ({weight[e.label]})"
        if e.validity:
            kind += ", dated"
        ends = f"`{e.source}` → `{e.target}`"
        said = ", ".join(f"“{w}”" for w in e.words)
        why = model.WHY[e.label] + (f" Also said {said}." if said else "")
        rows.append((f"`{e.label}`", ends, kind, _cardinality(e), _stored(e), why))  # fmt: skip
    head = ("Label", "From → to", "Kind", "Cardinality", "Stored in", "Why it exists")
    return _table(head, rows)


def _summable(a: Additivity) -> str:
    if a.kind is AdditivityKind.SEMI_ADDITIVE:
        axes = " or ".join(sorted("time" if x == "TIME" else f"`{x}`" for x in a.over))
        return f"not across {axes}"
    return "always" if a.kind is AdditivityKind.ADDITIVE else "never"


def measures() -> list[str]:
    rows = [
        (f"`{a.fact}.{a.key}`", a.kind.value, _summable(a))
        for a in MODEL.annotations(Additivity)
    ]
    return _table(("Measure", "Additivity", "Can it be summed?"), rows)


def shared() -> list[str]:
    rows = [
        (f"`{a.dim}`", ", ".join(f"`{f}`" for f in sorted(a.fact_types)))
        for a in MODEL.annotations(Conformed)
    ]
    return _table(("Conformed dimension", "Facts it connects"), rows)


def omitted() -> list[str]:
    return _table(("Annotation", "Why it is not used"), model.NOT_EXERCISED.items())


def relations() -> list[str]:
    out: list[str] = []
    for name, cols in model.TABLES.items():
        out += [f"**`{name}`**", ""]
        rows = [(f"`{c.name}`", c.type, c.role) for c in cols]
        out += [*_table(("Column", "Type", "Role"), rows), ""]
    return out[:-1]


def coverage() -> list[str]:
    used: dict[str, list[str]] = {}
    for row, names in model.EXERCISES.items():
        for name in names.split():
            used.setdefault(name, []).append(row)
    names = [n.name for n in MODEL.node_types] + [e.label for e in MODEL.edge_types]
    return _table(
        ("Type or edge type", "Matrix rows that need it"),
        [(f"`{n}`", ", ".join(used[n])) for n in names],
    )


def variants() -> list[str]:
    text = {(c.id, n.slug): n.text for c in CAPABILITIES for n in c.needs}
    rows = [(f"{c}: {text[c, n]}", what) for (c, n), what in model.VARIANTS.items()]
    return _table(("Situation", "What the variant changes"), rows)


BLOCKS = {
    f.__name__: f
    for f in (erd, nodes, edges, measures, shared, omitted, relations, coverage,
              variants)
}  # fmt: skip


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
