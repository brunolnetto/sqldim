"""The question space of a declared model, computed without the runtime (AB-05, #205).

The expected answers of the DIS track come from here.  Like ``oracle.py``, this
module imports only the standard library.  The shop is described a second time, by
hand, from ``docs/reference/dgm-benchmark-model.md``: a test compares it with the
declaration that the runtime reads.

Each function is one rule, and its docstring names the section.

=================  =========================================================
Family             Rules
=================  =========================================================
anchor sets        :func:`distance`, :func:`scope`, :func:`anchor_sets`
vocabulary         :func:`sizes`
aggregates         :func:`functions`
moves              :func:`operators`, :func:`moves`, :func:`distance_of`
=================  =========================================================
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator
from itertools import combinations
from typing import NamedTuple

Edge = tuple[str, str, str]
"""Source, label, target."""


class Schema(NamedTuple):
    types: dict[str, dict[str, str]]
    """The properties of each node type, with their types."""
    edges: tuple[Edge, ...]
    additivity: dict[str, str]
    """The kind of each measure."""


_TYPES = """
Customer: name String, region String, segment String, birth_year Integer
Product: name String, brand String
Category: name String
Date: month String, quarter String, year Integer
Carrier: name String
Warehouse: name String, country String
Supplier: name String
Campaign: name String, channel String
OrderLine: order_number String, ordered_at Timestamp, quantity Integer, unit_price Real, revenue Real
ShipmentLine: shipped_at Timestamp, due_at Timestamp, delivered_at Timestamp, quantity Integer, freight_cost Real
ReturnLine: returned_at Timestamp, quantity Integer, refund Real, reason String
DeliveryEvent: status Enum, on_time Boolean, occurred_at Timestamp, loaded_at Timestamp
InventorySnapshot: snapshot_date Date, on_hand Integer, network_on_order Integer
"""  # noqa: E501
_EDGES = """
Customer placed OrderLine
Customer returned ReturnLine
Product ordered_in OrderLine
Product returned_in ReturnLine
Product held_in InventorySnapshot
Warehouse stocks InventorySnapshot
Warehouse ships ShipmentLine
Carrier carries ShipmentLine
Carrier reports DeliveryEvent
Date ordered_on OrderLine
Date promised_on OrderLine
Date shipped_on ShipmentLine
Date returned_on ReturnLine
Date counted_on InventorySnapshot
Product classified_in Category
Category child_of Category
Product supplied_by Supplier
OrderLine attributed_to Campaign
Warehouse backed_up_by Warehouse
Warehouse route_to Warehouse
OrderLine fulfilled_by ShipmentLine
OrderLine returned_as ReturnLine
ShipmentLine tracked_by DeliveryEvent
DeliveryEvent followed_by DeliveryEvent
DeliveryEvent caused DeliveryEvent
"""
_ADDITIVITY = {
    "ADDITIVE": "OrderLine.quantity OrderLine.revenue ShipmentLine.quantity "
    "ShipmentLine.freight_cost ReturnLine.quantity ReturnLine.refund",
    "SEMI_ADDITIVE": "InventorySnapshot.on_hand InventorySnapshot.network_on_order",
    "NON_ADDITIVE": "OrderLine.unit_price",
}


def _properties(text: str) -> dict[str, str]:
    return dict(p.split() for p in text.split(", "))  # type: ignore[misc]


def _type(line: str) -> tuple[str, dict[str, str]]:
    name, _, text = line.partition(": ")
    return name, _properties(text)


SHOP = Schema(
    dict(_type(line) for line in _TYPES.strip().splitlines()),
    tuple(tuple(line.split()) for line in _EDGES.strip().splitlines()),  # type: ignore[misc]
    {m: kind for kind, of in _ADDITIVITY.items() for m in of.split()},
)

# --------------------------------------------------------------------------
# Anchor sets (§3.4.6)
# --------------------------------------------------------------------------


def distance(s: Schema, start: str) -> dict[str, int]:
    """The hops from *start* to every type it reaches in ``U(G_S)``, in which each
    edge type is walked in both directions."""
    found, reached = {start: 0}, [start]
    for at in reached:
        for a, _, b in s.edges:
            for here, there in ((a, b), (b, a)):
                if here == at and there not in found:
                    found[there] = found[at] + 1
                    reached.append(there)
    return found


def _between(s: Schema, a: str, b: str, h: int) -> set[str]:
    """The types on a walk of 1 to *h* hops from *a* to *b*."""
    from_a, from_b = distance(s, a), distance(s, b)
    near = {t for t in from_a if t in from_b and from_a[t] + from_b[t] <= h}
    if a != b:
        return near
    loop = any(x == y == a for x, _, y in s.edges)
    return near if loop or len(near) > 1 else set()


def scope(s: Schema, anchors: Iterable[str], h: int) -> set[str]:
    """``N_𝒜``: the types on a walk of at most *h* hops between two anchors."""
    pairs = combinations(anchors, 2)
    return set().union(*(_between(s, a, b, h) for a, b in pairs))


def _roles(s: Schema, name: str) -> set[str]:
    """AS2: the labels of the edge types that reach a type.  In the shop the roles
    that ``RolePlaying`` declares are labels too."""
    return {label for a, label, b in s.edges if name in (a, b)}


def _bags(names: list[str], k: int) -> Iterator[tuple[str, ...]]:
    if k == 0:
        yield ()
        return
    for i, name in enumerate(names):
        for rest in _bags(names[i:], k - 1):
            yield (name, *rest)


def _choose(n: int, k: int) -> int:
    return sum(1 for _ in combinations(range(n), k))


def anchor_sets(s: Schema, h: int, most: int) -> int:
    """How many sets of 2 to *most* anchors keep AS1 and AS2.  A role is written
    only on a type that occurs more than once."""
    names = sorted(s.types)
    joined = {
        (a, b) for i, a in enumerate(names) for b in names[i:] if _between(s, a, b, h)
    }
    total = 0
    for k in range(2, most + 1):
        for bag in _bags(names, k):
            if all(pair in joined for pair in combinations(bag, 2)):
                ways = 1
                for name in set(bag):
                    if (n := bag.count(name)) > 1:
                        ways *= _choose(len(_roles(s, name)), n)
                total += ways
    return total


# --------------------------------------------------------------------------
# Vocabulary (§8.16.1)
# --------------------------------------------------------------------------

AGG_FN = ("SUM", "COUNT", "AVG", "MIN", "MAX", "PROD")
COMPARISON = ("=", "!=", "<", "<=", ">", ">=")
MODES = ("EVENTUALLY", "GLOBALLY", "NEXT", "UNTIL", "SINCE", "ONCE", "PREVIOUSLY")
JOIN_KIND = ("VerbHop", "VerbHop⁻¹", "BridgeHop")
PARAMETERS = ("temporal", "strategy", "filter", "agg", "window", "algo")
"""The families of §8.15."""
ON_PATHS = ("strategy", "algo")
"""Those whose slots are on a path: without an edge type there is none."""


def sizes(s: Schema, h: int, most: int) -> dict[str, int]:
    """The six vocabularies, and the anchor sets.  ``V_Par`` is counted in families."""
    families = [f for f in PARAMETERS if s.edges or f not in ON_PATHS]
    return {
        "V_N": len(s.types),
        "V_E": len(s.edges),
        "V_P": sum(map(len, s.types.values())),
        "V_Pred": len(("PathPred", "SignaturePred", *MODES)),
        "V_Op": len((*AGG_FN, *COMPARISON, *JOIN_KIND)),
        "V_Par": len(families),
        "anchor sets": anchor_sets(s, h, most),
    }


# --------------------------------------------------------------------------
# Aggregates (§2.4, §8.11)
# --------------------------------------------------------------------------


def functions(kind: str) -> tuple[str, ...]:
    """The aggregates that need no warning over a measure (AD1–AD4).  A
    semi-additive one is taken without its period in the groups."""
    if kind == "ADDITIVE":
        return AGG_FN
    always = ("COUNT", "MIN", "MAX")
    return always if kind == "NON_ADDITIVE" else (*always, "AVG")


# --------------------------------------------------------------------------
# Moves (§8.16.6, §12.7)
# --------------------------------------------------------------------------


def operators(kind: str) -> tuple[str, ...]:
    """The comparisons that §4.1 admits for a property type."""
    return COMPARISON[:2] if kind in ("Boolean", "Enum") else COMPARISON


class Question(NamedTuple):
    """One measure by one key, over the only path between two types."""

    fn: str
    measure: str
    key: str
    filters: frozenset[str] = frozenset()


def moves(s: Schema, q: Question) -> set[tuple[str, str]]:
    """The moves from a question without a filter: a comparison with a value, another
    key, another function.  The path is the only one of its length, so no hop has a
    replacement.  ``PROD`` and a comparison of two properties are moves too, and are
    left to the case about the neighbours without a plan."""
    names = [m.partition(".")[0] for m in (q.key, q.measure)]
    known = {f"{t}.{p}": kind for t in names for p, kind in s.types[t].items()}
    found = {
        ("add filter", f"{p} {op}") for p, k in known.items() for op in operators(k)
    }
    found |= {("replace key", p) for p in known if p != q.key}
    offered = functions(s.additivity[q.measure])
    return found | {("replace function", f) for f in offered if f not in (q.fn, "PROD")}


def distance_of(a: Question, b: Question) -> int:
    """``d_S`` of §12.7 for two questions of one measure: each filter, the key and the
    function are changed by a move of their own."""
    return len(a.filters ^ b.filters) + (a.key != b.key) + (a.fn != b.fn)
