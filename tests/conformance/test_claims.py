"""Checks behind the claims register (``claims.py``, ``docs/reference/dgm-claims.md``).

Every check decides a claim of the specification on a bounded domain, with the
reference semantics of :mod:`tests.conformance.oracle` or with code written
here from the definitions — never with ``sqldim``.  A passing check is
evidence on that domain, not a proof; a check named ``…counterexample`` pins a
counterexample the register records.

One check is a conformance comparison: ``test_claim_question_enumeration``
compares the lattice's output with an enumeration written from the spec
(``qvalid.py``).  It reads ``sqldim`` only for the value under test; the
expected set never comes from it.
"""

from __future__ import annotations

import inspect
import math
import re
import sys
from collections import Counter, deque
from fractions import Fraction
from fnmatch import fnmatch
from functools import cache, partial
from itertools import combinations, permutations, product
from typing import Any

import pytest

from tests.conformance import claims, datalog, fragment, params, questions, qvalid
from tests.conformance.cases import all_cases
from tests.conformance.oracle import (
    REJECTED,
    Undefined,
    allen,
    cones,
    ctl,
    kleene,
    logic,
    paths,
    structure,
)

# --------------------------------------------------------------------------
# Small graph domains
# --------------------------------------------------------------------------


def digraphs(n: int, *, loops: bool, label: str = "e"):
    """Every directed graph on nodes ``v0 … v{n-1}`` with one edge label."""
    nodes = [f"v{i}" for i in range(n)]
    pairs = [(a, b) for a in nodes for b in nodes if loops or a != b]
    for bits in product((0, 1), repeat=len(pairs)):
        edges = [(a, b, label) for (a, b), bit in zip(pairs, bits) if bit]
        yield {"nodes": {v: {} for v in nodes}, "edges": edges}


def labelled(graph: dict, **props: tuple[bool, ...]) -> dict:
    nodes = {
        v: {k: vals[i] for k, vals in props.items()}
        for i, v in enumerate(graph["nodes"])
    }
    return {"nodes": nodes, "edges": graph["edges"]}


def simple_paths(graph: dict, start: str) -> list[tuple[tuple[str, ...], tuple]]:
    """All simple paths from *start* over every label: (nodes, edge instances)."""
    out = []

    def grow(ns: tuple[str, ...], es: tuple) -> None:
        out.append((ns, es))
        for e in graph["edges"]:
            if e[0] == ns[-1] and e[1] not in ns:
                grow(ns + (e[1],), es + (tuple(e[:3]),))

    grow((start,), ())
    return out


# --------------------------------------------------------------------------
# §3.3 strategies, §8.5 collapse
# --------------------------------------------------------------------------

REPEAT_1 = (("repeat", "e", "fwd", 1, None, "SIMPLE"),)


def test_claim_strategy_refinement_order() -> None:
    checked = 0
    for g in digraphs(3, loops=True):
        for s in g["nodes"]:
            insts = paths.instances(g, s, REPEAT_1)
            for t in g["nodes"]:
                inst = [i for i in insts if i[0][-1] == t]
                every = paths.select(g, inst, ("ALL",))
                short = paths.select(g, inst, ("SHORTEST",))
                assert short == paths.select(g, inst, ("K_SHORTEST", 1))
                prev = short
                for k in range(1, 5):
                    ks = paths.select(g, inst, ("K_SHORTEST", k))
                    assert set(prev) <= set(ks) <= set(every)
                    prev = ks
                mw = paths.select(g, inst, ("MIN_WEIGHT",))
                assert set(mw) <= set(every)
                assert len(short) <= 1 and len(mw) <= 1  # §8.5 collapse
                checked += 1
    assert checked == 512 * 9


def _incomparable_witness(k: int) -> dict:
    """k heavy two-hop paths s → h_i → t and one light three-hop path."""
    edges = []
    for i in range(k):
        edges += [("s", f"h{i}", "e", 10), (f"h{i}", "t", "e", 10)]
    edges += [("s", "l1", "e", 1), ("l1", "l2", "e", 1), ("l2", "t", "e", 1)]
    nodes = {"s", "t", "l1", "l2"} | {f"h{i}" for i in range(k)}
    return {"nodes": {n: {} for n in nodes}, "edges": edges}


def test_claim_min_weight_incomparable() -> None:
    for k in (1, 2, 3):
        g = _incomparable_witness(k)
        inst = [i for i in paths.instances(g, "s", REPEAT_1) if i[0][-1] == "t"]
        mw = set(paths.select(g, inst, ("MIN_WEIGHT",)))
        ks = set(paths.select(g, inst, ("K_SHORTEST", k)))
        assert not mw <= ks and not ks <= mw, k


# --------------------------------------------------------------------------
# §4.1 / ADR 0001 dualities
# --------------------------------------------------------------------------

PHI = ("prop", "p", "=", True)
PSI = ("prop", "q", "=", True)
TRUE = ("true",)
HOP = (("hop", "e", "fwd", True),)
REPEAT_0 = (("repeat", "e", "fwd", 0, None, "SIMPLE"),)


def _pp(g, s, quant, mode, phi, pattern, on_empty=ctl.VACUOUS) -> bool:
    return ctl.evaluate(
        g,
        s,
        {"quantifier": quant, "mode": mode, "phi": phi, "pattern": pattern,
         "on_empty": on_empty, "time_ordered": True},
    )  # fmt: skip


def _constructions(g, s, pattern) -> dict:
    """The §4.1 FORALL elimination table, each side evaluated by the oracle."""
    nphi, npsi = ("not", PHI), ("not", PSI)
    ex = lambda mode, f, pat=pattern: _pp(g, s, "EXISTS", mode, f, pat)  # noqa: E731
    return {
        "GLOBALLY": (PHI, not ex("EVENTUALLY", nphi), ex("EVENTUALLY", TRUE)),
        "EVENTUALLY": (PHI, not ex("GLOBALLY", nphi), ex("EVENTUALLY", TRUE)),
        ("UNTIL", PSI): (
            PHI,
            not ex(("UNTIL", ("and", nphi, npsi)), npsi) and not ex("GLOBALLY", npsi),
            ex("EVENTUALLY", TRUE),
        ),
        "NEXT": (PHI, not ex("NEXT", nphi, HOP), ex("NEXT", TRUE, HOP)),
        # §4.1: PREVIOUSLY is self-dual on G^T, guarded by EXISTS PREVIOUSLY TRUE
        "PREVIOUSLY": (
            PHI,
            not ex("PREVIOUSLY", nphi, HOP),
            ex("PREVIOUSLY", TRUE, HOP),
        ),
    }


def test_claim_ctl_dualities() -> None:
    s = "v0"  # every start is covered: the graph enumeration is closed under relabelling
    checked = 0
    for g0 in digraphs(3, loops=False):
        for p, q in product(product((False, True), repeat=3), repeat=2):
            g = labelled(g0, p=p, q=q)
            if True:
                for pattern in (REPEAT_0, REPEAT_1):
                    for mode, (phi, vac, guard) in _constructions(
                        g, s, pattern
                    ).items():
                        pat = HOP if mode in ("NEXT", "PREVIOUSLY") else pattern
                        assert _pp(g, s, "FORALL", mode, phi, pat) == vac
                        rw = _pp(g, s, "FORALL", mode, phi, pat, ctl.REQUIRE_WITNESS)
                        assert rw == (guard and vac)
                        checked += 1
    assert checked == 64 * 64 * 2 * 5


def test_claim_dualities_need_nottrue() -> None:
    """With Kleene ¬ for the inner NOT, AG φ = ¬EF ¬φ fails where φ is UNKNOWN."""
    g = {"nodes": {"a": {"p": None}}, "edges": []}
    ag = _pp(g, "a", "FORALL", "GLOBALLY", PHI, REPEAT_0)
    kleene = not _pp(g, "a", "EXISTS", "EVENTUALLY", ("not", PHI), REPEAT_0)
    assert ag is False and kleene is True


# --------------------------------------------------------------------------
# §6.3 Hoeffding
# --------------------------------------------------------------------------


def _n_star(k: int, delta: float, eps: float) -> int:
    return math.ceil(math.log(2 * k / delta) / (2 * eps**2))


def _error_bound(k: int, delta: float, n: int) -> float:
    return math.sqrt(math.log(2 * k / delta) / (2 * n))


def test_claim_hoeffding_sample_size() -> None:
    assert _n_star(1, 0.05, 0.05) == 738
    for k, delta, eps in product(
        range(1, 6), (0.01, 0.05, 0.1), (0.01, 0.02, 0.05, 0.1)
    ):
        n = _n_star(k, delta, eps)
        assert _error_bound(k, delta, n) <= eps
        assert n == 1 or _error_bound(k, delta, n - 1) > eps


def test_claim_hoeffding_exact() -> None:
    """Exact tail of the sample mean without replacement against the bound."""
    ts = [
        Fraction(1, 10),
        Fraction(1, 5),
        Fraction(1, 4),
        Fraction(1, 3),
        Fraction(1, 2),
    ]
    checked = 0
    for size in range(1, 17):
        for ones in range(size + 1):
            mu = Fraction(ones, size)
            for n in range(1, size + 1):
                total = math.comb(size, n)
                for t in ts:
                    tail = sum(
                        math.comb(ones, j) * math.comb(size - ones, n - j)
                        for j in range(max(0, n - (size - ones)), min(n, ones) + 1)
                        if abs(Fraction(j, n) - mu) >= t
                    )
                    bound = 2 * math.exp(-2 * n * float(t) ** 2)
                    assert tail / total <= bound + 1e-12, (size, ones, n, t)
                    checked += 1
    assert checked > 7000


# --------------------------------------------------------------------------
# §8.2 / §8.3
# --------------------------------------------------------------------------


def _minterm_tree(names: tuple[str, ...], bits: tuple[bool, ...]) -> tuple:
    if not any(bits):
        a = ("atom", names[0])
        return ("and", a, ("not", a))
    terms = []
    for assignment, bit in zip(product((False, True), repeat=len(names)), bits):
        if bit:
            lits = [
                ("atom", n) if v else ("not", ("atom", n))
                for n, v in zip(names, assignment)
            ]
            terms.append(("and",) + tuple(lits))
    return ("or",) + tuple(terms)


def test_claim_propositional_completeness() -> None:
    for m in (1, 2, 3):
        names = ("p", "q", "r")[:m]
        for bits in product((False, True), repeat=2**m):
            assert logic.truth_table(_minterm_tree(names, bits), names) == bits
    # Scope: x > 3 is not a Boolean function of the single atom x > 5.
    at4, at0 = (4 > 5, 4 > 3), (0 > 5, 0 > 3)
    assert at4[0] == at0[0] and at4[1] != at0[1]


def _null_envs(names: tuple[str, ...]) -> list[dict]:
    return [
        dict(zip(names, v)) for v in product((True, False, None), repeat=len(names))
    ]


def _filters(names: tuple[str, ...]) -> set[tuple]:
    """Every Kleene function of a filter tree over *names*, by closure."""
    envs = _null_envs(names)
    fns = {tuple(e[n] for e in envs) for n in names}
    while True:
        new = {tuple(map(kleene.not_, f)) for f in fns}
        for f, g in combinations(fns, 2):
            new.add(tuple(kleene.and_(p) for p in zip(f, g)))
            new.add(tuple(kleene.or_(p) for p in zip(f, g)))
        if new <= fns:
            return fns
        fns |= new


def test_claim_filters_over_nullable_atoms() -> None:
    """§8.2 scope: T⁺ of the filters = monotone functions of p⁺, p⁻, but TRUE."""
    for names in (("p",), ("p", "q")):
        envs = _null_envs(names)
        lits = [(n, v) for n in names for v in (True, False)]  # p⁺ and p⁻
        cubes = [c for r in range(1, len(lits) + 1) for c in combinations(lits, r)]
        rows = [tuple(all(e[n] is v for n, v in c) for e in envs) for c in cubes]
        monotone = {tuple(False for _ in envs)}  # unions of cubes: every monotone DNF
        for row in rows:
            monotone |= {tuple(map(any, zip(f, row))) for f in monotone}
        filters = {tuple(kleene.is_true(v) for v in f) for f in _filters(names)}
        assert filters == monotone
        unknown = envs.index(dict.fromkeys(names))
        assert not any(f[unknown] for f in filters)  # so "p is not TRUE" is missing


def _diagram(bits: tuple[bool, ...], m: int, i: int = 0, prefix: tuple = ()) -> list:
    """Reduced ordered decision diagram by Shannon expansion: TRUE paths as cubes."""
    sub = [b for a, b in zip(product((0, 1), repeat=m), bits) if a[:i] == prefix]
    if all(sub):
        return [{}]
    if not any(sub):
        return []
    lo = _diagram(bits, m, i + 1, prefix + (0,))
    hi = _diagram(bits, m, i + 1, prefix + (1,))
    if lo == hi:  # elimination rule: variable i does not matter here
        return lo
    return [{**c, i: 0} for c in lo] + [{**c, i: 1} for c in hi]


def _covers(cube: dict, a: tuple) -> bool:
    return all(a[v] == bit for v, bit in cube.items())


def test_claim_cubes_and_bdd_paths() -> None:
    m = 3
    minterms = list(product((0, 1), repeat=m))
    for lits in product((None, 0, 1), repeat=m):
        cube = {v: b for v, b in enumerate(lits) if b is not None}
        assert sum(_covers(cube, a) for a in minterms) == 2 ** (m - len(cube))
    for bits in product((False, True), repeat=2**m):
        cubes = _diagram(bits, m)
        truth = {a for a, b in zip(minterms, bits) if b}
        covered = [{a for a in minterms if _covers(c, a)} for c in cubes]
        assert set().union(*covered) == truth
        assert sum(map(len, covered)) == len(truth)  # pairwise disjoint


# --------------------------------------------------------------------------
# §8.4 diamond chain
# --------------------------------------------------------------------------


def diamond_chain(n: int) -> dict:
    edges = []
    for i in range(1, n + 1):
        for side in ("a", "b"):
            edges += [
                (f"v{i - 1}", f"{side}{i}", "next"),
                (f"{side}{i}", f"v{i}", "next"),
            ]
    nodes = {e[0] for e in edges} | {e[1] for e in edges}
    return {"nodes": {v: {} for v in nodes}, "edges": edges}


def test_claim_diamond_chain_and_tree() -> None:
    chain = (("repeat", "next", "fwd", 1, None, "SIMPLE"),)
    for n in range(1, 7):
        g = diamond_chain(n)
        assert len(g["nodes"]) == 3 * n + 1 and len(g["edges"]) == 4 * n
        ends = paths.end_nodes(g, "v0", chain)
        assert ends.count(f"v{n}") == 2**n
    tree_edges = [
        (f"t{i}", f"t{2 * i + c}", "next") for i in range(1, 8) for c in (0, 1)
    ]
    tree = {"nodes": {f"t{i}": {} for i in range(1, 16)}, "edges": tree_edges}
    ends = paths.end_nodes(tree, "t1", chain)
    assert all(ends.count(v) == 1 for v in tree["nodes"] if v != "t1")  # k = 1


# --------------------------------------------------------------------------
# §8.6 bounds
# --------------------------------------------------------------------------


def _node_bound(n: int, m: int = 1) -> int:
    """§8.6: Σ_k n!/(n−k)! · m^k over paths of k nodes; m = 1 is the old bound."""
    return sum(
        math.factorial(n) // math.factorial(n - k) * m**k for k in range(1, n + 1)
    )


def _parallel(n: int, most: int):
    """Every graph on *n* nodes with 0 … *most* parallel edges per ordered pair.

    The parallel edges of a pair carry distinct labels ``l0 … l{most-1}``; the
    graph's ``m`` is its largest multiplicity (at least 1).
    """
    nodes = [f"v{i}" for i in range(n)]
    pairs = list(permutations(nodes, 2))
    for mult in product(range(most + 1), repeat=len(pairs)):
        edges = [(a, b, f"l{j}") for (a, b), k in zip(pairs, mult) for j in range(k)]
        yield {"nodes": {v: {} for v in nodes}, "edges": edges}, max((1, *mult))


def test_claim_simple_path_bound_one_label() -> None:
    for n in (1, 2, 3, 4):
        for g in digraphs(n, loops=n <= 3):
            count = sum(len(paths.instances(g, s, REPEAT_0)) for s in g["nodes"])
            assert count <= _node_bound(n)
    full = _complete(3)  # the bound is attained
    assert sum(len(paths.instances(full, s, REPEAT_0)) for s in full["nodes"]) == 15


def _complete(n: int) -> dict:
    nodes = [f"v{i}" for i in range(n)]
    return {
        "nodes": {v: {} for v in nodes},
        "edges": [(a, b, "e") for a, b in permutations(nodes, 2)],
    }


def test_claim_simple_path_bound_parallel_edges() -> None:
    for n, most in ((1, 0), (2, 3), (3, 2)):
        for g, m in _parallel(n, most):
            count = sum(len(simple_paths(g, s)) for s in g["nodes"])
            assert count <= _node_bound(n, m), (g["edges"], count)


def _undirected(g: dict) -> dict:
    """Each edge instance traversable both ways, keyed by the edge itself."""
    back = [(b, a, (lab, a, b)) for a, b, lab in g["edges"]]
    there = [(a, b, (lab, a, b)) for a, b, lab in g["edges"]]
    return {"nodes": g["nodes"], "edges": there + back}


def _either_way(g: dict) -> tuple[int, int]:
    """Simple instances whose hops may be reversed, and m over both directions."""
    u = _undirected(g)
    pairs = Counter(frozenset(e[:2]) for e in g["edges"])
    return sum(len(simple_paths(u, s)) for s in g["nodes"]), max((1, *pairs.values()))


def test_claim_simple_path_bound_with_reverse_hops() -> None:
    for n, most in ((1, 0), (2, 3), (3, 2)):
        for g, _m in _parallel(n, most):
            count, m = _either_way(g)
            assert count <= _node_bound(n, m), (g["edges"], count)
    assert _either_way(_complete(3)) == (39, 2)


def test_claim_simple_path_bound_reverse_counterexample() -> None:
    """With m per ordered pair the bound fails once a hop may be reversed."""
    count, m = _either_way(_complete(2))
    assert count == 6 > _node_bound(2, 1) == 4
    assert m == 2 and count <= _node_bound(2, m)


def test_claim_simple_path_bound_counterexample() -> None:
    """The old bound counted node sequences; the corrected one counts edges."""
    g = {
        "nodes": {"a": {}, "b": {}},
        "edges": [("a", "b", "x"), ("a", "b", "y"), ("a", "b", "z")],
    }
    count = sum(len(simple_paths(g, s)) for s in g["nodes"])
    assert count == 5 > _node_bound(2) == 4
    assert count <= _node_bound(2, 3) == 24


def _patterns(hops: list[tuple], j: int):
    """Every pattern of exactly *j* hops by the grammar of §3.2: a sequence of
    plain hops and of Repeats, whose body holds hops and no Repeat (R3)."""
    if j == 0:
        yield ()
        return
    for size in range(1, j + 1):
        for body in product(hops, repeat=size):
            items = [("repeat", body)] + ([("hop", *body)] if size == 1 else [])
            for rest in _patterns(hops, j - size):
                for item in items:
                    yield (item, *rest)


def _grouped(hops: int, k: int) -> int:
    """Σ_{j≤k} F(2j+1)·hops^j."""
    fib = [0, 1]
    while len(fib) < 2 * k + 2:
        fib.append(fib[-1] + fib[-2])
    return sum(fib[2 * j + 1] * hops**j for j in range(k + 1))


def test_claim_pattern_count() -> None:
    for e_s, k in product(range(1, 4), range(0, 5)):
        hops = [(t, d) for t in range(e_s) for d in ("fwd", "rev")]
        found = [p for j in range(k + 1) for p in _patterns(hops, j)]
        assert len(found) == len(set(found)) == _grouped(2 * e_s, k)
        assert len(found) <= sum((6 * e_s) ** j for j in range(k + 1))


def test_claim_pattern_count_counterexample() -> None:
    """The old bound counted hop sequences: 3 for one edge type and one hop."""
    hops = [("e", "fwd"), ("e", "rev")]
    assert len({p for j in range(2) for p in _patterns(hops, j)}) == 5 > 1 + 2


# --------------------------------------------------------------------------
# §3.4.2 / §8.7 cones
# --------------------------------------------------------------------------


def _check_cones(g: dict) -> None:
    every_edge = {tuple(e[:3]) for e in g["edges"]}
    for a, b in product(g["nodes"], repeat=2):
        na, ea = cones.forward(g, a)
        nb, eb = cones.backward(g, b)
        nab, eab = cones.between(g, a, b)
        assert (na & nb, ea & eb) == (nab, eab)  # §8.7
        for ns, es in ((na, ea), (nb, eb), (nab, eab)):
            assert all(u in ns and v in ns for u, v, _l in es)  # subgraph
            assert es <= every_edge
        assert nab <= na and nab <= nb and eab <= ea and eab <= eb


def test_claim_cone_intersection_identity() -> None:
    for n in (1, 2, 3):
        for g in digraphs(n, loops=True):
            _check_cones(g)


def _simple_between(g: dict, a: str, b: str) -> set[str]:
    """N_AB under the pre-#139 reading: nodes on a simple path A →* B."""
    return {n for ns, _e in simple_paths(g, a) if ns[-1] == b for n in ns}


def test_claim_cone_old_counterexample_now_holds() -> None:
    g = {
        "nodes": {v: {} for v in ("A", "X", "B", "n")},
        "edges": [("A", "X", "e"), ("X", "B", "e"), ("B", "n", "e"), ("n", "X", "e")],
    }
    na, _ = cones.forward(g, "A")
    nb, _ = cones.backward(g, "B")
    # n is on a simple path from A and on one to B, but on none from A to B.
    assert "n" in {m for ns, _e in simple_paths(g, "A") for m in ns}
    assert any(ns[-1] == "B" for ns, _e in simple_paths(g, "n"))
    assert "n" not in _simple_between(g, "A", "B")
    # Under §3.4.2 (reachability) the identity holds on the same graph.
    nab, _ = cones.between(g, "A", "B")
    assert na & nb == nab == {"A", "X", "B", "n"}


# --------------------------------------------------------------------------
# §3.4.5 projection lemma
# --------------------------------------------------------------------------


def _typings(n: int) -> list[tuple[str, ...]]:
    """Every typing of *n* nodes up to renaming the types: T0 comes first, and a
    new type is the next one."""
    out: list[tuple[int, ...]] = [()]
    for _ in range(n):
        out = [t + (k,) for t in out for k in range(max(t, default=-1) + 2)]
    return [tuple(f"T{k}" for k in t) for t in out]


def _typed_graphs():
    """Every graph on ≤ 3 nodes with every typing h, and the image h(G_I): the
    smallest schema graph that satisfies H1.  A larger one only adds walks."""
    for n in (1, 2, 3):
        for g, types in product(digraphs(n, loops=True), _typings(n)):
            h = dict(zip(g["nodes"], types))
            edges = sorted({(h[u], h[v], lab) for u, v, lab in g["edges"]})
            yield g, h, {"nodes": {t: {} for t in types}, "edges": edges}


def test_claim_projection_lemma() -> None:
    for g, h, schema in _typed_graphs():
        for a, b in product(g["nodes"], repeat=2):
            nodes, edges = cones.between(g, a, b)
            types, edge_types = cones.between(schema, h[a], h[b])
            assert {h[n] for n in nodes} <= types, (g, h, a, b)
            assert {(h[u], h[v], lab) for u, v, lab in edges} <= edge_types


def _walks_either_way(g: dict, start: str, most: int):
    """Every walk of ≤ *most* hops in U(G) from *start*: (end, nodes, edges)."""
    todo = [(start, (start,), ())]
    while todo:
        end, ns, es = todo.pop()
        yield end, ns, es
        if len(es) < most:
            for e in g["edges"]:
                for src, dst in {(e[0], e[1]), (e[1], e[0])}:
                    if src == end:
                        todo.append((dst, (*ns, dst), (*es, e)))


def _anchor_scope(g: dict, a: str, b: str, most: int) -> tuple[set, set]:
    """``G_{a,b}`` of §3.4.6: what lies on a walk of ≤ *most* hops in U(G)."""
    walks = [(ns, es) for end, ns, es in _walks_either_way(g, a, most) if end == b]
    return {n for ns, _es in walks for n in ns}, {e for _ns, es in walks for e in es}


def test_claim_projection_lemma_for_anchor_sets() -> None:
    """§3.4.6: with reverse hops and the bound h on the number of hops."""
    for g, h, schema in _typed_graphs():
        for most in (1, 2, 3):
            scope = {
                (s, t): _anchor_scope(schema, s, t, most)
                for s, t in product(schema["nodes"], repeat=2)
            }
            for a in g["nodes"]:
                for b, ns, es in _walks_either_way(g, a, most):
                    types, edge_types = scope[h[a], h[b]]
                    assert {h[n] for n in ns} <= types, (g, h, a, b)
                    assert {(h[u], h[v], lab) for u, v, lab in es} <= edge_types


def test_claim_projection_of_a_reverse_hop_counterexample() -> None:
    """Sale ← Customer → Return is a path between two instances, and none of its
    types lies in the directed G_AB of §3.4.5."""
    edges = [("Customer", "Sale", "placed"), ("Customer", "Return", "sent")]
    schema = {"nodes": {"Customer": {}, "Sale": {}, "Return": {}}, "edges": edges}
    assert cones.between(schema, "Sale", "Return") == (set(), set())
    assert _anchor_scope(schema, "Sale", "Return", 1) == (set(), set())
    both = _anchor_scope(schema, "Sale", "Return", 2)
    assert both == (set(schema["nodes"]), set(edges))


# --------------------------------------------------------------------------
# §8.8 Allen
# --------------------------------------------------------------------------


def _proof_tree(a: float, b: float, c: float, d: float) -> str:
    """The three-comparison decision tree of the §8.8 proof."""
    if a == c:
        return "STARTS" if b < d else "EQUALS" if b == d else "STARTED_BY"
    if a < c:
        if b < c:
            return "PRECEDES"
        if b == c:
            return "MEETS"
        return "OVERLAPS" if b < d else "FINISHED_BY" if b == d else "CONTAINS"
    if a > d:
        return "PRECEDED_BY"
    if a == d:
        return "MET_BY"
    return "DURING" if b < d else "FINISHES" if b == d else "OVERLAPPED_BY"


def test_claim_allen_exhaustive() -> None:
    values = (0, 1, 2, 3, 4, 5, None)
    intervals = list(product(values, repeat=2))
    for lv, rv in product(intervals, repeat=2):
        rels = allen.relations(lv, rv)
        if allen.domain_of(lv, rv) == "degenerate":
            assert rels == []
            continue
        assert len(rels) == 1
        assert rels[0] == _proof_tree(*allen._bounds(lv), *allen._bounds(rv))


# --------------------------------------------------------------------------
# §8.10 entropy
# --------------------------------------------------------------------------


def _entropy(counts: tuple[int, ...]) -> float:
    total = sum(counts)
    return -sum(c / total * math.log2(c / total) for c in counts if c)


def test_claim_entropy() -> None:
    for k in range(1, 5):
        for counts in product(range(1, 5), repeat=k):
            h = _entropy(counts)
            assert h <= math.log2(k) + 1e-12
            assert (abs(h) < 1e-12) == (k == 1)
            if len(set(counts)) == 1:
                assert abs(h - math.log2(k)) < 1e-12
            elif k > 1:
                assert h < math.log2(k) - 1e-12


# --------------------------------------------------------------------------
# §8.1 the derived Kripke structure
# --------------------------------------------------------------------------


def _bounds(elem: tuple) -> tuple[int, int | None]:
    return (1, 1) if elem[0] == "hop" else (elem[3], elem[4])


def _k_pi_steps(g: dict, pattern: tuple, state: tuple, memory: bool):
    """R_π of §8.1 from *state* = (node, element, μ), μ = (iterations, visited)."""
    n, i, (k, seen) = state

    def enter(j: int, k0: int, before: frozenset):
        elem = pattern[j]
        most = _bounds(elem)[1]
        if most is not None and k0 >= most:
            return
        mode = "WALK" if elem[0] == "hop" else elem[5]
        for a, b, lab in (e[:3] for e in g["edges"]):
            src, dst = (a, b) if elem[2] == "fwd" else (b, a)
            if lab != elem[1] or src != n:
                continue
            if not memory:
                yield (dst, j, (0, frozenset()))
                continue
            at_entry = before | ({n} if mode == "SIMPLE" else set())
            new = {"SIMPLE": dst, "TRAIL": (a, b), "WALK": None}[mode]
            if new is not None and new in at_entry:
                continue
            grown = at_entry if new is None else at_entry | {new}
            yield (dst, j, (k0 + 1, frozenset(grown)))

    if i >= 0:
        yield from enter(i, k, seen)
        if memory and k < _bounds(pattern[i])[0]:
            return
    for j in range(i + 1, len(pattern)):
        yield from enter(j, 0, frozenset())
        if _bounds(pattern[j])[0] > 0:
            return


def _k_pi_paths(g: dict, s: str, pattern: tuple) -> Counter:
    """Node sequences of the paths of K_π from (s, 0, ∅) to an accepting state."""
    out: Counter = Counter()

    def accepting(state: tuple) -> bool:
        _n, i, (k, _seen) = state
        done = i < 0 or k >= _bounds(pattern[i])[0]
        return done and all(_bounds(e)[0] == 0 for e in pattern[i + 1 :])

    def walk(state: tuple, nodes: tuple) -> None:
        out[nodes] += accepting(state)
        for nxt in _k_pi_steps(g, pattern, state, True):
            walk(nxt, nodes + (nxt[0],))

    walk((s, -1, (0, frozenset())), (s,))
    return +out


_K_PATTERNS = (
    HOP,
    (("hop", "e", "rev", True),),
    (("hop", "e", "fwd", True), ("hop", "e", "rev", True)),
    *((("repeat", "e", "fwd", lo, None, m),)
      for lo in (0, 1, 2) for m in ("SIMPLE", "TRAIL")),
    *((("repeat", "e", "fwd", lo, 3, m),)
      for lo in (0, 2) for m in ("SIMPLE", "TRAIL", "WALK")),
    (("hop", "e", "fwd", True), ("repeat", "e", "rev", 0, None, "SIMPLE")),
    (("repeat", "e", "fwd", 0, 2, "TRAIL"), ("hop", "e", "fwd", True)),
    (("repeat", "e", "fwd", 1, 2, "SIMPLE"), ("repeat", "e", "fwd", 0, 1, "SIMPLE")),
)  # fmt: skip


def test_claim_kripke_paths_are_instances() -> None:
    for g in [*digraphs(3, loops=False), *digraphs(2, loops=True)]:
        for pattern in _K_PATTERNS:
            for s in g["nodes"]:
                insts = Counter(i[0] for i in paths.instances(g, s, pattern))
                assert _k_pi_paths(g, s, pattern) == insts, (g["edges"], s, pattern)


def test_claim_kripke_without_memory_counterexample() -> None:
    """On s ⇄ t the states (node, position) alone have a cycle; no instance does."""
    g = {"nodes": {"s": {}, "t": {}}, "edges": [("s", "t", "e"), ("t", "s", "e")]}
    at_t = ("t", 0, (0, frozenset()))
    (back,) = _k_pi_steps(g, REPEAT_0, at_t, False)
    assert at_t in _k_pi_steps(g, REPEAT_0, back, False)
    assert {i[0] for i in paths.instances(g, "s", REPEAT_0)} == {("s",), ("s", "t")}


# --------------------------------------------------------------------------
# §8.14 query DAG canonical form
# --------------------------------------------------------------------------

_JOINS = ("Customer", "Customer placed Sale")
_KINDS = list(product((False, True), repeat=2))
"""A customer is (x > 5, has a sale): the leaves here tell no two others apart."""
_WHERES = {name: frozenset(k for k in _KINDS if keep(k)) for name, keep in {
    "TRUE": lambda k: True, "FALSE": lambda k: False,
    "x > 5": lambda k: k[0], "NOT x > 5": lambda k: not k[0]}.items()}  # fmt: skip


def _leaf_result(leaf: tuple) -> frozenset:
    joined = {k for k in _KINDS if k[1] or leaf[0] == _JOINS[0]}
    return frozenset(joined & _WHERES[leaf[1]])


def _contains(a: tuple, b: tuple, same_join: bool) -> bool:
    """``contains`` of §8.14; *same_join* False is the rule before #282."""
    if len(a) != 2 or len(b) != 2 or (same_join and a[0] != b[0]):
        return False
    return _WHERES[a[1]] <= _WHERES[b[1]]  # BDD implication over one atom


def _make(op: str, a: tuple, b: tuple, same_join: bool = True) -> tuple:
    """``QueryDAG.make`` of §8.14; a node is its own (op, left, right) key."""
    top = (_JOINS[0], "TRUE")
    if a == b:
        return a
    for x, y in ((a, b), (b, a)):
        empty = len(x) == 2 and x[1] == "FALSE"
        if empty:
            return y if op == "union" else x
        if x == top:
            return x if op == "union" else y
        if _contains(x, y, same_join):
            return y if op == "union" else x
    return (op, a, b)


def _unsound(same_join: bool) -> list[tuple]:
    """Compositions, up to two operators deep, whose node returns something else."""
    known = {(leaf, _leaf_result(leaf)) for leaf in product(_JOINS, _WHERES)}
    wrong = []
    for _ in range(2):
        for (a, ra), (b, rb) in list(product(known, repeat=2)):
            for op, result in (("union", ra | rb), ("intersect", ra & rb)):
                node = _make(op, a, b, same_join)
                known.add((node, result))
                if _node_result(node) != result:
                    wrong.append((op, a, b))
    return wrong


def _node_result(node: tuple) -> frozenset:
    if len(node) == 2:
        return _leaf_result(node)
    a, b = _node_result(node[1]), _node_result(node[2])
    return a | b if node[0] == "union" else a & b


def test_claim_canonical_form_is_sound() -> None:
    assert not _unsound(same_join=True)


def test_claim_canonical_form_counterexample() -> None:
    """Without comparing the joins, UNION(x > 5, joined to a sale) loses rows."""
    a, b = (_JOINS[0], "x > 5"), (_JOINS[1], "TRUE")
    assert _make("union", a, b, same_join=False) == b
    assert (True, False) in _leaf_result(a) - _leaf_result(b)
    assert _unsound(same_join=False)
    assert _make("union", a, b) == ("union", a, b)


# --------------------------------------------------------------------------
# §8.13 walk vs simple
# --------------------------------------------------------------------------


def _walk_fixpoint(g: dict, base: set[str], guard: set[str] | None) -> set[str]:
    """Least fixpoint of R(x) :- base(x).  R(x) :- guard(x), E(x, y), R(y)."""
    r = set(base)
    changed = True
    while changed:
        changed = False
        for x, y, _l in g["edges"]:
            if y in r and x not in r and (guard is None or x in guard):
                r.add(x)
                changed = True
    return r


def _modes():
    return [(("repeat", "e", "fwd", 0, None, m),) for m in ("SIMPLE", "TRAIL")]


def test_claim_walk_equals_simple_one_hop() -> None:
    s = "v0"  # every start is covered: the graph enumeration is closed under relabelling
    bools = list(product((False, True), repeat=3))
    for g0 in digraphs(3, loops=True):  # EF and EX, self-loops included
        for p in bools:
            g = labelled(g0, p=p)
            phi = {v for v, b in zip(g["nodes"], p) if b}
            ef = s in _walk_fixpoint(g, phi, None)
            ex = any(x == s and y in phi for x, y, _l in g["edges"])
            for pat in _modes():
                assert _pp(g, s, "EXISTS", "EVENTUALLY", PHI, pat) == ef
            assert _pp(g, s, "EXISTS", "NEXT", PHI, HOP) == ex
    for g0 in digraphs(3, loops=False):  # E(φ U ψ)
        for p, q in product(bools, repeat=2):
            g = labelled(g0, p=p, q=q)
            phi = {v for v, b in zip(g["nodes"], p) if b}
            psi = {v for v, b in zip(g["nodes"], q) if b}
            eu = s in _walk_fixpoint(g, psi, phi)
            for pat in _modes():
                assert _pp(g, s, "EXISTS", ("UNTIL", PSI), PHI, pat) == eu


def test_claim_two_hop_body_breaks_walk_reading() -> None:
    assert _two_hop_body_breaks_walk_reading()


def _two_hop_body_breaks_walk_reading() -> bool:
    g = {
        "nodes": {v: {} for v in ("s", "t", "u", "v")},
        "edges": [("s", "t", "a"), ("t", "u", "a"), ("u", "v", "a"), ("v", "t", "a")],
    }
    even_simple = any(
        ns[-1] == "t" and len(es) % 2 == 0 and len(es) > 0
        for ns, es in simple_paths(g, "s")
    )
    # Walks of even length from s: two-step reachability, iterated.
    step = {x: {y for a, y, _l in g["edges"] if a == x} for x in g["nodes"]}
    two = {x: {z for y in step[x] for z in step[y]} for x in g["nodes"]}
    seen, todo = set(), deque(two["s"])
    while todo:
        x = todo.popleft()
        if x not in seen:
            seen.add(x)
            todo.extend(two[x])
    return "t" in seen and not even_simple  # walk s,t,u,v,t has length 4


# --------------------------------------------------------------------------
# §8.13 Theorem 1: the translation, executed (tests/conformance/datalog.py)
# --------------------------------------------------------------------------


def _kleene(g: dict, n: str, c: tuple):
    """A Band 1 condition at node *n* by the reference semantics."""
    props, tag = g["nodes"][n], c[0]
    if tag == "cmp":
        return kleene.compare(props.get(c[1]), c[2], c[3])
    if tag == "cmp2":
        return kleene.compare(props.get(c[1]), c[2], props.get(c[3]))
    if tag == "isnull":
        return props.get(c[1]) is None
    if tag == "not":
        return kleene.not_(_kleene(g, n, c[1]))
    if tag in ("and", "or"):
        fn = kleene.and_ if tag == "and" else kleene.or_
        return fn(_kleene(g, n, d) for d in c[1:])
    memo = g.setdefault("memo", {})  # a PathPred is evaluated once per node
    if (n, c) not in memo:
        _, mode, phi, pattern = c
        case = {"quantifier": "EXISTS", "mode": mode, "phi": phi, "pattern": pattern}
        memo[(n, c)] = ctl.evaluate(g, n, case)
    return memo[(n, c)]


def _reference(g: dict, q: tuple) -> set[str]:
    if q[0] == "where":
        return {n for n in g["nodes"] if kleene.is_true(_kleene(g, n, q[1]))}
    a, b = _reference(g, q[1]), _reference(g, q[2])
    return {"union": a | b, "intersect": a & b, "except": a - b}[q[0]]


def _agree(graphs, queries, keys) -> int:
    checked = 0
    tr = datalog.Translation()
    heads = [tr.query(q) for q in queries]
    program = datalog.Program(tr.rules)  # safe and stratified, or it raises
    for g in graphs:
        model = program.run(datalog.edb(g, keys))
        for q, head in zip(queries, heads):
            got = {t[0] for t in model.get(head, ())}
            assert got == _reference(g, q), (g, q)
            checked += 1
    return checked


def _conditions() -> list[tuple]:
    ops = ("=", "!=", "<", "<=", ">", ">=")
    atoms = [("cmp", "x", op, 1) for op in ops] + [("cmp2", "x", op, "y") for op in ops]
    atoms += [("isnull", "x"), ("isnull", "y")]
    out = atoms + [("not", a) for a in atoms]
    for a, b in combinations(atoms, 2):
        for j in (("and", a, b), ("or", a, b)):
            out += [j, ("not", j)]
    return out


_X1, _X0 = ("prop", "x", "=", 1), ("prop", "x", "=", 0)
_NOT_X0 = ("not", _X0)  # UNKNOWN where x is NULL
_PATTERNS = (
    HOP,
    (("hop", "e", "fwd", True), ("hop", "e", "fwd", True)),
    (("repeat", "e", "fwd", 0, None, "SIMPLE"),),
    (("repeat", "e", "fwd", 1, None, "TRAIL"),),
    (("repeat", "e", "fwd", 0, 2, "SIMPLE"),),
    (("repeat", "e", "fwd", 1, 2, "TRAIL"),),
    (("repeat", "e", "fwd", 0, 2, "WALK"),),
    (("repeat", "e", "fwd", 0, None, "TRAIL"),),
    (("repeat", "e", "fwd", 1, None, "SIMPLE"),),
    (("repeat", "e", "fwd", 2, None, "SIMPLE"),),
    (("repeat", "e", "fwd", 2, None, "TRAIL"),),
)


def _path_queries() -> list[tuple]:
    pps = [("pp", "NEXT", _NOT_X0, HOP)]
    for pat in _PATTERNS:
        pps += [("pp", "EVENTUALLY", _NOT_X0, pat), ("pp", ("UNTIL", _X0), _X1, pat)]
    leaves = [("where", p) for p in pps] + [("where", ("not", p)) for p in pps]
    leaves.append(("where", ("and", pps[3], ("not", ("cmp", "x", "=", 1)))))
    leaves.append(("where", ("or", ("not", pps[5]), ("isnull", "x"))))
    ef, ax = ("where", pps[3]), ("where", ("not", pps[0]))
    return leaves + [(op, ef, ax) for op in ("union", "intersect", "except")]


def _up_to_isomorphism(n: int, *, loops: bool) -> list[dict]:
    """One graph per isomorphism class of x-labelled graphs, x ∈ {NULL, 0, 1}.

    Every query here is invariant under renaming nodes, and the check compares
    whole result sets, so one representative per class decides the class.
    """
    seen, out = set(), []
    for g in digraphs(n, loops=loops):
        for v in product((None, 0, 1), repeat=n):
            nodes = list(g["nodes"])
            forms = []
            for perm in permutations(range(n)):
                ren = {nodes[i]: nodes[perm[i]] for i in range(n)}
                edges = tuple(sorted((ren[a], ren[b]) for a, b, _l in g["edges"]))
                labels = tuple(v[perm.index(i)] for i in range(n))
                forms.append((edges, tuple(map(repr, labels))))
            canon = min(forms)
            if canon not in seen:
                seen.add(canon)
                out.append(labelled(g, x=v))
    return out


def test_claim_datalog_translation() -> None:
    vals = (None, 0, 1, 2)
    single = [
        {"nodes": {"v0": {"x": x, "y": y}}, "edges": []} for x, y in product(vals, vals)
    ]
    checked = _agree(single, [("where", c) for c in _conditions()], ("x", "y"))
    graphs = _up_to_isomorphism(3, loops=False) + _up_to_isomorphism(2, loops=True)
    checked += _agree(graphs, _path_queries(), ("x",))
    assert checked > 0


def _four_nodes_four_edges() -> list[dict]:
    """Every graph of 4 edges that touches 4 nodes, up to isomorphism, x ∈ {0, 1, 2}.

    Three nodes leave no room for a step after two SIMPLE iterations.
    """
    names = ("a", "b", "c", "d")
    renamings = [dict(zip(names, p)) for p in permutations(names)]
    shapes = {
        min(tuple(sorted((r[a], r[b]) for a, b in es)) for r in renamings)
        for es in combinations(permutations(names, 2), 4)
        if len({v for e in es for v in e}) == 4
    }
    return [
        {"nodes": {v: {"x": x} for v, x in zip(names, xs)},
         "edges": [(a, b, "e") for a, b in es]}
        for es in sorted(shapes) for xs in product((0, 1, 2), repeat=4)
    ]  # fmt: skip


# x = 1 until x = 2: with x = 0 neither holds, so UNTIL differs from EVENTUALLY
_FUTURE = (("EVENTUALLY", _X1), (("UNTIL", ("prop", "x", "=", 2)), _X1), ("NEXT", _X1))


def test_claim_datalog_translation_after_min_iterations() -> None:
    queries = [
        ("where", ("pp", mode, phi, (("repeat", "e", "fwd", lo, None, m),)))
        for lo in (1, 2, 3)
        for m in ("SIMPLE", "TRAIL")
        for mode, phi in _FUTURE
    ]
    assert _agree(_four_nodes_four_edges(), queries, ("x",)) > 0


def test_claim_walk_min_one_counterexample() -> None:
    """§8.13: on s ⇄ t with φ at s only, the walk s, t, s has no SIMPLE instance."""
    g = {
        "nodes": {"s": {"p": True}, "t": {"p": False}},
        "edges": [("s", "t", "e"), ("t", "s", "e")],
    }
    reach = _walk_fixpoint(g, {"s"}, None)
    assert any(y in reach for x, y, _l in g["edges"] if x == "s")
    assert not _pp(g, "s", "EXISTS", "EVENTUALLY", PHI, REPEAT_1)
    trail = (("repeat", "e", "fwd", 1, None, "TRAIL"),)
    assert _pp(g, "s", "EXISTS", "EVENTUALLY", PHI, trail)


def _two_label_graphs(most: int) -> list[dict]:
    """Every graph with labels e and f on 3 nodes and at most *most* edges, without
    self-loops, x ∈ {0, 1, 2}, up to renaming of the unlabelled graph."""
    names = ("a", "b", "c")
    renamings = [dict(zip(names, p)) for p in permutations(names)]
    arcs = [(a, b, lab) for a, b in permutations(names, 2) for lab in "ef"]
    shapes = {
        min(tuple(sorted((r[a], r[b], lab) for a, b, lab in es)) for r in renamings)
        for k in range(1, most + 1)
        for es in combinations(arcs, k)
    }
    return [
        {"nodes": {v: {"x": x} for v, x in zip(names, xs)}, "edges": list(es)}
        for es in sorted(shapes) for xs in product((0, 1, 2), repeat=3)
    ]  # fmt: skip


def test_claim_datalog_translation_of_an_unbounded_last_element() -> None:
    """Elements before an UNBOUNDED Repeat, over two edge labels (D4)."""
    before = (
        (("hop", "f", "fwd", True),),
        (("hop", "e", "fwd", True),),
        (("repeat", "f", "fwd", 0, 2, "SIMPLE"),),
        (("repeat", "f", "fwd", 2, 2, "SIMPLE"),),
    )
    pps = [
        ("pp", mode, phi, (*first, ("repeat", "e", "fwd", lo, None, m)))
        for first in before
        for lo in (0, 1, 2)
        for m in ("SIMPLE", "TRAIL")
        for mode, phi in _FUTURE
    ]
    queries = [("where", p) for p in pps]
    queries += [("where", ("not", p)) for p in pps if p[1] != "NEXT"]
    assert _agree(_two_label_graphs(3), queries, ("x",)) > 0


def _path_goes_on_after_the_witness() -> bool:
    """EF φ over ``Repeat(e, 0, UNBOUNDED)`` and then a hop f (D4).

    The walk finds φ and comes back to the f-edge; no instance does, because it
    would repeat a node (SIMPLE: s ⇄ p) or an edge (TRAIL: q → r).
    """
    graphs = {
        "SIMPLE": (("s", "p", "e"), ("p", "s", "e"), ("s", "w", "f")),
        "TRAIL": (("s", "q", "e"), ("q", "r", "e"), ("r", "p", "e"),
                  ("p", "q", "e"), ("r", "w", "f")),
    }  # fmt: skip
    for mode, edges in graphs.items():
        nodes = {v: {"p": v == "p"} for e in edges for v in e[:2]}
        g = {"nodes": nodes, "edges": list(edges)}
        pattern = (("repeat", "e", "fwd", 0, None, mode), ("hop", "f", "fwd", True))
        e_only = {"nodes": nodes, "edges": [e for e in edges if e[2] == "e"]}
        # walks: the nodes with an f-edge ahead, then those that reach p first
        exits = _walk_fixpoint(e_only, {a for a, _b, lab in edges if lab == "f"}, None)
        walks = _walk_fixpoint(e_only, {"p"} & exits, None)
        if "s" not in walks or _pp(g, "s", "EXISTS", "EVENTUALLY", PHI, pattern):
            return False
        with pytest.raises(ValueError, match="D4"):
            datalog.Translation().pathpred(("pp", "EVENTUALLY", _X1, pattern))
    return True


def test_claim_unbounded_repeat_before_another_element_counterexample() -> None:
    assert _path_goes_on_after_the_witness()


# --------------------------------------------------------------------------
# §8.13 Theorem 1: the whole fragment (tests/conformance/fragment.py)
# --------------------------------------------------------------------------

_E, _EB, _F, _FB = ("e", "fwd"), ("e", "rev"), ("f", "fwd"), ("f", "rev")


def _hop(h: tuple, read: bool = True) -> tuple:
    return ("hop", h, read)


def _rep(body: tuple, lo: int, hi: int | None, mode: str = "SIMPLE") -> tuple:
    return ("repeat", body, lo, hi, mode)


_FD_PATTERNS = (
    (_hop(_E),),
    (_hop(_FB),),
    (_hop(_E), _hop(_FB)),
    (_rep((_E, _F), 0, 2),),
    (_rep((_E, _F), 1, 2, "TRAIL"),),
    (_rep((_E, _EB), 1, 2, "TRAIL"),),
    (_rep((_E, _EB), 1, 2, "WALK"),),
    *((_rep((h,), lo, None, m),)
      for h in (_E, _EB) for lo in (0, 1, 2) for m in ("SIMPLE", "TRAIL")),
    *((_hop(_FB, read), _rep((_E,), lo, None))
      for read in (True, False) for lo in (0, 1)),
    (_rep((_F, _FB), 0, 2, "TRAIL"), _rep((_E,), 1, None, "TRAIL")),
)  # fmt: skip
"""Patterns that D4 admits in a PathPred with EVENTUALLY or UNTIL."""

_FD_JOIN_ONLY = (
    (_rep((_E,), 0, None), _hop(_F)),
    (_rep((_E,), 1, None, "TRAIL"), _rep((_F,), 0, None)),
)
"""In a Join an UNBOUNDED Repeat may stand anywhere."""


def _x(alias: str) -> tuple[str, str]:
    return (alias, "x")


def _cmp(alias: str, op: str, right: Any) -> tuple:
    return ("cmp", _x(alias), op, right)


def _query_leaf(start: tuple, joins: tuple = (), where: tuple = ("true",),
                select: tuple = (), at: Any = None) -> tuple:  # fmt: skip
    return ("leaf", start, joins, where, select or (*start, *(j[2] for j in joins)), at)


_LESS = _cmp("a", "<", _x("b"))
_OVER_TWO = (
    ("true",),
    _LESS,
    ("not", _cmp("a", "<=", _x("b"))),
    ("in", _x("b"), (0, 2)),
    ("not", ("in", _x("b"), (0, 2))),
    ("isnull", _x("b")),
    ("isnotnull", _x("b")),
    ("or", ("isnull", _x("b")), _cmp("a", "!=", _x("b"))),
)


def _join_queries(at: Any = None) -> list[tuple]:
    every = (*_FD_PATTERNS, *_FD_JOIN_ONLY)
    joins = [(("a", p, "b", o),) for p in every for o in (False, True)]
    joins += [
        (("a", p, "b", True), ("b", q, "c", True))
        for p in _FD_PATTERNS[:3] for q in _FD_PATTERNS[:6]
    ]  # fmt: skip
    out = [_query_leaf(("a",), j, at=at) for j in joins]
    for c in _OVER_TWO:  # one more alias, and a CrossJoin; a property in the result
        out.append(_query_leaf(("a", "b"), (), c, at=at))
        for optional in (False, True):
            one = (("a", (_hop(_E),), "b", optional),)
            out.append(_query_leaf(("a",), one, c, ("a", _x("b")), at))
    return out


def _nested_queries() -> list[tuple]:
    """A PathPred on either alias; the sub_filter reads the tuple, or nests."""
    away = ("and", _cmp("n", ">", _x("m")), _cmp("n", "!=", _x("a")))
    nested = ("path", "m", "EVENTUALLY", (_rep((_E,), 1, None),), "n", away)
    subs = [_cmp("m", "=", 1), _cmp("m", "=", _x("b"))]
    subs += [("not", subs[1]), nested, ("not", nested)]
    modes = ("EVENTUALLY", "NEXT", ("UNTIL", _cmp("m", "=", 2)), ("UNTIL", nested))
    join = (("a", (_hop(_F),), "b", True),)
    return [
        _query_leaf(("a",), join, where)
        for p, mode, phi in product(_FD_PATTERNS, modes, subs)
        for where in (("path", "a", mode, p, "m", phi),
                      ("not", ("path", "b", mode, p, "m", phi)))
    ]  # fmt: skip


def _composed_queries() -> list[tuple]:
    leaves = [
        _query_leaf(("a",), (("a", (_hop(_E),), "b", True),), select=(_x("a"), _x("b"))),
        _query_leaf(("a", "b"), (), _LESS, (_x("a"), _x("b"))),
        _query_leaf(("a",), (("a", (_rep((_E,), 0, None),), "b", False),),
                    _cmp("a", "=", 1), (_x("b"), _x("a"))),
    ]  # fmt: skip
    out, w = [], ("ref", "w")
    for q, r in product(leaves, repeat=2):
        out += [(op, q, r) for op in ("union", "intersect", "except")]
        out += [("join", q, r, i, j) for i in (0, 1) for j in (0, 1)]
        out.append(("except", ("union", q, r), ("intersect", r, q)))
        out.append(("with", "w", ("except", q, r), ("union", w, ("intersect", w, r))))
        out.append(
            ("with", "w", q, ("except", ("join", w, r, 1, 0), ("join", r, w, 0, 1)))
        )
    return out


def _fd_graphs(step: int, values: tuple = (None, 0, 1, 2)) -> list[dict]:
    """Every shape of at most 3 edges with labels e and f on 3 nodes, and every
    *step*-th choice of x, starting at another one for each shape."""
    shapes = {tuple(g["edges"]) for g in _two_label_graphs(3)}
    names, choices = ("a", "b", "c"), list(product(values, repeat=3))
    return [
        {"nodes": {v: {"x": x} for v, x in zip(names, xs)}, "edges": list(es)}
        for i, es in enumerate(sorted(shapes)) for xs in choices[i % step :: step]
    ]  # fmt: skip


def _long_graphs() -> list[dict]:
    """e, f, e, f along five nodes, alone and with each other edge: two SIMPLE
    iterations of a body of two hops need five nodes."""
    names = "abcde"
    chain = [(a, b, "ef"[i % 2]) for i, (a, b) in enumerate(zip(names, names[1:]))]
    more = [(a, b, lab) for a, b in permutations(names, 2) for lab in "ef"]
    nodes = {v: {"x": x} for v, x in zip(names, (0, 1, None, 1, 2))}
    return [
        {"nodes": nodes, "edges": [*chain, *extra]}
        for extra in [[], *([e] for e in more if e not in chain)]
    ]


_TRIMS = (
    *(("degree", n, d) for n in (1, 2) for d in ("OUT", "IN", "BOTH")),
    ("from", "a"),
    ("to", "b"),
    ("between", "a", "b"),
)
_SINK_FREE = ("trim", ("degree", 1, "OUT"))


def _trimmed_queries(at: Any = None) -> list[tuple]:
    """A TrimJoin around a Join, one around another, and a path after one."""
    out = []
    for optional in (False, True):
        first = ("a", (_hop(_E),), "b", optional)
        second = ("b", (_hop(_FB),), "c", True)
        for one in _TRIMS:
            t1 = ("trim", one)
            out.append(_query_leaf(("a",), (first, t1), select=("a", "b"), at=at))
            out.append(
                _query_leaf(("a",), (first, second, t1), _LESS, tuple("abc"), at)
            )
            for two in _TRIMS:
                t2 = ("trim", two)
                for joins in ((first, t1, t2), (first, t1, second, t2)):
                    aliases = ("a", *(j[2] for j in joins if j[0] != "trim"))
                    out.append(_query_leaf(("a",), joins, select=aliases, at=at))
    nested = (
        "path",
        "a",
        "EVENTUALLY",
        (_rep((_E,), 0, None),),
        "m",
        _cmp("m", "=", 1),
    )
    for one in _TRIMS[:6]:  # before any path; and a Where, which reads the whole graph
        joins = (("trim", one), ("a", (_hop(_E),), "b", False))
        out.append(_query_leaf(("a",), joins, nested, ("a", "b"), at))
    out += [_query_leaf(("a", "b"), (("trim", one),), at=at, select=("a", "b"))
            for one in _TRIMS]  # fmt: skip
    return out


def _same_results(graphs: list[dict], queries: list[tuple], group: int = 40) -> Counter:
    """The program of each query computes what the query means."""
    seen: Counter = Counter()
    for i in range(0, len(queries), group):
        part, compiler = queries[i : i + group], fragment.Compiler()
        heads = [compiler.query(q)[0] for q in part]
        program = datalog.Program(compiler.rules)  # safe and stratified, or it raises
        for g in graphs:
            model = program.run(fragment.edb(g, ("x",)))
            for q, head in zip(part, heads):
                expected = fragment.answer(g, q)
                assert fragment.result(model, head) == expected, (g, q)
                seen["checked"] += 1
                seen["with rows"] += bool(expected)
    return seen


def test_claim_fragment_reference_reads_paths_as_the_oracle() -> None:
    """The meaning of a path in ``fragment.py`` is that of the oracle, on the
    patterns that the oracle has: Repeats of one hop."""

    def old(pattern: tuple) -> tuple:
        return tuple(("hop", *e[1], e[2]) if e[0] == "hop"
                     else ("repeat", *e[1][0], *e[2:]) for e in pattern)  # fmt: skip

    elements = [_hop(h, read) for h in (_E, _FB) for read in (True, False)]
    elements += [_rep((_E,), 1, 2, "WALK")]
    elements += [
        _rep((h,), lo, hi, m)
        for h in (_E, _EB)
        for lo, hi in ((0, None), (1, None), (2, None), (0, 2))
        for m in ("SIMPLE", "TRAIL")
    ]
    patterns = [(a,) for a in elements] + list(product(elements, repeat=2))
    until = (("UNTIL", _cmp("m", "=", 2)), ("UNTIL", ("prop", "x", "=", 2)))
    modes = (("EVENTUALLY", "EVENTUALLY"), until, ("NEXT", "NEXT"))
    for g in _fd_graphs(32):
        for s, p, (mine, theirs) in product(g["nodes"], patterns, modes):
            c = ("path", "c", mine, p, "m", _cmp("m", "=", 1))
            case = {"quantifier": "EXISTS", "mode": theirs, "phi": _X1}
            expected = ctl.evaluate(g, s, {**case, "pattern": old(p)})
            assert fragment.truth(g, {"c": s}, c) == expected, (g, s, p, mine)


def test_claim_datalog_inclusion_of_joins() -> None:
    seen = _same_results(_fd_graphs(8), _join_queries())
    assert seen["with rows"] > seen["checked"] // 2


def test_claim_datalog_inclusion_of_joins_at_an_instant() -> None:
    """Edges with a validity: only those valid at the instant are read."""
    graphs = _timed(_fd_graphs(32))
    for at in (0, 1, 2, 3):
        assert _same_results(graphs, _join_queries(at))["with rows"]


def test_claim_datalog_inclusion_of_nested_paths() -> None:
    graphs, queries = _fd_graphs(64), _nested_queries()
    seen: Counter = Counter()
    for i in range(3):  # each query on a third of the graphs
        seen += _same_results(graphs[i::3], queries[i::3])
    assert seen["with rows"] > seen["checked"] // 2


def test_claim_datalog_inclusion_of_long_bodies() -> None:
    long = [_rep((_E, _F), 0, 2), _rep((_E, _F), 2, 2), _rep((_E, _F), 2, 2, "TRAIL"),
            _rep((_E, _EB), 2, 2, "TRAIL"), _rep((_F, _E), 1, 2)]  # fmt: skip
    queries = [_query_leaf(("a",), (("a", (p,), "b", True),)) for p in long]
    for p, mode in product(long, ("EVENTUALLY", ("UNTIL", _cmp("m", "=", 2)))):
        c = ("path", "a", mode, (p,), "m", _cmp("m", "=", 1))
        queries += [_query_leaf(("a",), (), c), _query_leaf(("a",), (), ("not", c))]
    assert _same_results(_long_graphs(), queries)["with rows"]


def test_claim_datalog_inclusion_of_compositions() -> None:
    assert _same_results(_fd_graphs(32), _composed_queries())["with rows"]


def _timed(graphs: list[dict]) -> list[dict]:
    """Each graph with a validity on its edges: nine pairs of bounds in turn."""
    bounds = list(product((None, 1, 2), (None, 2, 3)))
    return [
        {
            **g,
            "edges": [(*e, *bounds[(i + 2 * k) % 9]) for k, e in enumerate(g["edges"])],
        }
        for i, g in enumerate(graphs)
    ]


def test_claim_datalog_inclusion_of_trims() -> None:
    graphs, timed = _fd_graphs(32), _timed(_fd_graphs(64))
    for i in range(4):  # each query on a quarter of the graphs
        now, at_two = _trimmed_queries()[i::4], _trimmed_queries(2)[i::4]
        assert _same_results(graphs[i::4], now)["with rows"]
        assert _same_results(timed[i::4], at_two)["with rows"]


def _repeated(g: dict, criterion: tuple) -> frozenset:
    """The other reading of a degree criterion: trim until nothing changes."""
    kept = frozenset(g["nodes"])
    while (now := fragment.trim(g, kept, {}, criterion)) != kept:
        kept = now
    return kept


def _acyclic(g: dict) -> bool:
    return not any(b in fragment.trim(g, g["nodes"], {"x": a}, ("to", "x")) and
                   a in fragment.trim(g, g["nodes"], {"x": b}, ("to", "x"))
                   for a, b, *_ in g["edges"])  # fmt: skip


def test_claim_trim_criteria_are_judged_once() -> None:
    """D75: one pass.  Repeating SINK_FREE leaves nothing of a graph without a
    cycle, and the graph of a star schema has none."""
    sink_free = _SINK_FREE[1]
    chain = {
        "nodes": {v: {} for v in "abc"},
        "edges": [("a", "b", "e"), ("b", "c", "e")],
    }
    once = fragment.trim(chain, chain["nodes"], {}, sink_free)
    assert once == {"a", "b"}  # b keeps its place though c is gone
    assert fragment.trim(chain, once, {}, sink_free) == {"a"}  # a second TrimJoin
    assert _repeated(chain, sink_free) == set()

    seen: Counter = Counter()
    for g in digraphs(3, loops=True):
        once = fragment.trim(g, g["nodes"], {}, sink_free)
        assert _repeated(g, sink_free) <= once == {e[0] for e in g["edges"]}
        if _acyclic(g):
            assert _repeated(g, sink_free) == set()
            seen["differ"] += bool(once)
        else:
            assert _repeated(g, sink_free)
            seen["cyclic"] += 1
    assert seen["differ"] and seen["cyclic"]


def test_claim_trim_example_of_a_star() -> None:
    """§10.1 Example 7 had SINK_FREE around sales and stores, which are never
    the source of an edge: no tuple was left.  Around the customer it keeps them."""
    g = {
        "nodes": {v: {} for v in ("c1", "c2", "s1", "p1", "t1")},
        "edges": [("c1", "s1", "placed"), ("p1", "s1", "in"), ("p1", "t1", "promoted")],
    }
    paths = (
        ("c", (_hop(("placed", "fwd")),), "s", False),
        ("s", (_hop(("in", "rev")),), "d", False),
        ("d", (_hop(("promoted", "fwd")),), "st", False),
    )
    select = ("c", "s", "d", "st")
    around_all = _query_leaf(("c",), (*paths, _SINK_FREE), select=select)
    around_customer = _query_leaf(("c",), (_SINK_FREE, *paths), select=select)
    assert fragment.answer(g, around_all) == set()
    assert fragment.answer(g, around_customer) == {("c1", "s1", "p1", "t1")}


def test_claim_cone_rule_on_nested_trims() -> None:
    """Rule 9 on tuples: REACHABLE_FROM and REACHABLE_TO, one directly around the
    other, are REACHABLE_BETWEEN.  A degree criterion between them reads one cone,
    and the merged cone may stand neither inside nor outside it."""
    path, one, two = (
        ("a", (_hop(_E),), "b", True),
        *(("trim", c) for c in (("from", "a"), ("to", "b"))),
    )
    between = ("trim", ("between", "a", "b"))

    def rows(g: dict, *trims: tuple) -> set:
        joins = (path, ("a", (_hop(_FB),), "c", True), *trims)
        return fragment.answer(g, _query_leaf(("a",), joins, select=("a", "b", "c")))

    graphs = _fd_graphs(64, (1,) * 4)
    for g in graphs:
        assert rows(g, one, two) == rows(g, two, one) == rows(g, between), g
        for after in (_SINK_FREE, ("trim", ("degree", 2, "BOTH"))):
            assert rows(g, one, two, after) == rows(g, between, after), g
    degree = ("trim", ("degree", 2, "BOTH"))
    assert any(
        rows(g, one, degree, two)
        not in (rows(g, between, degree), rows(g, degree, between))
        for g in graphs
    )


def test_claim_datalog_inclusion_counterexample() -> None:
    """D2 spoke of ScalarConds only, so CONCURRENT with a tolerance was in F_D.

    A program sees the order of the values and its own constants.  Two graphs
    that differ only in how far apart two values are give the same result.
    """
    edges = [("a", "b", "e"), ("b", "c", "e")]
    near, far = (
        {"nodes": {"a": {"x": 100}, "b": {"x": v}, "c": {"x": None}}, "edges": edges}
        for v in (104, 108)
    )
    queries = [*_join_queries(), *_nested_queries()[::7]]
    queries = [q for q in queries if all(isinstance(s, str) for s in q[4])]
    assert _same_results([near, far], queries)["with rows"]
    for q in queries:  # results of nodes, not of values
        assert fragment.answer(near, q) == fragment.answer(far, q), q
    concurrent = [allen.point("CONCURRENT", 100, v, 5) for v in (104, 108)]
    assert concurrent == [True, False]


# --------------------------------------------------------------------------
# §8.13 D1–D6: what fails without each condition
# --------------------------------------------------------------------------

SPEC = claims.DOC.parents[1] / "motivation" / "dimensional_graph_modelling.md"


def _hypotheses(prefix: str) -> set[str]:
    """The labels the spec states, so that a new one needs a counterexample."""
    text = SPEC.read_text(encoding="utf-8")
    return set(re.findall(rf"^({prefix}[0-9]+)  ", text, re.MULTILINE))


def _constants(db: dict[str, set]) -> set:
    return {c for facts in db.values() for fact in facts for c in fact}


def _creates_a_value(create) -> bool:
    """*create*(2, 3) is outside every constant a program can derive."""
    g = {"nodes": {"u": {"x": 2}, "v": {"x": 3}}, "edges": [("u", "v", "e")]}
    db = datalog.edb(g, ("x",))
    tr = datalog.Translation()
    for q in _path_queries():
        tr.query(q)
    model = datalog.Program(tr.rules).run(db)
    assert _constants(model) == _constants(db)  # a safe program creates none
    return create(2, 3) not in _constants(model)


def _maximal_trace_is_not_a_walk() -> bool:
    """EG φ on s ⇄ t → w, φ at s and t only.

    The walk s, t, s, t, … stays in φ.  Every maximal simple trace ends at w.
    """
    p = {"s": True, "t": True, "w": False}
    g = {
        "nodes": {v: {"p": b} for v, b in p.items()},
        "edges": [("s", "t", "e"), ("t", "s", "e"), ("t", "w", "e")],
    }
    succ = {v: {y for x, y, _l in g["edges"] if x == v} for v in p}
    walks = {v for v, b in p.items() if b}  # greatest fixpoint of φ ∧ EX
    while (kept := {v for v in walks if not succ[v] or succ[v] & walks}) != walks:
        walks = kept
    return "s" in walks and not _pp(g, "s", "EXISTS", "GLOBALLY", PHI, REPEAT_0)


def _strategy_selects_before_the_mode() -> bool:
    """EF φ on s → t → u, φ at u only: SHORTEST keeps s → t alone."""
    g = {
        "nodes": {"s": {"p": False}, "t": {"p": False}, "u": {"p": True}},
        "edges": [("s", "t", "e"), ("t", "u", "e")],
    }
    case = {"quantifier": "EXISTS", "mode": "EVENTUALLY", "phi": PHI,
            "pattern": REPEAT_1}  # fmt: skip
    return ctl.evaluate(g, "s", case) and not ctl.evaluate(
        g, "s", {**case, "strategy": ("SHORTEST",)}
    )


def _recursion_through_except() -> bool:
    """P = N EXCEPT P is not stratified, and no set of nodes satisfies it."""
    rule = (("p", ("?x",)), (("pos", "node", ("?x",)), ("neg", "p", ("?x",))))
    with pytest.raises(ValueError, match="not stratifiable"):
        datalog.Program([rule])
    nodes = {"u", "v"}
    subsets = [set(c) for k in range(3) for c in combinations(nodes, k)]
    return all(s != nodes - s for s in subsets)


def test_claim_fragment_conditions_are_used() -> None:
    fails = {
        "D1": lambda: _creates_a_value(lambda a, b: sum((a, b))),  # Agg SUM(x)
        "D2": lambda: _creates_a_value(lambda a, b: a * b),  # ArithExpr
        "D3": _maximal_trace_is_not_a_walk,
        "D4": lambda: (
            _two_hop_body_breaks_walk_reading() and _path_goes_on_after_the_witness()
        ),
        "D5": _strategy_selects_before_the_mode,
        "D6": _recursion_through_except,
    }
    assert set(fails) == _hypotheses("D")
    for condition, witness in fails.items():
        assert witness(), condition


# --------------------------------------------------------------------------
# §8.15 parameter completeness (the algorithm is tests/conformance/params.py)
# --------------------------------------------------------------------------

GRAINS = ("EVENT", "PERIOD", "ACCUMULATING")


def _sample(domain: Any, most: int) -> tuple:
    """The values of a slot: all of a finite domain, a part of an infinite one."""
    parts = {
        "nat": tuple(range(most + 1)),
        "nat or UNBOUNDED": (*range(most + 1), None),
        "duration": (-1, 0, 1),
    }
    return parts[domain] if isinstance(domain, str) else domain


def _assignments(slots: list, most: int) -> list[dict]:
    """Π(q), dependent slots included only where another slot brings them."""
    out: list[dict] = [{}]
    for s in slots:
        out = [
            b
            for a in out
            for b in (
                [{**a, s.name: v} for v in _sample(s.domain, most)]
                if s.when is None or a[s.when[0]] == s.when[1]
                else [a]
            )
        ]
    return out


def _constructed(q: dict, sigma: dict, a: dict) -> bool:
    """q(π) judged clause by clause by the oracle, on the values alone."""
    for i, path in enumerate(q["paths"]):
        strategy = (a[f"p{i}.strategy"], a.get(f"p{i}.k"))
        if paths.promote_check(strategy, path["promote"]) == REJECTED:
            return False
        try:
            paths.select({"nodes": {}, "edges": []}, [], strategy)
        except Undefined:
            return False
        if path["repeat"]:
            bounds = {b: a[f"p{i}.{b}"] for b in ("min", "max", "mode")}
            if structure.repeat(bounds) == REJECTED:
                return False
    for i, facts in enumerate(q["orderings"]):
        rel = a[f"o{i}.relation"]
        # an Allen relation reads the intervals of the facts; EVENT has a point
        has = ["point" if sigma["grain"][f] == "EVENT" else "interval" for f in facts]
        args = has if rel in allen.ALLEN else ["point", "point"]
        case = {"relation": rel, "args": args, "tolerance": a.get(f"o{i}.tolerance")}
        if allen.typing(case) == REJECTED:
            return False
    return True


def _parameter_skeletons():
    """One path, one ordering, and both; every flag and every pair of grains."""
    flags = [{"repeat": r, "promote": p} for r in (False, True) for p in (False, True)]
    for path in flags:
        yield {"paths": [path], "orderings": []}, {"grain": {}}
    for left, right in product(GRAINS, repeat=2):
        sigma = {"grain": {"f": left, "g": right}}
        yield {"paths": [], "orderings": [("f", "g")]}, sigma
        yield {"paths": [flags[3]], "orderings": [("f", "g")]}, sigma
    yield {"paths": [flags[1], flags[2]], "orderings": []}, {"grain": {}}


def _finite_part(slots: list, valid: list[dict]) -> set[frozenset]:
    names = {s.name for s in slots if s.finite}
    return {frozenset((k, v) for k, v in a.items() if k in names) for a in valid}


def test_claim_parameters_are_characterized() -> None:
    for q, sigma in _parameter_skeletons():
        slots, conditions = params.characterize(q, sigma)
        parts = []
        for most in (2, 3):
            space = _assignments(slots, most)
            valid = [a for a in space if all(c(a) for c in conditions)]
            assert valid == [a for a in space if _constructed(q, sigma, a)], q
            parts.append(_finite_part(slots, valid))
        # the parametric skeleton is finite, whatever part of ℕ is read
        assert parts[0] == parts[1]
        assert 0 < len(parts[0]) <= math.prod(len(s.domain) for s in slots if s.finite)


def test_claim_parameters_annotations_alone_counterexample() -> None:
    """No annotation speaks of a Repeat, so by Σ alone every value was valid."""
    q = {"paths": [{"repeat": True, "promote": False}], "orderings": []}
    slots, _conditions = params.characterize(q, {"grain": {}})
    space = _assignments(slots, 3)
    bad = [a for a in space if not _constructed(q, {"grain": {}}, a)]
    shapes = {(a["p0.min"], a["p0.max"], a["p0.mode"]) for a in bad}
    assert (3, 2, "SIMPLE") in shapes and (0, None, "WALK") in shapes


# --------------------------------------------------------------------------
# §8.16.6 neighbourhood, ADR 0007 d_S
# --------------------------------------------------------------------------


def _groupby_neighbours(keys: frozenset, vp: tuple) -> set:
    return {(keys - {k}) | {k2} for k in keys for k2 in vp if k2 not in keys}


def test_claim_neighbourhood_bound() -> None:
    for n in range(0, 7):
        props = tuple(f"k{i}" for i in range(n))
        for g in range(0, n + 1):
            for keys in combinations(props, g):
                found = _groupby_neighbours(frozenset(keys), props)
                assert len(found) == g * (n - g), (keys, n)
    m, g, vp, length, e_ab, a, aggfn, p_ord = 10, 1, 15, 2, 5, 1, 6, 3
    total = m + g * (vp - g) + 2 * length * e_ab + a * aggfn + 2 * p_ord
    assert total == 56  # §8.16.8


def _toy_points() -> list[tuple]:
    """(Where atoms, GroupBy keys, two hops, AggFn, ordered value, unordered one)."""
    subsets = [frozenset(c) for r in range(4) for c in combinations(range(3), r)]
    wheres = [s for s in subsets if 2 not in s]  # m = 2 atoms
    hops = list(product(range(4), repeat=2))  # L = 2 hops over 2|E_AB| = 4
    return list(product(wheres, subsets, hops, range(3), range(3), range(4)))


def _one_move(p: tuple, q: tuple) -> bool:
    """*q* is one move of the §8.16.6 table away from *p*, read from the texts."""
    changed = [i for i, (a, b) in enumerate(zip(p, q)) if a != b]
    if len(changed) != 1:
        return False
    a, b = p[changed[0]], q[changed[0]]
    return {
        0: lambda: len(a ^ b) == 1,
        1: lambda: len(a) == len(b) and len(a ^ b) == 2,
        2: lambda: sum(x != y for x, y in zip(a, b)) == 1,
        3: lambda: True,
        4: lambda: abs(a - b) == 1,
        5: lambda: True,
    }[changed[0]]()


def test_claim_neighbourhood_bound_on_a_toy_space() -> None:
    points = _toy_points()
    starts = [p for p in points if p[2] == (0, 1) and p[3] == p[5] == 0]
    assert len(starts) == 4 * 8 * 3
    for p in starts:
        g = len(p[1])
        bound = 2 + g * (3 - g) + 2 * 4 + 1 * 3 + 2 * 1 + (4 - 1)
        assert sum(_one_move(p, q) for q in points) <= bound, p


def test_claim_neighbourhood_bound_counterexample() -> None:
    """The old line 'replace one GroupBy key ≤ |V_P|' fails for g ≥ 2."""
    props = tuple(f"k{i}" for i in range(5))
    two = _groupby_neighbours(frozenset({"k0", "k1"}), props)
    assert len(two) == 2 * (5 - 2) == 6 > len(props)


def _bfs(adj: dict, s) -> dict:
    dist, todo = {s: 0}, deque([s])
    while todo:
        x = todo.popleft()
        for y in adj[x]:
            if y not in dist:
                dist[y] = dist[x] + 1
                todo.append(y)
    return dist


def test_claim_shortest_path_metric() -> None:
    for n in range(1, 6):
        nodes = range(n)
        pairs = list(combinations(nodes, 2))
        for bits in product((0, 1), repeat=len(pairs)):
            adj: dict = {v: set() for v in nodes}
            for (x, y), bit in zip(pairs, bits):
                if bit:
                    adj[x].add(y)
                    adj[y].add(x)
            d = {v: _bfs(adj, v) for v in nodes}
            for x, y in product(nodes, repeat=2):
                if y not in d[x]:
                    assert x not in d[y]
                    continue
                assert d[x][y] == d[y][x] and (d[x][y] == 0) == (x == y)
                for z in nodes:
                    if z in d[y]:
                        assert d[x][z] <= d[x][y] + d[y][z]


_ATOMS, _KEYS, _HOPS, _FNS = ("a1", "a2", "a3"), ("k1", "k2", "k3"), ("h1", "h2"), (
    "SUM", "COUNT", "AVG",
)  # fmt: skip


def _moves(q: tuple) -> set:
    """The four structural moves of ADR 0007 on a toy skeleton."""
    where, key, hop, fn = q
    out = {(where ^ {a}, key, hop, fn) for a in _ATOMS}
    out |= {(where, k, hop, fn) for k in _KEYS if k != key}
    out |= {(where, key, h, fn) for h in _HOPS if h != hop}
    out |= {(where, key, hop, f) for f in _FNS if f != fn}
    return out


def test_claim_move_graph() -> None:
    wheres = [frozenset(c) for r in range(4) for c in combinations(_ATOMS, r)]
    space = list(product(wheres, _KEYS, _HOPS, _FNS))
    adj = {q: _moves(q) for q in space}
    for q, nbrs in adj.items():
        assert all(q in adj[r] for r in nbrs)  # every move has an inverse
    width = max(map(len, adj.values()))
    start = (frozenset({"a1"}), "k1", "h1", "SUM")
    dist = _bfs(adj, start)
    for k in range(4):
        assert sum(1 for v in dist.values() if v <= k) <= sum(
            width**j for j in range(k + 1)
        )
    assert dist[(frozenset(), "k2", "h1", "COUNT")] == 3  # the ADR's example


# --------------------------------------------------------------------------
# §8.11 Q_valid enumeration (the witness of tests/conformance/qvalid.py)
# --------------------------------------------------------------------------


def _schema(nodes: dict, edge: tuple, measures=None, bronze=()) -> dict:
    return {"nodes": nodes, "edge": edge, "measures": measures or {},
            "bronze": set(bronze)}  # fmt: skip


_QVALID_SCHEMAS = {
    "no properties": _schema({"A": ("dim", {}), "B": ("dim", {})}, ("A", "e", "B")),
    "numeric dimension attribute": _schema(
        {"A": ("dim", {"age": "Integer"}), "F": ("fact", {})}, ("A", "placed", "F")
    ),
    "String on a BRONZE dimension, Boolean": _schema(
        {"A": ("dim", {"s": "String"}), "B": ("dim", {"f": "Boolean"})},
        ("A", "e", "B"),
        bronze="A",
    ),
    "additive measure": _schema(
        {"A": ("dim", {}), "F": ("fact", {"rev": "Real"})},
        ("A", "placed", "F"),
        {("F", "rev"): "ADDITIVE"},
    ),
    "non-additive measure": _schema(
        {"A": ("dim", {}), "F": ("fact", {"qty": "Integer"})},
        ("A", "placed", "F"),
        {("F", "qty"): "NON_ADDITIVE"},
    ),
    "Degenerate attribute": _schema(
        {"A": ("dim", {}), "F": ("fact", {"ref": "Integer"})},
        ("A", "placed", "F"),
        {("F", "ref"): "DEGENERATE"},
    ),
    "an Integer and a Real, compared with each other": _schema(
        {"A": ("dim", {"age": "Integer"}), "F": ("fact", {"rev": "Real"})},
        ("A", "placed", "F"),
        {("F", "rev"): "ADDITIVE"},
    ),
}


def _lattice_prefix(schema: dict, most: int) -> list[tuple]:
    """``dgm_what_can_i_answer``'s order, as witness terms, up to grade *most*.

    The only place a claim check reads ``sqldim``: it supplies the value under
    test, never the expected one.
    """
    from sqldim.core.query.dgm.annotations import (
        Additivity,
        AdditivityKind,
        Degenerate,
        Grain,
        GrainKind,
        MedallionLayer,
        MedallionLayerKind,
    )
    from sqldim.core.query.dgm.lattice import QuestionLattice
    from sqldim.core.query.dgm.lattice._enumerate import skeletons
    from sqldim.core.query.dgm.model import (
        DGMModel,
        EdgeKind,
        EdgeType,
        NodeKind,
        NodeType,
        PropType,
    )

    kinds = {"dim": NodeKind.DIM, "fact": NodeKind.FACT}
    nodes = tuple(
        NodeType(t, kinds[k], {p: PropType(d) for p, d in props.items()})
        for t, (k, props) in schema["nodes"].items()
    )
    sigma: list = [
        Grain(t, GrainKind.EVENT)
        for t, (k, _) in schema["nodes"].items()
        if k == "fact"
    ]
    for (fact, prop), kind in schema["measures"].items():
        if kind == "NON_ADDITIVE":
            sigma.append(Additivity(fact, prop, AdditivityKind.NON_ADDITIVE))
        elif kind == "DEGENERATE":
            sigma.append(Degenerate(prop, fact=fact))
    sigma += [MedallionLayer(t, MedallionLayerKind.BRONZE) for t in schema["bronze"]]
    src, label, dst = schema["edge"]
    model = DGMModel(
        node_types=nodes,
        edge_types=(EdgeType(src, dst, label, EdgeKind.VERB),),
        sigma=tuple(sigma),
        sigma_kinds=frozenset(
            {"Additivity", "BridgeSemantics", "Conformed", "Degenerate",
             "FactlessFact", "Grain", "MedallionLayer", "RolePlaying"}
        ),
    )  # fmt: skip
    lat = QuestionLattice(model, max_anchors=2, max_hops=1)
    # ``enumerate`` is this generator with a question_key filter (QH6); the
    # generator is read directly, so a duplicate it emits is not filtered.
    out = []
    for sk in skeletons(lat.space([src, dst], max_hops=1)):
        assert sk.join == (("a1", ((src, label, dst, "+"),)),)
        mine = (_fn(sk.where), _band2(sk.band2), _band3(sk.band3))
        if qvalid.grade(mine) > most:
            break
        out.append(mine)
    return out


def _term(t: tuple) -> tuple:
    kind = t[0]
    if kind == "agg":
        return ("agg", t[1], _term(t[2]))
    if kind == "win":
        head = t[1][:2] + tuple(None if r is None else _term(r) for r in t[1][2:])
        order = tuple((_term(r), d) for r, d in t[3])
        return ("win", head, frozenset(_term(r) for r in t[2]), order)
    if kind == "cmp" and t[3][0] == "param":
        return ("cmp", _term(t[1]), t[2], "?")
    if kind == "cmp":
        return qvalid.pair(_term(t[1]), t[2], _term(t[3]))
    return tuple(t)


def _fn(flt: tuple) -> tuple:
    atoms, f = flt

    def value(bits: tuple) -> bool:
        node = f
        while not isinstance(node, bool):
            node = node[2] if bits[node[0]] else node[1]
        return node

    names = [_term(a) for a in atoms]
    models = frozenset(
        frozenset(a for a, b in zip(names, bits) if b)
        for bits in product((False, True), repeat=len(names))
        if value(bits)
    )
    return frozenset(names), models


def _band2(b2):
    if b2 is None:
        return None
    return (frozenset(map(_term, b2[0])), frozenset(map(_term, b2[1])), _fn(b2[2]))


def _band3(b3):
    return None if b3 is None else (frozenset(map(_term, b3[0])), _fn(b3[1]))


def test_claim_question_enumeration() -> None:
    for name, schema in _QVALID_SCHEMAS.items():
        expected = qvalid.Domain(schema).skeletons()
        emitted = _lattice_prefix(schema, qvalid.GRADE)
        grades = [qvalid.grade(s) for s in emitted]
        assert grades == sorted(grades), name  # §12.3: by grade within a Join
        assert len(set(emitted)) == len(emitted), name  # each element once
        missing, extra = expected - set(emitted), set(emitted) - expected
        assert not missing and not extra, (name, sorted(map(qvalid.key, missing))[:3],
                                           sorted(map(qvalid.key, extra))[:3])  # fmt: skip
        assert len(emitted) == len(expected), name


def _basic(f: tuple) -> frozenset:
    """*f* over the §6.1 predicates ``=``, ``<``, ``>``, each with its slots, up to
    renaming slots.  Equal values are one question: a value is the set of the
    readings of *f* as (variables, satisfying sets)."""
    atoms = sorted(f[0], key=qvalid.key)
    variables = []  # per atom: its basic predicate, and whether the atom negates it
    for a in atoms:
        negated = a[0] != "path" and a[2] in ("≠", "≤", "≥")
        base = qvalid.opposite(a) if negated else a
        slot = a[2] if a[0] == "cmp" else ""
        variables.append((base, slot, negated))
    readings = set()
    slots = [
        sorted({s for b, s, _n in variables if b == base}) for base, _, _ in variables
    ]
    for names in product(*(permutations(s) for s in slots)):
        seen: dict = {}
        if any(seen.setdefault(b, n) != n for (b, _s, _n), n in zip(variables, names)):
            continue  # one renaming per predicate
        ren = [(b, n.index(s)) for (b, s, _n), n in zip(variables, names)]
        models = set()
        for bits in product((False, True), repeat=len(set(ren))):
            env = dict(zip(sorted(set(ren), key=qvalid.key), bits))
            true = {a for a, v, (_b, _s, neg) in zip(atoms, ren, variables)
                    if env[v] != neg}  # fmt: skip
            if frozenset(true) in f[1]:
                models.add(frozenset(v for v, b in env.items() if b))
        readings.add((frozenset(ren), frozenset(models)))
    return frozenset(readings)


def _all_functions(universe: list, s: int) -> list[tuple]:
    return [f for k in range(s + 1) for f in qvalid._functions(universe, k)]


def test_claim_enumerated_filters_are_distinct_questions() -> None:
    """No two filters of §12.3 (c) are one predicate, and none is lost: a function
    left out is one that is listed, or needs two slots for one operator."""
    domain = qvalid.Domain(_QVALID_SCHEMAS["numeric dimension attribute"])
    refs = [("prop", "a1", "x"), ("prop", "a2", "y")]
    ops = qvalid.OPS
    universe = [("cmp", refs[0], op, "?") for op in ops] + [("path", 0, "NEXT")]
    universe += [qvalid.pair(refs[0], op, refs[1]) for op in ops]
    assert {a[0] for a in domain.where_universe()} <= {"cmp", "cmp2", "path"}
    listed = [f for k in range(3) for f in qvalid.functions(universe, k)]
    classes = {_basic(f) for f in listed}
    assert len(classes) == len(listed)
    for f in _all_functions(universe, 2):
        if _basic(f) in classes:
            continue
        pairs = [(a, qvalid.opposite(a)) for a in f[0] if a[0] == "cmp"]
        two = [a for a, b in pairs if b in f[0] and False in qvalid.occurrences(f, a)]
        redundant = any(a[0] == "cmp2" and qvalid.opposite(a) in f[0] for a in f[0])
        assert two or redundant, f


def test_claim_enumerated_filters_counterexample() -> None:
    """Every Boolean function of the atoms lists ``x ≠ ?`` also as ``NOT(x = ?)``."""
    eq, ne = (("cmp", ("prop", "a1", "x"), op, "?") for op in ("=", "≠"))
    negated = (frozenset({eq}), frozenset({frozenset()}))
    stated = (frozenset({ne}), frozenset({frozenset({ne})}))
    every = _all_functions([eq, ne], 1)
    assert negated in every and stated in every
    assert _basic(negated) == _basic(stated)
    assert not qvalid.well_stated(negated) and qvalid.well_stated(stated)


# --------------------------------------------------------------------------
# §8.11 membership and coverage (one query at a time: tests/conformance/questions.py)
# --------------------------------------------------------------------------

JUDGED = {
    "§2.4 AD3",
    "§2.4 a Degenerate attribute is not a measure",
    "§2.4 dimension attribute over ENTITIES only",
    "§2.4 no GroupBy on BRONZE",
    "§2.4 no StatFn of this attribute",
    "§2.4 no SUM of a dimension attribute",
    "§4.1 PathPred in Band 1 only",
    "§4.1 Ref of the band",
    "§4.1 one type on both sides",
    "§4.1 ordered type",
    "§4.1 past mode on a time-ordered path only",
    "§4.2 NodeArg with COUNT only",
    "§4.2 numeric argument",
    "§4.2 ordered argument",
    "§5.2.3 numeric percentile",
    "§5.2.3 order required",
    "§5.2.3 ordered key",
    "§5.2.3 ordered percentile",
    "§5.2.3 scope of Band 3",
}
"""The rules that decide membership; the others are about constants."""


def _vanished(q: tuple, skeleton: tuple) -> bool:
    """The Where of *q* reads something that its Boolean function does not."""
    return bool(questions.reads(q[0])) and not skeleton[0][0]


def test_claim_question_membership() -> None:
    """Part 2: judged one at a time, a skeleton is a member iff it is listed."""
    alone: set[str] = set()
    for name, schema in _QVALID_SCHEMAS.items():
        listed = qvalid.Domain(schema).skeletons()
        written, found = questions.Written(schema), set()
        for q in written.queries(qvalid.GRADE):
            q = tuple(questions.numbered(b, t)[0] for b, t in zip("123", q))
            broken = questions.problems(written.judge, q)
            if len(broken) == 1:
                alone |= broken
            try:
                skeleton, _slots = questions.abstract(q)
            except questions.NotListed:
                continue
            member = not broken and not written.judge.warned(q)
            if member:
                found.add(skeleton)
            elif not _vanished(q, skeleton):
                assert skeleton not in listed, (name, q, broken)
        assert found == listed, name
    assert alone == JUDGED  # each rule is the only one to refuse some candidate


CONSTANTS = tuple(
    ("lit", t, v)
    for t, v in (("Int", 1), ("Real", 0.5), ("Int", 2), ("Bool", True), ("String", "m"))
)
"""One slot takes each; two slots take each pair of the 1st, the 3rd and the 5th."""

VALUES = {
    "Int": (None, 0, 0.5, 1, 1.5, 2, 3),
    "Real": (None, 0, 0.5, 1, 1.5, 2, 3),
    "String": (None, "a", "m", "z"),
    "Bool": (None, False, True),
}


def _concrete(written: questions.Written):
    """Every skeleton that breaks no rule, with every constant in every slot."""
    for q in written.queries(qvalid.GRADE):
        parts = [questions.numbered(b, t) for b, t in zip("123", q)]
        if questions.problems(written.judge, tuple(t for t, _ in parts)):
            continue  # a constant cannot repair a rule that reads none
        some = CONSTANTS if sum(len(s) for _, s in parts) < 2 else CONSTANTS[::2]
        for values in product(*(product(some, repeat=len(s)) for _, s in parts)):
            yield tuple(
                questions.with_constants(t, tuple(zip(slots, vs)))
                for (t, slots), vs in zip(parts, values)
            )


def _same_filter(judge: questions.Judge, tree: tuple, fn: tuple, pi: tuple) -> bool:
    """*tree* and f(π) keep the same tuples, NULL included."""
    reads = sorted(questions.reads(tree), key=qvalid.key)
    values = [
        (False, True) if r[0] == "path" else VALUES[questions.result_type(judge, r)]
        for r in reads
    ]
    return all(
        kleene.is_true(questions.holds(tree, env)) == questions.keeps(fn, dict(pi), env)
        for env in (dict(zip(reads, vs)) for vs in product(*values))
    )


def _same_query(same, q: tuple, skeleton: tuple, pi: dict) -> bool:
    """Q = q(π): the same clauses, and filters that keep the same tuples."""
    (where, b2, b3), (s1, s2, s3) = q, skeleton
    filters = [("where", where, s1)]
    if b2 is not None:
        if (set(b2[0]), set(b2[1])) != (s2[0], s2[1]):
            return False
        filters.append(("having", b2[2], s2[2]))
    if b3 is not None:
        if questions.windows_of(b3) != {(w, pi.get(("window", w))) for w in s3[0]}:
            return False
        filters.append(("qualify", b3[1], s3[1]))
    return all(
        same(tree, fn, tuple((a, c) for (b, a), c in pi.items() if b == band))
        for band, tree, fn in filters
    )


def test_claim_question_coverage() -> None:
    """Part 3: Q can be constructed iff q is listed and π is valid; Q = q(π)."""
    seen: Counter = Counter()
    for name, schema in _QVALID_SCHEMAS.items():
        listed, written = qvalid.Domain(schema).skeletons(), questions.Written(schema)
        judge = written.judge
        same = cache(partial(_same_filter, judge))
        for q in _concrete(written):
            try:
                skeleton, pi = questions.abstract(q)
            except questions.NotListed as reason:
                seen[str(reason)] += 1
                continue
            if judge.warned(q) or questions.wider(judge, pi):
                seen["AVG with a warning" if judge.warned(q) else "a wider slot"] += 1
                continue
            constructed = not questions.problems(judge, q)
            valid = all(questions.admitted(judge, s, c) for s, c in pi.items())
            seen["constructed" if constructed else "refused"] += 1
            assert constructed == (skeleton in listed and valid), (name, q)
            if constructed:
                assert _same_query(same, q, skeleton, pi), (name, q)
    # what §12.3 leaves out, although no rule refuses it
    assert set(seen) == {"constructed", "refused", "AVG with a warning", "a wider slot",
                         "two slots for one operator", "two Refs compared both ways"}  # fmt: skip


def _truth(tree: tuple, reads: tuple, domain: tuple) -> tuple[bool, ...]:
    """Which tuples the filter *tree* keeps."""
    envs = (dict(zip(reads, vs)) for vs in product(domain, repeat=len(reads)))
    return tuple(kleene.is_true(questions.holds(tree, env)) for env in envs)


def test_claim_question_coverage_counterexample() -> None:
    """Valid queries that part 3 or the construction left out as first written."""
    x = ("prop", "a1", "x")
    one, two, half = (("lit", t, v) for t, v in (("Int", 1), ("Int", 2), ("Real", 0.5)))

    # part 3 asked only for a scope in G_AB: a query on A alone has it.  A node
    # without an edge is in its result and in none whose Join connects A and B.
    alone = {"nodes": {"a": {}}, "edges": []}
    assert paths.instances(alone, "a", ()) and not paths.instances(alone, "a", HOP)

    # Π_filter took a threshold from the property's domain: no Int does what 0.5 does
    ints = tuple(range(FAMILY))
    never = _truth(("cmp", x, "=", half), (x,), ints)
    assert not any(never)
    assert all(
        any(_truth(("cmp", x, "=", ("lit", "Int", c)), (x,), ints)) for c in ints
    )

    # Π had no slot for n: two queries with other results had one q and one π
    def ranked(n: int) -> tuple:
        window = ("win", ("rank", "NTILE", ("lit", "Int", n)), (), ((x, "ASC"),))
        return questions.ALWAYS, None, ((window,), questions.ALWAYS)

    (q2, pi2), (q3, pi3) = questions.abstract(ranked(2)), questions.abstract(ranked(3))
    assert q2 == q3 and {band for band, _ in [*pi2, *pi3]} == {"window"}
    assert [i * 2 // 4 for i in range(4)] != [i * 3 // 4 for i in range(4)]  # buckets

    # each operator is written once, and the canonical form needs two slots for `=`
    twice = ("and", ("cmp", x, "=", one), ("not", ("cmp", x, "≠", two)))
    with pytest.raises(questions.NotListed, match="two slots"):
        questions.abstract((twice, None, None))

    # (b) had only comparisons: none is TRUE on NULL, so IsNull(x) was not a member
    leaves = [("cmp", x, op, c) for op in qvalid.OPS for c in (one, two)]
    leaves += [("not", t) for t in leaves]
    trees = [*leaves, *((op, *ts) for op in ("and", "or")
                        for ts in combinations(leaves, 2))]  # fmt: skip
    assert not any(_truth(t, (x,), (None,))[0] for t in trees)


def test_claim_two_refs_compared_both_ways() -> None:
    """§12.3 leaves out ``x < y`` beside ``x ≥ y``: an ordered type loses nothing,
    and Bool loses "both have a value"."""
    x, y = ("prop", "a1", "x"), ("prop", "a2", "y")

    def compare(op: str) -> tuple:
        return ("cmp", x, op, y)

    numbers, truths = (None, 1, 2, 3), (None, False, True)
    for op, strict in (("≥", ">"), ("≤", "<")):
        assert _truth(compare(op), (x, y), numbers) == _truth(
            ("or", compare("="), compare(strict)), (x, y), numbers
        )
    assert _truth(compare("≠"), (x, y), numbers) == _truth(
        ("or", compare("<"), compare(">")), (x, y), numbers
    )
    both = _truth(("or", compare("="), compare("≠")), (x, y), truths)
    assert both == tuple(None not in vs for vs in product(truths, repeat=2))
    single = [compare("="), compare("≠"), questions.ALWAYS, questions.NEVER]
    assert both not in [_truth(t, (x, y), truths) for t in single]


# --------------------------------------------------------------------------
# §8.11 QH1–QH6: an unbounded family without each hypothesis
# --------------------------------------------------------------------------

FAMILY = 6
"""Members of each family that are compared; the family has one per n ≥ 1."""


def _count(schema: dict) -> int:
    return len(qvalid.Domain(schema).skeletons())


def _by_properties() -> list[int]:
    return [
        _count(_schema({"A": ("dim", {f"b{i}": "Boolean" for i in range(k)}),
                        "B": ("dim", {})}, ("A", "e", "B")))
        for k in range(4)
    ]  # fmt: skip


def _by_operators() -> list[int]:
    schema, fns = _QVALID_SCHEMAS["additive measure"], qvalid.AGG_FNS
    with pytest.MonkeyPatch.context() as patch:
        out = []
        for k in range(1, len(fns) + 1):
            patch.setitem(qvalid.MEASURE_FNS, "ADDITIVE", set(fns[:k]))
            out.append(_count(schema))
    return out


def _by_hops() -> list[tuple]:
    """Which chains have a path of exactly k hops of one self-edge type."""
    chains = [
        {"nodes": {f"v{i}": {} for i in range(n + 1)},
         "edges": [(f"v{i}", f"v{i + 1}", "e") for i in range(n)]}
        for n in range(FAMILY + 1)
    ]  # fmt: skip
    hop = ("hop", "e", "fwd", True)
    return [
        tuple(bool(paths.instances(g, "v0", (hop,) * k)) for g in chains)
        for k in range(1, FAMILY + 1)
    ]


def _by_depth() -> list[int]:
    """x, x + x, (x + x) + x, … at x = 1."""
    values, v = [], 0
    for _ in range(FAMILY):
        v += 1
        values.append(v)
    return values


def _by_constant() -> list[tuple]:
    """x > c on the values 0 … FAMILY, with c part of the question."""
    return [
        tuple(kleene.is_true(kleene.compare(x, ">", c)) for x in range(FAMILY + 1))
        for c in range(FAMILY)
    ]


def _by_spelling() -> tuple[list[tuple], set[tuple]]:
    """p, NOT NOT p, …: the texts, and the functions they denote."""
    texts: list[tuple] = [("atom", "p")]
    while len(texts) < FAMILY:
        texts.append(("not", ("not", texts[-1])))
    return texts, {logic.truth_table(t, ("p",)) for t in texts}


def _by_joins() -> list[int]:
    """k PathJoins over one edge type: tuples of a node with two neighbours."""
    g = {
        "nodes": {"s": {}, "u": {}, "v": {}},
        "edges": [("s", "u", "e"), ("s", "v", "e")],
    }
    leaves = [i[0][-1] for i in paths.instances(g, "s", HOP)]
    return [len(set(product(leaves, repeat=k))) for k in range(1, FAMILY + 1)]


def _by_nesting() -> list[tuple]:
    """EX φ, EX EX φ, … at the start of chains with φ at the end only."""

    def nested(k: int, n: int) -> bool:
        holds = {n}
        for _ in range(k):
            holds = {i for i in range(n) if i + 1 in holds}
        return 0 in holds

    return [
        tuple(nested(k, n) for n in range(FAMILY + 1)) for k in range(1, FAMILY + 1)
    ]


def _by_slots() -> list[tuple]:
    """x = ? OR x = ? …, and x In (?, ?, …): what k distinct values select."""
    return [
        tuple(any(kleene.compare(x, "=", c) for c in range(k)) for x in range(FAMILY))
        for k in range(1, FAMILY + 1)
    ]


def test_claim_question_hypotheses_are_used() -> None:
    def distinct(family: list) -> bool:
        return len(family) == len(set(family)) == FAMILY

    def grows(counts: list[int]) -> bool:
        return all(a < b for a, b in zip(counts, counts[1:]))

    texts, functions = _by_spelling()
    unbounded = {
        "QH1": grows(_by_properties()),
        "QH2": distinct(_by_hops()) and distinct(_by_joins()),
        "QH3": all(map(distinct, (_by_depth(), _by_nesting(), _by_slots()))),
        "QH4": grows(_by_operators()),
        "QH5": distinct(_by_constant()),
        "QH6": distinct(texts) and len(functions) == 1,
    }
    assert set(unbounded) == _hypotheses("QH")
    assert all(unbounded.values()), unbounded


# --------------------------------------------------------------------------
# The register itself
# --------------------------------------------------------------------------


def _checks() -> set[str]:
    module = sys.modules[__name__]
    return {n for n, f in inspect.getmembers(module, inspect.isfunction)
            if n.startswith("test_claim_")}  # fmt: skip


def test_committed_register_is_current() -> None:
    assert claims.committed() == claims.render(), (
        "regenerate: PYTHONPATH=. python -m tests.conformance.claims --write"
    )


def test_every_artifact_exists_and_every_check_is_registered() -> None:
    checks, ids = _checks(), [c.id for c in all_cases()]
    used = set()
    for claim in claims.CLAIMS:
        for art in claim.artifacts:
            kind, _, ref = art.partition(":")
            if kind == "check":
                assert ref in checks, (claim.id, ref)
                used.add(ref)
            else:
                assert kind == "cases" and any(fnmatch(i, ref) for i in ids), (
                    claim.id,
                    art,
                )
    assert checks == used, sorted(checks - used)


@pytest.mark.parametrize("claim", claims.CLAIMS, ids=lambda c: c.id)
def test_status_matches_evidence(claim: claims.Claim) -> None:
    executable = {claims.Kind.EXHAUSTIVE, claims.Kind.ORACLE, claims.Kind.WITNESS}
    if claim.status in (claims.Status.HOLDS, claims.Status.COUNTEREXAMPLE):
        assert claim.artifacts and executable & set(claim.kinds), claim.id
    if claim.status is claims.Status.COUNTEREXAMPLE:
        assert claim.note, claim.id
    if claim.corrected:  # the old counterexample stays as a witness
        assert claim.status is claims.Status.HOLDS, claim.id
        assert any(a.endswith("counterexample") for a in claim.artifacts), claim.id
    if claim.status is claims.Status.UNCHECKED:
        assert not claim.artifacts, claim.id
    if claim.status is claims.Status.CITED:
        assert claims.Kind.CITED in claim.kinds and claim.note, claim.id


def test_review_table_lists_every_claim_once() -> None:
    text = claims.DOC.read_text(encoding="utf-8")
    section = text[text.index("## Independent review") :]
    rows = [line.split("|")[1].strip() for line in section.splitlines()
            if line.startswith("| `CLM-")]  # fmt: skip
    assert sorted(rows) == sorted(f"`{c.id}`" for c in claims.CLAIMS)
