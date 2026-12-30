"""The whole fragment ``F_D`` of §8.13 Theorem 1: what a query means, and its program.

``datalog.py`` translates conditions on one node.  This module covers the rest
of ``F_D``: Joins of several PathJoins, optional ones too, conditions over
several aliases, a ``sub_filter`` that reads the tuple of the Join or holds
another PathPred, results with NULL, and JOIN, UNION, INTERSECT, EXCEPT and WITH.

It has two halves that share only the notation of a query:

* :func:`answer` computes the result from the definitions (§3.2, §4.1, §5.2.1,
  §8.13), on sets, by listing path instances;
* :class:`Compiler` writes the ``Datalog¬,≤`` program of the proof.

A criterion is ``("degree", n, direction)`` — SINK_FREE is ``n = 1`` with ``OUT``
and SOURCE_FREE with ``IN`` — or ``("from", a)``, ``("to", b)``, ``("between", a, b)``.

Nothing here imports ``sqldim``.  A query is one of

* ``("leaf", start, joins, where, select, at)`` — *start* is a tuple of
  anchor aliases (two of them are a CrossJoin), *joins* a tuple of ``(alias,
  pattern, alias', optional)`` and of ``("trim", criterion)``, a TrimJoin around
  the Join written so far, *select* a tuple of aliases and of Refs, and
  *at* the reference instant for the validity of edges, or ``None``;
* ``(op, q, r)`` with *op* ``union``, ``intersect`` or ``except``;
* ``("join", q, r, i, j)`` — on column *i* of *q* and *j* of *r*;
* ``("with", name, q, r)`` and ``("ref", name)``.

A Ref is ``(alias, property)``.  A condition is ``("true",)``, ``("cmp", ref,
op, operand)`` with a constant or a Ref as operand, ``("in", ref, constants)``,
``("isnull", ref)``, ``("isnotnull", ref)``, ``not``, ``and``, ``or``, or
``("path", alias, mode, pattern, node, sub_filter)``, where *node* is the
path-local alias and *mode* is ``EVENTUALLY``, ``NEXT`` or ``("UNTIL", ψ)``.

A pattern is a tuple of ``("hop", (label, direction), read)`` and ``("repeat",
hops, min, max, mode)``.  The end of every iteration is an evaluation position.
The node after a hop is one if *read*, which says that the ``sub_filter`` reads
its alias, or if the pattern has no Repeat (§4.1).
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable, Iterator, Mapping
from itertools import combinations, combinations_with_replacement, product
from typing import Any

from tests.conformance.datalog import _NEGATED, Lit, Rule, _builtin
from tests.conformance.oracle import kleene

NULL = "⊥"
"""The program's constant for a NULL in a result: no property has this value."""

Q = tuple[Any, ...]


# ---------------------------------------------------------------------------
# What a query means
# ---------------------------------------------------------------------------


def _arcs(g: Mapping, hop: tuple, node: str) -> Iterator[tuple[str, tuple]]:
    """One hop from *node*: the node reached and the edge instance."""
    label, direction = hop
    for e in g["edges"]:
        a, b = (e[0], e[1]) if direction == "fwd" else (e[1], e[0])
        if e[2] == label and a == node:
            yield b, tuple(e[:3])


def _walks(g: Mapping, hops: tuple, node: str) -> list[tuple[list, list]]:
    """Every walk along *hops*: its nodes, the first one included, and edges."""
    out: list[tuple[list, list]] = [([node], [])]
    for hop in hops:
        out = [(ns + [n], es + [e]) for ns, es in out for n, e in _arcs(g, hop, ns[-1])]
    return out


def _repeats(g: Mapping, element: tuple, node: str) -> Iterator[tuple[list, list]]:
    """The instances of a Repeat (§3.2): positions, and the nodes walked."""
    _, body, least, most, mode = element
    k = least
    while most is None or k <= most:
        walks = _walks(g, body * k, node)
        for ns, es in walks:
            again = {"SIMPLE": ns, "TRAIL": es, "WALK": []}[mode]
            if len(set(again)) == len(again):
                yield ns[:: len(body)][0 if least == 0 else 1 :], ns
        if not walks or k > len(g["nodes"]) + len(g["edges"]):
            return
        k += 1


def _instances(g: Mapping, pattern: tuple, node: str) -> list[tuple[tuple, str]]:
    """Every instance: its evaluation positions in order, and its end node."""
    # (positions, end, whether the end is a position)
    out: list[tuple[tuple, str, bool]] = [((), node, False)]
    for element in pattern:
        longer = []
        for positions, at, counted in out:
            if element[0] == "hop":
                read = _is_read(element, pattern)
                for n, _ in _arcs(g, element[1], at):
                    longer.append(((*positions, n) if read else positions, n, read))
                continue
            for ends, ns in _repeats(g, element, at):
                if element[2] == 0 and counted:
                    ends = ends[1:]
                longer.append(((*positions, *ends), ns[-1], True))
        out = longer
    return list(dict.fromkeys((positions, at) for positions, at, _ in out))


def _is_read(hop: tuple, pattern: tuple) -> bool:
    return hop[2] or all(e[0] == "hop" for e in pattern)


def _path(g: Mapping, t: Mapping, c: Q) -> bool:
    _, alias, mode, pattern, name, phi = c
    if t[alias] is None:
        return False  # no instance starts at NULL

    def ok(n: str, psi: Q) -> bool:
        return kleene.is_true(truth(g, {**t, name: n}, psi))

    if mode == "NEXT":
        first = pattern[0][1] if pattern[0][0] == "hop" else pattern[0][1][0]
        return any(ok(n, phi) for n, _ in _arcs(g, first, t[alias]))
    traces = [positions for positions, _ in _instances(g, pattern, t[alias])]
    if mode == "EVENTUALLY":
        return any(ok(n, phi) for trace in traces for n in trace)
    return any(
        ok(n, mode[1]) and all(ok(m, phi) for m in trace[:i])
        for trace in traces
        for i, n in enumerate(trace)
    )


def _read(g: Mapping, t: Mapping, ref: Any) -> Any:
    """The value of a Ref or of an alias in tuple *t*; a constant is itself."""
    if not isinstance(ref, tuple):
        return ref
    return None if t[ref[0]] is None else g["nodes"][t[ref[0]]].get(ref[1])


def truth(g: Mapping, t: Mapping, c: Q) -> kleene.K:
    """A condition on the tuple *t* by the rules of §4.1."""
    tag = c[0]
    if tag == "true":
        return True
    if tag == "cmp":
        return kleene.compare(_read(g, t, c[1]), c[2], _read(g, t, c[3]))
    if tag == "in":
        return kleene.or_(kleene.compare(_read(g, t, c[1]), "=", v) for v in c[2])
    if tag in ("isnull", "isnotnull"):
        return (_read(g, t, c[1]) is None) == (tag == "isnull")
    if tag == "not":
        return kleene.not_(truth(g, t, c[1]))
    if tag == "path":
        return _path(g, t, c)
    parts = [truth(g, t, d) for d in c[1:]]
    return kleene.and_(parts) if tag == "and" else kleene.or_(parts)


def _valid(e: tuple, at: Any) -> bool:
    """§2.3: ``valid_from ≤ at < valid_to``; an absent bound is open."""
    lo, hi = e[3:5] if len(e) > 3 else (None, None)
    return (lo is None or lo <= at) and (hi is None or at < hi)


def trim(g: Mapping, kept: Iterable[str], t: Mapping, criterion: tuple) -> frozenset:
    """§5.2.1: the nodes of *kept* that meet the criterion in the graph that
    *kept* induces, each judged once and all on the same graph."""
    nodes = set(kept)
    edges = [e for e in g["edges"] if e[0] in nodes and e[1] in nodes]
    if criterion[0] == "degree":
        _, least, direction = criterion
        out, into = Counter(e[0] for e in edges), Counter(e[1] for e in edges)
        degree = {"OUT": out, "IN": into, "BOTH": out + into}[direction]
        return frozenset(n for n in nodes if degree[n] >= least)

    def cone(alias: str, i: int) -> set[str]:
        seen = {t[alias]} & nodes  # NULL reaches nothing
        while more := {e[1 - i] for e in edges if e[i] in seen} - seen:
            seen |= more
        return seen

    ends = {"from": (0,), "to": (1,), "between": (0, 1)}[criterion[0]]
    cones = [cone(a, i) for a, i in zip(criterion[1:], ends)]
    return frozenset(set.intersection(*cones))


def _leaf(g: Mapping, q: Q) -> set[tuple]:
    _, start, joins, where, select, at = q
    if at is not None:
        g = {"nodes": g["nodes"], "edges": [e for e in g["edges"] if _valid(e, at)]}
    tuples = [dict(zip(start, ns)) for ns in product(g["nodes"], repeat=len(start))]
    every = frozenset(g["nodes"])
    graphs = [every] * len(tuples)  # the nodes that the trims leave, for each tuple
    for step in joins:
        if step[0] == "trim":
            left = [
                (t, now)
                for t, k in zip(tuples, graphs)
                for now in [trim(g, k, t, step[1])]
                if all(n is None or n in now for n in t.values())
            ]
            tuples, graphs = [t for t, _ in left], [k for _, k in left]
            continue
        a, pattern, b, optional = step
        longer = []
        for t, k in zip(tuples, graphs):
            ends = [] if t[a] is None else [n for _, n in _instances(g, pattern, t[a])]
            longer += [({**t, b: n}, k) for n in ends or ([None] if optional else [])]
        tuples, graphs = [t for t, _ in longer], [k for _, k in longer]
    return {
        tuple(_read(g, t, s) if isinstance(s, tuple) else t[s] for s in select)
        for t in tuples
        if kleene.is_true(truth(g, t, where))
    }


def answer(g: Mapping, q: Q, named: Mapping[str, set] | None = None) -> set[tuple]:
    """The set of tuples that *q* denotes (§8.13)."""
    named, tag = named or {}, q[0]
    if tag == "leaf":
        return _leaf(g, q)
    if tag == "ref":
        return named[q[1]]
    if tag == "with":
        return answer(g, q[3], {**named, q[1]: answer(g, q[2], named)})
    left, right = answer(g, q[1], named), answer(g, q[2], named)
    if tag == "join":
        i, j = q[3:]
        return {a + b for a in left for b in right if a[i] == b[j] and a[i] is not None}
    return {
        "union": left | right,
        "intersect": left & right,
        "except": left - right,
    }[tag]


# ---------------------------------------------------------------------------
# The program of the proof
# ---------------------------------------------------------------------------


def edb(g: Mapping, keys: Iterable[str]) -> dict[str, set]:
    """§2.6: the nodes, one relation per property and one per edge type.  An
    edge has a second and a third relation for its two bounds of validity."""
    out: dict[str, set] = {"node": {(n,) for n in g["nodes"]}}
    for k in keys:
        out[f"p_{k}"] = {
            (n, ps[k]) for n, ps in g["nodes"].items() if ps.get(k) is not None
        }
    for e in g["edges"]:
        out.setdefault(f"e_{e[2]}", set()).add((e[0], e[1]))
        for bound, v in zip(("from", "to"), e[3:5]):
            if v is not None:
                out.setdefault(f"{bound}_{e[2]}", set()).add((e[0], e[1], v))
    return out


Scope = tuple[str, ...]


class Compiler:
    """Each IDB of a condition or a path has the aliases in scope as arguments.

    So a ``sub_filter`` can read the tuple of the Join.  ``dom`` is the IDB that
    holds the tuples of a scope: it makes every rule safe.
    """

    def __init__(self, edge_types: Iterable[str] = ("e", "f")) -> None:
        self._types = tuple(edge_types)  # of G_S: a criterion reads every one
        self.rules: list[Rule] = []
        self._count = 0
        self._edges: dict[str, str] = {}
        self._at: Any = None

    def _new(self, tag: str) -> str:
        self._count += 1
        return f"{tag}{self._count}"

    def _rule(self, head: str, args: Iterable, body: Iterable[Lit]) -> None:
        self.rules.append(((head, tuple(args)), tuple(body)))

    # -- edges, and paths of a fixed length -----------------------------------

    def _edge(self, hop: tuple, a: str, b: str) -> Lit:
        """The edge literal of a hop; at an instant, only a valid edge."""
        label, direction = hop
        args = (a, b) if direction == "fwd" else (b, a)
        if self._at is None:
            return ("pos", f"e_{label}", args)
        if label not in self._edges:
            at, valid, out = self._at, self._new("valid"), self._new("out")
            x, e = ("?_a", "?_b"), ("pos", f"e_{label}", ("?_a", "?_b"))
            late, over = (("pos", f"{r}_{label}", (*x, "?_v")) for r in ("from", "to"))
            self._rule(out, x, [e, late, ("cmp", "<", at, "?_v")])
            self._rule(out, x, [e, over, ("cmp", "≤", "?_v", at)])
            self._rule(valid, x, [e, ("neg", out, x)])
            self._edges[label] = valid
        return ("pos", self._edges[label], args)

    def _iterations(
        self, x: str, body: tuple, k: int, mode: str
    ) -> tuple[list[str], list[Lit], list[list[Lit]]]:
        """*k* iterations from *x*: the nodes, the edge literals, and the
        conjunctions of ``≠`` that together state the mode."""
        nodes, edges, ends = [x], [], []
        for label, direction in body * k:
            nodes.append(f"?_{self._new('n')}")
            a, b = nodes[-2:]
            edges.append(self._edge((label, direction), a, b))
            ends.append((label, *((a, b) if direction == "fwd" else (b, a))))
        if mode == "SIMPLE":
            apart = [
                ("cmp", "≠", a, b) for i, a in enumerate(nodes) for b in nodes[i + 1 :]
            ]
            return nodes, edges, [apart]
        return nodes, edges, _trail(ends) if mode == "TRAIL" else [[]]

    def _unfold(
        self, x: str, pattern: tuple, whole: tuple
    ) -> Iterator[tuple[list, list, str]]:
        """Each body of elements of finite length: literals, positions, end.
        *whole* is the pattern they belong to."""
        shapes: list[tuple[list, list, str]] = [([], [], x)]
        for element in pattern:
            longer = []
            for body, positions, at in shapes:
                if element[0] == "hop":
                    n = f"?_{self._new('n')}"
                    edge = self._edge(element[1], at, n)
                    more = [n] if _is_read(element, whole) else []
                    longer.append(([*body, edge], [*positions, *more], n))
                    continue
                _, hops, least, most, mode = element
                for k in range(least, most + 1):
                    nodes, edges, choices = self._iterations(at, hops, k, mode)
                    ends = nodes[:: len(hops)]
                    ends = ends if least == 0 and at not in positions else ends[1:]
                    for apart in choices:
                        longer.append(
                            ([*body, *edges, *apart], [*positions, *ends], nodes[-1])
                        )
            shapes = longer
        yield from shapes

    # -- conditions: one IDB for TRUE and one for FALSE (§6.1) ----------------

    def cond(self, c: Q, scope: Scope, dom: str, sign: bool = True) -> str:
        tag = c[0]
        if tag == "not":
            return self.cond(c[1], scope, dom, not sign)
        p, here = self._new("c"), ("pos", dom, _vars(scope))
        if tag in ("and", "or"):
            parts = [self.cond(d, scope, dom, sign) for d in c[1:]]
            lits: list[Lit] = [("pos", q, _vars(scope)) for q in parts]
            for body in [lits] if (tag == "and") == sign else [[lit] for lit in lits]:
                self._rule(p, _vars(scope), body)
        elif tag == "path":
            r = self._path(c, scope, dom)
            lit = ("pos" if sign else "neg", r, _vars(scope))
            self._rule(p, _vars(scope), [here, lit])
        else:
            for body in self._simple(c, sign):
                self._rule(p, _vars(scope), [here, *body])
        return p

    def _simple(self, c: Q, sign: bool) -> list[list[Lit]]:
        """The bodies of a condition without parts, for TRUE or for FALSE."""
        tag = c[0]
        if tag == "true":
            return [[]] if sign else []
        if tag == "cmp":
            op = c[2] if sign else _NEGATED[c[2]]
            right: Any = "?_w" if isinstance(c[3], tuple) else c[3]
            more = [_property(c[3], "?_w")] if right == "?_w" else []
            return [[_property(c[1], "?_v"), *more, _builtin(op, "?_v", right)]]
        if tag == "in":
            value = _property(c[1], "?_v")
            if sign:
                return [[value, ("cmp", "=", "?_v", v)] for v in c[2]]
            return [[value, *(("cmp", "≠", "?_v", v) for v in c[2])]]
        has = self._new("has")
        self._rule(has, ("?_x",), [("pos", f"p_{c[1][1]}", ("?_x", "?_v"))])
        exists = (tag == "isnotnull") == sign
        return [[("pos" if exists else "neg", has, (f"?{c[1][0]}",))]]

    # -- PathPreds ------------------------------------------------------------

    def _path(self, c: Q, scope: Scope, dom: str) -> str:
        """The tuples of *scope* for which the PathPred holds."""
        _, alias, mode, pattern, name, phi = c
        r, outer, x = self._new("path"), _vars(scope), f"?{alias}"
        here: Lit = ("pos", dom, outer)
        inner = self._new("dom")  # the scope of the sub_filter
        self._rule(inner, (*outer, "?_m"), [here, ("pos", "node", ("?_m",))])
        inside = (*scope, name)
        goal = self.cond(mode[1] if mode[0] == "UNTIL" else phi, inside, inner)
        guard = self.cond(phi, inside, inner) if mode[0] == "UNTIL" else None

        def at(q: str | None, n: str) -> list[Lit]:
            return [("pos", q, (*outer, n))] if q else []

        def found(positions: list[str]) -> Iterator[list[Lit]]:
            for i, n in enumerate(positions):
                before = [lit for m in positions[:i] for lit in at(guard, m)]
                yield [*at(goal, n), *before]

        if mode == "NEXT":
            first = pattern[0][1] if pattern[0][0] == "hop" else pattern[0][1][0]
            self._rule(r, outer, [here, self._edge(first, x, "?_n"), *at(goal, "?_n")])
            return r
        *head, last = pattern
        if last[0] == "hop" or last[3] is not None:
            for body, positions, _end in self._unfold(x, pattern, pattern):
                for lits in found(positions):
                    self._rule(r, outer, [here, *body, *lits])
            return r
        exists, inside_last = self._last(last, outer, inner, goal, guard)
        for body, positions, end in self._unfold(x, tuple(head), pattern):
            before = [lit for m in positions for lit in at(guard, m)]
            tail = ("pos", inside_last, (*outer, end))
            self._rule(r, outer, [here, *body, *before, tail])
            for lits in found(positions):
                self._rule(r, outer, [here, *body, *lits, ("pos", exists, (end,))])
        return r

    def _last(self, element: tuple, outer: tuple, inner: str, goal: str,
              guard: str | None) -> tuple[str, str]:  # fmt: skip
        """An UNBOUNDED Repeat at the end: from which nodes it exists, and from
        which it holds the witness."""
        _, (hop,), least, _most, mode = element
        exists, r = self._new("exists"), self._new("r")
        nodes, edges, choices = self._iterations("?_m", (hop,), least, mode)
        for apart in choices:
            self._rule(exists, ("?_m",), [("pos", "node", ("?_m",)), *edges, *apart])

        def at(q: str | None, n: str) -> list[Lit]:
            return [("pos", q, (*outer, n))] if q else []

        here = ("pos", inner, (*outer, "?_m"))
        if least == 0:
            step = [self._edge(hop, "?_m", "?_n"), ("pos", r, (*outer, "?_n"))]
            self._rule(r, (*outer, "?_m"), at(goal, "?_m"))
            self._rule(r, (*outer, "?_m"), [here, *at(guard, "?_m"), *step])
            return exists, r
        s = self._new("s")
        for apart in choices:
            for i, n in enumerate(nodes[1:], 1):
                before = [lit for m in nodes[1:i] for lit in at(guard, m)]
                body = [here, *edges, *apart, *at(goal, n), *before]
                self._rule(r, (*outer, "?_m"), body)
            every = [lit for m in nodes[1:] for lit in at(guard, m)]
            head = (*outer, *nodes, nodes[-1])
            self._rule(s, head, [here, *edges, *apart, *every])
        self._after(s, r, hop, mode, nodes, outer, goal, guard)
        return exists, r

    def _after(self, s: str, r: str | None, hop: tuple, mode: str, nodes: list,
               outer: tuple, goal: str | None, guard: str | None) -> None:  # fmt: skip
        """The walk after the first *min* iterations: it repeats nothing of them."""
        step = [("pos", s, (*outer, *nodes, "?_y")), self._edge(hop, "?_y", "?_z")]
        if mode == "SIMPLE":
            fresh = [[("cmp", "≠", "?_z", n) for n in nodes[:-1]]]
        else:
            fresh = [list(c) for c in product(*(
                [("cmp", "≠", "?_y", a), ("cmp", "≠", "?_z", b)]
                for a, b in zip(nodes, nodes[1:])))]  # fmt: skip
        for apart in fresh:
            on = [("pos", guard, (*outer, "?_z"))] if guard else []
            self._rule(s, (*outer, *nodes, "?_z"), [*step, *apart, *on])
            if r is not None:
                hit = ("pos", goal, (*outer, "?_z"))
                self._rule(r, (*outer, nodes[0]), [*step, *apart, hit])

    # -- the Join -------------------------------------------------------------

    def _between(self, pattern: tuple) -> str:
        """The relation between the two ends of a path in a Join."""
        ends = self._new("ends")
        self._rule(ends, ("?_x", "?_x"), [("pos", "node", ("?_x",))])
        for element in pattern:
            longer = self._new("ends")
            before = ("pos", ends, ("?_x", "?_m"))
            if element[0] == "repeat" and element[3] is None:
                rep = self._closure(element)
                self._rule(
                    longer, ("?_x", "?_y"), [before, ("pos", rep, ("?_m", "?_y"))]
                )
            else:
                for body, _positions, end in self._unfold("?_m", (element,), pattern):
                    self._rule(longer, ("?_x", end), [before, *body])
            ends = longer
        return ends

    def _closure(self, element: tuple) -> str:
        """An UNBOUNDED Repeat as a relation: the rules without a condition."""
        _, (hop,), least, _most, mode = element
        s, out = self._new("s"), self._new("closure")
        nodes, edges, choices = self._iterations("?_m", (hop,), least, mode)
        for apart in choices:
            body = [("pos", "node", ("?_m",)), *edges, *apart]
            self._rule(s, (*nodes, nodes[-1]), body)
        if least:
            self._after(s, None, hop, mode, nodes, (), None, None)
        else:
            step = [("pos", s, ("?_m", "?_y")), self._edge(hop, "?_y", "?_z")]
            self._rule(s, ("?_m", "?_z"), step)
        self._rule(out, (nodes[0], "?_y"), [("pos", s, (*nodes, "?_y"))])
        return out

    def _trim(
        self, criterion: tuple, scope: Scope, dom: str, graph: Lit
    ) -> tuple[str, Lit]:
        """The tuples that a TrimJoin keeps, and the nodes it leaves for them.

        *graph* is the literal for a node ``?_x`` of the graph before it.
        """
        args, inside, kept = _vars(scope), self._new("in"), self._new("kept")
        self._rule(inside, (*args, "?_x"), [("pos", dom, args), graph])

        def at(p: str, n: str) -> Lit:
            return ("pos", p, (*args, n))

        if criterion[0] == "degree":
            _, least, direction = criterion
            ways = [
                (label, d)
                for label in self._types
                for d, name in (("fwd", "OUT"), ("rev", "IN"))
                if direction in (name, "BOTH")
            ]
            for choice in combinations_with_replacement(ways, least):
                ends = [f"?_y{i}" for i in range(least)]
                body = [at(inside, "?_x")]
                for hop, n in zip(choice, ends):
                    body += [self._edge(hop, "?_x", n), at(inside, n)]
                for (h1, n1), (h2, n2) in combinations(zip(choice, ends), 2):
                    body += [("cmp", "≠", n1, n2)] if h1 == h2 else []
                self._rule(kept, (*args, "?_x"), body)
        else:
            ways_of = {"from": ("fwd",), "to": ("rev",), "between": ("fwd", "rev")}
            cones = []
            for alias, d in zip(criterion[1:], ways_of[criterion[0]]):
                cones.append(self._new("cone"))
                first = at(inside, f"?{alias}")
                self._rule(cones[-1], (*args, f"?{alias}"), [first])
                for label in self._types:
                    step = self._edge((label, d), "?_x", "?_y")
                    body = [at(cones[-1], "?_x"), step, at(inside, "?_y")]
                    self._rule(cones[-1], (*args, "?_y"), body)
            self._rule(kept, (*args, "?_x"), [at(c, "?_x") for c in cones])
        lost, trimmed = self._new("lost"), self._new("join")
        for v in args:  # an alias on a node that is gone; NULL is on none
            off = [("cmp", "≠", v, NULL), ("neg", kept, (*args, v))]
            self._rule(lost, args, [("pos", dom, args), *off])
        self._rule(trimmed, args, [("pos", dom, args), ("neg", lost, args)])
        return trimmed, at(kept, "?_x")

    def _leaf(self, q: Q) -> str:
        _, start, joins, where, select, at = q
        self._at, self._edges = at, {}
        scope: Scope = tuple(start)
        dom = self._new("join")
        self._rule(dom, _vars(scope), [("pos", "node", (v,)) for v in _vars(scope)])
        graph: Lit = ("pos", "node", ("?_x",))
        for join in joins:
            if join[0] == "trim":
                dom, graph = self._trim(join[1], scope, dom, graph)
                continue
            a, pattern, b, optional = join
            ends, wider, args = self._between(pattern), self._new("join"), _vars(scope)
            before: Lit = ("pos", dom, args)
            self._rule(
                wider, (*args, f"?{b}"), [before, ("pos", ends, (f"?{a}", f"?{b}"))]
            )
            if optional:  # no instance: the alias is NULL
                some = self._new("some")
                self._rule(some, ("?_x",), [("pos", ends, ("?_x", "?_y"))])
                self._rule(wider, (*args, NULL), [before, ("neg", some, (f"?{a}",))])
            scope, dom = (*scope, b), wider
        kept = ("pos", self.cond(where, scope, dom), _vars(scope))
        return self._columns(kept, select)

    def _columns(self, kept: Lit, select: tuple) -> str:
        """The result: a property that is absent gives the constant for NULL."""
        out = self._new("q")
        options = []
        for i, s in enumerate(select):
            if not isinstance(s, tuple):
                options.append([(f"?{s}", [])])
                continue
            has = self._new("has")
            self._rule(has, ("?_x",), [("pos", f"p_{s[1]}", ("?_x", "?_v"))])
            value = ("pos", f"p_{s[1]}", (f"?{s[0]}", f"?col{i}"))
            options.append(
                [(f"?col{i}", [value]), (NULL, [("neg", has, (f"?{s[0]}",))])]
            )
        for choice in product(*options):
            body = [lit for _, lits in choice for lit in lits]
            self._rule(out, [term for term, _ in choice], [kept, *body])
        return out

    # -- compositions ---------------------------------------------------------

    def query(self, q: Q, named: Mapping[str, tuple[str, int]] | None = None):
        """The IDB of the result, and its number of columns."""
        named, tag = named or {}, q[0]
        if tag == "leaf":
            return self._leaf(q), len(q[4])
        if tag == "ref":
            return named[q[1]]
        if tag == "with":
            return self.query(q[3], {**named, q[1]: self.query(q[2], named)})
        (a, n), (b, m) = self.query(q[1], named), self.query(q[2], named)
        p = self._new("q")
        left = tuple(f"?l{i}" for i in range(n))
        if tag == "join":
            i, j = q[3:]
            right = [f"?r{k}" for k in range(m)]
            right[j] = left[i]
            both = [("pos", a, left), ("pos", b, tuple(right))]
            self._rule(p, (*left, *right), [*both, ("cmp", "≠", left[i], NULL)])
            return p, n + m
        if tag == "union":
            self._rule(p, left, [("pos", a, left)])
            self._rule(p, left, [("pos", b, left)])
        else:
            sign = "pos" if tag == "intersect" else "neg"
            self._rule(p, left, [("pos", a, left), (sign, b, left)])
        return p, n


def _vars(scope: Scope) -> tuple[str, ...]:
    return tuple(f"?{a}" for a in scope)


def _property(ref: tuple, var: str) -> Lit:
    return ("pos", f"p_{ref[1]}", (f"?{ref[0]}", var))


def _trail(edges: list[tuple]) -> list[list[Lit]]:
    """Edges of one type differ in their source or in their target: one
    conjunction for each choice."""
    pairs = [
        [("cmp", "≠", a[1], b[1]), ("cmp", "≠", a[2], b[2])]
        for i, a in enumerate(edges)
        for b in edges[i + 1 :]
        if a[0] == b[0]
    ]
    return [list(c) for c in product(*pairs)]


def result(model: Mapping[str, set], head: str) -> set[tuple]:
    """What the program computed, with NULL where it wrote its constant."""
    return {tuple(None if v == NULL else v for v in row) for row in model.get(head, ())}
