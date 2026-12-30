"""Written queries, judged one at a time, for §8.11 parts 2 and 3 (#139).

``qvalid.py`` lists the valid skeletons of a schema.  This module goes the
other way.  It takes one query as a person writes it — negations, constants on
either side, a comparison typed wrongly — and answers three questions about it
without listing anything:

* :func:`problems`: which rules of §4.1, §4.2, §5.2 and Σ it breaks;
* :func:`abstract`: the skeleton ``q`` and the values ``π`` of §8.11 part 3;
* :class:`NotListed`, :func:`wider`, :meth:`Judge.warned`: why §12.3 leaves it out although no
  rule rejects it.

It is written from the text of the spec and imports no ``sqldim``.  From
``qvalid`` it takes only the notation of a skeleton, never a rule.

A query is ``(where, band 2, band 3)`` over the one Join of ``qvalid``.

* A filter is ``("and", …)``, ``("or", …)``, ``("not", t)``, ``("path", 0,
  mode)`` or ``("cmp", operand, op, operand)``.
* An operand is ``("lit", type, value)``, ``("slot", i)``, or a Ref written as
  in ``qvalid``.
* Band 2 is ``(keys, aggregates, having)`` and Band 3 ``(windows, qualify)``.
  NTILE, LEAD, LAG and PERCENTILE carry their constant last in the head.

A *skeleton as written* is the same with slots where the constants were.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from functools import cache
from itertools import combinations, combinations_with_replacement, product
from typing import Any

from tests.conformance.oracle import kleene
from tests.conformance.qvalid import AGG_FNS, MIRROR, OPPOSITE, TYPES, pair

Term = tuple[Any, ...]
ASCII = {"=": "=", "≠": "!=", "<": "<", "≤": "<=", ">": ">", "≥": ">="}
PAST = ("SINCE", "ONCE", "PREVIOUSLY")
FUTURE = ("EVENTUALLY", "GLOBALLY", "NEXT", "UNTIL")
SLOT = "slot"
RUNNING_AVG = ("running", "AVG")


class NotListed(Exception):
    """§12.3 has no skeleton of this form."""


# ---------------------------------------------------------------------------
# The rules, one judgement per clause
# ---------------------------------------------------------------------------


class Judge:
    """The rules a query must satisfy, read off a schema of ``qvalid``."""

    def __init__(self, schema: dict) -> None:
        source, _label, target = schema["edge"]
        self.schema = schema
        self.type = {"a1": source, "a2": target}
        self.band1 = cache(self._band1)
        self.band2 = cache(self._band2)
        self.band3 = cache(self._band3)

    def _kind(self, ref: Term) -> str:
        """``measure kind``, ``dimension number`` or ``plain`` (§2.4)."""
        if ref[0] != "prop" or self.typed(ref, set()) not in ("Int", "Real"):
            return "plain"
        node = self.type[ref[1]]
        if self.schema["nodes"][node][0] == "dim":
            return "dimension number"
        return self.schema["measures"][(node, ref[2])]

    # -- the type of an expression, and what is wrong with it ---------------

    def typed(self, e: Term, out: set[str]) -> str:
        if e[0] == "lit":
            return e[1]
        if e[0] == "slot":
            return SLOT
        if e[0] == "prop":
            return TYPES[self.schema["nodes"][self.type[e[1]]][1][e[2]]]
        if e[0] == "agg":
            return self._aggregate(e[1], e[2], "aggregate", out)
        return self._window(e, out)

    def _aggregate(self, fn: str, arg: Term, use: str, out: set[str]) -> str:
        if arg[0] == "node":
            if fn != "COUNT" or use == "running":
                out.add("§4.2 NodeArg with COUNT only")
            return "Int"
        t = self.typed(arg, out)
        if fn in ("SUM", "PROD", "AVG") and t not in ("Int", "Real"):
            out.add("§4.2 numeric argument")
        if fn in ("MIN", "MAX") and t == "Bool":
            out.add("§4.2 ordered argument")
        kind = self._kind(arg)
        if kind == "NON_ADDITIVE" and fn in ("SUM", "PROD"):
            out.add("§2.4 AD3")
        if kind == "DEGENERATE" and fn != "COUNT":
            out.add("§2.4 a Degenerate attribute is not a measure")
        if kind == "dimension number":
            if fn in ("SUM", "PROD"):
                out.add("§2.4 no SUM of a dimension attribute")
            elif use == "running" and fn != "COUNT":
                out.add("§2.4 dimension attribute over ENTITIES only")
        return {"COUNT": "Int", "AVG": "Real"}.get(fn, t)

    def _window(self, w: Term, out: set[str]) -> str:
        _win, head, _partition, order = w
        family, fn = head[0], head[1]
        if not order and not fn.startswith("PERCENTILE"):
            out.add("§5.2.3 order required")
        if any(self.typed(k, out) == "Bool" for k, _dir in order):
            out.add("§5.2.3 ordered key")
        if family == "rank":
            if fn == "NTILE":
                self._constant(head[2], lambda n: n >= 1, "§5.2.3 NTILE n ≥ 1", out)
            return "Int"
        if family == "offset":
            self._constant(head[3], lambda n: n >= 1, "§5.2.3 offset ≥ 1", out)
            return self.typed(head[2], out)
        if family == "running":
            return self._aggregate(fn, head[2], "running", out)
        if not fn.startswith("PERCENTILE"):
            return "Real"
        return self._percentile(fn, head[2], head[3], out)

    def _percentile(self, fn: str, arg: Term, p: Term, out: set[str]) -> str:
        t = self.typed(arg, out)
        if fn == "PERCENTILE_CONT" and t not in ("Int", "Real"):
            out.add("§5.2.3 numeric percentile")
        if fn == "PERCENTILE_DISC" and t == "Bool":
            out.add("§5.2.3 ordered percentile")
        if self._kind(arg) in ("DEGENERATE", "dimension number"):
            out.add("§2.4 no StatFn of this attribute")
        self._constant(p, lambda v: 0 <= v <= 1, "§4.1 percentile in [0, 1]", out)
        return "Real" if fn == "PERCENTILE_CONT" else t

    @staticmethod
    def _constant(c: Term, ok: Callable, rule: str, out: set[str]) -> None:
        if c[0] == "slot":
            return
        whole = "percentile" not in rule
        if c[1] not in (("Int",) if whole else ("Int", "Real")) or not ok(c[2]):
            out.add(rule)

    # -- filters and bands --------------------------------------------------

    def filter(self, tree: Term, scope: frozenset) -> set[str]:
        """*tree* in a band whose Refs are *scope*; a path only in Band 1."""
        out: set[str] = set()
        if tree[0] == "path":
            if ("path",) not in scope:
                out.add("§4.1 PathPred in Band 1 only")
            if tree[2] in PAST:  # the edge type of a verb is not time-ordered
                out.add("§4.1 past mode on a time-ordered path only")
        elif tree[0] == "cmp":
            left, op, right = tree[1:]
            if any(e[0] not in ("lit", "slot") and e not in scope
                   for e in (left, right)):  # fmt: skip
                out.add("§4.1 Ref of the band")
            self._compare(self.typed(left, out), op, self.typed(right, out), out)
        else:
            for t in tree[1:]:
                out |= self.filter(t, scope)
        return out

    @staticmethod
    def _compare(left: str, op: str, right: str, out: set[str]) -> None:
        types = {left, right} - {SLOT}
        if len(types) > 1 and types != {"Int", "Real"}:
            out.add("§4.1 one type on both sides")
        if "Bool" in types and op not in ("=", "≠"):
            out.add("§4.1 ordered type")

    def _band1(self, where: Term) -> set[str]:
        return self.filter(where, frozenset([*self.properties(), ("path",)]))

    def properties(self) -> list[Term]:
        nodes = self.schema["nodes"]
        return [("prop", a, k) for a, t in self.type.items() for k in nodes[t][1]]

    def _band2(self, b2: Term) -> set[str]:
        keys, aggs, having = b2
        out = self.filter(having, frozenset(aggs))
        for k in keys:
            if self.type[k[1]] in self.schema["bronze"]:
                out.add("§2.4 no GroupBy on BRONZE")
        for a in aggs:
            self.typed(a, out)
        return out

    def _band3(self, b2: Term | None, b3: Term) -> set[str]:
        windows, qualify = b3
        out = self.filter(qualify, frozenset(windows))
        scope = self.properties() if b2 is None else [*b2[0], *b2[1]]
        for w in windows:
            self.typed(w, out)
            if any(r not in scope for r in _reads(w)):
                out.add("§5.2.3 scope of Band 3")
        return out

    def warned(self, q: Term) -> bool:
        """AD3 accepts this AVG with a warning, which no skeleton carries (§12.3)."""
        _where, b2, b3 = q
        args = [a[2] for a in (b2[1] if b2 else ()) if a[1] == "AVG"]
        args += [w[1][2] for w in (b3[0] if b3 else ()) if w[1][:2] == RUNNING_AVG]
        return any(self._kind(a) == "NON_ADDITIVE" for a in args)


def _reads(w: Term) -> list[Term]:
    _win, head, partition, order = w
    refs = [x for x in head[2:] if x is not None and x[0] in ("prop", "agg")]
    return [*refs, *partition, *(k for k, _dir in order)]


def problems(judge: Judge, q: Term) -> set[str]:
    """The rules *q* breaks; none for a query that can be constructed."""
    where, b2, b3 = q
    out = judge.band1(where)
    if b2 is not None:
        out = out | judge.band2(b2)
    if b3 is not None:
        out = out | judge.band3(b2, b3)
    return out


# ---------------------------------------------------------------------------
# From a query to (q, π)
# ---------------------------------------------------------------------------


def _positive(t: Term, negated: bool = False) -> Term:
    """NOT moved to the atoms, and into the operator of a comparison (§6.1)."""
    if t[0] == "not":
        return _positive(t[1], not negated)
    if t[0] == "cmp":
        return (*t[:2], OPPOSITE[t[2]], t[3]) if negated else t
    if t[0] == "path":
        return ("not", t) if negated else t
    head = {"and": "or", "or": "and"}[t[0]] if negated else t[0]
    return (head, *(_positive(x, negated) for x in t[1:]))


@cache
def _atom(t: Term) -> tuple[Term, Any]:
    """The structural atom of a leaf, and the constant it leaves behind."""
    if t[0] == "path":
        return t, None
    left, op, right = t[1:]
    if left[0] in ("lit", "slot"):
        left, op, right = right, MIRROR[op], left
    if left[0] in ("lit", "slot"):
        raise NotListed("a comparison without a Ref")
    if right[0] in ("lit", "slot"):
        return ("cmp", _bare(left), op, "?"), right
    return pair(_bare(left), op, _bare(right)), None


def _bare(ref: Term) -> Term:
    """A Ref without the constants inside the window it names."""
    if ref[0] != "win":
        return ref
    _win, head, partition, order = ref
    return ("win", _split(head)[0], frozenset(partition), order)


def _takes_a_constant(head: Term) -> bool:
    return head[:2] == ("rank", "NTILE") or (
        head[0] == "offset" or head[1].startswith("PERCENTILE")
    )


def _split(head: Term) -> tuple[Term, Any]:
    return (head[:-1], head[-1]) if _takes_a_constant(head) else (head, None)


@cache
def abstract_filter(tree: Term) -> tuple[Term, tuple]:
    """The function of §12.3 (c) and the value of each slot it opens."""
    tree = _positive(tree)
    leaves: dict[Term, None] = {}

    def value(t: Term, true: frozenset | None) -> bool:
        if t[0] == "not":
            return not value(t[1], true)
        if t[0] in ("cmp", "path"):
            leaves.setdefault(_atom(t))
            return true is not None and _atom(t) in true
        parts = [value(x, true) for x in t[1:]]
        return all(parts) if t[0] == "and" else any(parts)

    value(tree, None)
    names = list(leaves)
    table = {
        bits: value(tree, frozenset(n for n, b in zip(names, bits) if b))
        for bits in product((False, True), repeat=len(names))
    }
    used = [
        i
        for i in range(len(names))
        if any(table[b] != table[(*b[:i], not b[i], *b[i + 1 :])] for b in table)
    ]
    atoms = [names[i][0] for i in used]
    if len(set(atoms)) < len(atoms):
        raise NotListed("two slots for one operator")
    for a in atoms:
        if a[0] == "cmp2" and pair(a[1], OPPOSITE[a[2]], a[3]) in atoms:
            raise NotListed("two Refs compared both ways")
    models = frozenset(
        frozenset(names[i][0] for i in used if bits[i])
        for bits, true in table.items()
        if true
    )
    values = tuple((names[i][0], names[i][1]) for i in used if names[i][1] is not None)
    return (frozenset(atoms), models), values


def abstract(q: Term) -> tuple[Term, dict[Term, Term]]:
    """Part 3: the skeleton of *q*, and ``π`` from each slot to its constant."""
    where, b2, b3 = q
    pi: dict[Term, Term] = {}

    def fn(band: str, tree: Term) -> Term:
        f, values = abstract_filter(tree)
        pi.update({(band, atom): c for atom, c in values})
        return f

    s1, s2, s3 = fn("where", where), None, None
    if b2 is not None:
        s2 = (frozenset(b2[0]), frozenset(b2[1]), fn("having", b2[2]))
    if b3 is not None:
        bare = [_bare(w) for w in dict.fromkeys(b3[0])]
        if len(set(bare)) < len(bare):
            raise NotListed("two slots for one window")
        constants = [_split(w[1])[1] for w in dict.fromkeys(b3[0])]
        pi.update({("window", w): c for w, c in zip(bare, constants) if c is not None})
        s3 = (frozenset(bare), fn("qualify", b3[1]))
    return (s1, s2, s3), pi


# ---------------------------------------------------------------------------
# Π_valid(q) for these skeletons, and q(π)
# ---------------------------------------------------------------------------


def result_type(judge: Judge, ref: Term) -> str:
    """The type of a Ref of a skeleton, whose windows carry no constant."""
    if ref[0] == "win" and _takes_a_constant(ref[1]):
        ref = ("win", (*ref[1], ("slot", "")), *ref[2:])
    return judge.typed(ref, set())


def admitted(judge: Judge, slot: Term, c: Term) -> bool:
    """Is constant *c* in the domain §8.15 gives this slot of a skeleton?"""
    band, term = slot
    _lit, t, value = c
    if band == "window":
        if term[1][1].startswith("PERCENTILE"):
            return t in ("Int", "Real") and 0 <= value <= 1
        return t == "Int" and value >= 1
    return t == result_type(judge, term[1]) or (
        t == "Int" and result_type(judge, term[1]) == "Real"
    )


def wider(judge: Judge, pi: Mapping[Term, Term]) -> bool:
    """A Real compared with an Int Ref: a slot §12.3 does not list (§8.11)."""
    return any(
        band != "window" and c[1] == "Real" and result_type(judge, term[1]) == "Int"
        for (band, term), c in pi.items()
    )


def holds(tree: Term, env: Mapping[Term, Any]) -> kleene.K:
    """A filter as written, by the NULL rules of §4.1."""
    if tree[0] == "not":
        return kleene.not_(holds(tree[1], env))
    if tree[0] == "path":
        return env[tree]
    if tree[0] == "cmp":
        a, b = (e[2] if e[0] == "lit" else env[_bare(e)] for e in (tree[1], tree[3]))
        return kleene.compare(a, ASCII[tree[2]], b)
    parts = [holds(t, env) for t in tree[1:]]
    return kleene.and_(parts) if tree[0] == "and" else kleene.or_(parts)


def keeps(fn: Term, values: Mapping[Term, Term], env: Mapping[Term, Any]) -> bool:
    """Does the filter ``f(π)`` of a skeleton keep the tuple *env*?"""
    support, models = fn
    true = set()
    for a in support:
        if a[0] == "path":
            keep = env[a]
        else:
            right = values[a][2] if a[0] == "cmp" else env[a[3]]
            keep = kleene.is_true(kleene.compare(env[a[1]], ASCII[a[2]], right))
        if keep:
            true.add(a)
    return frozenset(true) in models


def windows_of(b3: Term) -> set[tuple[Term, Any]]:
    """The windows as written, each as its skeleton and its constant."""
    return {(_bare(w), _split(w[1])[1]) for w in b3[0]}


def reads(tree: Term) -> set[Term]:
    """The Refs and paths of a filter as written: what a tuple gives a value to."""
    if tree[0] == "path":
        return {tree}
    if tree[0] == "cmp":
        return {_bare(e) for e in (tree[1], tree[3]) if e[0] not in ("lit", "slot")}
    return set().union(*map(reads, tree[1:]))


# ---------------------------------------------------------------------------
# Every way to write a query of a given size, right or wrong
# ---------------------------------------------------------------------------

NEVER, ALWAYS = ("or",), ("and",)
OUT_OF_SCOPE = ("agg", "COUNT", ("node", "a1"))
"""An AggRef that Band 1 and a Band 3 without Band 2 cannot read."""


class Written:
    """Skeletons as written, from every Ref, operator and function, typed or not."""

    def __init__(self, schema: dict) -> None:
        self.judge = Judge(schema)
        self.props = self.judge.properties()

    @staticmethod
    def filters(refs: Iterable[Term], size: int, paths: bool) -> list[Term]:
        if size == 0:
            return [ALWAYS, NEVER]
        slot, refs = ("slot", 0), list(refs)
        sides = [(r, slot) for r in refs] + list(combinations(refs, 2))
        if size == 1:  # either side first
            sides += [(b, a) for a, b in sides]
        leaves: list[Term] = [("cmp", a, op, b) for a, b in sides for op in OPPOSITE]
        leaves += [("path", 0, m) for m in FUTURE + PAST if paths]
        either = [*leaves, *(("not", t) for t in leaves)]
        if size == 1:
            return either
        return [
            tree
            for a, b in combinations_with_replacement(either, 2)
            for op in ("and", "or")
            for tree in ((op, a, b), ("not", (op, a, b)))
            if tree[0] != "not" or "not" not in (a[0], b[0])
        ]

    def band2(self, budget: int) -> Iterator[tuple[Term | None, int]]:
        yield None, 0
        args = [*self.props, ("node", "a1"), ("node", "a2")]
        every = [("agg", fn, a) for fn in AGG_FNS for a in args]
        for a in range(1, budget + 1):
            for aggs in combinations(every, a):
                for g in range(budget - a + 1):
                    for keys in combinations(self.props, g):
                        for h in range(budget - a - g + 1):
                            scope = [*aggs, *self.props[:1]] if h else aggs
                            for having in self.filters(scope, h, paths=True):
                                yield (keys, aggs, having), a + g + h

    def windows(self, scope: Sequence[Term], size: int) -> list[Term]:
        c = ("slot", 0)
        heads: list[Term] = [("rank", f) for f in ("ROW_NUMBER", "RANK", "DENSE_RANK")]
        heads += [("rank", "NTILE", c), ("stat", "PERCENT_RANK", None)]
        heads += [("stat", "CUME_DIST", None)]
        for r in scope:
            heads += [("offset", f, r, c) for f in ("LEAD", "LAG")]
            heads += [("running", f, r) for f in AGG_FNS]
            heads += [("stat", f"PERCENTILE_{f}", r, c) for f in ("CONT", "DISC")]
        rest: list[tuple] = [((), ())]
        if size == 2:
            rest = [((r,), ()) for r in scope]
            rest += [((), ((r, d),)) for r in scope for d in ("ASC", "DESC")]
        return [("win", h, p, o) for h in heads for p, o in rest]

    def band3(self, b2: Term | None, budget: int) -> Iterator[tuple[Term | None, int]]:
        yield None, 0
        if budget == 0:
            return
        scope = [*self.props, *(b2[1] if b2 else [OUT_OF_SCOPE])]
        one = self.windows(scope, 1)
        for w in one:
            for q in range(budget):
                for f in self.filters(
                    [w, *self.props[:1]] if q else [], q, paths=False
                ):
                    yield ((w,), f), 1 + q
        if budget == 2:
            for ws in [*((w,) for w in self.windows(scope, 2)), *combinations(one, 2)]:
                for f in (ALWAYS, NEVER):
                    yield (ws, f), 2

    def queries(self, budget: int) -> Iterator[Term]:
        for w in range(budget + 1):
            refs = [*self.props, OUT_OF_SCOPE] if w == 1 else self.props
            for where in self.filters(refs, w, paths=True):
                for b2, s2 in self.band2(budget - w):
                    for b3, _s3 in self.band3(b2, budget - w - s2):
                        yield where, b2, b3


@cache
def numbered(band: str, part: Term | None) -> tuple[Term | None, tuple[Term, ...]]:
    """One band with a name of its own for each slot, and those slots.

    A WinRef names a window of its band, so it has that window's slot.
    """
    slots: list[Term] = []
    windows: dict[Term, Term] = {}

    def walk(t: Any) -> Any:
        if not isinstance(t, tuple):
            return t
        if t[:1] == ("slot",):
            slots.append(("slot", f"{band}{len(slots)}"))
            return slots[-1]
        if t[:1] == ("win",):
            if t not in windows:
                windows[t] = tuple(map(walk, t))
            return windows[t]
        return tuple(map(walk, t))

    return walk(part), tuple(slots)


@cache
def with_constants(t: Any, constants: tuple[tuple[Term, Term], ...]) -> Any:
    """*t* with each slot replaced by its constant."""
    if not isinstance(t, tuple):
        return t
    if t[:1] == ("slot",):
        return dict(constants)[t]
    return tuple(with_constants(x, constants) for x in t)
