"""Paths in a question spec: hops, Repeat and path strategies (:mod:`._spec`).

A path of plain hops under the strategy ALL has the form of format 1.  What
format 2 adds has its own keys, so that neither form can be read as the other:

* a hop with a node identity also has ``key`` and ``weighted`` (§3.3);
* a Repeat (§3.2) is ``{"repeat": {...}}``, as a join or as a hop;
* a path with another strategy or a temporal mode also has ``k``, ``mode`` and
  ``until``.

Reading one applies the rules the planner applies when it builds it: R2 to R4
of §3.2, aliases bound once, and names the emitter does not reserve.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from sqldim.core.query.dgm.planner._ir import (
    PathExists,
    PathHop,
    PathRepeat,
    Pred,
    Quantifier,
    ReadRole,
    RepeatJoin,
    RepeatMode,
    check_fragment,
    check_identifier,
    check_relation_name,
)
from sqldim.core.query.dgm.planner._ir_build import RESERVED_PREFIX, iteration_clash
from sqldim.core.query.dgm.runtime._spec_checks import (
    InvalidSpec,
    enum_in,
    list_in,
    obj_in,
    scan_in,
    scan_out,
    str_in,
)

__all__ = [
    "least_format",
    "path_in",
    "path_out",
    "repeat_join_in",
    "repeat_out",
    "required_in",
]

_HOP_KEYS = frozenset({"kind", "label", "scan", "on"})
_KEYED_HOP_KEYS = _HOP_KEYS | {"key", "weighted"}
_REPEAT_KEYS = frozenset(
    {"start", "body", "min", "max", "mode", "depth_alias", "start_relation"}
)
_PATH_KEYS = frozenset({"quantifier", "strategy", "hops", "filter"})
_SELECTING_PATH_KEYS = _PATH_KEYS | {"k", "mode", "until"}
_STRATEGIES = ("ALL", "SHORTEST", "K_SHORTEST", "MIN_WEIGHT")
_MODES = (None, "EVENTUALLY", "GLOBALLY", "UNTIL")
#: A key that a format introduced → that format.
_SINCE = {"repeat": 2, "weighted": 2, "until": 2, "required": 3, "missing_version": 4}

PredOut = Callable[[Pred | None], dict | None]
PredIn = Callable[[object, frozenset[str]], Pred]


def least_format(value: object) -> int:
    """The first format that has a form for every part of the encoded *value*."""
    if isinstance(value, dict):
        own = [_SINCE.get(k, 1) for k in value if isinstance(k, str)]
        return max([1, *own, *map(least_format, value.values())])
    return max(map(least_format, value), default=1) if isinstance(value, list) else 1


# ---------------------------------------------------------------------------
# Encoding
# ---------------------------------------------------------------------------


def _hop_out(h: PathHop) -> dict:
    out: dict = {"kind": h.kind, "label": h.label, "scan": scan_out(h.scan)}
    out["on"] = h.on.sql
    if h.key or h.weighted is not None:
        out |= {"key": list(h.key), "weighted": h.weighted}
    return out


def repeat_out(r: PathRepeat) -> dict:
    return {
        "repeat": {
            "start": r.start,
            "body": [_hop_out(h) for h in r.body],
            "min": r.min,
            "max": r.max,
            "mode": r.mode.value,
            "depth_alias": r.depth_alias,
            "start_relation": r.start_relation,
        }
    }


def path_out(p: PathExists, pred_out: PredOut) -> dict:
    out: dict = {
        "quantifier": p.quantifier.value,
        "strategy": p.strategy,
        "hops": [
            repeat_out(h) if isinstance(h, PathRepeat) else _hop_out(h) for h in p.hops
        ],
        "filter": pred_out(p.sub_filter),
    }
    if p.strategy != "ALL" or p.mode is not None:
        out |= {"k": p.k, "mode": p.mode, "until": pred_out(p.until)}
    return {"path": out}


# ---------------------------------------------------------------------------
# Decoding
# ---------------------------------------------------------------------------


def _alias_in(value: object, visible: set[str]) -> str:
    alias = check_identifier(str_in(value, "alias"), "alias")
    if alias.startswith(RESERVED_PREFIX):
        raise InvalidSpec(f"alias {alias!r} is reserved for the emitter")
    if alias in visible:
        raise InvalidSpec(f"path alias {alias!r} shadows an alias in scope")
    return alias


def _identity_in(d: dict) -> tuple[tuple[str, ...], bool | None]:
    """The node identity of a hop; one that states nothing is the plain form."""
    key = tuple(
        check_identifier(str_in(c, "key column"), "column")
        for c in list_in(d["key"], "key")
    )
    weighted = d["weighted"]
    if weighted is not None and not isinstance(weighted, bool):
        raise InvalidSpec(f"weighted is true, false or null, got {weighted!r}")
    if not key and weighted is None:
        raise InvalidSpec("a hop without a node identity has no key and weighted")
    return key, weighted


def _hop_in(value: object, visible: set[str], role: ReadRole) -> PathHop:
    """One hop; its alias joins *visible* (in place)."""
    keyed = isinstance(value, dict) and "weighted" in value
    d = obj_in(value, _KEYED_HOP_KEYS if keyed else _HOP_KEYS, "hop")
    scan = scan_in(d["scan"], role)
    visible.add(_alias_in(scan.alias, visible))
    on = check_fragment(d["on"], frozenset(visible))
    key, weighted = _identity_in(d) if keyed else ((), None)
    kind, label = str_in(d["kind"], "hop kind"), str_in(d["label"], "label")
    return PathHop(kind, label, scan, on, key, weighted)


def _count_in(value: object, what: str, least: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < least:
        raise InvalidSpec(f"{what} is an integer of at least {least}, got {value!r}")
    return value


def _bounds_in(d: dict) -> tuple[int, int | None, RepeatMode]:
    """R2 and R4 of §3.2."""
    low = _count_in(d["min"], "Repeat min", 0)
    high = None if d["max"] is None else _count_in(d["max"], "Repeat max", max(1, low))
    mode = enum_in(RepeatMode, d["mode"], "Repeat mode")
    if mode is RepeatMode.WALK and high is None:
        raise InvalidSpec("Repeat: mode WALK requires a finite max (R4)")
    return low, high, mode


def _repeat_in(value: object, visible: set[str]) -> PathRepeat:
    """A Repeat; the aliases of its body join *visible* (in place)."""
    d = obj_in(value, _REPEAT_KEYS, "repeat")
    low, high, mode = _bounds_in(d)
    if d["start"] not in visible:
        raise InvalidSpec(f"Repeat starts from {d['start']!r}, not in scope")
    items = list_in(d["body"], "repeat body")
    if not items:
        raise InvalidSpec("Repeat: the body has at least one hop (R3)")
    body = tuple(_hop_in(h, visible, ReadRole.REPEAT) for h in items)
    if clash := iteration_clash(body[-1].scan.alias, visible):
        raise InvalidSpec(f"aliases {clash} clash with Repeat iteration aliases")
    depth, relation = d["depth_alias"], d["start_relation"]
    return PathRepeat(
        d["start"],
        body,
        low,
        high,
        mode,
        None if depth is None else check_identifier(depth, "depth alias"),
        None if relation is None else check_relation_name(relation),
    )


def repeat_join_in(value: dict, visible: frozenset[str]) -> RepeatJoin:
    """A join over a Repeat; outside it only its end alias is in scope."""
    required = required_in(value)
    d = obj_in(value, frozenset({"repeat"}) | (value.keys() & {"required"}), "join")
    return RepeatJoin(_repeat_in(d["repeat"], set(visible)), required)


def required_in(value: dict) -> bool:
    """The ``required`` mark of a join: ``true``, or absent."""
    if value.get("required", True) is not True:
        raise InvalidSpec("required is true or absent")
    return "required" in value


def _hops_in(value: object, visible: set[str]) -> tuple[PathHop | PathRepeat, ...]:
    hops: list[PathHop | PathRepeat] = []
    for raw in list_in(value, "hops"):
        if isinstance(raw, dict) and set(raw) == {"repeat"}:
            hops.append(_repeat_in(raw["repeat"], visible))
        else:
            hops.append(_hop_in(raw, visible, ReadRole.EXISTS_PATH))
    if not hops:
        raise InvalidSpec("a path needs at least one hop")
    return tuple(hops)


def _selection_in(d: dict) -> tuple[int | None, str | None]:
    """``k`` and the mode of a path that does not take the plain form."""
    strategy, mode = d["strategy"], d["mode"]
    if strategy not in _STRATEGIES or mode not in _MODES:
        raise InvalidSpec(f"no path has strategy {strategy!r} and mode {mode!r}")
    if strategy == "ALL" and mode is None:
        raise InvalidSpec("strategy ALL without a mode has no k, mode and until")
    if (mode == "UNTIL") != (d["until"] is not None):
        raise InvalidSpec("a path has a target `until` exactly when its mode is UNTIL")
    if strategy == "K_SHORTEST":
        return _count_in(d["k"], "K_SHORTEST k", 1), mode
    if d["k"] is not None:
        raise InvalidSpec(f"strategy {strategy} has no k")
    return None, mode


def path_in(value: object, scope: frozenset[str], pred_in: PredIn) -> PathExists:
    selecting = isinstance(value, dict) and "until" in value
    d = obj_in(value, _SELECTING_PATH_KEYS if selecting else _PATH_KEYS, "path")
    k, mode = _selection_in(d) if selecting else (None, None)
    if not selecting and d["strategy"] != "ALL":
        raise InvalidSpec("a path with another strategy than ALL states k and mode")
    visible = set(scope)
    hops = _hops_in(d["hops"], visible)
    if mode is not None and not any(isinstance(h, PathRepeat) for h in hops):
        raise InvalidSpec("a temporal mode is carried only over a Repeat")
    inner = frozenset(visible)
    quantifier: Any = enum_in(Quantifier, d["quantifier"], "quantifier")
    until = None if mode != "UNTIL" else pred_in(d["until"], inner)
    return PathExists(
        quantifier, d["strategy"], hops, pred_in(d["filter"], inner), k, mode, until
    )
