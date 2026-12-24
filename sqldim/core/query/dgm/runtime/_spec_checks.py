"""The checks every part of a question spec is read through (:mod:`._spec`)."""

from __future__ import annotations

from typing import Any

from sqldim.core.query.dgm._missing_version import (
    LAX,
    STRICT,
    UNSTATED,
    VersionGuard,
)
from sqldim.core.query.dgm.planner._ir import (
    ReadRole,
    Scan,
    UnsupportedConstruct,
    check_identifier,
    check_relation_name,
)

__all__ = [
    "InvalidSpec",
    "enum_in",
    "guard_in",
    "guard_out",
    "list_in",
    "obj_in",
    "scan_in",
    "scan_out",
    "str_in",
]


class InvalidSpec(UnsupportedConstruct):
    """A spec that is malformed or describes a construct the IR rejects."""


def obj_in(value: object, keys: frozenset[str], what: str) -> dict:
    if not isinstance(value, dict):
        raise InvalidSpec(f"{what} must be an object, got {type(value).__name__}")
    if set(value) != keys:
        raise InvalidSpec(
            f"{what} has keys {sorted(value)}, expected exactly {sorted(keys)}"
        )
    return value


def list_in(value: object, what: str) -> list:
    if not isinstance(value, list):
        raise InvalidSpec(f"{what} must be a list, got {type(value).__name__}")
    return value


def str_in(value: object, what: str) -> str:
    if not isinstance(value, str):
        raise InvalidSpec(f"{what} must be a string, got {type(value).__name__}")
    return value


def enum_in(enum: Any, value: object, what: str) -> Any:
    try:
        return enum(str_in(value, what))
    except ValueError:
        raise InvalidSpec(f"{what} {value!r} is not one of {[e.value for e in enum]}")


_SCAN_KEYS = frozenset({"relation", "alias", "role"})


def scan_out(s: Scan) -> dict:
    return {"relation": s.relation, "alias": s.alias, "role": s.role.value}


def scan_in(value: object, role: ReadRole | None = None) -> Scan:
    d = obj_in(value, _SCAN_KEYS, "scan")
    r = enum_in(ReadRole, d["role"], "read role")
    if role is not None and r is not role:
        raise InvalidSpec(
            f"a scan in this position has role {role.value}, not {r.value}"
        )
    return Scan(
        check_relation_name(d["relation"]), check_identifier(d["alias"], "alias"), r
    )


_GUARD_KEYS = frozenset({"reference", "key", "policy"})


def guard_out(g: VersionGuard | None) -> dict:
    """The ``missing_version`` mark of a dimension join, if it has the check."""
    if g is None:
        return {}
    body = {"reference": g.reference, "key": g.key, "policy": g.policy}
    return {"missing_version": body}


def _column_in(value: object, aliases: frozenset[str], what: str) -> str:
    alias, dot, column = str_in(value, what).partition(".")
    if not dot or alias not in aliases:
        raise InvalidSpec(f"{what} {value!r} is not a column of {sorted(aliases)}")
    return f"{alias}.{check_identifier(column, what)}"


def guard_in(value: dict, alias: str, visible: frozenset[str]) -> VersionGuard | None:
    """The check of the join of *alias*; the names in it are read by the SQL."""
    if "missing_version" not in value:
        return None
    d = obj_in(value["missing_version"], _GUARD_KEYS, "missing_version")
    if d["policy"] not in (STRICT, LAX, UNSTATED):
        raise InvalidSpec(f"missing_version policy {d['policy']!r} is unknown")
    reference = _column_in(d["reference"], visible - {alias}, "reference")
    key = _column_in(d["key"], frozenset({alias}), "key")
    return VersionGuard(alias, reference, key, d["policy"])
