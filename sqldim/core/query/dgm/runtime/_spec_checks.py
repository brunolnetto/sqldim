"""The checks every part of a question spec is read through (:mod:`._spec`)."""

from __future__ import annotations

from typing import Any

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
