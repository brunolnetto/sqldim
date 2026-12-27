"""Values the user stated, read by code (§11.3 *Value mentions*, ADR 0015).

A filter needs a value, and only the user can supply it.  The entity agent
says which words of the utterance are a value and which property they
constrain; :func:`read_value` checks both against the text and the declared
type and returns the literal, or raises :class:`InvalidValue`:

* the words occur in the utterance, not inside a longer word or number;
* the property's type admits the operator (§4.1 *Compare*);
* the value is what the words say.  Numbers, dates and strings are read from
  the words, an ``Enum`` value is a declared member.  Only a ``Boolean`` has
  no reading of its own: which of true and false the words mean is the
  agent's judgement, and the user sees it before anything runs.
"""

from __future__ import annotations

import math
import re
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal

from sqldim.core.query.dgm.lattice._space import ops_for, parse_type
from sqldim.core.query.dgm.model import PropType
from sqldim.core.query.dgm.runtime._errors import InvalidRuntimeArgument

__all__ = [
    "OPS",
    "GroundedValue",
    "InvalidValue",
    "Scalar",
    "check_value",
    "read_value",
]

Scalar = bool | int | float | str

#: SQL spelling of each comparison operator → its spelling in §4.1.
OPS = {"=": "=", "!=": "≠", "<": "<", "<=": "≤", ">": ">", ">=": "≥"}


class InvalidValue(InvalidRuntimeArgument):
    """A value is not in the utterance or does not fit the property."""


class InexactValue(InvalidValue):
    """The words are read, and do not say exactly which value is meant."""


@dataclass(frozen=True)
class GroundedValue:
    """``alias.prop op value``, with the words of the utterance it came from."""

    alias: str
    prop: str
    op: str
    words: str
    value: Scalar

    @property
    def ref(self) -> str:
        return f"{self.alias}.{self.prop}"


# ---------------------------------------------------------------------------
# The words
# ---------------------------------------------------------------------------


def squash(text: str) -> str:
    """*text* without differences of case and spacing."""
    return " ".join(text.split()).casefold()


def around(words: str, utterance: str) -> list[tuple[str, str]]:
    """What stands before and after each place where *words* stand on their own
    in *utterance*, ignoring case and spacing."""
    w = squash(words)
    if not w:
        return []
    before, after = r"(?<!\w)", r"(?!\w)"
    if w[0].isdigit():  # not the tail of -3, 1.3 or 2024-03
        before += r"(?<![-−])(?<!\d[.,/:])"
    if w[-1].isdigit():  # not the head of 3.5, 3,000 or 2024-03
        after += r"(?![.,/:-]\d)"
    text = squash(utterance)
    places = re.finditer(before + re.escape(w) + after, text)
    return [(text[: m.start()], text[m.end() :]) for m in places]


def occurs(words: str, utterance: str) -> bool:
    """*words* stand on their own in *utterance*, ignoring case and spacing."""
    return bool(around(words, utterance))


# ---------------------------------------------------------------------------
# One reader per type: (declared type, op, words, value) → literal
# ---------------------------------------------------------------------------

_NUMBER = re.compile(r"[+-]?(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?")
_DAY_FORMATS = ("%Y-%m-%d", "%d %B %Y", "%B %d %Y", "%B %d, %Y")


def _agree(read: Scalar, value: Scalar, words: str) -> None:
    if isinstance(value, bool) or read != value:
        raise InvalidValue(f"{words!r} reads as {read!r}, not {value!r}")


def _integer(_: PropType, op: str, words: str, value: Scalar) -> Scalar:
    if not _NUMBER.fullmatch(words) or "." in words:
        raise InvalidValue(f"{words!r} is not a whole number written in digits")
    read = int(words.replace(",", ""))
    _agree(read, value, words)
    return read


def _real(_: PropType, op: str, words: str, value: Scalar) -> Scalar:
    if not _NUMBER.fullmatch(words):
        raise InvalidValue(f"{words!r} is not a number written in digits")
    read = float(words.replace(",", ""))
    if not math.isfinite(read):
        raise InvalidValue(f"{words!r} is out of range")
    _agree(read, value, words)
    return read


def _string(_: PropType, op: str, words: str, value: Scalar) -> Scalar:
    if not isinstance(value, str) or squash(value) != squash(words):
        raise InvalidValue(f"the value of {words!r} must be those words, not {value!r}")
    return value


def _enum(declared: PropType, op: str, words: str, value: Scalar) -> Scalar:
    members = declared.values
    if value not in members:
        raise InvalidValue(f"{value!r} is not one of the declared values {members}")
    assert isinstance(value, str)
    if squash(value.replace("_", " ")) != squash(words.replace("_", " ")):
        raise InvalidValue(f"{words!r} does not name the declared value {value!r}")
    return value


def _boolean(_: PropType, op: str, words: str, value: Scalar) -> Scalar:
    if not isinstance(value, bool):
        raise InvalidValue(f"a Boolean value is true or false, not {value!r}")
    return value


def _day(words: str) -> date | None:
    for form in _DAY_FORMATS:
        try:
            return datetime.strptime(words, form).date()
        except ValueError:
            continue
    return None


def _date(_: PropType, op: str, words: str, value: Scalar) -> Scalar:
    day = _day(words)
    if day is None:
        raise InvalidValue(f"{words!r} is not one full date, such as 2024-03-01")
    _agree(day.isoformat(), value, words)
    return day.isoformat()


def _instant(text: object) -> datetime | None:
    try:
        at = datetime.fromisoformat(str(text))
    except ValueError:
        return None
    return at if at.tzinfo is None else None


def _timestamp(_: PropType, op: str, words: str, value: Scalar) -> Scalar:
    day = _day(words)
    if day is not None and op not in (">=", "<"):
        raise InexactValue(
            f"{words!r} is a whole day and the property is an instant: {op} needs "
            "a date and a time"
        )
    at = _instant(words) if day is None else datetime(day.year, day.month, day.day)
    if at is None:
        raise InvalidValue(f"{words!r} is not a date and time without a time zone")
    if _instant(value) != at:
        raise InvalidValue(f"{words!r} reads as {at}, not {value!r}")
    return at.isoformat(sep=" ")


_READERS: dict[str, Callable[[PropType, str, str, Scalar], Scalar]] = {
    "String": _string,
    "Integer": _integer,
    "Real": _real,
    "Boolean": _boolean,
    "Date": _date,
    "Timestamp": _timestamp,
    "Enum": _enum,
}


def read_value(
    declared: PropType, op: str, words: str, value: Scalar, utterance: str | None = None
) -> Scalar:
    """The literal *words* state for a property of type *declared*.

    *utterance* is the text the words must occur in; without it only the
    reading is checked (the utterance was checked when the words were taken).

    A refusal names no other comparison that would be accepted: a language model
    takes it, and the question then says what the user did not.
    """
    if utterance is not None and not occurs(words, utterance):
        raise InvalidValue(f"{words!r} does not occur in the utterance")
    type_ = parse_type(declared)
    assert type_ is not None  # every PropType is a base type or an Enum
    if OPS.get(op) not in ops_for(type_):
        raise InvalidValue(f"a value of type {declared} is not compared with {op!r}")
    return _READERS[declared.name](declared, op, words.strip(), value)


def check_value(declared: PropType, op: str, value: object) -> Scalar:
    """*value* as the literal of a slot of type *declared* (``Π_valid``, §8.15).

    The value is data, not words of an utterance, so it is read as written:
    a date is ``2024-03-01`` and an instant is an ISO date and time.
    """
    if not isinstance(value, (bool, int, float, str)):
        raise InvalidValue(f"{value!r} is not a scalar value")
    number = isinstance(value, (int, float)) and not isinstance(value, bool)
    words = f"{Decimal(str(value)):f}" if number else str(value)
    return read_value(declared, op, words, value)
