"""``update_attributes`` stores a new value of NULL, in every sink."""

from __future__ import annotations

from tests.sinks.test_repeated_keys import STORED, _load, _rows, opened, sinks

__all__ = ["opened"]


def test_an_attribute_that_became_null_is_stored(opened: sinks.Opened) -> None:
    sink, con, table = opened
    _load(con, "gone", ("id", "name"), [("a", None)])
    sink.update_attributes(con, table, "id", "memory.main.gone", ["name"])
    changed, other = _rows(opened)
    assert changed == ("a", None, *STORED[0][2:])
    assert other == STORED[1]
