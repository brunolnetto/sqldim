"""What a change of attributes stores and what it leaves alone, in every sink."""

from __future__ import annotations

from tests.sinks.test_repeated_keys import D1, D2, STORED, _load, _rows, opened, sinks

__all__ = ["opened"]


def test_an_attribute_that_became_null_is_stored(opened: sinks.Opened) -> None:
    sink, con, table = opened
    _load(con, "gone", ("id", "name"), [("a", None)])
    sink.update_attributes(con, table, "id", "memory.main.gone", ["name"])
    changed, other = _rows(opened)
    assert changed == ("a", None, *STORED[0][2:])
    assert other == STORED[1]


def test_a_pair_that_did_not_change_keeps_its_previous_value(
    opened: sinks.Opened,
) -> None:
    sink, con, table = opened
    batch = [("a", 9, None), ("b", 2, D2)]
    _load(con, "turn", ("id", "qty", "valid_from"), batch)
    pairs = [("qty", "price"), ("valid_from", "valid_to")]
    sink.rotate_attributes(con, table, "id", "memory.main.turn", pairs)
    assert _rows(opened) == [
        ("a", "Ann", 9, 1.0, None, None, True),
        ("b", "Bob", 2, 0.5, D2, D1, True),
    ]
