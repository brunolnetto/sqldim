"""How a batch is compared with the rows that a dimension stores.

The ``checksum`` column is an MD5 of the tracked values, with NULL as an empty
text and ``|`` between the columns.  So it is equal for NULL and for ``''``, and
for ``x|y, z`` and ``x, y|z``.  Its formula stays as it is, because the tables
hold it.  What it cannot tell apart is read from the stored columns.

Types 2 and 4 never change the values of a row, so its ``checksum`` is right and
:func:`shape_of` adds what is missing.  They do not compare the values, because a
database may give back another text for the same value, as PostgreSQL does for
``jsonb``, and each load would make a version.

Types 1, 3 and 6 change a row in place and leave its ``checksum`` as it was.  They
compare the values, with :func:`fingerprint_of`.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence


def row_checksum(columns: Sequence[str]) -> str:
    """The SQL for the ``checksum`` column of a row with these *columns*."""
    parts = " || '|' || ".join(f"coalesce(cast({c} as varchar), '')" for c in columns)
    return f"md5({parts})"


def shape_of(columns: Sequence[str]) -> str:
    """The SQL for which of *columns* are NULL and how many ``|`` the others hold.

    Two rows with the same checksum and the same shape hold the same values: the
    numbers say where each column ends in the text that was hashed.
    """
    return _joined(
        f"length(cast({c} as varchar)) - length(replace(cast({c} as varchar), '|', ''))"
        for c in columns
    )


def fingerprint_of(columns: Sequence[str], stored: Mapping[str, str]) -> str:
    """The SQL for an MD5 of *columns* that tells any two rows of values apart.

    The values are taken as the types *stored* hold them.  The table may store 5 as
    5.00, and without the cast each load of the same value would look like a change.
    """
    texts = [f"cast({_as_stored(c, stored)} as varchar)" for c in columns]
    return f"md5({_joined(f'length({v}) || chr(58) || {v}' for v in texts)})"


def _joined(values: Iterable[str]) -> str:
    """The SQL for a list of *values*, in which a NULL is unlike any text."""
    parts = [f"coalesce(cast({v} as varchar), 'NULL')" for v in values]
    return " || ',' || ".join(parts) or "''"


def _as_stored(column: str, stored: Mapping[str, str]) -> str:
    return f"cast({column} as {stored[column]})" if column in stored else column
