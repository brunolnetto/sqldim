"""Row-level SCD handler: MD5-based change detection and versioning.

Provides ``SCDHandler`` (SCD type 1/2/3/6) and ``SCDResult``, which
aggregate per-record outcomes (inserted / versioned / unchanged).
"""

import hashlib
import json
from collections.abc import Container
from datetime import datetime, timezone
from typing import Any, Generic, TypeVar
from sqlmodel import Session, select
from sqldim.core.kimball.models import DimensionModel
from sqldim.core.kimball.dimensions.scd.detection import ChangeRecord

T = TypeVar("T", bound=DimensionModel)


class SCDResult:
    """Accumulates row counts from a single ``SCDHandler.process`` call."""

    def __init__(self):
        self.inserted: int = 0
        self.versioned: int = 0
        self.unchanged: int = 0
        self.to_close: Any = None
        self.to_insert: Any = None


def _shape(value: object) -> int | None:
    """How many ``|`` *value* adds to the text of a checksum; ``None`` if missing."""
    return None if value is None else _text(value).count("|")


def _text(value: object) -> str:
    """*value* as the checksum reads it: JSON for a dict or a list."""
    if isinstance(value, (dict, list)):
        return json.dumps(value, sort_keys=True)
    return str(value)


class SCDHandler(Generic[T]):
    """Async SCD handler for a single dimension model.

    Computes MD5 checksums from *track_columns*, looks up the current
    dimension row, and routes each incoming record to the correct SCD
    handler (type 1, 2, 3, or 6) depending on ``model.__scd_type__``.

    Parameters
    ----------
    model:
        The SQLModel dimension class to upsert into.
    session:
        Active SQLModel session.
    track_columns:
        Columns included in change detection.
    ignore_columns:
        Columns excluded from change detection (default: none).
    """

    def __init__(
        self,
        model: type[T],
        session: Session,
        track_columns: list[str],
        ignore_columns: list[str] | None = None,
    ):
        self.model = model
        self.session = session
        self.track_columns = track_columns
        self.ignore_columns = ignore_columns or []

    def compute_checksum(self, record: dict[str, object]) -> str:
        """Return a deterministic MD5 hex digest over *track_columns* values.

        Keys are sorted before hashing so column ordering never affects the
        result.  Nested dicts and lists are JSON-serialised for consistency.
        """
        # Sort keys to ensure deterministic hashing
        combined = "|".join(
            _text(record.get(col, "")) for col in sorted(self.track_columns)
        )
        return hashlib.md5(combined.encode("utf-8")).hexdigest()

    def _hides_a_change(self, record: dict[str, object], existing: T) -> bool:
        """Whether *record* differs from *existing* though the checksum is equal.

        The checksum joins the texts of the values with ``|``.  So it is equal
        when a ``|`` moves to the next column, and for a missing value and the
        text ``None``.  Which columns are missing and how many ``|`` each holds
        tell them apart (#288).
        """
        return any(
            _shape(record[col]) != _shape(getattr(existing, col))
            for col in self.track_columns
            if col in record and hasattr(existing, col)
        )

    def _get_dim_meta(self, col_name: str) -> dict[str, object]:
        """Extract dimensional metadata directly from the field's sa_column_kwargs."""
        field = self.model.model_fields.get(col_name)  # type: ignore[attr-defined]
        if not field:
            return {}

        # In SQLModel/Pydantic, metadata is passed through sa_column_kwargs['info']
        kwargs = getattr(field, "sa_column_kwargs", {})

        # Handle PydanticUndefinedType which doesn't have .get()
        if hasattr(kwargs, "get"):
            info = kwargs.get("info")
        else:
            info = None
        if info:
            return info

        # Fallback to json_schema_extra if present (modern Pydantic)
        extra = getattr(field, "json_schema_extra", {})
        if isinstance(extra, dict):
            return extra

        return {}

    def _handle_new_record(
        self, record: dict[str, object], checksum: str, result: "SCDResult"
    ) -> None:
        """Insert a brand-new dimension row and bump *result.inserted*."""
        new_row = self.model(**record, checksum=checksum, is_current=True)
        self.session.add(new_row)
        result.inserted += 1

    def _handle_type1(
        self, existing: T, record: dict[str, object], checksum: str, result: "SCDResult"
    ) -> None:
        """SCD Type 1: overwrite the tracked columns on the existing row.

        The others keep their values, as in ``LazyType1Processor``: a record that
        changes only them is unchanged, so they would be stored now and then.
        """
        self._overwrite(existing, record)
        existing.checksum = checksum  # type: ignore[attr-defined]
        self.session.add(existing)
        result.versioned += 1

    def _overwrite(
        self, existing: T, record: dict[str, object], but: Container[str] = ()
    ) -> None:
        """Store the tracked columns that *record* brings, except those in *but*."""
        for col in self.track_columns:
            if col in record and col not in but:
                setattr(existing, col, record[col])

    def _handle_type3(
        self, existing: T, record: dict[str, object], checksum: str, result: "SCDResult"
    ) -> None:
        """SCD Type 3: shift the current value to the previous column slot.

        For every pair of :meth:`_type3_pairs`, the existing *current* value is
        moved to the *previous* column and the new value is written in its place.
        A field that did not change keeps its previous value, and a tracked one
        without a previous column is overwritten.  Bumps *result.versioned*.
        """
        pairs = self._type3_pairs(record)
        self._overwrite(existing, record, but={c for pair in pairs for c in pair})
        for col_name, prev_col in pairs:
            old, new = getattr(existing, col_name), record.get(col_name)
            if new != old:
                setattr(existing, prev_col, old)
                setattr(existing, col_name, new)
        existing.checksum = checksum  # type: ignore[attr-defined]
        self.session.add(existing)
        result.versioned += 1

    def _type3_pairs(self, record: dict[str, object]) -> list[tuple[str, str]]:
        """The (current, previous) columns of a Type 3 model.

        ``scd=3`` may mark either column of a pair, with ``previous_column`` naming
        the other one.  A ``SCD3Mixin`` model may also just name them ``x`` and
        ``prev_x``.
        """
        from sqldim.core.kimball.mixins import SCD3Mixin

        fields = self.model.model_fields  # type: ignore[attr-defined]
        pairs = []
        for name in fields:
            meta = self._get_dim_meta(name)
            other = meta.get("previous_column")
            if meta.get("scd") == 3 and isinstance(other, str):
                pairs.append(self._current_first(name, other, record))
        if issubclass(self.model, SCD3Mixin):
            pairs += [(f[5:], f) for f in fields if f.startswith("prev_")]
        return [p for p in dict.fromkeys(pairs) if p[0] in fields and p[1] in fields]

    def _current_first(
        self, marked: str, other: str, record: dict[str, object]
    ) -> tuple[str, str]:
        """Which of two paired columns is the current one, that one first.

        It is the one that the source brings, since a source has no previous
        values, or else the one that is tracked, or else the one that is not
        named ``prev…``, or else the marked one.
        """
        for known in (record, self.track_columns):
            if (marked in known) != (other in known):
                return (marked, other) if marked in known else (other, marked)
        if marked.startswith("prev") and not other.startswith("prev"):
            return other, marked
        return marked, other

    def _type2_cols(self) -> list[str]:
        """Return the list of column names that carry SCD2 (or default) tracking."""
        return [
            col_name
            for col_name in self.model.model_fields  # type: ignore[attr-defined]
            if self._get_dim_meta(col_name).get("scd") in (2, None)
        ]

    def _handle_type6_type1(
        self,
        existing: T,
        record: dict[str, object],
        checksum: str,
        diff: ChangeRecord,
        result: "SCDResult",
    ) -> None:
        """Apply a Type-1-only update for a Type-6 row when no Type-2 column changed.

        Overwrites only the columns that actually changed according to *diff*,
        leaving the version history untouched.  Bumps *result.versioned*.
        """
        for col in diff.changed_columns:
            setattr(existing, col, record.get(col))
        existing.checksum = checksum  # type: ignore[attr-defined]
        self.session.add(existing)
        result.versioned += 1

    def _handle_type6(
        self,
        existing: T,
        record: dict[str, object],
        checksum: str,
        result: "SCDResult",
        nk_value: object,
    ) -> None:
        """SCD Type 6: mixed Type-1 / Type-2 update strategy.

        If only Type-1 columns changed, delegates to ``_handle_type6_type1``.
        If any Type-2 column changed, closes the existing row and inserts a new
        current version, optionally recording which columns differed.
        """
        from sqldim.core.kimball.dimensions.scd.detection import ColumnarDetection

        diff = ColumnarDetection(self.track_columns).diff(record, existing, nk_value)
        type2_cols = self._type2_cols()
        if not any(c in type2_cols for c in diff.changed_columns):
            self._handle_type6_type1(existing, record, checksum, diff, result)
            return
        new_data = record.copy()
        if hasattr(self.model, "metadata_diff"):
            new_data["metadata_diff"] = diff.changed_columns
        self._handle_type2(existing, new_data, checksum, result)

    def _handle_type2(
        self, existing: T, record: dict[str, object], checksum: str, result: "SCDResult"
    ) -> None:
        """SCD Type 2: close old row and insert a new current version.

        The new version starts when the old one ends, unless *record* brings its
        own ``valid_from``.
        """
        now = datetime.now(timezone.utc)
        existing.is_current = False
        existing.valid_to = now
        self.session.add(existing)
        row = {"valid_from": now, **record}
        self.session.add(self.model(**row, checksum=checksum, is_current=True))
        result.versioned += 1

    def _handle_changed_record(
        self,
        existing: T,
        record: dict[str, object],
        checksum: str,
        result: "SCDResult",
        nk_value: object,
    ) -> None:
        """Dispatch to the correct SCD handler based on the model's ``__scd_type__``.

        Routes to Type-1, Type-2, Type-3, or Type-6 logic.  Defaults to Type-2
        when ``__scd_type__`` is absent or set to any other value.
        """
        scd_type = getattr(self.model, "__scd_type__", 2)
        if scd_type == 1:
            self._handle_type1(existing, record, checksum, result)
        elif scd_type == 3:
            self._handle_type3(existing, record, checksum, result)
        elif scd_type == 6:
            self._handle_type6(existing, record, checksum, result, nk_value)
        else:
            self._handle_type2(existing, record, checksum, result)

    def _bulk_fetch_existing(self, nk_field: str, nk_values: list) -> "dict[object, T]":
        """Return a {nk_value: row} map for all current rows matching nk_values."""
        stmt = select(self.model).where(getattr(self.model, nk_field).in_(nk_values))
        if hasattr(self.model, "is_current"):
            stmt = stmt.where(getattr(self.model, "is_current"))
        return {getattr(row, nk_field): row for row in self.session.exec(stmt).all()}

    def _bulk_insert_new(self, records: list[dict], result: SCDResult) -> None:
        """Fast-path bulk INSERT for an all-new batch (no existing rows)."""
        from sqlalchemy import insert as _sa_insert

        now = datetime.now(timezone.utc)
        rows = []
        for record in records:
            checksum = self.compute_checksum(record)
            row = {**record, "checksum": checksum, "is_current": True}
            row.setdefault("valid_from", now)
            rows.append(row)
            result.inserted += 1
        # The deprecation promotes exec() for SELECT; this is not one.
        self.session.execute(_sa_insert(self.model), rows)  # ty: ignore[deprecated]

    def _dispatch_record(
        self,
        record: dict,
        nk_field: str,
        existing_map: "dict[object, T]",
        result: SCDResult,
    ) -> None:
        """Route one record to the correct SCD handler based on change detection."""
        nk_value = record.get(nk_field)
        checksum = self.compute_checksum(record)
        existing = existing_map.get(nk_value)
        if not existing:
            self._handle_new_record(record, checksum, result)
        elif existing.checksum != checksum or self._hides_a_change(record, existing):  # type: ignore[attr-defined, ty:missing-attribute]
            self._handle_changed_record(existing, record, checksum, result, nk_value)
        else:
            result.unchanged += 1

    async def process(self, records: list[dict[str, object]]) -> SCDResult:
        """Process *records* in a single bulk-aware pass, applying SCD logic per row.

        All existing current rows whose natural keys appear in *records* are
        fetched in one ``SELECT … WHERE nk IN (…)`` query before the loop
        starts.  This replaces N individual DB round-trips with a single query,
        giving near-constant DB overhead regardless of batch size.

        When every record in the batch is new (fresh dimension load), a Core-level
        bulk INSERT is used instead of N individual ORM ``session.add()`` calls,
        eliminating per-row ORM overhead.

        Assumption: each natural-key value appears at most once per batch
        (standard for dimension loads).  Commits on success and returns an
        ``SCDResult`` with inserted / versioned / unchanged counts.
        """
        result = SCDResult()
        if not records:
            self.session.commit()
            return result

        nk_field = getattr(self.model, "__natural_key__", ["id"])[0]
        nk_values = [r.get(nk_field) for r in records]
        existing_map = self._bulk_fetch_existing(nk_field, nk_values)

        if not existing_map:
            self._bulk_insert_new(records, result)
            self.session.commit()
            return result

        for record in records:
            self._dispatch_record(record, nk_field, existing_map, result)

        self.session.commit()
        return result

    async def aload(self, records: list[dict[str, object]]) -> SCDResult:
        """Alias for :meth:`process` — unified ``aload`` entry point.

        Allows ``SCDHandler`` to be used interchangeably with the async
        ``aload`` interface exposed by all lazy fact loaders.
        """
        return await self.process(records)
