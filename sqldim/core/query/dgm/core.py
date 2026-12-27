"""DGM — Dimensional Graph Model query algebra (DGM §3).

Three-band model Q = B1 ∘ B2? ∘ B3?.  Accepts SQLModel classes directly;
FK join conditions are inferred from SQLAlchemy metadata.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from sqldim.exceptions import SemanticError
from sqldim.core.query.dgm.refs import _SQLExpr
from sqldim.core.query.dgm.preds import (
    AND,
    RawPred,
    Repeat,
    _HopBase,
)
from sqldim.core.query.dgm.temporal import TemporalContext
from sqldim.core.query.dgm._dim_joins import AS_WAS, DimJoin
from sqldim.core.query.dgm._entities import ENTITIES, check_over
from sqldim.core.query.dgm._outputs import read_outputs, window_band
from sqldim.core.query.dgm._where import typed_refusal, where_sql
from sqldim.core.query.dgm._query_helpers import (
    _infer_on,
    _check_where_pred,
    _check_having_pred,
    _check_qualify_pred,
    _validate_bands,
    _build_from_joins,
    _semi_additive_expr,
)


if TYPE_CHECKING:
    from collections.abc import Iterable


class DGMQuery:
    """
    Three-band dimensional graph query builder.

    Implements Q = B1 ∘ B2? ∘ B3? generating DuckDB-compatible SQL.
    """

    def __init__(self, fact_table: "str | None" = None) -> None:
        self._anchor_table: str | None = None
        self._anchor_alias: str | None = None
        self._joins: list[tuple[str, str, str] | Repeat] = []
        # alias → (start alias, hop kind or None, label) of each path join
        self._hops: dict[str, tuple[str, str | None, str]] = {}
        self._optional: set[str] = set()  # end aliases of optional path joins
        self._scd2_joins: list[DimJoin] = []
        self._as_of: str | None = None
        self._where_pred: "_SQLExpr | None" = None
        self._group_by_cols: list[str] = []
        self._agg_exprs: dict[str, str] = {}
        self._agg_over: dict[str, str] = {}  # name → ENTITIES | PATHS (§4.2)
        self._having_pred: "_SQLExpr | None" = None
        self._window_exprs: dict[str, str] = {}
        self._qualify_pred: "_SQLExpr | None" = None
        self._temporal_context: "TemporalContext | None" = None
        self._branches: tuple[frozenset[str], ...] = ()  # §5.2.2
        # Maps alias → model class for FK inference in model-first path_join
        self._alias_registry: dict[str, Any] = {}
        if fact_table is not None:
            self._anchor_table = fact_table
            self._anchor_alias = "f"

    # -- Temporal Context (DGM §5.1) ----------------------------------------

    def temporal_context(
        self,
        default_as_of: str,
        *,
        node_resolution: str = "LAX",
        edge_resolution: str = "LAX",
    ) -> "DGMQuery":
        """Set the snapshot temporal context (TemporalContext, DGM §5.1)."""
        self._temporal_context = TemporalContext(
            default_as_of, node_resolution, edge_resolution
        )
        return self

    # -- B1 Context --------------------------------------------------------

    def anchor(
        self,
        table_or_model: "str | type",
        alias: str | None = None,
    ) -> "DGMQuery":
        """Set the anchor (FROM) table for B1.

        Accepts either a plain table-name string or a SQLModel class.  When a
        class is supplied the table name is read from ``cls.table_name()`` and
        the alias (or table name when alias is omitted) is registered in the
        internal alias registry so that subsequent :meth:`path_join` calls can
        infer FK join conditions automatically.
        """
        if isinstance(table_or_model, type):
            model_cls: Any = table_or_model
            table = model_cls.table_name()
            key = alias if alias is not None else table
            self._alias_registry[key] = table_or_model
        else:
            table = table_or_model
        self._anchor_table = table
        self._anchor_alias = alias
        return self

    # Spec-vocabulary alias (§7 — B1 is called "Context")
    def context(
        self,
        table_or_model: "str | type",
        alias: str | None = None,
    ) -> "DGMQuery":
        """Alias for :meth:`anchor` — matches the DGM spec vocabulary (Band 1 = Context)."""
        return self.anchor(table_or_model, alias)

    def path_join(
        self,
        hop_or_model: "_HopBase | type | Repeat",
        *,
        from_alias: str | None = None,
        to_alias: str | None = None,
        label: str = "",
        optional: bool = False,
    ) -> "DGMQuery":
        """Add a PathJoin to the query context (§5.2.1).

        The context holds one tuple per path instance, so a node that no
        instance starts from is not in the result.  With ``optional=True`` it
        is kept, with the end alias bound to NULL: ``COUNT`` over that alias
        is 0 and every other aggregate NULL.  A condition on the alias in
        ``where`` drops the kept node again, since NULL satisfies none.

        Two calling forms are supported:

        **Hop form** (backward-compatible)::

            .path_join(VerbHop("c", "placed", "s",
                               table="fact_order", on="c.id = s.customer_id"))

        **Model-first form**::

            .path_join(OrderFact, from_alias="c", to_alias="s")

        In the model-first form the table name is taken from
        ``OrderFact.table_name()`` and the ON clause is derived automatically
        from ``OrderFact``'s FK metadata pointing at the registered
        *from_alias* model.
        """
        if isinstance(hop_or_model, Repeat):  # §3.2; planned by DGMPlanner only
            self._note_optional(
                hop_or_model.from_alias, hop_or_model.to_alias, optional
            )
            self._joins.append(hop_or_model)
            return self
        if isinstance(hop_or_model, type):
            table, resolved_alias, on = self._resolve_model_join(
                hop_or_model, from_alias, to_alias
            )
            hop = (from_alias or "", None, label)
        else:
            table, resolved_alias, on = self._resolve_hop_join(hop_or_model)
            kind = getattr(hop_or_model, "kind", None)
            hop = (hop_or_model.from_alias, kind, hop_or_model.label)
        self._note_optional(hop[0], resolved_alias, optional)
        self._hops[resolved_alias] = hop
        self._joins.append((table, resolved_alias, on))
        return self

    def _note_optional(self, start: str, end: str, optional: bool) -> None:
        """A path from an optional node is itself optional, and says so."""
        if optional:
            self._optional.add(end)
        elif start in self._optional:
            raise SemanticError(
                f"path_join to {end!r} starts from {start!r}, an optional path "
                "join: it would drop the nodes that one keeps; pass optional=True"
            )

    def _resolve_model_join(
        self,
        model: Any,
        from_alias: "str | None",
        to_alias: "str | None",
    ) -> "tuple[str, str, str]":
        if from_alias is None or to_alias is None:
            raise SemanticError(
                "path_join(ModelClass) requires from_alias= and to_alias= "
                "keyword arguments."
            )
        from_model = self._alias_registry.get(from_alias)
        if from_model is None:
            raise SemanticError(
                f"from_alias {from_alias!r} is not registered. "
                "Call anchor() / context() with that alias first."
            )
        on = _infer_on(from_alias, to_alias, model, from_model.table_name())
        self._alias_registry[to_alias] = model
        return model.table_name(), to_alias, on

    def _resolve_hop_join(
        self,
        hop: "_HopBase",
    ) -> "tuple[str, str, str]":
        hop_model: Any = hop.model
        table = hop.table or hop_model.table_name()
        on = hop.on
        if on is None:
            from_model = self._alias_registry[hop.from_alias]
            assert hop.model is not None, "hop.model required when hop.on is absent"
            on = _infer_on(
                hop.from_alias, hop.to_alias, hop_model, from_model.table_name()
            )
        if hop.model is not None:
            self._alias_registry[hop.to_alias] = hop.model
        return table, hop.to_alias, on

    def temporal_join(self, as_of: str) -> "DGMQuery":
        """State the reference instant τ of the query (§5.1).

        τ resolves the validity of every path-join edge and the version read
        by an AS_IS dimension join; an AS_WAS join reads the version in force
        when the fact happened and does not move with τ (§2.5).

        An Anchor on a dimension with history reads its version at τ.  Which
        tables hold versions is declared in the model, so this needs
        ``DGMPlanner(model=…)``: :meth:`to_sql` reads no model, and reads every
        version of the anchor.  Without τ, every version is read (ADR 0027).
        """
        self._as_of = as_of
        return self

    def as_of(self, point_in_time: str) -> "DGMQuery":
        """Alias for :meth:`temporal_join`: the reference instant τ."""
        return self.temporal_join(point_in_time)

    def where(self, pred: "_SQLExpr") -> "DGMQuery":
        """Apply a B1 filter (PropRef, PathPred, or raw SQL string).

        Raises :class:`~sqldim.exceptions.SemanticError` at construction time
        if any ``AggRef`` or ``WinRef`` is found inside the predicate tree.
        Multiple calls accumulate conditions with AND.
        """
        if isinstance(pred, str):
            pred = RawPred(pred)
        _check_where_pred(pred)
        if self._where_pred is None:
            self._where_pred = pred
        else:
            self._where_pred = AND(self._where_pred, pred)
        return self

    # -- B2 Aggregation ----------------------------------------------------

    def group_by(self, *cols: str) -> "DGMQuery":
        self._group_by_cols.extend(cols)
        return self

    def agg(self, *, over: str = ENTITIES, **named_exprs: str) -> "DGMQuery":
        """Add named aggregates; *over* fixes what they count (§4.2).

        ``ENTITIES`` (the default): over a PathJoin, each distinct instance of
        the aliases an argument references contributes once per group, however
        many paths reach it.  ``PATHS``: every tuple contributes, once per
        path instance.  See :mod:`sqldim.core.query.dgm._entities`.
        """
        check_over(over)
        self._agg_exprs.update(named_exprs)
        self._agg_over.update(dict.fromkeys(named_exprs, over))
        return self

    def drill_across(self, *branches: "Iterable[str]") -> "DGMQuery":
        """Declare the fact branches of a constellation (§5.2.2).

        Each branch is the set of aliases it binds; every other alias is a
        conformed dimension shared by all branches.  The query is then
        evaluated by drill-across, and DA1–DA3 are checked when the SQL is
        built.  See :mod:`sqldim.core.query.dgm._drill_across`.
        """
        from sqldim.core.query.dgm._drill_across import check_branches

        self._branches = check_branches(branches)
        return self

    def having(self, pred: "_SQLExpr") -> "DGMQuery":
        """Apply a B2 filter (AggRef only; PathPred not allowed).

        Raises :class:`~sqldim.exceptions.SemanticError` at construction time
        if any ``PropRef``, ``WinRef``, or ``PathPred`` is found.
        """
        _check_having_pred(pred)
        self._having_pred = pred
        return self

    def aggregate(
        self,
        *group_by_cols: str,
        having: "_SQLExpr | None" = None,
        over: str = ENTITIES,
        **agg_exprs: str,
    ) -> "DGMQuery":
        """Combined B2 setup — matches the DGM spec vocabulary (Band 2 = Aggregation).

        Equivalent to chaining ``.group_by(*cols).agg(**exprs).having(pred)``::

            .aggregate("c.region", total_rev="SUM(s.revenue)",
                       having=ScalarPred(AggRef("total_rev"), ">", 5000))
        """
        self.group_by(*group_by_cols).agg(over=over, **agg_exprs)
        if having is not None:
            self.having(having)
        return self

    # -- B3 Ranking --------------------------------------------------------

    def window(self, **named_exprs: str) -> "DGMQuery":
        self._window_exprs.update(named_exprs)
        return self

    def qualify(self, pred: "_SQLExpr") -> "DGMQuery":
        """Apply a B3 filter (WinRef only; PathPred not allowed).

        Raises :class:`~sqldim.exceptions.SemanticError` at construction time
        if any ``PropRef``, ``AggRef``, or ``PathPred`` is found.
        """
        _check_qualify_pred(pred)
        self._qualify_pred = pred
        return self

    def rank(
        self, *, qualify: "_SQLExpr | None" = None, **window_exprs: str
    ) -> "DGMQuery":
        """Combined B3 setup — matches the DGM spec vocabulary (Band 3 = Ranking).

        Equivalent to chaining ``.window(**exprs).qualify(pred)``::

            .rank(rn="ROW_NUMBER() OVER (PARTITION BY c.id ORDER BY s.revenue DESC)",
                  qualify=ScalarPred(WinRef("rn"), "<=", 2))
        """
        self.window(**window_exprs)
        if qualify is not None:
            self.qualify(qualify)
        return self

    # -- Output ------------------------------------------------------------

    def to_sql(self) -> str:
        """Render the three-band query as a DuckDB SQL string.

        Fail-closed, as the plan IR: a construct the SQL cannot state
        faithfully — a ``TemporalContext``, a PathPred temporal mode, a
        strategy other than ALL — raises ``UnsupportedConstruct``.
        """
        _validate_bands(self)
        if self._temporal_context is not None:
            from sqldim.core.query.dgm.planner._ir import UnsupportedConstruct

            raise UnsupportedConstruct(
                "TemporalContext (§5.1) is not rendered by to_sql(): its "
                "node_resolution, edge_resolution and τ would be dropped"
            )
        if self._branches:
            from sqldim.core.query.dgm._drill_across import drill_across_sql

            return drill_across_sql(self)
        from sqldim.core.query.dgm._query_helpers import (
            _build_select_list,
            rendered_aggregates,
        )

        aggregates = rendered_aggregates(self)
        windows, outputs = window_band(aggregates, self._window_exprs)
        select_parts = _build_select_list(self, aggregates, windows)
        lines = [
            "SELECT " + ", ".join(select_parts),
            _build_from_joins(self),
        ]
        anchor = self._anchor_alias or self._anchor_table or ""
        where = where_sql(self._where_pred, self._scd2_joins, anchor, self._as_of)
        if where is not None:
            lines.append("WHERE " + where)
        if self._group_by_cols:
            lines.append("GROUP BY " + ", ".join(self._group_by_cols))
        if self._having_pred is not None:
            lines.append(
                "HAVING " + read_outputs(self._having_pred.to_sql(), aggregates)
            )
        if self._qualify_pred is not None:
            lines.append(
                "QUALIFY " + read_outputs(self._qualify_pred.to_sql(), outputs)
            )
        return "\n".join(lines)

    def execute(self, con: Any) -> list:
        """Execute the query and return all rows.

        Raises :class:`~sqldim.core.query.dgm._entities.EntityValueConflict`
        when an ENTITIES aggregate meets one entity with conflicting values,
        and :class:`~sqldim.core.query.dgm._missing_version.MissingVersion`
        when a dimension join meets a missing version.
        """
        sql = self.to_sql()
        try:
            return con.execute(sql).fetchall()
        except Exception as exc:
            typed = typed_refusal(exc)
            if typed is None:
                raise
            raise typed from exc

    # -- Legacy / DuckDB-compat API ----------------------------------------
    # These methods support the original DuckDBDimensionalQuery calling style.

    def by(self, *attributes: str) -> "DGMQuery":
        """Add GROUP BY attributes (alias for :meth:`group_by`)."""
        return self.group_by(*attributes)

    def sum(self, measure: str) -> "DGMQuery":
        """Append ``SUM({measure}) AS sum_{col}`` to the aggregation."""
        col = measure.rsplit(".", 1)[-1]
        self._agg_exprs[f"sum_{col}"] = f"SUM({measure})"
        return self

    def avg(self, measure: str) -> "DGMQuery":
        """Append ``AVG({measure}) AS avg_{col}`` to the aggregation."""
        col = measure.rsplit(".", 1)[-1]
        self._agg_exprs[f"avg_{col}"] = f"AVG({measure})"
        return self

    def count(self) -> "DGMQuery":
        """Append ``COUNT(*) AS count`` to the aggregation."""
        self._agg_exprs["count"] = "COUNT(*)"
        return self

    def join_dim(
        self,
        dim_table: str,
        fact_fk: str,
        dim_pk: str = "id",
        *,
        mode: str = AS_WAS,
        event_time: "str | None" = None,
        version_key: "str | None" = None,
        node_resolution: "str | None" = None,
    ) -> "DGMQuery":
        """Declare a fact → dimension join with SCD resolution (§2.5).

        The dimension is joined under the alias ``d_{dim_table}``.  *mode*
        is ``"AS_WAS"`` (the default) or ``"AS_IS"``:

        * the fact stores the durable key in *fact_fk* (matched to *dim_pk*):
          AS_WAS reads the version valid at the fact's *event_time* column,
          which is then required; AS_IS reads the version valid at τ;
        * the fact stores a version surrogate (*version_key* names the
          dimension column it matches): AS_WAS reads that stored version;
          AS_IS reads the version of the same entity (*dim_pk*) valid at τ.

        τ is the instant of :meth:`as_of`; without one, AS_IS reads the
        current version (``is_current``).  Windows are half-open
        ``[valid_from, valid_to)`` with NULL bounds open (§2.6).

        *node_resolution* says what happens to a fact whose entity has no such
        version: ``"LAX"`` leaves the fact out and ``"STRICT"`` rejects the
        query.  Neither is a default: without it, a query that meets a missing
        version is rejected with :class:`~._missing_version.MissingVersion`.
        """
        alias = f"d_{dim_table}"
        self._scd2_joins.append(
            DimJoin(
                dim_table,
                alias,
                fact_fk,
                dim_pk,
                mode,
                event_time,
                version_key,
                node_resolution,
            )  # fmt: skip
        )
        return self

    def ntile_bucket(
        self,
        measure: str,
        bucket_count: int,
        alias: "str | None" = None,
    ) -> "DGMQuery":
        """Add ``NTILE(n) OVER (ORDER BY measure)`` as a window expression."""
        col = measure.rsplit(".", 1)[-1]
        out_alias = alias or f"{col}_ntile_{bucket_count}"
        self._window_exprs[out_alias] = (
            f"NTILE({bucket_count}) OVER (ORDER BY {measure})"
        )
        return self

    def width_bucket(
        self,
        measure: str,
        bounds: tuple,
        alias: "str | None" = None,
    ) -> "DGMQuery":
        """Add ``WIDTH_BUCKET(measure, ARRAY[...])`` as a window expression."""
        col = measure.rsplit(".", 1)[-1]
        out_alias = alias or f"{col}_bucket"
        bounds_sql = "ARRAY[" + ", ".join(str(b) for b in bounds) + "]"
        self._window_exprs[out_alias] = f"WIDTH_BUCKET({measure}, {bounds_sql})"
        return self

    def date_trunc_by(
        self,
        date_col: str,
        grain: str,
        alias: "str | None" = None,
    ) -> "DGMQuery":
        """Add ``DATE_TRUNC(grain, date_col)`` as a GROUP BY + SELECT expression."""
        col = date_col.rsplit(".", 1)[-1]
        out_alias = alias or f"{col}_{grain}"
        self._group_by_cols.append(f"DATE_TRUNC('{grain}', {date_col}) AS {out_alias}")
        return self

    def semi_additive_sum(
        self,
        measure: str,
        fallback: str = "last",
        forbidden_dimensions: "list[str] | None" = None,
        alias: "str | None" = None,
    ) -> "DGMQuery":
        """Add a semi-additive measure that switches aggregation strategy at runtime.

        When a *forbidden_dimension* is present in the GROUP BY, the
        aggregation falls back to ``LAST_VALUE``, ``AVG``, or ``MAX`` instead
        of ``SUM``.
        """
        col = measure.rsplit(".", 1)[-1]
        out_alias = alias or f"sum_{col}"
        self._agg_exprs[out_alias] = _semi_additive_expr(
            measure,
            fallback,
            set(forbidden_dimensions or []),
            set(self._group_by_cols),
        )
        return self

    def as_view(self, con: Any, view_name: str) -> str:
        """Register the compiled SQL as a DuckDB VIEW and return the view name."""
        con.execute(f"CREATE OR REPLACE VIEW {view_name} AS\n{self.to_sql()}")
        return view_name


# Convenience alias
Query = DGMQuery
