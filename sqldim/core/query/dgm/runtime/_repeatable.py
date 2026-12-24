"""Which plans give the same rows for the same data (§8.14).

A cached result stands for a new evaluation only if nothing but the data can
change it.  A fragment of a question is SQL text, so it may read the clock
(``CURRENT_DATE``), draw a random number or depend on the session.  None of
these is in ``result_key``.

The rule is a list of what is known to be repeatable, so a function that is not
listed — a new one, a user's macro — is not cached.  DuckDB's own
classification is not enough: it calls ``age(ts)`` consistent, and that reads
the clock.  Names are taken from DuckDB's parser, not from the text.
"""

from __future__ import annotations

import dataclasses
from collections.abc import Iterator

from sqldim.core.query.dgm.planner._ir import Fragment, PlanIR, UnsupportedConstruct
from sqldim.core.query.dgm.planner._sql_ast import Node, column, parse, walk

__all__ = ["unrepeatable"]

_OPERATORS = "+ - * / // % ** ^ & | << >> ~ || ! @ ~~ !~~ ~~* !~~* ~~~ ^@ -> ->>"
_AGGREGATES = """
    any_value arg_max arg_min avg bit_and bit_or bit_xor bool_and bool_or corr count
    count_if count_star countif covar_pop covar_samp first group_concat kurtosis last
    list list_agg listagg mad max max_by mean median min min_by mode product
    quantile quantile_cont quantile_disc skewness stddev stddev_pop stddev_samp
    string_agg sum var_pop var_samp variance array_agg
"""
_WINDOWS = """
    row_number rank dense_rank rank_dense percent_rank cume_dist ntile lag lead
    first_value last_value nth_value
"""
_SCALARS = """
    abs acos asin atan atan2 cbrt ceil ceiling cos cot degrees even exp floor
    gcd greatest isfinite isinf isnan lcm least ln log log10 log2 pi pow power
    radians round sign sin sqrt tan trunc
    ascii bar chr concat concat_ws contains ends_with instr lcase left length
    levenshtein like_escape lower lpad ltrim md5 not_like_escape ord position
    prefix regexp_extract regexp_full_match regexp_matches regexp_replace repeat
    replace reverse right rpad rtrim split split_part starts_with strip_accents
    strlen strpos substr substring suffix trim ucase unicode upper
    century date_add date_diff date_part date_sub date_trunc datediff datepart
    datesub datetrunc day dayname dayofmonth dayofweek dayofyear decade epoch
    epoch_ms era hour isodow isoyear last_day make_date make_time make_timestamp
    microsecond millennium millisecond minute month monthname quarter second
    strftime strptime time_bucket to_days to_hours to_microseconds
    to_milliseconds to_minutes to_months to_seconds to_weeks to_years week
    weekday weekofyear year yearweek
    array_extract cardinality element_at if ifnull len list_aggregate list_avg
    list_concat list_contains list_count list_distinct list_extract list_filter
    list_max list_min list_sort list_sum list_transform list_unique list_value
    list_append list_position list_slice map map_extract map_from_entries map_keys
    map_values nullif row struct_extract struct_pack unnest
"""
REPEATABLE = frozenset(f"{_OPERATORS} {_AGGREGATES} {_WINDOWS} {_SCALARS}".split())

#: Words that DuckDB resolves as a function call when no column has the name.
_SESSION_WORDS = frozenset(
    """current_catalog current_database current_date current_role current_schema
    current_time current_timestamp current_user localtime localtimestamp
    session_user user""".split()
)


def _fragments(value: object) -> Iterator[Fragment]:
    """Every SQL fragment of a plan, wherever it is."""
    if isinstance(value, Fragment):
        yield value
    elif isinstance(value, tuple):
        for item in value:
            yield from _fragments(item)
    elif dataclasses.is_dataclass(value):
        for f in dataclasses.fields(value):
            yield from _fragments(getattr(value, f.name))


def _culprit(node: Node) -> str | None:
    name = node.get("function_name")
    if name:
        return None if name.lower() in REPEATABLE else name.lower()
    owner, word = column(node) or (None, "")
    return word.lower() if owner is None and word.lower() in _SESSION_WORDS else None


def _of_fragment(sql: str) -> Iterator[str]:
    try:
        nodes = list(walk(parse(sql)))
    except UnsupportedConstruct:
        yield sql  # what cannot be read cannot be known to be repeatable
        return
    yield from (c for n in nodes if (c := _culprit(n)) is not None)


def unrepeatable(ir: PlanIR) -> tuple[str, ...]:
    """What in *ir* may give other rows over the same data; empty if nothing."""
    texts = {f.sql for f in _fragments(ir)}
    return tuple(sorted({c for sql in texts for c in _of_fragment(sql)}))
