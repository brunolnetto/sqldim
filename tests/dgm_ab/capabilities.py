"""The capability matrix of the DGM Analytical Benchmark, as data (#201).

A :class:`Capability` is something the specification asks for, with the
sections that ask, what the runtime does about it, the evidence, and the
*needs*: the situations a corpus must contain to evaluate it.  The corpus size
is the number of needs, so it changes only when a row does.

Rules, checked by ``test_matrix.py``:

* a *supported* or *partial* row cites evidence of support that exists; an
  *unsupported* one cites evidence of what the runtime does instead;
* a need outside the runtime's support says how it falls outside (:class:`Gap`);
* a need that expects a rejection quotes the rule from a section of its row;
* a row that depends on a language model is never *supported*: no run with a
  real model has been recorded.

The tables of ``docs/reference/dgm-benchmark.md`` are rendered from here::

    PYTHONPATH=. python -m tests.dgm_ab.page --write
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from enum import Enum

from tests.dgm_ab.schema import Case, Rate, Report


class Status(Enum):
    SUPPORTED = "supported"
    PARTIAL = "partial"
    UNSUPPORTED = "unsupported"
    OUT_OF_SCOPE = "out of scope"


class Gap(Enum):
    """What the runtime does with a need it does not support."""

    REFUSED = "refused with a typed error"
    SILENT = "answered wrongly, without a warning"
    FAILS = "fails in the backend"
    ABSENT = "no construct"


@dataclass(frozen=True)
class Need:
    """One situation the corpus must contain: exactly one case covers it."""

    slug: str
    text: str
    expects: str = "successful"
    rule: str = ""
    """For a rejection: words of the specification that state the rule."""
    gap: Gap | None = None
    also: tuple[str, ...] = ()
    """Other capabilities the case exercises; they set its difficulty."""


@dataclass(frozen=True)
class Capability:
    id: str
    family: str
    title: str
    spec: tuple[str, ...]
    status: Status
    support: tuple[str, ...] = ()
    """Evidence that the runtime supports it (see ``evidence.py``)."""
    outside: tuple[str, ...] = ()
    """Evidence of what the runtime does outside its support."""
    note: str = ""
    """The limit of a partial row; what happens instead for an unsupported
    one; the reason for one that is out of scope."""
    needs: tuple[Need, ...] = ()
    needs_model: bool = False

    @property
    def track(self) -> str:
        return self.id.split("-")[0]


@dataclass(frozen=True)
class TrackInfo:
    name: str
    measures: str
    entry: str
    gate: str = ""
    """What must happen before the track is run; empty when it is open."""


TRACKS: dict[str, TrackInfo] = {
    "SEM": TrackInfo(
        "Semantic execution",
        "whether the answer to a formal query is the one the specification defines",
        "`DGMPlanner(model=…).plan_query(q)` for `SQL_DUCKDB`, run on DuckDB; "
        "`dgm_validate_invariant` for the invariants",
    ),
    "DIS": TrackInfo(
        "Discovery and recommendation",
        "whether the questions offered over a model are exactly those it admits",
        "the contract tools of §12.3 and `LatticeQuestionSpace`",
    ),
    "NL": TrackInfo(
        "NL and agentic",
        "whether a question in words is read, answered, asked back or declined "
        "as its readings require",
        "the §11.10 graph (`build_nl_pipeline`) and the supervisor, never `--demo`",
        "closed: the graph has only been run with scripted agents. It opens with "
        "the first recorded run with a real language model (#212)",
    ),
}


def _ok(slug: str, text: str, *also: str) -> Need:
    return Need(slug, text, also=also)


def _empty(slug: str, text: str, *also: str) -> Need:
    return Need(slug, text, "empty", also=also)


def _no(slug: str, text: str, rule: str, gap: Gap | None = None) -> Need:
    return Need(slug, text, "rejected", rule, gap)


def _gap(
    slug: str, text: str, gap: Gap, *also: str, expects: str = "successful"
) -> Need:
    return Need(slug, text, expects, gap=gap, also=also)


_S, _P, _U, _O = (
    Status.SUPPORTED,
    Status.PARTIAL,
    Status.UNSUPPORTED,
    Status.OUT_OF_SCOPE,
)
_REFUSED, _FAILS, _ABSENT = Gap.REFUSED, Gap.FAILS, Gap.ABSENT

# Evidence prefixes
_IR = "duckdb-plan-ir"
_IN = "test:tests/dgm_ab/test_runtime_probes.py::TestWithinSupport::test_"
_OUT = "test:tests/dgm_ab/test_runtime_probes.py::TestOutsideSupport::test_"
_REJ = "test:tests/dgm_ab/test_runtime_probes.py::TestRejectedByTheModel::test_"
_REPEAT = "test:tests/query/test_dgm_plan_ir_complete.py::"
_IDS = "test:tests/query/test_dgm_plan_ir_identities.py::"
_PLAN = (
    "test:tests/query/test_dgm_plan_ir.py::TestUnsupportedConstructsFailClosed::test_"
)
_SPACE = "test:tests/query/test_lattice_space.py::"
_PIPE = "test:tests/query/test_nl_pipeline.py::"
_SUP = "test:tests/supervisor/"
_READINGS = "test:tests/dgm_ab/test_nl_audit.py::TestSeveralReadings::"
_FUNCTIONS = "test:tests/dgm_ab/test_functions.py::TestDefault::"
_INV = _SUP + "test_validate_invariant.py::"

SEMANTIC: tuple[Capability, ...] = (
    # -- model ---------------------------------------------------------------
    Capability(
        "SEM-INVARIANTS",
        "model",
        "Invariants of the declared model over its data",
        ("2.1", "2.4", "2.6", "12.3"),
        _P,
        (
            "tool:dgm_validate_invariant",
            _INV + "TestPropertyBags::test_h3_enum_violation_has_a_witness",
            _INV + "TestSchemaLevel::test_partition_verb_edge_from_a_fact",
            _INV + "TestVersioning::test_m2_overlap_null_and_inverted_intervals",
            _INV + "TestReferences::test_m6_surrogate_of_two_entities",
        ),
        (
            _INV + "TestRefusals::test_invariant_true_by_construction_is_unsupported",
            _OUT + "no_component_validates_causal_acyclicity",
        ),
        "H1, M5 and PA3 are true by construction or definition and are answered "
        "`UNSUPPORTED`; nothing checks that a `CAUSAL` edge type is acyclic",
        (
            _ok("holds", "an invariant that holds, with the instances examined"),
            _ok("bad-value", "H3: a value outside its declared type, with its witness"),
            _ok("version-overlap", "M2: two versions of one entity overlap"),
            _ok("dangling-surrogate", "M6: a surrogate that names two entities"),
            _no(
                "causal-cycle",
                "a batch whose `CAUSAL` edges form a cycle",
                "the batch is rejected",
                _ABSENT,
            ),
        ),
    ),
    Capability(
        "SEM-SCHEMA",
        "model",
        "A query is checked against the declared model",
        ("2.3", "4.1"),
        _P,
        ("cases:HOP-*@dgm-planner-model", _REJ + "an_edge_the_model_does_not_declare"),
        (_OUT + "a_comparison_of_two_types_fails_in_the_backend",),
        "the types of a comparison are not checked: DuckDB catches an ill-typed "
        "one, if at all",
        (
            _no(
                "undeclared-edge",
                "a hop over an edge type that is not in the model",
                "is admitted only if",
            ),
            _no(
                "ill-typed",
                "a number compared with a text",
                "whose condition does not type-check is rejected at construction",
                _FAILS,
            ),
        ),
    ),
    # -- aggregation -----------------------------------------------------------
    Capability(
        "SEM-AGGREGATE",
        "aggregation",
        "Aggregates of one fact by the attributes of its dimensions",
        ("2.4", "4.2", "5.2.2"),
        _S,
        (
            _IN + "min_max_avg_and_count_of_a_measure",
            _IN + "equal_measures_of_two_facts_are_two_values",
            _IN + "a_period_measure_summed_within_one_period",
            _IN + "a_period_measure_summed_with_its_period_pinned",
            _IN + "an_aggregate_without_a_key_is_one_row",
            _IN + "having_keeps_groups_by_their_aggregate",
            _IN + "a_filter_that_keeps_nothing_gives_no_rows",
            _SPACE + "TestAnswers::test_measure_by_key_under_the_users_values",
        ),
        needs=(
            _ok(
                "sum-by-attribute",
                "an additive measure summed by a dimension attribute",
            ),
            _ok("min-max-avg", "MIN, MAX and AVG of a non-additive measure (AD4, AD3)"),
            _ok("no-group", "an aggregate with no GroupBy: one row"),
            _ok("period-in-group", "a semi-additive measure summed by period (AD2)"),
            _ok(
                "period-pinned",
                "a semi-additive measure summed with one period pinned (AD2)",
            ),
            _ok("having", "groups kept by a condition on their aggregate"),
            _empty("nothing-qualifies", "a filter that no fact passes"),
        ),
    ),
    Capability(
        "SEM-FANOUT",
        "aggregation",
        "What an aggregate counts when paths fan out (ENTITIES, PATHS)",
        ("4.2",),
        _S,
        (
            f"cases:AGG-OVER-*@{_IR}",
            _IN + "a_split_line_counts_once_in_the_version_it_reads",
        ),
        needs=(
            _ok("sum-entities", "a measure whose fact is reached twice counts once"),
            _ok("count-entities", "a fact reached twice is counted once"),
            _ok("sum-paths", "the same measure with `over = PATHS`, once per path"),
            _ok("count-paths", "the paths themselves are counted"),
            _ok(
                "fanout-by-version",
                "a split order line by the customer's version at the event",
                "SEM-SCD",
            ),
        ),
    ),
    Capability(
        "SEM-ADDITIVITY",
        "aggregation",
        "A sum the additivity rules forbid is rejected",
        ("2.4",),
        _S,
        (
            # ADD-03 and ADD-12 need LATEST and EARLIEST: SEM-CLOSING-VALUE
            "cases:ADD-0[124-9],ADD-1[01345],DIMA-*@dgm-planner-model",
            _REJ + "sum_of_a_non_additive_measure",
            _REJ + "sum_of_a_period_measure_over_time",
            _REJ + "sum_over_a_forbidden_dimension",
            _REJ + "sum_of_a_dimension_attribute",
        ),
        needs=(
            _no(
                "sum-non-additive",
                "SUM of a unit price",
                "SUM is rejected at construction",
            ),
            _no(
                "sum-across-time",
                "SUM of an inventory level over several days",
                "Otherwise the SUM is rejected at construction",
            ),
            _no(
                "sum-across-entity",
                "SUM of a measure that is semi-additive over a "
                "dimension, across its members",
                "Otherwise the SUM is rejected at construction",
            ),
            _no(
                "sum-dimension-attribute",
                "SUM of a customer's age",
                "over it is rejected at construction",
            ),
        ),
    ),
    Capability(
        "SEM-CLOSING-VALUE",
        "aggregation",
        "Closing and opening value of a period (LATEST, EARLIEST)",
        ("4.2", "2.4"),
        _U,
        (),
        (_OUT + "the_construct_does_not_exist",),
        "`TemporalWindow` has neither member",
        (
            _gap("latest", "closing inventory summed over warehouses", _ABSENT),
            _gap("earliest", "opening inventory summed over warehouses", _ABSENT),
        ),
    ),
    Capability(
        "SEM-ALLOCATION",
        "aggregation",
        "A measure allocated along weighted paths (PathAgg)",
        ("4.2",),
        _U,
        (),
        (_OUT + "a_path_aggregate_renders_no_path",),
        "`PathAgg` renders the aggregate without its path",
        (_gap("weighted-sum", "revenue split over two campaigns by weight", _ABSENT),),
    ),
    # -- time ------------------------------------------------------------------
    Capability(
        "SEM-SCD",
        "time",
        "Which version of a dimension a fact reads (AS_WAS, AS_IS)",
        ("2.5", "2.6"),
        _S,
        (
            f"cases:SCD-0*@{_IR}",
            "test:tests/query/test_dgm_query_semantics.py::"
            "test_as_was_over_entity_key_needs_event_time",
        ),
        needs=(
            _ok(
                "as-was-entity-key", "the version in force at the event, by durable key"
            ),
            _ok("as-was-version-key", "the version the fact stored"),
            _ok("as-is-entity-key", "the version in force at τ, by durable key"),
            _ok(
                "as-is-version-key", "a stored version mapped to its entity, read at τ"
            ),
            _ok("as-was-fixed", "the AS_WAS answer does not move with τ"),
            _no(
                "no-event-time",
                "AS_WAS over a durable key without an event time",
                "Without it AS_WAS cannot be resolved and the mapping is rejected",
            ),
        ),
    ),
    Capability(
        "SEM-VALIDITY",
        "time",
        "Versions and edges valid at the reference instant",
        ("2.6", "5.1"),
        _P,
        (
            f"cases:SCD-E-*,SCD-V-*@{_IR}",
            _IN + "a_table_with_no_window_is_valid_at_every_instant",
            _REJ + "a_missing_version_without_a_policy",
        ),
        (
            f"cases:SCD-TAU-01@{_IR}",
            _PLAN + "temporal_context",
            _OUT + "the_construct_does_not_exist",
        ),
        "STRICT and LAX are stated for each dimension join. `TemporalContext`, which "
        "states them for the whole query and for edges, is refused. `TemporalJoin`, "
        "which reads one join at its own instant, does not exist",
        (
            _ok("inside", "τ inside one version"),
            _ok("start-inclusive", "τ at the start of a version reads the new one"),
            _ok("end-exclusive", "an edge whose `valid_to` is τ is not valid"),
            _ok("open-bound", "a NULL bound is open"),
            _empty("nothing-valid", "no edge is valid at τ"),
            _ok("missing-lax", "no version at τ under LAX: the row is dropped"),
            _no(
                "missing-strict",
                "no version at τ under STRICT",
                "STRICT: reject missing versions",
            ),
            _no(
                "missing-unstated",
                "no version at τ, and the question states neither STRICT nor LAX",
                "neither field has a default",
            ),
            _ok(
                "undated-hop",
                "an instant over a path whose fact has no validity window",
                "SEM-FANOUT",
            ),
            _ok(
                "path-condition",
                "a condition on a path follows only the edges valid at τ",
                "SEM-PATHPRED",
            ),
            _gap(
                "join-at-another-instant",
                "one join is read at an instant that is not τ",
                _ABSENT,
            ),
        ),
    ),
    Capability(
        "SEM-ORDERING",
        "time",
        "Order of events and intervals along a path (Allen relations)",
        ("3.2", "8.8"),
        _P,
        (_REJ + "an_instant_is_not_widened_to_an_interval",),
        (_OUT + "a_temporal_ordering_is_refused",),
        "each relation has correct SQL on its own (`TO-*` cases), but no query "
        "can use one: the planner refuses it. MEETS over instants is rejected (TO2)",
        (
            _gap(
                "event-before-event",
                "deliveries with an exception before the arrival",
                _REFUSED,
                "SEM-PATHPRED",
            ),
            _gap("intervals-meet", "two intervals that meet", _REFUSED),
            _no(
                "point-for-interval",
                "MEETS over two instants",
                "a point is not implicitly widened to an interval",
            ),
        ),
    ),
    Capability(
        "SEM-TIME-WINDOW",
        "time",
        "Windows relative to τ (ROLLING, TRAILING, PERIOD, YTD, QTD, MTD)",
        ("4.2", "5.1"),
        _U,
        (),
        (_OUT + "a_time_window_is_refused",),
        "the window is rendered as text that is not SQL, which the planner refuses",
        (
            _gap("ytd", "revenue from the start of the year to τ", _REFUSED),
            _gap("rolling", "revenue of the last 30 days", _REFUSED),
            _gap("trailing", "revenue of the last three complete months", _REFUSED),
        ),
    ),
    Capability(
        "SEM-SCD-3-6",
        "time",
        "Previous value (SCD3) and mixed policies (SCD6)",
        ("2.5",),
        _O,
        note="the reference model has only SCD2 dimensions (#202); the runtime has "
        "no executable form either (*Not covered*, conformance suite)",
    ),
    Capability(
        "SEM-DELTA",
        "time",
        "What changed between two instants (Q_delta)",
        ("5.1", "5.3"),
        _U,
        (),
        (_OUT + "a_delta_query_renders_only_a_comment",),
        "`DeltaQuery` renders a SQL comment, which DuckDB runs and answers with "
        "nothing",
        (
            _gap("added", "customers added between two instants", _ABSENT),
            _gap("changed", "customers whose region changed", _ABSENT),
        ),
    ),
    Capability(
        "SEM-TRANSACTION-TIME",
        "time",
        "What the data said at an earlier load (transaction time, provenance)",
        ("2.4", "10.7"),
        _O,
        note="the specification queries valid time only. A load timestamp is kept "
        "in the data as a trap, never as bitemporality",
    ),
    # -- drill-across ------------------------------------------------------------
    Capability(
        "SEM-DRILL-ACROSS",
        "drill-across",
        "Two facts compared through their shared dimensions",
        ("5.2.2",),
        _P,
        (
            f"cases:DA-*@{_IR}",
            "cases:DA-*@dgm-planner-model",
            _IN + "two_facts_without_declared_branches_are_drilled_across",
            _REJ + "a_drill_across_on_a_dimension_that_is_not_conformed",
            _IN + "a_drill_across_over_nothing_gives_no_rows",
        ),
        (_OUT + "band_3_over_a_drill_across_is_refused",),
        "Band 3 is refused",
        (
            _ok("aligned", "sales and returns by customer, each on its own fact"),
            _ok(
                "absent-branch", "a customer with returns only: COUNT 0, SUM NULL (DA4)"
            ),
            _ok("ratio-by-zero", "a rate whose denominator is 0 is NULL", "SEM-NULL"),
            _ok("no-group", "two totals paired in one row"),
            _ok("branch-filter", "a filter on one fact leaves the other alone (DA3)"),
            _ok(
                "two-grains",
                "order lines against shipment lines split from them",
                "SEM-FANOUT",
            ),
            _empty("neither-fact", "a filter on the customer that leaves neither fact"),
            _no(
                "two-branch-aggregate",
                "SUM over properties of two facts",
                "An aggregate over PropRefs of two branches is rejected",
            ),
            _no(
                "two-branch-filter",
                "a filter that compares two facts",
                "A predicate that compares PropRefs of two branches is rejected",
            ),
            _no(
                "key-of-one-branch",
                "a key that only one fact reaches",
                "Every GroupBy key is an attribute of a dimension d with Conformed",
            ),
            _ok(
                "undeclared-branches",
                "the same question without declared branches",
                "SEM-FANOUT",
            ),
            _no(
                "not-conformed",
                "a shared dimension that is not declared conformed",
                "Every GroupBy key is an attribute of a dimension d with Conformed",
            ),
            _ok(
                "current-region",
                "both facts by the region of the customer at τ",
                "SEM-VALIDITY",
            ),
            _gap(
                "ranked",
                "customers ranked by a drill-across rate",
                _REFUSED,
                "SEM-RANKING",
            ),
        ),
    ),
    # -- paths -------------------------------------------------------------------
    Capability(
        "SEM-PATHPRED",
        "paths",
        "Some path, or every path, satisfies a condition",
        ("4.1", "3.5", "3.2"),
        _P,
        (f"cases:PP-EX-*,PP-FA-01,PP-FA-02,PP-NOT-*,PP-ALIAS-*@{_IR}",),
        (f"cases:PP-FA-03@{_IR}", _OUT + "a_path_predicate_has_no_empty_domain_policy"),
        "`on_empty` does not exist, so VACUOUS cannot be asked for",
        (
            _ok("exists", "customers with some large order"),
            _ok("forall", "customers whose every order is large"),
            _ok("not-exists", "customers with no return in the period"),
            _ok("not-forall", "customers with some order that is not large, or none"),
            _ok("no-witness", "FORALL over a customer without orders is false"),
            _ok("outer-reference", "a path compared with a value of its start"),
            _empty("no-start-qualifies", "no customer satisfies the path"),
            _no(
                "alias-clash",
                "a path alias that hides an outer one",
                "Alias uniqueness enforced at construction",
            ),
            _gap("vacuous", "FORALL that is true over no orders", _ABSENT),
        ),
    ),
    Capability(
        "SEM-NULL",
        "paths",
        "NULL and UNKNOWN in filters and quantifiers",
        ("4.1",),
        _S,
        (f"cases:PP-NULL-*,CON-N-*,WIN-02@{_IR}",),
        needs=(
            _ok("exists-unknown", "EXISTS ignores an unknown position", "SEM-PATHPRED"),
            _ok(
                "forall-unknown",
                "an unknown position counts against FORALL",
                "SEM-PATHPRED",
            ),
            _ok(
                "comparison-unknown",
                "a NULL measure passes neither a test nor its negation",
            ),
            _ok("is-null", "order lines that were never shipped"),
            _no("equals-null", "a comparison with NULL", "NULL is not a literal"),
        ),
    ),
    Capability(
        "SEM-TEMPORAL-MODE",
        "paths",
        "Eventually, always, next, until, and their past forms",
        ("4.1", "3.3"),
        _P,
        (
            f"cases:CTL-A-*,CTL-B-*,CTL-U-*,CTL-POS-*,CTL-PAST-*,CTL-STR-*@{_IR}",
            f"cases:PP-UNTIL-*,PP-PAST-*@{_IR}",
        ),
        (
            f"cases:CTL-*-VAC,CTL-G1-*,CTL-G2-*@{_IR}",
            _IDS + "TestTraces::test_mode_over_a_composed_pattern_is_refused",
        ),
        "a mode over a composed pattern that contains a Repeat is refused; "
        "`on_empty` does not exist",
        (
            _ok("exists-eventually", "some delivery trace reaches an exception"),
            _ok("forall-eventually", "every delivery trace reaches the arrival"),
            _ok("exists-globally", "some trace stays on time throughout"),
            _ok("forall-globally", "every trace stays on time throughout"),
            _ok("next", "the event right after the start"),
            _ok("until", "in transit until delivered; never delivered is false"),
            _ok("once", "an exception happened before this event"),
            _ok("previously", "the event right before this one"),
            _ok("since", "on time since the last scan"),
            _ok(
                "mode-after-strategy",
                "the mode reads only the shortest path",
                "SEM-STRATEGY",
            ),
            _no(
                "past-without-time",
                "ONCE over a path that is not time-ordered",
                "is rejected at construction unless its path is time-ordered",
            ),
            _no(
                "forall-since",
                "FORALL with SINCE",
                "FORALL with ONCE or SINCE(ψ) is rejected at construction",
            ),
            _gap(
                "composed-repeat",
                "a mode over a hop followed by a repetition",
                _REFUSED,
                "SEM-REPEAT",
            ),
        ),
    ),
    Capability(
        "SEM-MONITOR",
        "paths",
        "Verdict on a trace that may still continue (Monitor)",
        ("4.1",),
        _U,
        (),
        (_OUT + "the_construct_does_not_exist",),
        "no `Monitor` construct",
        (
            _gap("undetermined", "a shipment not yet delivered, log open", _ABSENT),
            _gap("deadline-expired", "a shipment past its deadline", _ABSENT),
        ),
    ),
    Capability(
        "SEM-REPEAT",
        "paths",
        "Repetition of a hop, and ragged hierarchies",
        ("3.2",),
        _P,
        (
            f"cases:RJ-*,CON-R*@{_IR}",
            _IDS + "TestRecursiveRepeat::test_simple_stops_before_a_revisit",
            _IN + "revenue_rolls_up_a_ragged_hierarchy",
        ),
        (
            _REPEAT + "TestRepeatEmission::test_unsupported_forms_fail_closed",
            _REPEAT + "TestRepeatReads::test_repeat_under_as_of",
            _IDS + "TestRecursiveRepeat::test_depth_alias_is_refused",
        ),
        "one hop per iteration; a body of several hops, `depth_alias` and a "
        "repetition under `as_of` are refused",
        (
            _ok("ancestors", "every ancestor of a category in a ragged hierarchy"),
            _ok("exact-depth", "ancestors exactly two levels up"),
            _ok("zero-iterations", "min = 0 keeps the start itself"),
            _ok("cycle-simple", "a cycle under SIMPLE ends before a revisit"),
            _ok("cycle-trail", "TRAIL may revisit a node, not an edge"),
            _ok("walk-bounded", "WALK counts every bounded walk"),
            _ok(
                "roll-up",
                "revenue rolled up to every ancestor category, each sale "
                "once per ancestor",
                "SEM-AGGREGATE",
                "SEM-FANOUT",
            ),
            _no("bounds", "min greater than max", "0 ≤ min ≤ max and max ≥ 1"),
            _no(
                "nested",
                "a repetition inside a repetition",
                "The body contains no Repeat",
            ),
            _no(
                "walk-unbounded",
                "WALK without a bound",
                "mode = WALK requires a finite max",
            ),
            _gap(
                "depth", "levels to the top of the hierarchy", _REFUSED, "SEM-AGGREGATE"
            ),
            _gap("two-hop-body", "a repeated pattern of two hops", _REFUSED),
            _gap(
                "hierarchy-at-instant",
                "the hierarchy as it stood at τ",
                _REFUSED,
                "SEM-VALIDITY",
            ),
        ),
    ),
    Capability(
        "SEM-STRATEGY",
        "paths",
        "Which paths are kept: all, the shortest, the k shortest, the lightest",
        ("3.3",),
        _P,
        (
            f"cases:PP-STR-*@{_IR}",
            _IDS + "TestStrategies::test_k_is_a_positive_number",
        ),
        (_IDS + "TestStrategies::test_min_weight_needs_declared_weights",),
        "MIN_WEIGHT over a weighted bridge is refused",
        (
            _ok("shortest-tie", "a tie on length is broken by the entity keys"),
            _ok("k-shortest", "the two shortest paths"),
            _ok("all", "every path"),
            _ok("lightest-unweighted", "MIN_WEIGHT over hops that count 1"),
            _no("k-zero", "K_SHORTEST(0)", "k ≥ 1"),
            _gap(
                "lightest-weighted",
                "the lightest path over a weighted bridge",
                _REFUSED,
            ),
        ),
    ),
    Capability(
        "SEM-PROMOTE",
        "paths",
        "The path found by a predicate, used in the rest of the query",
        ("3.5",),
        _U,
        (),
        (_PLAN + "promote",),
        "`promote=True` is refused under every strategy",
        (
            _gap(
                "promoted-measure",
                "the carrier of the shortest route, grouped by",
                _REFUSED,
                "SEM-STRATEGY",
                "SEM-AGGREGATE",
            ),
        ),
    ),
    Capability(
        "SEM-SIGNATURE",
        "paths",
        "A condition on the sequence of labels of a path",
        ("4.1",),
        _U,
        (),
        (_PLAN + "signature_pred",),
        "`SignaturePred` is refused",
        (
            _gap(
                "prefix", "traces that begin with a given sequence of events", _REFUSED
            ),
        ),
    ),
    Capability(
        "SEM-GRAPH-ALGORITHM",
        "paths",
        "Graph algorithms and measures of the trail space",
        ("4.2", "3.4"),
        _U,
        (),
        (_OUT + "a_graph_algorithm_is_refused",),
        "the expression renders a name that is not SQL, and the planner refuses it",
        (
            _gap("degree", "the number of products of each supplier", _REFUSED),
            _gap("reachable", "whether one category lies under another", _REFUSED),
        ),
    ),
    # -- query structure ------------------------------------------------------------
    Capability(
        "SEM-BANDS",
        "query structure",
        "Each filter reads only the values of its band",
        ("4.1", "5.2"),
        _S,
        (f"cases:CON-B-*@{_IR}",),
        needs=(
            _no(
                "aggregate-in-where",
                "an aggregate in Where",
                "| B₁ | Where | PropRef from C |",
            ),
            _no(
                "window-in-where",
                "a window value in Where",
                "| B₁ | Where | PropRef from C |",
            ),
            _no(
                "property-in-having", "a property in Having", "| B₂ | Having | AggRef |"
            ),
            _no(
                "path-in-having",
                "a path predicate in Having",
                "| B₂ | Having | AggRef | No |",
            ),
            _no(
                "window-in-having",
                "a window value in Having",
                "| B₂ | Having | AggRef |",
            ),
            _no(
                "aggregate-in-qualify",
                "an aggregate in Qualify",
                "| B₃ | Qualify | WinRef |",
            ),
            _no(
                "path-in-qualify",
                "a path predicate in Qualify",
                "| B₃ | Qualify | WinRef | No |",
            ),
        ),
    ),
    Capability(
        "SEM-RANKING",
        "query structure",
        "Ranking and window functions over the result",
        ("5.2.3",),
        _P,
        (
            f"cases:WIN-*@{_IR}",
            _IN + "rank_over_the_aggregated_rows",
            _IN + "lag_is_null_at_the_start_of_its_partition",
            _REJ + "a_consumed_alias_in_band_3",
            _REJ + "a_rank_without_an_order",
        ),
        (_OUT + "no_groups_fail_in_the_backend",),
        "an `NTILE(0)` and a percentile outside [0, 1] are caught by DuckDB; the "
        "statistical functions have no evidence",
        (
            _ok("top-per-group", "the largest order of each customer"),
            _ok("rank-ties", "RANK leaves a gap after a tie"),
            _ok("running-total", "a total over a partition"),
            _ok("previous-value", "the previous period, NULL for the first"),
            _ok("rank-of-aggregate", "regions ranked by revenue", "SEM-AGGREGATE"),
            _no(
                "consumed-alias",
                "an order key the aggregation consumed",
                "a PropRef through it is rejected at construction",
            ),
            _no(
                "rank-without-order",
                "a rank that states no order",
                "order is non-empty; every order key has an ordered type",
            ),
            _no("no-groups", "the rows cut into zero groups", "(n ≥ 1)", _FAILS),
        ),
    ),
    Capability(
        "SEM-ALGEBRA",
        "query structure",
        "Questions combined: union, intersection, difference, join",
        ("8.13",),
        _S,
        ("cases:ALG-*@duckdb-question-algebra",),
        needs=(
            _ok("union", "customers who bought or returned, each once"),
            _ok("intersect", "customers who bought and returned"),
            _ok("except", "customers who bought and never returned"),
            _ok("join", "two questions joined on their key"),
            _empty("disjoint", "the intersection of two disjoint questions"),
        ),
    ),
    # -- out of scope ----------------------------------------------------------------
    Capability(
        "SEM-IDENTITY",
        "outside",
        "Canonical predicates, plan identity and shared sub-queries",
        ("6.1", "8.14"),
        _O,
        note="internal: no answer depends on it. The conformance suite covers it "
        "(`BDD-*`, `THM-*`)",
    ),
    Capability(
        "SEM-GATE",
        "outside",
        "Cost budget, rewrites and sampling",
        ("6.3",),
        _O,
        note="cost, not meaning. Runs use a budget that allows no substitution and "
        "is wide enough never to decide a case",
    ),
    Capability(
        "SEM-OTHER-TARGETS",
        "outside",
        "PostgreSQL SQL, Cypher, SPARQL, DGM_JSON and DGM_YAML",
        ("6.4",),
        _O,
        note="no emitter: the backend matrix records the refusals. PostgreSQL and "
        "MotherDuck through DuckDB may be added as further systems",
    ),
    Capability(
        "SEM-WRITES",
        "outside",
        "Write plans, sinks and pipeline artifacts",
        ("6.2",),
        _O,
        note="they move data and answer no question; the backend matrix covers them",
    ),
)

DISCOVERY: tuple[Capability, ...] = (
    Capability(
        "DIS-ANCHORS",
        "question space",
        "Which sets of node types can be asked about together",
        ("3.4.6",),
        _S,
        ("cases:AS-*@dgm-model",),
        needs=(
            _ok("connected", "three types that meet at one fact"),
            _ok("roles", "one date type under two declared roles"),
            _no(
                "unconnected",
                "a type nothing connects to the others",
                "every two anchors are joined by a walk of at most h hops",
            ),
            _no(
                "too-far",
                "two types farther apart than the hop bound",
                "every two anchors are joined by a walk of at most h hops",
            ),
            _no(
                "missing-role",
                "one type twice without roles",
                "two anchors of the same node type carry different roles",
            ),
            _no("too-many", "more anchors than the bound", "k ≤ MAX_ANCHORS"),
        ),
    ),
    Capability(
        "DIS-VOCABULARY",
        "question space",
        "The vocabulary and size of the analytical space",
        ("8.16", "12.3"),
        _P,
        (
            "tool:dgm_map_analytical_space",
            _SUP + "test_analytical_space.py::TestKnownSchema::"
            "test_vocabularies_members_and_sizes",
        ),
        (
            _SUP + "test_analytical_space.py::TestFailClosed::"
            "test_utterance_is_not_implemented_and_opens_nothing",
        ),
        "with an utterance the tool answers `NOT_IMPLEMENTED`",
        (
            _ok("six-vocabularies", "the six vocabularies and their sizes"),
            _ok("no-edges", "a model without edges: vocabularies, and no anchor set"),
            _gap("grounded-utterance", "the vocabulary a question touches", _REFUSED),
        ),
    ),
    Capability(
        "DIS-ENUMERATION",
        "question space",
        "The questions a model can answer, each once",
        ("8.11", "12.3", "2.4"),
        _P,
        (
            "tool:dgm_what_can_i_answer",
            _SUP + "test_question_lattice.py::TestWhatCanIAnswer::"
            "test_succeeds_with_a_true_prefix_and_honest_complete",
            _SUP + "test_question_lattice.py::TestEnumeration::"
            "test_every_emitted_skeleton_is_a_member",
        ),
        ("cases:ADD-07,ADD-10@dgm-annotations",),
        "bounded by hops, anchors and expression depth. The list is a prefix: no "
        "domain is small enough to be listed whole (D64). The valid SUM of a "
        "semi-additive measure and the AVG of a non-additive one are not listed",
        (
            _ok("prefix", "the first questions, with `complete = false`"),
            _gap(
                "exhausted",
                "a bounded domain listed whole, with `complete = true`",
                _ABSENT,
            ),
            _no(
                "one-anchor", "a request with one anchor", "not an anchor set (AS1–AS3)"
            ),
            _gap(
                "semi-additive-sum",
                "the SUM of a level with one period pinned is listed",
                _ABSENT,
                "DIS-ADDITIVITY",
            ),
            _gap(
                "non-additive-average",
                "the AVG of a price is listed with its warning",
                _ABSENT,
                "DIS-ADDITIVITY",
            ),
        ),
    ),
    Capability(
        "DIS-ADDITIVITY",
        "question space",
        "Questions that Σ makes meaningless are not offered",
        ("2.4", "8.11"),
        _S,
        (
            "cases:ADD-01,ADD-02,ADD-05,ADD-06,ADD-08,ADD-13,ADD-14,ADD-15@dgm-annotations",
            _SUP + "test_question_lattice.py::TestTyping::"
            "test_aggregates_respect_section_4_2_and_factless",
            _SUP
            + "test_question_lattice.py::TestTyping::test_bronze_types_are_not_group_keys",
            _SUP + "test_question_lattice.py::TestDrillAcross::"
            "test_conformed_dimension_splits_branches",
        ),
        needs=(
            _ok("additive", "SUM of an additive measure is offered (AD1)"),
            _ok(
                "non-additive",
                "SUM of a unit price is absent, MIN and MAX are there (AD3, AD4)",
            ),
            _ok(
                "semi-additive",
                "SUM of a level over time is absent, AVG is there (AD2, AD4)",
            ),
            _ok("factless", "a fact without measures offers counts only"),
            _ok("bronze", "a raw type is not offered as a key"),
            _ok(
                "conformed",
                "a shared dimension splits two facts into branches",
                "DIS-ENUMERATION",
            ),
        ),
    ),
    Capability(
        "DIS-RUN-QUESTION",
        "question space",
        "An offered question runs and answers what it says",
        ("8.11", "2.6"),
        _P,
        (
            _SPACE + "TestAnswers::test_measure_by_key_under_the_users_values",
            _SPACE + "TestAnswers::test_an_instance_reached_twice_counts_once",
            _SPACE + "TestAnswers::test_composite_key_identifies_the_instance",
        ),
        (
            _SPACE + "TestLoweringRefusals::test_mapping",
            _SPACE + "TestLoweringRefusals::test_points_without_a_lowering",
            _SPACE + "TestLoweringRefusals::test_constellation_needs_drill_across",
        ),
        "one fact and unversioned dimensions; a versioned dimension, two facts, a "
        "path condition or Band 3 is refused",
        (
            _ok("measure-by-key", "a measure by a key, under a filter"),
            _ok("shared-instance", "an instance reached twice counts once"),
            _gap("versioned", "a question over a versioned customer", _REFUSED),
            _gap("two-facts", "a question over sales and returns", _REFUSED),
            _gap(
                "two-facts-near",
                "the same, when the shared dimension is also declared for a fact "
                "outside the hop bound",
                _REFUSED,
            ),
        ),
    ),
    Capability(
        "DIS-RULES",
        "recommendation",
        "Suggestions that the annotations call for",
        ("7.4",),
        _P,
        (
            "test:tests/query/test_dgm_recommender.py::TestAnnotationDrivenRules::"
            "test_grain_period_suppresses_sum",
            "test:tests/query/test_dgm_recommender.py::TestAnnotationDrivenRules::"
            "test_degenerate_suppresses_nothing_and_suggests_group_by",
            "test:tests/query/test_dgm_recommender.py::TestAnnotationDrivenRules::"
            "test_hierarchy_adds_drill_down",
        ),
        (
            _SUP + "test_explore_tool.py::TestSuggestions::"
            "test_they_are_the_neighbours_of_the_question_in_the_lattice",
        ),
        "suggestions are lines of text with a kind, not questions that can be run; "
        "the contract tool suggests moves (`DIS-EXPLORE`), not what an annotation "
        "calls for",
        (
            _ok("suppressed", "a period grain withholds SUM and offers an average"),
            _ok("hierarchy", "a hierarchy offers a roll-up"),
            _ok("degenerate", "an order number is offered as a key"),
            _gap(
                "runnable",
                "a suggestion that runs as it is",
                _ABSENT,
                "DIS-RUN-QUESTION",
            ),
        ),
    ),
    Capability(
        "DIS-EXPLORE",
        "recommendation",
        "Questions one move away from a result",
        ("8.16.6", "12.3"),
        _P,
        (
            "tool:dgm_explore_from",
            _SUP + "test_explore_tool.py::TestSuggestions::"
            "test_they_are_the_neighbours_of_the_question_in_the_lattice",
            _SUP + "test_explore_tool.py::TestSuggestions::"
            "test_a_suggestion_is_a_question_that_can_be_run",
        ),
        (
            _SUP + "test_explore_tool.py::TestNothingToOffer::"
            "test_neighbours_without_a_plan_are_not_reported_as_none",
        ),
        "a valid neighbour that the runtime cannot plan is counted, not listed. The "
        "source is a `dgm_query` result, so a run needs a language model",
        (
            _ok("neighbours", "the neighbours of a question that can be run, no other"),
            _gap(
                "unplanned",
                "a neighbour that adds a condition on the path",
                _ABSENT,
            ),
        ),
        True,
    ),
    Capability(
        "DIS-SWEEP",
        "recommendation",
        "One question over a list of parameter values",
        ("8.15", "12.3"),
        _P,
        (
            "tool:dgm_sensitivity_sweep",
            _SUP + "test_sweep_tool.py::TestAnswer::"
            "test_every_value_is_answered_in_the_order_given",
            _SUP + "test_sweep_tool.py::TestArguments::"
            "test_every_value_outside_the_domain_is_named",
        ),
        (
            _SUP + "test_sweep_tool.py::TestArguments::"
            "test_a_parameter_of_time_is_unsupported_and_not_invalid",
        ),
        "only the filters of the source question can vary. The source is a "
        "`dgm_query` result, so a run needs a language model",
        (
            _ok("threshold", "a threshold swept over three values"),
            _no(
                "outside-domain",
                "a text among the values of a number",
                "a value outside `Π_valid(q)`",
            ),
            _gap("instants", "one question at three reference instants", _REFUSED),
        ),
        True,
    ),
    Capability(
        "DIS-RELATED",
        "recommendation",
        "Stored findings near a question, by number of moves",
        ("12.7", "12.3"),
        _P,
        (
            "tool:dgm_retrieve_related",
            _SUP + "test_knowledge_base.py::TestRetrieveRelated::"
            "test_order_d_s_then_d_p_then_recency_then_id",
            _SUP + "test_knowledge_base.py::TestRetrieveRelated::"
            "test_empty_retrieval_is_a_success",
        ),
        (
            _SUP + "test_knowledge_base.py::TestAvailability::"
            "test_no_kb_configured_means_unavailable",
        ),
        "only with a knowledge base and a move graph; the default configuration "
        "has neither",
        (
            _ok("order", "findings in order of distance"),
            _empty("none-near", "no finding within the radius"),
            _gap(
                "default-configuration",
                "the same request with the default registry",
                _REFUSED,
            ),
        ),
    ),
    Capability(
        "DIS-STORE",
        "outside",
        "Storing a finding (`dgm_store_finding`)",
        ("12.7", "12.3"),
        _O,
        note="a write; it answers nothing. Its own tests cover it "
        "(`tests/supervisor/test_knowledge_base.py`)",
    ),
    Capability(
        "DIS-RELEVANCE",
        "outside",
        "Whether a suggestion is interesting",
        ("7.3", "8.12"),
        _O,
        note="§10.7 labels the scoring *conjectured*. There is no reference to "
        "compare with until people have rated suggestions (#211)",
    ),
)

_SCRIPTED = "evidence with scripted agents only"

LANGUAGE: tuple[Capability, ...] = (
    Capability(
        "NL-GROUNDING",
        "reading",
        "The words of a question are mapped to the model",
        ("11.3", "11.8", "2.4"),
        _P,
        (
            _PIPE + "TestFailures::test_invalid_agent_output_ends_the_turn",
            _PIPE + "TestTerms::test_the_meaning_continues_the_same_question",
        ),
        (
            _SPACE + "TestQuestions::test_a_numeric_attribute_is_a_measure_or_a_key",
            _SPACE + "TestLoweringRefusals::test_mapping",
        ),
        f"{_SCRIPTED}: that a name outside the model is refused is shown, that the "
        "right name is chosen is not",
        (
            _ok("one-reading", "a question with one complete reading"),
            _ok("synonym", "a word that is not the name of the property"),
            _empty("no-rows", "a clear question whose answer has no rows"),
            Need(
                "unknown-term",
                "a question about something the model lacks",
                "uninterpretable",
            ),
            _no(
                "forbidden-sum",
                "“total unit price”: a price cannot be summed",
                "SUM is rejected at construction",
            ),
            _gap(
                "average-price",
                "“average unit price”: valid, and this build does not offer it",
                _REFUSED,
            ),
            _gap(
                "versioned-dimension",
                "“revenue by region”: the region belongs to a versioned dimension",
                _REFUSED,
            ),
        ),
        True,
    ),
    Capability(
        "NL-VALUES",
        "reading",
        "A filter value comes from the words of the user",
        ("11.3", "11.8"),
        _P,
        (
            _SPACE + "TestReadValue::test_read",
            _SPACE + "TestThroughThePipeline::test_the_filter_is_shown_then_applied",
            _SPACE
            + "TestThroughThePipeline::test_a_value_the_user_did_not_state_fails",
        ),
        (_SPACE + "TestReadValue::test_refused",),
        f"{_SCRIPTED}. The value is read by code, but the agent says which words "
        "are a value",
        (
            _ok("stated-value", "a value that is stated is applied and shown"),
            _gap("two-values", "“Main or Port”: two values for one property", _REFUSED),
        ),
        True,
    ),
    Capability(
        "NL-CONFIRMATION",
        "dialogue",
        "Nothing runs before the user picks a reading",
        ("11.5", "11.10"),
        _S,
        (
            _PIPE + "TestConfirmation::test_nothing_runs_before_the_user_picks",
            _PIPE + "TestConfirmation::test_stale_version_and_unknown_id_are_rejected",
            _PIPE + "TestDelivery::test_no_rows_is_empty_not_failed",
        ),
        needs=(_ok("picked", "the option picked is the one that runs"),),
    ),
    Capability(
        "NL-AMBIGUITY",
        "dialogue",
        "Readings with different answers are told apart and asked about",
        ("11.6",),
        _P,
        (
            _READINGS + "test_different_answers_are_asked_back",
            _READINGS + "test_equal_answers_are_an_answer",
        ),
        (
            _READINGS + "test_a_reading_that_is_not_listed_is_not_compared",
            _READINGS + "test_an_open_grain_or_measure_is_not_asked_about",
        ),
        f"{_SCRIPTED}. Only the readings that the code builds are compared: the "
        "routes between the types and the functions of a measure. A word that "
        "could name two properties is settled by the agent, and nobody is told",
        (
            Need(
                "route",
                "“units each carrier handled”: of who carried, or of who scanned",
                "ambiguous",
            ),
            _ok("same-answer", "two readings with the same answer"),
            _gap(
                "measure",
                "“how are customers doing”: several measures",
                _ABSENT,
                expects="ambiguous",
            ),
            _gap(
                "role",
                "“the date on the order”: ordered or promised",
                _ABSENT,
                expects="ambiguous",
            ),
            _gap(
                "fact", "a question that two facts answer", _ABSENT, expects="ambiguous"
            ),
        ),
        True,
    ),
    Capability(
        "NL-UNDERSPECIFIED",
        "dialogue",
        "A missing parameter is asked for, or filled by an authorised default",
        ("11.6", "11.3"),
        _P,
        (
            _PIPE + "TestTerms::test_the_meaning_continues_the_same_question",
            _FUNCTIONS + "test_an_additive_measure_is_summed_and_this_is_said",
        ),
        (
            _OUT + "a_turn_cannot_end_as_ambiguous_or_underspecified",
            _FUNCTIONS + "test_a_price_has_no_default",
        ),
        f"{_SCRIPTED}. A part is asked only if the question has words for it, "
        "such as “the period”, and only when a user is there",
        (
            _ok(
                "authorised-default",
                "“the freight cost of each warehouse”: the total, by a default that is "
                "disclosed",
            ),
            _gap(
                "missing-period",
                "“sales in the period” without a user, no period given",
                _REFUSED,
                expects="underspecified",
            ),
            _gap(
                "missing-measure",
                "“and in the South?”: no word stands for the measure",
                _ABSENT,
                expects="underspecified",
            ),
        ),
        True,
    ),
    Capability(
        "NL-TEMPORAL",
        "reading",
        "Words about time become a window or a temporal mode",
        ("11.4",),
        _U,
        (),
        (_SPACE + "TestRefusals::test_refused_with_a_reason",),
        "the lattice space refuses a question with a window or a temporal mode",
        (
            _gap("year-to-date", "“this year”", _REFUSED),
            _gap("always", "“has always been on time”", _REFUSED),
        ),
        True,
    ),
    Capability(
        "NL-COMPOSED",
        "reading",
        "“And also”, “but not”, “compared to”",
        ("11.4",),
        _U,
        (),
        (_SPACE + "TestRefusals::test_refused_with_a_reason",),
        "the lattice space refuses a composed question; a host can only declare "
        "one in advance",
        (_gap("and-also", "products that sold and were also returned", _REFUSED),),
        True,
    ),
    Capability(
        "NL-QUERY-TOOL",
        "agentic",
        "One question answered without a user (`dgm_query`)",
        ("12.2", "12.3"),
        _P,
        (
            "tool:dgm_query",
            _SUP
            + "test_query_tool.py::TestAnswer::test_the_result_is_the_exact_answer",
        ),
        (
            _SUP + "test_query_tool.py::TestAnswer::"
            "test_a_rank_does_not_pick_between_readings_that_differ",
            _SPACE + "TestRefusals::test_refused_with_a_reason",
        ),
        f"{_SCRIPTED}. With several readings it answers only if all agree, "
        "and asks if not (§12.2). A question about one node type is refused",
        (
            _ok("one-question", "a clear question to the tool"),
            _gap("one-type", "“how many customers are there”", _REFUSED),
        ),
        True,
    ),
    Capability(
        "NL-CORRELATE",
        "agentic",
        "Two answers joined on conformed keys (`dgm_correlate`)",
        ("12.3",),
        _P,
        (
            "tool:dgm_correlate",
            _SUP + "test_correlate_tool.py::TestAligned::"
            "test_the_worked_example_of_the_specification",
            _SUP + "test_correlate_tool.py::TestRefused::"
            "test_a_dimension_not_conformed_for_both_facts",
        ),
        (
            _SUP + "test_correlate_tool.py::TestRefused::"
            "test_an_answer_that_is_still_a_job",
        ),
        f"{_SCRIPTED}. Both answers must have their rows: one that runs as a job "
        "is refused",
        (
            _ok("two-answers", "sales and returns, asked apart and joined"),
            _no(
                "not-conformed",
                "units carried and scans reported, by a carrier that is not conformed "
                "for both",
                "a key not declared `Conformed`",
            ),
            _gap("one-is-a-job", "two answers, one of which runs as a job", _REFUSED),
        ),
        True,
    ),
    Capability(
        "NL-PLAN",
        "agentic",
        "A plan of several steps reports what is missing",
        ("12.4", "12.11"),
        _P,
        (
            _SUP + "test_graph.py::TestFailuresAndRouting::"
            "test_failed_step_skips_dependents_and_is_partial",
            _SUP + "test_graph.py::TestFailuresAndRouting::test_all_failed_is_failed",
            _SUP + "test_correlate_tool.py::TestSupervisor::"
            "test_a_run_aligns_two_earlier_answers",
        ),
        (
            _SUP + "test_explore_tool.py::TestSupervisor::"
            "test_a_run_explores_from_an_earlier_answer",
        ),
        f"{_SCRIPTED}, and no tool runs a suggested question, so a plan ends with "
        "the suggestions",
        (
            _ok("available-tools", "a question that the available tools answer"),
            _ok(
                "one-step-fails",
                "two steps, one of which fails: a partial answer that says so",
                "NL-QUERY-TOOL",
            ),
            _ok(
                "joined-steps",
                "two questions whose answers a third step joins",
                "NL-QUERY-TOOL",
                "NL-CORRELATE",
            ),
            _gap(
                "follow-suggestion",
                "a question, and then a question suggested from it",
                _ABSENT,
            ),
        ),
        True,
    ),
    Capability(
        "NL-EXPLANATION",
        "outside",
        "Quality of the explanation in words",
        ("11.2",),
        _O,
        note="free text has no deterministic oracle. #207 defines when a judge may "
        "be used; it never replaces the oracle",
    ),
    Capability(
        "NL-ACCESS",
        "outside",
        "Grants and isolation between tenants",
        ("12.10",),
        _O,
        note="access control, not analysis; it has its own tests "
        "(`tests/supervisor/test_auth.py`)",
    ),
    Capability(
        "NL-GENERAL",
        "outside",
        "Language understanding outside the analytical domain",
        ("11.1",),
        _O,
        note="the DGM gives the valid queries of one model. It does not claim to "
        "solve interpretation in general",
    ),
    Capability(
        "NL-DEMO",
        "outside",
        "The demonstration path (`--demo`)",
        ("10.4",),
        _O,
        note="a demonstration, never a contract result (D47, ADR 0013); a report "
        "cannot contain one",
    ),
)

CAPABILITIES: tuple[Capability, ...] = SEMANTIC + DISCOVERY + LANGUAGE


# --------------------------------------------------------------------------
# Counts
# --------------------------------------------------------------------------


@dataclass(frozen=True)
class Counts:
    """Cases by validity, and by whether the runtime supports them."""

    valid: int = 0
    invalid: int = 0
    gap_valid: int = 0
    gap_invalid: int = 0

    @property
    def total(self) -> int:
        return self.valid + self.invalid + self.gap_valid + self.gap_invalid


def count(rows: Iterable[Capability]) -> Counts:
    needs = [n for c in rows for n in c.needs]

    def size(rejected: bool, gap: bool) -> int:
        return sum(
            (n.expects == "rejected") == rejected and (n.gap is not None) == gap
            for n in needs
        )

    return Counts(
        size(False, False), size(True, False), size(False, True), size(True, True)
    )


def in_track(track: str) -> tuple[Capability, ...]:
    return tuple(c for c in CAPABILITIES if c.track == track)


def coverage(track: str) -> Rate:
    """Capabilities evaluated, of those in scope.  A closed track evaluates none."""
    scope = [c for c in in_track(track) if c.status is not Status.OUT_OF_SCOPE]
    done = [c for c in scope if c.status in (Status.SUPPORTED, Status.PARTIAL)]
    return Rate(count=0 if TRACKS[track].gate else len(done), of=len(scope))


# --------------------------------------------------------------------------
# Does a case, or a report, agree with the matrix?
# --------------------------------------------------------------------------


def _row(case: Case) -> tuple[Capability, Need] | None:
    for c in CAPABILITIES:
        for n in c.needs:
            if (c.id, n.slug) == (case.capability, case.need):
                return c, n
    return None


def case_problems(case: Case) -> list[str]:
    """What a corpus case says that the matrix does not."""
    hit = _row(case)
    if hit is None:
        return [f"{case.capability} has no need {case.need!r}"]
    row, need = hit
    checks = {
        f"the matrix expects {need.expects}": case.expected.kind == need.expects,
        f"supported is {need.gap is None}": case.supported == (need.gap is None),
        f"the other capabilities are {list(need.also)}": case.also == need.also,
        f"the sections of the row are {list(row.spec)}": set(case.spec)
        <= set(row.spec),
    }
    return [what for what, agrees in checks.items() if not agrees]


def report_problems(report: Report) -> list[str]:
    """What a report of the runtime claims that the matrix does not."""
    want = coverage(report.track)
    out = []
    if TRACKS[report.track].gate:
        out.append(f"track {report.track} is {TRACKS[report.track].gate}")
    if report.rates.coverage != want:
        out.append(f"coverage is {want.count} of {want.of}")
    return out
