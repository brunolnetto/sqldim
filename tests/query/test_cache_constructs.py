"""Every kind of read, through the result cache (§8.14, #136).

For each construct a question is stored as a spec, answered, served again
without running, and then every relation it reads changes in turn.  After each
change the cached answer must not be served, and the new one must equal the
same SQL run directly.  A dependency left out of ``deps(plan)`` would serve the
old answer, so the relations are also compared with those DuckDB scans.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

import duckdb
import pytest

from sqldim.core.query.dgm import (
    EVENTUALLY,
    DGMQuery,
    PathPred,
    PropRef,
    Quantifier,
    ScalarPred,
    UntilMode,
    VerbHop,
)
from sqldim.core.query.dgm.algebra import ComposeOp, QuestionAlgebra
from sqldim.core.query.dgm.planner import ExportPlan, StaticCatalog
from sqldim.core.query.dgm.planner._deps import (
    Partition,
    PartitionKind,
    Partitioning,
)
from sqldim.core.query.dgm.model import DGMModel
from sqldim.core.query.dgm.preds import (
    K_SHORTEST,
    UNBOUNDED,
    BridgeHop,
    Repeat,
    RepeatMode,
)
from sqldim.core.query.dgm.runtime import (
    CachePolicy,
    CommitCounters,
    DuckDBBackend,
    InMemoryResultStore,
    MissReason,
    NotStoredReason,
    PlanExecutor,
    PlanRef,
    ResultCache,
    StaticDatasets,
    decode_spec,
    encode_spec,
)
from sqldim.core.query.dgm.runtime._repeatable import REPEATABLE, unrepeatable
from tests.query._runtime_fixtures import auth, make_dag, plan_of
from tests.query.test_dgm_plan_ir_identities import model, planner

RELATIONS = ("customer", "sale", "refund", "employee", "sale_part")
SETUP = """
CREATE TABLE customer (sk INTEGER, id INTEGER, region VARCHAR,
                       valid_from DATE, valid_to DATE, is_current BOOLEAN);
INSERT INTO customer VALUES
  (1, 1, 'N', '2024-01-01', '2024-07-01', FALSE),
  (2, 1, 'S', '2024-07-01', NULL, TRUE),
  (3, 2, 'S', '2024-01-01', NULL, TRUE);
CREATE TABLE sale (id INTEGER, customer_id INTEGER, amount INTEGER);
INSERT INTO sale VALUES (1, 1, 10), (2, 1, 20), (3, 2, 5);
CREATE TABLE refund (id INTEGER, sale_id INTEGER);
INSERT INTO refund VALUES (1, 2);
CREATE TABLE employee (id INTEGER, manager_id INTEGER, title VARCHAR);
INSERT INTO employee VALUES (1, NULL, 'CEO'), (2, 1, 'VP'), (3, 2, 'Dir'), (4, 3, 'Eng');
CREATE TABLE sale_part (id INTEGER, month VARCHAR, amount INTEGER);
INSERT INTO sale_part VALUES (1, 'jan', 1), (2, 'feb', 2);
CREATE VIEW refunded_sale AS
  SELECT s.* FROM sale s WHERE s.id IN (SELECT sale_id FROM refund);
CREATE TABLE dgm_commits (relation VARCHAR, partition VARCHAR, version BIGINT);
"""
MONTHS = Partitioning(
    column="month",
    kind=PartitionKind.STRING,
    partitions=(
        Partition("jan", values=frozenset({"jan"})),
        Partition("feb", values=frozenset({"feb"})),
    ),
)
CATALOG = StaticCatalog(
    base=frozenset(RELATIONS),
    derived={"refunded_sale": frozenset({"sale", "refund"})},
    partitions={"sale_part": MONTHS},
)
POLICY = CachePolicy()
KEYED = planner(
    DGMModel(model().node_types[:1], model().edge_types[:1])
)  # the entity keys and the bridge of `employee`


def bridge(frm: str = "e", to: str = "m") -> BridgeHop:
    return BridgeHop(
        frm, "reports_to", to, table="employee", on=f"{to}.id = {frm}.manager_id"
    )


def has_refund() -> VerbHop:
    return VerbHop("s", "returned", "r", table="refund", on="r.sale_id = s.id")


def view() -> DGMQuery:
    return DGMQuery().anchor("refunded_sale", "s").agg(total="SUM(s.amount)")


def current_version() -> DGMQuery:
    q = DGMQuery("sale").join_dim("customer", "customer_id", mode="AS_IS")
    return q


def exists() -> DGMQuery:
    refunded = PathPred("s", has_refund(), ScalarPred(PropRef("r", "id"), ">", 0))
    return DGMQuery().anchor("sale", "s").where(refunded)


def for_all() -> DGMQuery:
    late = ScalarPred(PropRef("r", "id"), ">", 0)
    path = PathPred("s", has_refund(), late, quantifier=Quantifier.FORALL)
    return DGMQuery().anchor("sale", "s").where(path)


def managers(repeat: Repeat) -> ExportPlan:
    q = DGMQuery().anchor("employee", "e").path_join(repeat).group_by("e.id")
    return KEYED.plan_query(q.agg(n="COUNT(m.id)", over="PATHS"))


def repeat_join() -> ExportPlan:
    return managers(Repeat(bridge(), 1, 2, mode=RepeatMode.WALK))


def any_depth() -> ExportPlan:
    """SIMPLE without a bound: emitted as a recursion over entity keys."""
    return managers(Repeat(bridge(), 1, UNBOUNDED))


def employees_where(title: str, **how: Any) -> ExportPlan:
    """Employees with a manager of this *title* on the path *how* selects."""
    top = ScalarPred(PropRef("m", "title"), "=", title)
    path = PathPred("e", Repeat(bridge(), 1, UNBOUNDED), top, **how)
    return KEYED.plan_query(DGMQuery().anchor("employee", "e").where(path))


def below_the_top() -> ExportPlan:
    return employees_where("CEO", temporal_mode=EVENTUALLY)


def until_the_top() -> ExportPlan:
    top = ScalarPred(PropRef("m", "title"), "=", "CEO")
    return employees_where("VP", temporal_mode=UntilMode(top))


def near_the_top() -> ExportPlan:
    return employees_where("CEO", strategy=K_SHORTEST(2), temporal_mode=EVENTUALLY)


def union() -> tuple[QuestionAlgebra, str]:
    alg = QuestionAlgebra()
    alg.add("a", DGMQuery().anchor("sale", "s").agg(n="SUM(s.amount)"))
    alg.add("b", DGMQuery().anchor("refund", "r").agg(n="SUM(r.sale_id)"))
    alg.compose("a", ComposeOp.UNION, "b", name="u")
    return alg, "u"


NEW_SALE = "INSERT INTO sale VALUES (9, 1, 1000)"
NEW_REFUND = "INSERT INTO refund VALUES (9, 3)"
NEW_BOSS = "UPDATE employee SET manager_id = 1 WHERE id = 4"


@dataclass(frozen=True)
class Case:
    ask: Callable[[], Any]
    changes: dict[str, str]  # relation read → a change to it that shows


CASES = {
    "view": Case(view, {"sale": "UPDATE sale SET amount = 99 WHERE id = 2",
                        "refund": NEW_REFUND}),
    "SCD": Case(current_version, {
        "sale": NEW_SALE,
        "customer": "UPDATE customer SET region = 'W' WHERE is_current"}),
    "EXISTS": Case(exists, {"sale": "UPDATE sale SET amount = 99 WHERE id = 2",
                            "refund": NEW_REFUND}),
    "FORALL": Case(for_all, {"sale": "UPDATE sale SET amount = 99 WHERE id = 2",
                             "refund": "UPDATE refund SET id = -7"}),
    "Repeat join": Case(repeat_join, {"employee": NEW_BOSS}),
    "Repeat in EXISTS": Case(below_the_top, {
        "employee": "UPDATE employee SET title = 'Chair' WHERE id = 1"}),
    "Repeat without a bound": Case(any_depth, {"employee": NEW_BOSS}),
    "UNTIL over a Repeat": Case(until_the_top, {
        "employee": "UPDATE employee SET title = 'Chair' WHERE id = 1"}),
    "K_SHORTEST over a Repeat": Case(near_the_top, {"employee": NEW_BOSS}),
    "several sources": Case(union, {"sale": NEW_SALE, "refund": NEW_REFUND}),
}  # fmt: skip


class World:
    def __init__(self) -> None:
        self.con = duckdb.connect()
        self.con.execute(SETUP)
        for name in RELATIONS:
            self.con.execute("INSERT INTO dgm_commits VALUES (?, NULL, 1)", [name])
        self.calls = 0
        marks = CommitCounters(self.con, table="dgm_commits")
        self.dag, _ = make_dag(watermarks=marks, catalog=CATALOG)
        executor = PlanExecutor(
            auth=auth(read=("shop",)),
            datasets=StaticDatasets(dict.fromkeys(RELATIONS, "shop")),
            catalog=CATALOG,
            backend=self,
            job_sinks={},
            stream_batch_size=100,
        )
        self.cache = ResultCache(
            dag=self.dag,
            executor=executor,
            store=InMemoryResultStore(capacity=16),
            clock=lambda: datetime(2026, 12, 23, tzinfo=timezone.utc),
        )
        self._inner = DuckDBBackend(self.con)

    # -- the backend, counted --------------------------------------------------

    @property
    def target(self) -> Any:
        return self._inner.target

    def execute(self, sql: str, datasets: frozenset[str]) -> Any:
        self.calls += 1
        return self._inner.execute(sql, datasets)

    def interrupt(self) -> None:
        self._inner.interrupt()

    # -- steps -----------------------------------------------------------------

    def ref(self, q: Any) -> PlanRef:
        planned = q if isinstance(q, ExportPlan) else plan_of(q)
        assert planned.ir is not None
        spec = json.loads(json.dumps(encode_spec(planned.ir)))  # as a store keeps it
        assert decode_spec(spec).ir == planned.ir
        return PlanRef(self.dag.question_key(self.dag.make_from_spec(spec)))

    def ask(self, ref: PlanRef) -> list[tuple]:
        return sorted(self.cache.run(ref, policy=POLICY).rows, key=repr)

    def directly(self, ref: PlanRef) -> list[tuple]:
        rows = self.con.execute(self.dag.plan_for(ref).query_text).fetchall()
        return sorted(rows, key=repr)

    def change(self, relation: str, sql: str, partition: str | None = None) -> None:
        self.con.execute(sql)
        where = "partition IS NOT DISTINCT FROM ?"
        self.con.execute(
            f"UPDATE dgm_commits SET version = version + 1 WHERE relation = ? AND {where}",
            [relation, partition],
        )

    def scanned(self, ref: PlanRef) -> set[str]:
        """The tables DuckDB scans for the plan, views resolved."""
        text = self.dag.plan_for(ref).query_text
        plan = self.con.execute(f"EXPLAIN (FORMAT JSON) {text}").fetchone()
        assert plan is not None
        stack, found = list(json.loads(plan[1])), set()
        while stack:
            op = stack.pop()
            stack += op.get("children", ())
            table = op.get("extra_info", {}).get("Table")
            if table:
                found.add(str(table).split(".")[-1])
        return found


@pytest.fixture
def world() -> Iterator[World]:
    w = World()
    yield w
    w.con.close()


EACH = pytest.mark.parametrize("case", CASES.values(), ids=CASES)


@EACH
def test_served_again_without_running(world: World, case: Case) -> None:
    ref = world.ref(case.ask())
    first = world.ask(ref)
    assert first == world.directly(ref) != []
    assert world.ask(ref) == first and world.calls == 1


@EACH
def test_a_change_to_any_relation_read_is_seen(world: World, case: Case) -> None:
    ref = world.ref(case.ask())
    for relation, sql in case.changes.items():
        before = world.ask(ref)
        runs = world.calls
        world.change(relation, sql)
        after = world.ask(ref)
        assert world.calls == runs + 1, relation
        assert after == world.directly(ref) != before, relation


@EACH
def test_a_change_elsewhere_is_not(world: World, case: Case) -> None:
    ref = world.ref(case.ask())
    world.ask(ref)
    for relation in set(RELATIONS) - set(case.changes):
        world.change(relation, "SELECT 1")
    world.ask(ref)
    assert world.calls == 1


@EACH
def test_deps_are_the_relations_the_database_scans(world: World, case: Case) -> None:
    ref = world.ref(case.ask())
    read = {d.relation for d in world.dag.plan_for(ref).deps(CATALOG)}
    assert read == set(case.changes) == world.scanned(ref)


def test_only_the_partition_that_is_read_counts(world: World) -> None:
    for month in ("jan", "feb"):
        world.con.execute("INSERT INTO dgm_commits VALUES ('sale_part', ?, 1)", [month])
    january = ScalarPred(PropRef("p", "month"), "=", "jan")
    ref = world.ref(DGMQuery().anchor("sale_part", "p").where(january))
    assert world.ask(ref) == [(1, "jan", 1)]
    world.change("sale_part", "INSERT INTO sale_part VALUES (3, 'feb', 3)", "feb")
    world.ask(ref)
    assert world.calls == 1
    world.change("sale_part", "INSERT INTO sale_part VALUES (4, 'jan', 4)", "jan")
    assert world.ask(ref) == [(1, "jan", 1), (4, "jan", 4)] and world.calls == 2


def test_a_relation_without_a_watermark_is_not_served(world: World) -> None:
    world.con.execute("DELETE FROM dgm_commits WHERE relation = 'refund'")
    ref = world.ref(view())
    world.ask(ref)
    assert world.cache.lookup(ref, policy=POLICY).miss is MissReason.UNVERSIONED


# ---------------------------------------------------------------------------
# What the data alone does not decide
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "text",
    [
        "CURRENT_DATE > DATE '2020-01-01'",
        "now() IS NOT NULL",
        "s.amount < epoch(CURRENT_TIMESTAMP)",
        "age(DATE '2020-01-01') IS NOT NULL",  # DuckDB calls it consistent
        "random() < 2",
        "uuid() IS NOT NULL",
        "current_user IS NOT NULL",
        "s.amount < 10 OR (s.amount > 1 AND today() IS NOT NULL)",
    ],
)
def test_what_the_clock_or_chance_decides_is_never_served(
    world: World, text: str
) -> None:
    ref = world.ref(DGMQuery().anchor("sale", "s").where(text))
    for calls in (1, 2):
        result = world.cache.run(ref, policy=CachePolicy(timedelta(days=1)))
        assert not result.from_cache and not result.stored
        assert result.miss is MissReason.NOT_REPEATABLE
        assert result.not_stored is NotStoredReason.NOT_REPEATABLE
        assert world.calls == calls


def test_a_function_of_the_user_is_not_known_to_be_repeatable(world: World) -> None:
    world.con.execute("CREATE MACRO noisy(x) AS x + random()")
    ref = world.ref(DGMQuery().anchor("sale", "s").where("noisy(s.amount) > 0"))
    assert world.cache.run(ref, policy=POLICY).miss is MissReason.NOT_REPEATABLE


@pytest.mark.parametrize(
    "text",
    [
        "date_trunc('month', DATE '2024-02-03') = DATE '2024-02-01'",
        "lower('A') || 'b' LIKE 'a%' AND s.amount BETWEEN 1 AND 100",
        "coalesce(s.amount, 0) IN (5, 10, 20)",
        "'CURRENT_DATE' <> 'now()'",
    ],
)
def test_what_the_data_decides_is_served(world: World, text: str) -> None:
    ref = world.ref(DGMQuery().anchor("sale", "s").where(text))
    assert len(world.ask(ref)) == len(world.ask(ref)) == 3 and world.calls == 1


@pytest.mark.parametrize("function", ["SUM", "AVG", "COUNT", "MIN", "MAX"])
def test_the_aggregates_the_planner_rewrites_are_repeatable(function: str) -> None:
    """Over a join they are counted per entity, by SQL the user did not write."""
    refund = VerbHop("s", "refunded", "r", table="refund", on="r.sale_id = s.id")
    q = DGMQuery().anchor("sale", "s").path_join(refund).group_by("s.id")
    ir = plan_of(q.agg(n=f"{function}(r.sale_id)")).ir
    assert ir is not None and unrepeatable(ir) == ()


def test_every_listed_function_is_consistent_for_duckdb() -> None:
    """Except date functions, whose TIMESTAMPTZ form reads the time zone."""
    rows = duckdb.sql(
        "SELECT DISTINCT function_name FROM duckdb_functions() "
        "WHERE stability = 'VOLATILE'"
    ).fetchall()
    assert REPEATABLE.isdisjoint(name for (name,) in rows)
    assert REPEATABLE.isdisjoint({"now", "today", "age", "random", "current_setting"})
