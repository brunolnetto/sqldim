"""Local host of the §11.10 NL pipeline: the :class:`DGMRuntime` of a dataset.

:func:`open_session` builds, for one open source and one principal, every
component a turn needs: the declared model as schema, the question lattice as
question space, DuckDB's own estimates as costs, and an executor bound to the
principal's grants.  Nothing is inferred: a source that declares no model has
no session (:class:`ModelNotDeclared`).

What this host does not offer is refused by the pipeline, not replaced:

* no job sink, so its budget has no ``ASYNC`` zone — a question is answered
  now or not at all;
* no watermarks: the data is loaded into memory for the session, and results
  are not cached;
* checkpoints live in this process, for one conversation.
"""

from __future__ import annotations

import json
import re
import uuid
from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import dataclass, replace
from typing import Any

from langgraph.checkpoint.memory import InMemorySaver
from langgraph.types import Command

from sqldim.core.query.dgm.lattice import schema_version
from sqldim.core.query.dgm.model import DGMModel, RelationTable
from sqldim.core.query.dgm.nl.pipeline import (
    DGMRuntime,
    NLInterfaceState,
    TurnTrace,
    build_nl_pipeline,
    thread_config,
    turn_result,
    turn_trace,
)
from sqldim.core.query.dgm.nl.pipeline._schemas import OptionSet, QueryCandidate
from sqldim.core.query.dgm.nl.pipeline._turns import turn_state
from sqldim.core.query.dgm.nl.pipeline._words import supported
from sqldim.core.query.dgm.nl.supervisor._auth import AuthContext
from sqldim.core.query.dgm.planner import ExportPlan, StaticCatalog
from sqldim.core.query.dgm.planner._gate import ExecutionBudget, ExecutionGate
from sqldim.core.query.dgm.planner._ir_identity import Dependency
from sqldim.core.query.dgm.planner._targets import CostEstimate
from sqldim.core.query.dgm.runtime import (
    UnknownIdentifier,
    DuckDBBackend,
    GroundedEntityRegistry,
    InMemoryQuestionStore,
    LatticeQuestionSpace,
    PlanEstimate,
    PlanExecutor,
    QueryDAG,
    RuntimeRecommender,
    SchemaVocabulary,
    StaticDatasets,
)

__all__ = [
    "DuckDBCostModel",
    "MeteredBackend",
    "NLSession",
    "OpenDataset",
    "alias_of",
    "local_runtime",
    "open_dataset",
    "open_session",
]

MAX_ANCHORS = 4
MAX_HOPS = 2
STREAM_BATCH = 1_000


# ---------------------------------------------------------------------------
# Costs
# ---------------------------------------------------------------------------


class DuckDBCostModel:
    """Row estimates of DuckDB's optimizer for the plan it would run.

    ``cpu_ops`` is the sum of the estimated rows of every operator and
    ``io_ops`` that of the table scans.  A plan with a scan of unknown size
    has no cost (``None``), so the gate does not admit it.
    """

    def __init__(self, connection: Any) -> None:
        self._con = connection

    def estimate(self, plan: ExportPlan) -> PlanEstimate:
        row = (
            self._con.cursor()
            .execute(f"EXPLAIN (FORMAT JSON) {plan.query_text}")
            .fetchone()
        )
        total = scanned = 0
        stack = list(json.loads(row[1]))
        rows = _cardinality(stack[0])
        while stack:
            op = stack.pop()
            stack += op.get("children", ())
            n = _cardinality(op)
            if n is None and _is_scan(op):
                return PlanEstimate(None)
            total += n or 0
            scanned += (n or 0) if _is_scan(op) else 0
        return PlanEstimate(CostEstimate(cpu_ops=total, io_ops=scanned), rows)


class MeteredBackend(DuckDBBackend):
    """Also reports what its statements cost, in :class:`DuckDBCostModel`'s unit.

    ``cpu_ops`` is the rows every operator produced and ``io_ops`` the rows
    the scans read, as DuckDB counted them.  Of a statement that was stopped,
    DuckDB has counted only the operators that had finished.
    """

    def __init__(self, connection: Any) -> None:
        super().__init__(connection)
        self._cursors: list[Any] = []

    def _cursor(self) -> Any:
        cur = super()._cursor()
        cur.execute("PRAGMA enable_profiling='no_output'")
        self._cursors.append(cur)
        return cur

    def observed_cost(self) -> CostEstimate:
        """The cost of every statement so far; read it once they have ended."""
        total = scanned = 0
        for cur in self._cursors:
            stack = list(
                json.loads(cur.get_profiling_information()).get("operator", ())
            )
            while stack:
                op = stack.pop()
                stack += op.get("children", ())
                total += op["intermediate_rows"]
                scanned += op.get("rows_scanned", 0)
        return CostEstimate(cpu_ops=total, io_ops=scanned, note="measured by DuckDB")


def _is_scan(op: dict[str, Any]) -> bool:
    return str(op["name"]).strip().endswith("_SCAN")


def _cardinality(op: dict[str, Any]) -> int | None:
    text = str(op.get("extra_info", {}).get("Estimated Cardinality", ""))
    return int(text) if text.isdigit() else None


class _Unversioned:
    """The session's tables have no watermark (§8.14): nothing may be cached."""

    def watermark(self, dep: Dependency) -> None:
        return None


# ---------------------------------------------------------------------------
# Runtime
# ---------------------------------------------------------------------------


def alias_of(node_type: str) -> str:
    """The alias a node type is spoken of by: ``DailySales`` → ``daily_sales``."""
    return re.sub(r"(?<=[a-z0-9])(?=[A-Z])", "_", node_type).lower()


def _relations(model: DGMModel) -> frozenset[str]:
    """Every relation the declared mapping reads."""
    tables = {n.mapping.relation for n in model.node_types if n.mapping is not None}
    links = {
        e.mapping.relation
        for e in model.edge_types
        if isinstance(e.mapping, RelationTable)
    }
    return frozenset(tables | links)


def _interactive(budget: ExecutionBudget) -> ExecutionBudget:
    """*budget* without a ``DEFERRED`` zone: this host has nowhere to queue."""
    return replace(budget, async_threshold=budget.max_estimated_cost)


def local_runtime(
    model: DGMModel,
    connection: Any,
    *,
    dataset: str,
    auth: AuthContext,
    budget: ExecutionBudget,
    backend: DuckDBBackend | None = None,
) -> DGMRuntime:
    """The runtime of *dataset*, whose declared *model* maps to *connection*.

    *backend* runs the queries; by default a plain one on *connection*.
    """
    vocab = SchemaVocabulary(model)
    # `t_` keeps an alias such as `order` from being a reserved word.
    registry = GroundedEntityRegistry(
        vocab, {f"t_{alias_of(n)}": n for n in model.node_names}
    )
    relations = _relations(model)
    catalog = StaticCatalog(base=relations)
    costs = DuckDBCostModel(connection)
    dag = QueryDAG(
        schema_version=schema_version(model),
        store=InMemoryQuestionStore(),
        catalog=catalog,
        watermarks=_Unversioned(),
        cost_model=costs,
    )
    space = LatticeQuestionSpace(registry, max_anchors=MAX_ANCHORS, max_hops=MAX_HOPS)
    recommender = RuntimeRecommender(dag=dag, space=space, cost_model=costs)
    gate = ExecutionGate(refinements=recommender)
    recommender.attach_gate(gate)
    return DGMRuntime(
        schema=vocab,
        entity_registry=registry,
        query_dag=dag,
        recommender=recommender,
        gate=gate,
        executor=PlanExecutor(
            auth=auth,
            datasets=StaticDatasets(dict.fromkeys(relations, dataset)),
            catalog=catalog,
            backend=backend or DuckDBBackend(connection),
            job_sinks={},
            stream_batch_size=STREAM_BATCH,
        ),
        budget=_interactive(budget),
    )


@dataclass(frozen=True)
class OpenDataset:
    """A loaded dataset and the runtime that queries it."""

    runtime: DGMRuntime
    backend: MeteredBackend

    def observed_cost(self) -> CostEstimate:
        """What the queries on this dataset have cost so far."""
        return self.backend.observed_cost()


@contextmanager
def open_dataset(
    source: Any, *, dataset: str, auth: AuthContext, budget: ExecutionBudget
) -> Generator[OpenDataset]:
    """Load *source*, which declares a DGM model, and close it at the end."""
    declared = source.dgm_model()
    source.setup()
    try:
        connection = source.get_connection()
        backend = MeteredBackend(connection)
        runtime = local_runtime(
            declared,
            connection,
            dataset=dataset,
            auth=auth,
            budget=budget,
            backend=backend,
        )
        yield OpenDataset(runtime, backend)
    finally:
        source.teardown()


# ---------------------------------------------------------------------------
# Session
# ---------------------------------------------------------------------------


#: What the agents made of a question: the state from which its readings follow.
_READ = (
    "utterance",
    "use_defaults",
    "entity_result",
    "temporal_result",
    "compositional",
)


@dataclass(frozen=True)
class NLSession:
    """One conversation: :meth:`ask`, then :meth:`answer` while options are shown."""

    app: Any
    runtime: DGMRuntime
    thread_id: str
    backend: MeteredBackend

    def observed_cost(self) -> CostEstimate:
        """What the queries of this conversation have cost so far."""
        return self.backend.observed_cost()

    async def ask(
        self, utterance: str, *, use_defaults: bool = False
    ) -> dict[str, Any] | NLInterfaceState:
        """Start a turn.  *use_defaults* is for a caller with no user to ask: an
        additive measure with no stated function is summed (D58)."""
        return await self._step({"utterance": utterance, "use_defaults": use_defaults})

    async def answer(self, **selection: Any) -> dict[str, Any] | NLInterfaceState:
        return await self._step(Command(resume=selection))

    async def _state(self) -> NLInterfaceState:
        config = thread_config(self.runtime, self.thread_id)
        return turn_state(await self.app.aget_state(config))

    async def supported(self) -> tuple[list[QueryCandidate], list[QueryCandidate]]:
        """The readings that the words of the question support, and the others
        (D65).  The first of them is among the options shown."""
        s = await self._state()
        assert s.entity_result is not None
        readings = await self.readings()
        registry = self.runtime.entity_registry
        return supported(
            s.utterance,
            s.entity_result,
            readings,
            s.temporal_result,
            registry.verb_terms,
            registry.alias_types,
        )

    async def readings(self) -> list[QueryCandidate]:
        """Every reading of the question whose options are shown, those first.

        A page shows only some of them, and the recommender lists the rest; the
        language model is not asked again.
        """
        s = await self._state()
        assert s.options is not None
        shown, total = s.options.items, s.options.total or 0
        if total <= len(shown):
            return list(shown)
        ids = {q.candidate_id for q in shown}
        rest = [q for q in self._every(s, total) if q.candidate_id not in ids]
        return [*shown, *rest]

    async def interpretation(self) -> dict[str, Any]:
        """How the question was read, as plain data that :meth:`resume` takes."""
        s = await self._state()
        return s.model_dump(mode="json", include=set(_READ))

    async def resume(
        self, read: dict[str, Any], candidate_id: str
    ) -> dict[str, Any] | NLInterfaceState:
        """Continue a question that another session read, with one of its readings.

        The readings are built again and no language model reads the question
        again.  The id is made from the query, so it is found only if the model
        and the interpretation still give that query.
        """
        s = NLInterfaceState.model_validate({k: read[k] for k in _READ})
        picked = next(
            (r for r in self._every(s, 1) if r.candidate_id == candidate_id), None
        )
        if picked is None:
            raise UnknownIdentifier("the question no longer has that reading")
        options = OptionSet(
            version=1,
            kind="candidates",
            items=[picked],
            schema_version=self.runtime.query_dag.schema_version,
            total=1,
        )
        config = thread_config(self.runtime, self.thread_id)
        seed = {**read, "options": options.model_dump(mode="json")}
        await self.app.aupdate_state(config, seed, as_node="candidate_ranking")
        await self._step(None)
        return await self.answer(
            action="select", option_set_version=1, candidate_id=candidate_id
        )

    def _every(self, s: NLInterfaceState, k: int) -> list[QueryCandidate]:
        """Every reading of *s*, of which there are at least *k*."""
        found = self.runtime.recommender.top_k_candidates(
            entity_result=s.entity_result,
            temporal_result=s.temporal_result,
            compositional=s.compositional,
            k=k,
            use_defaults=s.use_defaults,
        )
        total = getattr(found, "total", len(found))
        return (
            self._every(s, total) if total > k else list(map(QueryCandidate.of, found))
        )

    async def trace(self) -> TurnTrace:
        """What each stage of the current turn did, and the query that ran."""
        return await turn_trace(self.app, self.runtime, self.thread_id)

    async def _step(self, value: Any) -> dict[str, Any] | NLInterfaceState:
        """The options now shown, or the state the turn ended in."""
        config = thread_config(self.runtime, self.thread_id)
        return turn_result(await self.app.ainvoke(value, config, context=self.runtime))


@contextmanager
def open_session(
    source: Any,
    *,
    dataset: str,
    auth: AuthContext,
    model: Any,
    budget: ExecutionBudget,
) -> Generator[NLSession]:
    """Load *source*, which declares a DGM model, for one conversation.

    *model* is the language model of the five agents; without one this raises
    ``NotConfigured`` before any data is loaded.
    """
    app = build_nl_pipeline(model=model, checkpointer=InMemorySaver())
    with open_dataset(source, dataset=dataset, auth=auth, budget=budget) as opened:
        thread = f"nl-{uuid.uuid4().hex}"
        yield NLSession(app, opened.runtime, thread, opened.backend)
