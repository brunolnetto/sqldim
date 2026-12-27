"""Fixtures of the §11.10 pipeline tests (#221, #222).

Only the language model is a double (:class:`Script`, a deterministic
``FunctionModel``).  The query DAG, recommender, gate, executor and DuckDB are
the real ones.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any

from langgraph.checkpoint.memory import InMemorySaver
from langgraph.types import Command
from pydantic_ai.messages import ModelMessage, ModelResponse, ToolCallPart
from pydantic_ai.models.function import AgentInfo, FunctionModel

from sqldim.core.query.dgm.model import (
    DGMModel,
    EdgeKind,
    EdgeType,
    NodeKind,
    NodeType,
    PropType,
)
from sqldim.core.query.dgm.nl.pipeline import (
    DGMRuntime,
    NLInterfaceState,
    build_nl_pipeline,
    thread_config,
    turn_state,
)
from sqldim.core.query.dgm.planner import ExportPlan, StaticCatalog
from sqldim.core.query.dgm.planner._gate import AsyncTarget, ExecutionGate
from sqldim.core.query.dgm.planner._targets import SinkTarget
from sqldim.core.query.dgm.runtime import (
    DeclaredQuestion,
    DeclaredQuestionSpace,
    DuckDBBackend,
    GroundedEntityRegistry,
    PlanEstimate,
    PlanExecutor,
    QuestionSpace,
    RefinementAtom,
    RuntimeRecommender,
    SchemaVocabulary,
    StaticDatasets,
)
from tests.query._runtime_fixtures import (
    DATASETS,
    RecordingSink,
    auth,
    budget,
    cost,
    database,
    make_dag,
    q_customers,
    q_eu,
    q_sales,
    spec_of,
)

SINK = SinkTarget.DUCKDB

#: The output field that tells the five agents apart.
_AGENT_OF = {
    "resolved": "entity",
    "window_type": "temporal",
    "operation": "compositional",
    "order": "ranking",
    "explanation": "explanation",
}

Reply = dict[str, Any] | Exception | Callable[[str], Any]


def _customer(prompt: str) -> dict[str, Any]:
    return {
        "resolved": [{"alias": "c", "prop": "region"}],
        "values": [],
        "unresolved": [],
        "node_aliases": {"customers": "c"},
    }


@dataclass
class Script:
    """A deterministic model: one reply per agent, every call recorded.

    It never looks a property up.  The call that a term left unresolved costs it
    for that is not recorded: what these tests count is the pipeline's.
    """

    entity: Reply = _customer
    temporal: Reply = field(default_factory=lambda: {"confidence": 0.0})
    compositional: Reply = field(default_factory=lambda: {"confidence": 0.0})
    ranking: Reply = field(default_factory=lambda: {"order": [], "confidence": []})
    explanation: Reply = field(
        default_factory=lambda: {"explanation": "Done.", "follow_up_suggestions": []}
    )
    calls: list[tuple[str, str]] = field(default_factory=list)

    async def _reply(
        self, messages: list[ModelMessage], info: AgentInfo
    ) -> ModelResponse:
        tool = info.output_tools[0]
        props = tool.parameters_json_schema["properties"]
        agent = next(a for f, a in _AGENT_OF.items() if f in props)
        prompt = str(messages[0].parts[0].content)  # type: ignore[union-attr]
        if "no property was looked up" not in str(messages[-1].parts[-1]):
            self.calls.append((agent, prompt))
        reply = getattr(self, agent)
        if callable(reply):
            reply = reply(prompt)
        if hasattr(reply, "__await__"):
            reply = await reply
        if isinstance(reply, Exception):
            raise reply
        return ModelResponse(parts=[ToolCallPart(tool.name, reply)])

    @property
    def model(self) -> FunctionModel:
        return FunctionModel(self._reply)

    def prompts(self, agent: str) -> list[str]:
        return [p for a, p in self.calls if a == agent]


@dataclass
class Costs:
    """Cost total by the filter/shape of the question; rows are known."""

    everyone: float = 15_000  # OVER: needs clarification
    eu: float = 50  # SYNC
    sales: float = 50
    rows: int | None = 10

    def estimate(self, plan: ExportPlan) -> PlanEstimate:
        root = plan.ir.root if plan.ir is not None else None
        if getattr(root, "joins", ()):
            total = self.sales
        elif getattr(root, "where", None) is not None:
            total = self.eu
        else:
            total = self.everyone
        return PlanEstimate(cost(total), self.rows)


class SpyBackend(DuckDBBackend):
    def __init__(self, con: Any) -> None:
        super().__init__(con)
        self.statements: list[str] = []
        self.interrupts = 0

    def execute(self, sql: str, datasets: frozenset[str]) -> Any:
        self.statements.append(sql)
        return super().execute(sql, datasets)

    def interrupt(self) -> None:
        self.interrupts += 1
        super().interrupt()


def schema() -> DGMModel:
    integer, string, real = PropType("Integer"), PropType("String"), PropType("Real")
    return DGMModel(
        node_types=(
            NodeType("Customer", NodeKind.DIM, {"id": integer, "region": string}),
            NodeType("Sale", NodeKind.FACT, {"id": integer, "revenue": real}),
        ),
        edge_types=(EdgeType("Customer", "Sale", "placed", EdgeKind.VERB),),
    )


QUESTIONS = (
    DeclaredQuestion(spec_of(q_eu()), "EU customers"),
    DeclaredQuestion(spec_of(q_customers()), "All customers"),
    DeclaredQuestion(spec_of(q_sales()), "Revenue by region"),
)
ATOMS = (RefinementAtom("c", {"cmp": ["c.region", "=", "US"]}, "Only US customers"),)


@dataclass
class World:
    """One host: the runtime and what the tests observe of it."""

    runtime: DGMRuntime
    backend: SpyBackend
    sink: Any


def world(
    *,
    costs: Costs | None = None,
    questions: tuple[DeclaredQuestion, ...] = QUESTIONS,
    read: tuple[str, ...] = ("crm", "sales"),
    sink: Any = None,  # a JobSink
    async_target: bool = True,
    gate_rewrites: Any = None,
    dag_rewrites: Any = None,
    sampling: Any = None,
    store: Any = None,
    con: Any = None,
    registry: GroundedEntityRegistry | None = None,
    space: QuestionSpace | None = None,
    relations: Mapping[str, str] = DATASETS,  # relation → dataset
    tenant: str = "acme",
    dag: Mapping[str, Any] | None = None,  # further QueryDAG arguments
    **limits: Any,
) -> World:
    costs = costs or Costs()
    sink = sink or RecordingSink()
    catalog = StaticCatalog(base=frozenset(relations))
    parts = {"cost_model": costs, "rewrites": dag_rewrites, "catalog": catalog}
    query_dag, _ = make_dag(store, **{**parts, **(dag or {})})
    space = space or DeclaredQuestionSpace(questions, ATOMS)
    recommender = RuntimeRecommender(dag=query_dag, space=space, cost_model=costs)
    target = AsyncTarget(SINK, "https://host/callback") if async_target else None
    gate = ExecutionGate(
        refinements=recommender,
        async_target=target,
        rewrites=gate_rewrites,
        sampling=sampling,
    )
    recommender.attach_gate(gate)
    backend = SpyBackend(con or database())
    registry = registry or GroundedEntityRegistry(
        SchemaVocabulary(schema()), {"c": "Customer", "s": "Sale"}
    )
    runtime = DGMRuntime(
        schema=registry.vocab,
        entity_registry=registry,
        query_dag=query_dag,
        recommender=recommender,
        gate=gate,
        executor=PlanExecutor(
            auth=auth(read=read, write=("results",), tenant=tenant),
            datasets=StaticDatasets(dict(relations)),
            catalog=catalog,
            backend=backend,
            job_sinks={SINK.value: sink},
            stream_batch_size=2,
        ),
        budget=budget(**limits),
    )
    return World(runtime, backend, sink)


@dataclass
class Conversation:
    """One thread of the pipeline."""

    world: World
    script: Script = field(default_factory=Script)
    saver: Any = field(default_factory=InMemorySaver)
    timeout_s: float = 5
    visited: list[str] = field(default_factory=list)
    streamed: list[Any] = field(default_factory=list)

    def __post_init__(self) -> None:
        self.config: Any = thread_config(self.world.runtime, "t")
        self.app = build_nl_pipeline(
            model=self.script.model,
            checkpointer=self.saver,
            agent_timeout_s=self.timeout_s,
        )

    async def send(self, value: Any) -> Any:
        """Run until the next interrupt (its payload) or the end (the state)."""
        shown = None
        async for mode, event in self.app.astream(
            value,
            self.config,
            context=self.world.runtime,
            stream_mode=["updates", "custom"],
        ):
            if mode == "custom":
                self.streamed.append(event)
                continue
            for name, update in event.items():
                if name == "__interrupt__":
                    shown = update[0].value
                else:
                    self.visited.append(name)
        return shown if shown is not None else await self.state()

    async def ask(self, utterance: str = "EU customers") -> Any:
        return await self.send({"utterance": utterance})

    async def answer(self, **payload: Any) -> Any:
        return await self.send(Command(resume=payload))

    async def pick(self, shown: Any, description: str) -> Any:
        option = next(o for o in shown["options"] if o["description"] == description)
        return await self.answer(
            action="select",
            option_set_version=shown["option_set_version"],
            candidate_id=option["candidate_id"],
        )

    async def state(self) -> NLInterfaceState:
        snapshot = await self.app.aget_state(self.config)
        return turn_state(snapshot)
