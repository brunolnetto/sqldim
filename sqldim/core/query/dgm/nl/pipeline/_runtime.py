"""``DGMRuntime``: the live objects of one conversation (§11.10).

Supplied through ``context=`` on every invocation and resume; never
checkpointed.  A missing component is an error at construction that names it.
"""

from __future__ import annotations

from dataclasses import dataclass, fields

from sqldim.core.query.dgm.planner._gate import ExecutionBudget, ExecutionGate
from sqldim.core.query.dgm.runtime import (
    GroundedEntityRegistry,
    InvalidRuntimeArgument,
    NotConfigured,
    PlanExecutor,
    QueryDAG,
    RuntimeRecommender,
    SchemaVocabulary,
)

__all__ = ["DGMRuntime"]


@dataclass(frozen=True)
class DGMRuntime:
    schema: SchemaVocabulary
    entity_registry: GroundedEntityRegistry
    query_dag: QueryDAG
    recommender: RuntimeRecommender
    gate: ExecutionGate
    executor: PlanExecutor
    budget: ExecutionBudget

    def __post_init__(self) -> None:
        missing = [f.name for f in fields(self) if getattr(self, f.name) is None]
        if missing:
            raise NotConfigured(f"DGMRuntime needs {', '.join(missing)}")
        if self.entity_registry.vocab is not self.schema:
            raise InvalidRuntimeArgument(
                "the entity registry is grounded in another schema"
            )
