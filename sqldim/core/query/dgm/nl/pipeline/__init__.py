"""The natural-language pipeline of §11.10: five agents, ten deterministic nodes.

This is the contract graph.  The heuristic graph of ``nl/_graph.py`` is the
explicit demo mode (D47) and shares no node with it.
"""

from sqldim.core.query.dgm.nl.pipeline._errors import (  # noqa: F401
    AgentTimeout,
    AgentUnavailable,
    ExecutionFailed,
    TurnError,
)
from sqldim.core.query.dgm.nl.pipeline._graph import build_nl_pipeline  # noqa: F401
from sqldim.core.query.dgm.nl.pipeline._runtime import DGMRuntime  # noqa: F401
from sqldim.core.query.dgm.nl.pipeline._schemas import (  # noqa: F401
    BudgetDecisionModel,
    JobTicketModel,
    NLInterfaceState,
    OptionSet,
    PlanRefModel,
    QueryCandidate,
    ResultPayload,
    Selection,
    TurnOutcome,
)
from sqldim.core.query.dgm.nl.pipeline._topology import (  # noqa: F401
    BRANCHES,
    COMPONENTS,
    EDGES,
    Stage,
)
from sqldim.core.query.dgm.nl.pipeline._trace import (  # noqa: F401
    Ending,
    ExecutedQuery,
    TraceStep,
    TurnTrace,
    turn_trace,
)
from sqldim.core.query.dgm.nl.pipeline._turns import (  # noqa: F401
    resume_turn,
    thread_config,
    turn_result,
    turn_state,
)
