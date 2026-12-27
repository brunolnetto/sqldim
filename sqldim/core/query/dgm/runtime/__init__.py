"""DGM runtime APIs of §11.10 — query DAG, recommender, executor, registry.

These are the live objects of ``DGMRuntime`` that the NL graph (§11.10)
calls.  Each works under its contract or raises a typed
:class:`RuntimeAPIError` naming what is missing; none returns an empty or
synthetic answer in place of a failure.
"""

from sqldim.core.query.dgm.runtime._errors import (  # noqa: F401
    RuntimeAPIError,
    Unauthorized,
    UnknownIdentifier,
    InvalidRuntimeArgument,
    UnsupportedOperation,
    NotImplementedCapability,
    NotConfigured,
    NotExecutable,
    SubmissionFailed,
    NoCandidates,
    Refusal,
)
from sqldim.core.query.dgm.runtime._spec import (  # noqa: F401
    SPEC_FORMAT,
    SPEC_FORMAT_2,
    SPEC_FORMAT_3,
    SPEC_FORMAT_4,
    InvalidSpec,
    QuestionSpec,
    encode_spec,
    decode_spec,
    spec_hash,
    band_coverage,
)
from sqldim.core.query.dgm.runtime._dag import (  # noqa: F401
    DagNodeId,
    QuestionKey,
    PlanRef,
    PlanRefLike,
    ResultKey,
    PlanEstimate,
    CostModel,
    QuestionStore,
    InMemoryQuestionStore,
    WatermarkReader,
    DecompositionStep,
    Decomposition,
    QueryDAG,
)
from sqldim.core.query.dgm.runtime._question_store import (  # noqa: F401
    SqliteQuestionStore,
)
from sqldim.core.query.dgm.runtime._jobs import (  # noqa: F401
    JobControl,
    JobRecord,
    JobRequest,
    JobSink,
    JobStatus,
    JobTicket,
    NoJobResult,
)
from sqldim.core.query.dgm.runtime._duckdb_jobs import DuckDBJobSink  # noqa: F401
from sqldim.core.query.dgm.runtime._executor import (  # noqa: F401
    DatasetResolver,
    StaticDatasets,
    QueryBackend,
    DuckDBBackend,
    ExecutionResult,
    PlanExecutor,
)
from sqldim.core.query.dgm.runtime._artifact_plan import (  # noqa: F401
    ArtifactState,
    TransitionKind,
    TransitionCondition,
    WriteOperation,
    TransitionPlan,
    WritePlan,
    ArtifactSnapshot,
    ArtifactPlan,
    ExpiryPlan,
    plan_artifact_run,
    transition_key,
    ArtifactPlanError,
    InvalidArtifactPlan,
    NotEligible,
    UnsupportedArtifactPlan,
    ArtifactConflict,
    MaterialisationFailed,
    TransitionNotRecorded,
    RunCancelled,
    ExpiryNotDue,
)
from sqldim.core.query.dgm.runtime._artifact import (  # noqa: F401
    SinkWrite,
    WriteIdSink,
    ArtifactOutcome,
    ExpiryOutcome,
    ArtifactRuntime,
)
from sqldim.core.query.dgm.runtime._recommender import (  # noqa: F401
    Grounding,
    Listing,
    Neighbour,
    Neighbourhood,
    ProposedQuestion,
    QuestionSpace,
    QuestionCandidate,
    RefinementAtom,
    DeclaredQuestion,
    DeclaredQuestionSpace,
    RuntimeRecommender,
)
from sqldim.core.query.dgm.runtime._registry import (  # noqa: F401
    SchemaVocabulary,
    VerbLabels,
    GroundedEntityRegistry,
)
from sqldim.core.query.dgm.runtime._comparisons import (  # noqa: F401
    comparison_problem,
)
from sqldim.core.query.dgm.runtime._functions import (  # noqa: F401
    AGG_TERMS,
    GroundedFunction,
    function_problems,
    groups_by,
    may_rank,
)
from sqldim.core.query.dgm.runtime._relations import (  # noqa: F401
    GroundedRelation,
    declared_labels,
    relation_problems,
    roots,
)
from sqldim.core.query.dgm.runtime._values import (  # noqa: F401
    GroundedValue,
    InexactValue,
    InvalidValue,
    occurs,
    read_value,
    squash,
)
from sqldim.core.query.dgm.runtime._lattice_space import (  # noqa: F401
    LatticeQuestionSpace,
)
from sqldim.core.query.dgm.runtime._cache import (  # noqa: F401
    CacheStoreError,
    CachePolicy,
    CacheEntry,
    ResultStore,
    InMemoryResultStore,
    SQLiteResultStore,
    MissReason,
    NotStoredReason,
    CacheLookup,
    CachedResult,
    CacheExecutor,
    ResultCache,
)
from sqldim.core.query.dgm.runtime._watermarks import (  # noqa: F401
    WatermarkReadError,
    CommitCounters,
)
