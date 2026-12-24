"""Checkpoint, resume and recovery of the §11.10 pipeline (#223).

A failure is injected at every node of every path, once before the node does
its work and once after it, when the work is done but not yet checkpointed.
The turn then continues on a new app and new runtime objects, as in another
process, and must end exactly as the uninterrupted turn.
"""

from __future__ import annotations

import os
import pickle
import subprocess
import sys
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any

import pytest
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.types import Command

from sqldim.core.query.dgm.nl.pipeline import (
    COMPONENTS,
    AgentUnavailable,
    Ending,
    NLInterfaceState,
    Stage,
    TurnOutcome,
    build_nl_pipeline,
    resume_turn,
    thread_config,
    turn_result,
    turn_state,
    turn_trace,
)
from sqldim.core.query.dgm.nl.pipeline import _graph
from sqldim.core.query.dgm.planner._gate import Substitution
from sqldim.core.query.dgm.runtime import (
    InvalidRuntimeArgument,
    NotConfigured,
    SqliteQuestionStore,
    Unauthorized,
    UnknownIdentifier,
)
from tests.query._nl_pipeline_fixtures import (
    Conversation,
    Costs,
    Script,
    SpyBackend,
    World,
    world,
)
from tests.query._runtime_fixtures import RecordingSink, Watermarks, database, q_eu
from tests.query.test_nl_pipeline import Rewrites

EU, ALL = "EU customers", "All customers"
UNVERSIONED = {"watermarks": Watermarks({})}  # nothing but the submission id helps


class Crash(Exception):
    """Not one of the recorded kinds: the process dies here."""


@dataclass
class Host:
    """What outlives a process: the files, the queue and the database."""

    store: SqliteQuestionStore
    options: dict[str, Any]
    saver: Any = field(default_factory=InMemorySaver)
    sink: RecordingSink = field(default_factory=RecordingSink)
    con: Any = field(default_factory=database)
    script: Script = field(default_factory=Script)
    statements: list[str] = field(default_factory=list)

    def process(self) -> tuple[Any, World]:
        """A new process: nothing is shared but the fields above."""
        options = {k: v for k, v in self.options.items() if k != "entity"}
        w = world(store=self.store, con=self.con, sink=self.sink, **options)
        w.backend.statements = self.statements
        return build_nl_pipeline(model=self.script.model, checkpointer=self.saver), w


Answer = Callable[[dict[str, Any]], dict[str, Any]]


def pick(description: str) -> Answer:
    def answer(shown: dict[str, Any]) -> dict[str, Any]:
        option = next(o for o in shown["options"] if o["description"] == description)
        return {
            "action": "select",
            "option_set_version": shown["option_set_version"],
            "candidate_id": option["candidate_id"],
        }

    return answer


def say(**payload: Any) -> Answer:
    return lambda shown: payload


def _rewriting() -> dict[str, Any]:
    r = Rewrites(q_eu())
    allowed = frozenset({Substitution.DEPTH_LIMIT})
    return {"gate_rewrites": r, "dag_rewrites": r, "substitutions": allowed}


def _unread(prompt: str) -> dict[str, Any]:
    """The entity agent, for which "EU customers" is one unknown term."""
    left = [EU] if EU in prompt else []
    read = {"resolved": [], "values": [], "unresolved": left}
    return {**read, "node_aliases": {} if left else {"x": "c"}}


#: Options of the world (and of the script) and the user's answers; together they visit every node.
PATHS: dict[str, tuple[Callable[[], dict[str, Any]], tuple[Answer, ...]]] = {
    "sync": (dict, (pick(EU),)),
    "async": (lambda: {"costs": Costs(eu=5_000), "dag": UNVERSIONED}, (pick(EU),)),
    "rewrite": (_rewriting, (pick(ALL),)),
    "clarify": (dict, (pick(ALL), pick("Only US customers"))),
    "refine": (dict, (say(action="refine", text="customers of the EU"), pick(EU))),
    "term": (
        lambda: {"entity": _unread},
        (say(action="explain", text="customers"), pick(EU)),
    ),
}
VISITS = {
    "sync": ("dag_construction", "budget_gate", "execution", "explanation_rendering"),
    "async": ("budget_gate", "enqueue_async", "explanation_rendering"),
    "rewrite": ("budget_gate", "apply_rewrite", "execution"),
    "clarify": ("clarification", "confirmation_loop", "execution"),
    "refine": (
        "entity_resolution",
        "temporal_classification",
        "compositional_detection",
        "candidate_generation",
        "candidate_ranking",
        "confirmation_loop",
        "apply_refinement",
    ),
    "term": ("entity_resolution", "term_clarification", "confirmation_loop"),
}
CASES = [(p, n, w) for p, ns in VISITS.items() for n in ns for w in ("before", "after")]


def crash_once(monkeypatch: pytest.MonkeyPatch, name: str, when: str) -> list[str]:
    c, crashes = COMPONENTS[name], []

    async def fn(s: Any, ctx: Any) -> Any:
        update = await c.fn(s, ctx) if when == "after" or crashes else None
        if not crashes:
            crashes.append(name)
            raise Crash(name)
        return update

    monkeypatch.setattr(_graph, "COMPONENTS", {**COMPONENTS, name: replace(c, fn=fn)})
    return crashes


async def converse(host: Host, answers: tuple[Answer, ...]) -> NLInterfaceState:
    """A whole turn; after a crash a new process resumes it."""
    todo: list[Any] = [lambda _: {"utterance": EU}]
    todo += [lambda shown, a=a: Command(resume=a(shown)) for a in answers]
    shown: Any = None
    app, w = host.process()
    for step in todo:
        value = step(shown)
        try:
            config = thread_config(w.runtime, "t")
            out = await app.ainvoke(value, config, context=w.runtime)
            shown = turn_result(out)
        except Crash:
            app, w = host.process()
            shown = await resume_turn(app, w.runtime, "t")
    assert isinstance(shown, NLInterfaceState)
    return shown


def host_of(tmp_path: Path, path: str, name: str) -> tuple[Host, tuple[Answer, ...]]:
    options, answers = PATHS[path]
    store = SqliteQuestionStore(tmp_path / f"{name}.db")
    chosen = options()
    script = Script(**{k: v for k, v in chosen.items() if k == "entity"})
    return Host(store, chosen, script=script), answers


_WHOLE: dict[str, tuple[Host, NLInterfaceState]] = {}


async def uninterrupted(path: str, folder: Path) -> tuple[Host, NLInterfaceState]:
    """The turn of *path* without a failure; run once."""
    if path not in _WHOLE:
        host, answers = host_of(folder, path, "whole")
        _WHOLE[path] = host, await converse(host, answers)
    return _WHOLE[path]


def test_the_cases_cover_every_node() -> None:
    assert {n for _, n, _ in CASES} == set(COMPONENTS)


@pytest.mark.parametrize(("path", "name", "when"), CASES)
async def test_a_crashed_turn_ends_as_the_uninterrupted_one(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, path: str, name: str, when: str
) -> None:
    whole, expected = await uninterrupted(path, tmp_path)
    host, answers = host_of(tmp_path, path, "crashed")
    crashes = crash_once(monkeypatch, name, when)
    assert await converse(host, answers) == expected
    assert crashes == [name]

    # Only the step that crashed is repeated.
    agent, repeated = COMPONENTS[name].agent, when == "after"
    again = Counter(a for a, _ in host.script.calls)
    again.subtract(a for a, _ in whole.script.calls)
    assert +again == Counter([agent] if agent and repeated else [])
    extra = 1 if name == "execution" and repeated else 0
    assert len(host.statements) == len(whole.statements) + extra
    # A job sent twice is still one job.
    assert len(host.sink.jobs) == len(whole.sink.jobs) == (path == "async")
    if name == "enqueue_async" and repeated:
        assert len(host.sink.requests) == 2


async def test_a_new_turn_is_a_new_submission(tmp_path: Path) -> None:
    host, answers = host_of(tmp_path, "async", "s")
    await converse(host, answers)
    await converse(host, answers)
    ids = {r.submission_id for r in host.sink.requests}
    assert len(ids) == len(host.sink.jobs) == 2


# ---------------------------------------------------------------------------
# A process that really dies
# ---------------------------------------------------------------------------


class FileSaver(InMemorySaver):
    """LangGraph's in-memory saver, written to a file after every change."""

    def __init__(self, path: Path) -> None:
        super().__init__()
        self.path = path
        if path.exists():
            threads, writes, blobs = pickle.loads(path.read_bytes())
            for thread, spaces in threads.items():
                self.storage[thread].update(spaces)
            self.writes.update(writes)
            self.blobs.update(blobs)

    def _save(self) -> None:
        threads = {t: dict(ns) for t, ns in self.storage.items()}
        temp = self.path.with_suffix(".tmp")
        temp.write_bytes(pickle.dumps((threads, dict(self.writes), dict(self.blobs))))
        temp.replace(self.path)

    def put(self, *args: Any, **kw: Any) -> Any:
        out = super().put(*args, **kw)
        self._save()
        return out

    def put_writes(self, *args: Any, **kw: Any) -> None:
        super().put_writes(*args, **kw)
        self._save()


async def die_in_query(folder: Path) -> None:
    """Run in a child process: it is gone while DuckDB answers."""

    def gone(self: Any, sql: str, datasets: Any) -> Any:
        os._exit(9)

    SpyBackend.execute = gone  # type: ignore[method-assign]
    host = Host(SqliteQuestionStore(folder / "q.db"), {}, FileSaver(folder / "c.bin"))
    app, w = host.process()
    config = thread_config(w.runtime, "t")
    kw = {"context": w.runtime, "durability": "sync"}
    shown = turn_result(await app.ainvoke({"utterance": EU}, config, **kw))
    await app.ainvoke(Command(resume=pick(EU)(shown)), config, **kw)


async def test_a_killed_process_is_resumed_by_another(tmp_path: Path) -> None:
    code = (
        "import asyncio, pathlib, sys; from tests.query import test_nl_recovery as t; "
        "asyncio.run(t.die_in_query(pathlib.Path(sys.argv[1])))"
    )
    root = Path(__file__).resolve().parents[2]
    child = subprocess.run(
        [sys.executable, "-W", "ignore", "-c", code, str(tmp_path)],
        cwd=root,
        env={**os.environ, "PYTHONPATH": str(root)},
        capture_output=True,
        timeout=120,
    )
    assert child.returncode == 9, child.stderr.decode()[-2000:]

    host = Host(
        SqliteQuestionStore(tmp_path / "q.db"), {}, FileSaver(tmp_path / "c.bin")
    )
    app, w = host.process()
    left = await turn_trace(app, w.runtime, "t")
    assert (left.ending, left.stopped_at) == (Ending.INCONCLUSIVE, Stage.EXECUTION)
    assert left.planned_query is not None and left.executed is None
    before = turn_state(await app.aget_state(thread_config(w.runtime, "t")))
    assert before.budget_decision is not None and before.final_result is None
    s = await resume_turn(app, w.runtime, "t")
    assert s == (await uninterrupted("sync", tmp_path))[1]
    assert s.budget_decision == before.budget_decision
    assert [a for a, _ in host.script.calls] == ["explanation"]


# ---------------------------------------------------------------------------
# What a resume does not accept
# ---------------------------------------------------------------------------


class TestResume:
    async def test_a_waiting_thread_shows_its_options_again(self) -> None:
        c = Conversation(world())
        shown = await c.ask()
        assert await resume_turn(c.app, c.world.runtime, "t") == shown
        assert len(c.script.prompts("entity")) == 1

    async def test_a_finished_turn_runs_nothing(self) -> None:
        c = Conversation(world())
        s = await c.pick(await c.ask(), EU)
        calls = list(c.script.calls)
        assert await resume_turn(c.app, c.world.runtime, "t") == s
        assert c.script.calls == calls and len(c.world.backend.statements) == 1

    async def test_an_unknown_thread_is_an_error(self) -> None:
        c = Conversation(world())
        with pytest.raises(UnknownIdentifier, match="no turn"):
            await resume_turn(c.app, c.world.runtime, "other")

    async def test_the_old_answer_is_not_given_to_a_new_question(self) -> None:
        c = Conversation(world())
        assert (await c.pick(await c.ask(), EU)).outcome is TurnOutcome.ANSWERED
        c.script.entity = ConnectionError("down")
        with pytest.raises((ConnectionError, AgentUnavailable)):
            await c.ask("another question")
        s = await c.state()
        assert (s.utterance, s.outcome) == ("another question", TurnOutcome.PENDING)
        assert s.final_result is None and s.utterance_version == 1

    async def test_grants_are_checked_again(self) -> None:
        saver = InMemorySaver()
        first = Conversation(world(), saver=saver)
        shown = await first.ask()
        second = Conversation(world(read=("sales",)), saver=saver)
        s = await second.pick(shown, EU)
        assert s.outcome is TurnOutcome.FAILED and s.error.code == "UNAUTHORIZED"
        assert second.world.backend.statements == []

    async def test_options_of_another_schema_are_not_run(self) -> None:
        saver = InMemorySaver()
        shown = await Conversation(world(), saver=saver).ask()
        c = Conversation(world(dag={"schema_version": "g2"}), saver=saver)
        s = await c.pick(shown, EU)
        assert (s.error.code, s.error.node) == ("INVALID", "dag_construction")
        assert "ask again" in s.error.message and c.world.backend.statements == []


class TestThreads:
    async def test_another_tenant_cannot_continue_a_thread(self) -> None:
        saver = InMemorySaver()
        first = Conversation(world(), saver=saver)
        shown = await first.ask()
        other = Conversation(world(tenant="rival"), saver=saver)
        with pytest.raises(UnknownIdentifier):
            await resume_turn(other.app, other.world.runtime, "t")
        other.config = first.config  # the key itself does not help
        with pytest.raises(Unauthorized):
            await other.pick(shown, EU)
        assert other.world.backend.statements == []

    @pytest.mark.parametrize("key", ["t", "acme:t", '["dgm.supervisor", "acme", "t"]'])
    async def test_a_key_of_another_kind_is_refused(self, key: str) -> None:
        c = Conversation(world())
        c.config = {"configurable": {"thread_id": key}}
        with pytest.raises(InvalidRuntimeArgument, match="thread_config"):
            await c.ask()
        assert c.script.calls == []


class TestQuestionStore:
    def test_a_question_is_read_by_another_instance(self, tmp_path: Path) -> None:
        SqliteQuestionStore(tmp_path / "q.db").put("k", {"a": [1, None, "é"]})
        again = SqliteQuestionStore(tmp_path / "q.db")
        assert again.get("k") == {"a": [1, None, "é"]} and again.get("x") is None

    def test_a_question_is_not_overwritten(self, tmp_path: Path) -> None:
        store = SqliteQuestionStore(tmp_path / "q.db")
        store.put("k", {"a": 1})
        store.put("k", {"a": 2})
        assert store.get("k") == {"a": 1}

    @pytest.mark.parametrize("path", ["", ":memory:"])
    def test_it_needs_a_file(self, path: str) -> None:
        with pytest.raises(NotConfigured):
            SqliteQuestionStore(path)
