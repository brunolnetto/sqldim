"""The recorded run of each corpus, and the adapters they were made with (#207)."""

from __future__ import annotations

import ast
import inspect
from typing import Any

import pytest

from tests.dgm_ab import corpus, dis_cases, dis_runtime, fixtures, metrics, nl_cases
from tests.dgm_ab import nl_runtime, run, sem_cases, sem_runtime
from tests.dgm_ab.capabilities import TRACKS as TRACK
from tests.dgm_ab.capabilities import report_problems

CORPUS = {t: corpus.load(t) for t in corpus.CASES if not TRACK[t].gate}
TRACKS = pytest.mark.parametrize("track", CORPUS)


def test_every_open_track_has_a_run_and_a_closed_one_has_none() -> None:
    assert set(CORPUS) == set(run.OBSERVE)
    assert set(run.ENTRY) == set(corpus.CASES) == set(CORPUS) | {"NL"}
    assert not run.path("NL").exists()


@TRACKS
def test_the_report_follows_from_the_corpus_and_the_matrix(track: str) -> None:
    report = run.load(track)
    assert metrics.corpus_problems(report, CORPUS[track]) == []
    assert report_problems(report) == []
    assert report.complete and not report.not_run


@TRACKS
def test_the_report_is_of_these_files(track: str) -> None:
    about = run.load(track).manifest
    assert about.corpus_sha256 == corpus.sha256(track)
    assert about.corpus_version == corpus.VERSION[track]
    assert about.dataset_sha256 == fixtures.dataset_sha256()


@TRACKS
def test_the_runtime_still_ends_every_case_as_recorded(track: str) -> None:
    """A change of the runtime that changes a verdict needs a new run::

    PYTHONPATH=. python -m tests.dgm_ab.run SEM DIS
    """
    recorded = {r.case_id: r.verdict for r in run.load(track).results}
    now = {r.case_id: r.verdict for r in run.results(CORPUS[track])}
    assert {i: (recorded[i], v) for i, v in now.items() if recorded[i] != v} == {}


def test_the_page_is_what_the_report_gives() -> None:
    """``PYTHONPATH=. python -m tests.dgm_ab.run --page``"""
    assert run.page_text() == run.PAGE.read_text("utf-8")


# --------------------------------------------------------------------------
# The adapter
# --------------------------------------------------------------------------


def test_every_formal_query_is_asked() -> None:
    formal = {
        f"{c.capability.removeprefix('SEM-')}/{c.need}"
        for c in CORPUS["SEM"]
        if c.input.kind == "formal"
    }
    assert set(sem_runtime.BUILDERS) == formal


def test_every_discovery_case_is_asked() -> None:
    asked = {f"{c.capability.removeprefix('DIS-')}/{c.need}" for c in CORPUS["DIS"]}
    assert set(dis_runtime.BUILDERS) == asked


def test_a_message_names_only_rules_of_the_corpus() -> None:
    assert {rule for _, rule in sem_runtime.RULE_OF} <= set(sem_cases.RULES)
    assert sem_runtime.rule_of("some other complaint") is None
    assert {rule for _, rule in dis_runtime.RULE_OF} <= set(dis_cases.RULES)
    assert dis_runtime.rule_of("…; AS1: a; AS1: b") == "AS1"
    assert dis_runtime.rule_of("AS1: a; AS3: b") is None  # which one it is, is not said
    assert {rule for _, rule in nl_runtime.RULE_OF} <= set(nl_cases.RULES)


@pytest.mark.parametrize("adapter", [sem_runtime, dis_runtime, nl_runtime])
def test_the_adapter_never_reads_what_is_expected(adapter: Any) -> None:
    tree = ast.parse(inspect.getsource(adapter))
    read = {n.attr for n in ast.walk(tree) if isinstance(n, ast.Attribute)}
    assert not read & {"expected", "expected_from", "supported", "rationale", "need_"}


def test_no_case_can_write_to_a_fixture() -> None:
    import duckdb
    import pytest

    with fixtures.build("base").con as con, pytest.raises(duckdb.Error):
        con.execute("DELETE FROM fact_order_line")


# --------------------------------------------------------------------------
# A part of a track (#208)
# --------------------------------------------------------------------------


@pytest.fixture
def untouched(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> Any:
    """Reports and page in an empty folder, so that a test can see a write."""
    monkeypatch.setattr(run, "REPORTS", tmp_path / "reports")
    monkeypatch.setattr(run, "PAGE", tmp_path / "page.md")
    return tmp_path


def test_a_part_is_printed_and_not_recorded(untouched: Any, capsys: Any) -> None:
    assert run.main(["SEM", "--case", "AB-SEM-001", "--case", "AB-SEM-033"]) == 0
    lines = capsys.readouterr().out.splitlines()
    assert [ln.split(";")[0] for ln in lines] == [
        "AB-SEM-001: correct",
        "AB-SEM-033: correct",
    ]
    assert list(untouched.iterdir()) == []


def test_a_family_is_all_of_its_cases_and_nothing_else() -> None:
    got = {c.id for c in run.chosen("SEM", [], ["paths"])}
    want = {c.id for c in CORPUS["SEM"] if run.FAMILY[c.capability] == "paths"}
    assert got == want and 0 < len(got) < len(CORPUS["SEM"])
    both = {c.id for c in run.chosen("SEM", ["AB-SEM-001"], ["paths"])}
    assert both == want | {"AB-SEM-001"}


@pytest.mark.parametrize("name", [["AB-SEM-999"], ["AB-DIS-001"]])
def test_a_case_of_no_track_is_refused(name: list[str]) -> None:
    with pytest.raises(SystemExit, match=f"SEM has no {name[0]}"):
        run.chosen("SEM", name, [])


@pytest.mark.parametrize(
    "argv",
    [
        [],
        ["ABC"],
        ["SEM", "--page"],
        ["--page", "--family", "paths"],
        ["NL"],
        ["NL", "--model", "m"],
        ["SEM", "--model-provider", "p", "--model", "m"],
    ],
)
def test_a_command_that_says_too_little_or_too_much_is_refused(
    argv: list[str], untouched: Any
) -> None:
    with pytest.raises(SystemExit) as stop:
        run.main(argv)
    assert stop.value.code == 2 and list(untouched.iterdir()) == []


def test_a_closed_track_is_not_recorded(untouched: Any) -> None:
    with pytest.raises(SystemExit, match="nothing is recorded, track NL is closed"):
        run.main(["NL", "--model-provider", "ollama", "--model", "m"])
    assert list(untouched.iterdir()) == []


def test_no_provider_gives_a_scripted_model() -> None:
    from sqldim.core.query.dgm.nl._agents import _PROVIDER_FACTORIES

    assert not {p for p in _PROVIDER_FACTORIES if "test" in p or "script" in p}
    with pytest.raises(ValueError, match="Unknown provider"):
        run._model(run.Language(provider="scripted", model_id="m", parameters={}))
