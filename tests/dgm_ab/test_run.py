"""The recorded run of each corpus, and the adapters they were made with (#207)."""

from __future__ import annotations

import ast
import inspect
from typing import Any

import pytest

from tests.dgm_ab import corpus, dis_cases, dis_runtime, fixtures, metrics, run
from tests.dgm_ab import sem_cases, sem_runtime
from tests.dgm_ab.capabilities import TRACKS as TRACK
from tests.dgm_ab.capabilities import report_problems

CORPUS = {t: corpus.load(t) for t in corpus.CASES if not TRACK[t].gate}
TRACKS = pytest.mark.parametrize("track", CORPUS)


def test_every_open_track_has_a_run_and_a_closed_one_has_none() -> None:
    assert set(CORPUS) == set(run.OBSERVE) == set(run.ENTRY)
    assert set(corpus.CASES) - set(CORPUS) == {"NL"}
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


@pytest.mark.parametrize("adapter", [sem_runtime, dis_runtime])
def test_the_adapter_never_reads_what_is_expected(adapter: Any) -> None:
    tree = ast.parse(inspect.getsource(adapter))
    read = {n.attr for n in ast.walk(tree) if isinstance(n, ast.Attribute)}
    assert not read & {"expected", "expected_from", "supported", "rationale", "need_"}


def test_no_case_can_write_to_a_fixture() -> None:
    import duckdb
    import pytest

    with fixtures.build("base").con as con, pytest.raises(duckdb.Error):
        con.execute("DELETE FROM fact_order_line")
