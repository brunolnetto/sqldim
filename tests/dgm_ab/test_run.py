"""The recorded run of the SEM corpus, and the adapter it was made with (#207)."""

from __future__ import annotations

import ast
import inspect

from tests.dgm_ab import corpus, fixtures, metrics, run, sem_cases, sem_runtime
from tests.dgm_ab.capabilities import report_problems

CORPUS = corpus.load("SEM")
REPORT = run.load("SEM")


def test_the_report_follows_from_the_corpus_and_the_matrix() -> None:
    assert metrics.corpus_problems(REPORT, CORPUS) == []
    assert report_problems(REPORT) == []
    assert REPORT.complete and not REPORT.not_run


def test_the_report_is_of_these_files() -> None:
    about = REPORT.manifest
    assert about.corpus_sha256 == corpus.sha256("SEM")
    assert about.corpus_version == corpus.CORPUS_VERSION
    assert about.dataset_sha256 == fixtures.dataset_sha256()


def test_the_runtime_still_ends_every_case_as_recorded() -> None:
    """A change of the runtime that changes a verdict needs a new run::

    PYTHONPATH=. python -m tests.dgm_ab.run SEM
    """
    recorded = {r.case_id: r.verdict for r in REPORT.results}
    now = {r.case_id: r.verdict for r in run.results(CORPUS)}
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
        for c in CORPUS
        if c.input.kind == "formal"
    }
    assert set(sem_runtime.BUILDERS) == formal


def test_a_message_names_only_rules_of_the_corpus() -> None:
    assert {rule for _, rule in sem_runtime.RULE_OF} <= set(sem_cases.RULES)
    assert sem_runtime.rule_of("some other complaint") is None


def test_the_adapter_never_reads_what_is_expected() -> None:
    tree = ast.parse(inspect.getsource(sem_runtime))
    read = {n.attr for n in ast.walk(tree) if isinstance(n, ast.Attribute)}
    assert not read & {"expected", "expected_from", "supported", "rationale", "need_"}


def test_no_case_can_write_to_a_fixture() -> None:
    import duckdb
    import pytest

    with fixtures.build("base").con as con, pytest.raises(duckdb.Error):
        con.execute("DELETE FROM fact_order_line")
