"""The capability matrix cites things that exist and that say what it says."""

from __future__ import annotations

from collections import Counter

import pytest

from sqldim.core.query.dgm.nl.supervisor._tools import build_registry
from tests.conformance import capabilities
from tests.dgm_ab import evidence, page
from tests.dgm_ab.capabilities import (
    CAPABILITIES,
    TRACKS,
    Capability,
    Counts,
    Need,
    Status,
    count,
    coverage,
    in_track,
)

ROWS = pytest.mark.parametrize("row", CAPABILITIES, ids=lambda c: c.id)
NEEDS = [(c, n) for c in CAPABILITIES for n in c.needs]
EACH_NEED = pytest.mark.parametrize(
    ("row", "need"), NEEDS, ids=[f"{c.id}/{n.slug}" for c, n in NEEDS]
)


def test_committed_page_is_current() -> None:
    assert page.committed() == page.render(), (
        "regenerate: PYTHONPATH=. python -m tests.dgm_ab.page --write"
    )


def test_ids_are_unique() -> None:
    ids = Counter(c.id for c in CAPABILITIES)
    assert [i for i, n in ids.items() if n > 1] == []
    for c in CAPABILITIES:
        assert len({n.slug for n in c.needs}) == len(c.needs), c.id


# --------------------------------------------------------------------------
# Specification and evidence
# --------------------------------------------------------------------------


@ROWS
def test_every_section_exists(row: Capability) -> None:
    assert row.spec
    assert [s for s in row.spec if s not in evidence.sections()] == []


@ROWS
def test_every_evidence_holds(row: Capability) -> None:
    claims = [(e, True) for e in row.support] + [(e, False) for e in row.outside]
    problems = {e: evidence.problem(e, supports) for e, supports in claims}
    assert {e: p for e, p in problems.items() if p} == {}


@ROWS
def test_the_status_is_backed(row: Capability) -> None:
    """What a row claims, and what it must cite to claim it."""
    cited = (bool(row.support), bool(row.outside))
    assert (
        cited
        == {
            Status.SUPPORTED: (True, False),
            Status.PARTIAL: (True, True),
            Status.UNSUPPORTED: (False, True),
            Status.OUT_OF_SCOPE: (False, False),
        }[row.status]
    )
    assert bool(row.note) == (row.status is not Status.SUPPORTED)


@ROWS
def test_a_supported_row_has_only_passing_cases(row: Capability) -> None:
    if row.status is Status.SUPPORTED:
        for e in row.support:
            if e.startswith("cases:"):
                counts = evidence.case_counts(e.removeprefix("cases:"))
                assert set(counts) == {"PASS"}, (e, counts)


@ROWS
def test_the_needs_fit_the_status(row: Capability) -> None:
    inside = [n for n in row.needs if n.gap is None]
    outside = [n for n in row.needs if n.gap is not None]
    assert (bool(inside), bool(outside)) == {
        Status.SUPPORTED: (True, False),
        Status.PARTIAL: (True, True),
        Status.UNSUPPORTED: (False, True),
        Status.OUT_OF_SCOPE: (False, False),
    }[row.status]


@ROWS
def test_a_model_dependent_row_is_not_called_supported(row: Capability) -> None:
    if row.needs_model:
        assert row.status in (Status.PARTIAL, Status.UNSUPPORTED)


def test_every_supervisor_tool_is_placed() -> None:
    """A tool that becomes available must change its row."""
    from sqldim.core.query.dgm.nl.supervisor._schemas import TOOL_SCHEMAS

    cited = {
        e.removeprefix("tool:") for c in CAPABILITIES for e in c.support + c.outside
    }
    # dgm_store_finding writes a finding; it answers nothing
    assert set(TOOL_SCHEMAS) - cited == {"dgm_store_finding"}


# --------------------------------------------------------------------------
# Needs and counts
# --------------------------------------------------------------------------


@EACH_NEED
def test_a_rejection_quotes_its_rule(row: Capability, need: Need) -> None:
    if need.expects == "rejected":
        assert need.rule
        assert any(evidence.states(s, need.rule) for s in row.spec), need.rule
    else:
        assert not need.rule


@EACH_NEED
def test_the_other_capabilities_exist(row: Capability, need: Need) -> None:
    status = {c.id: c.status for c in in_track(row.track)}
    assert row.id not in need.also
    for other in need.also:
        assert status[other] is not Status.OUT_OF_SCOPE
        if need.gap is None:  # a case is no better supported than its parts
            assert status[other] is not Status.UNSUPPORTED


@EACH_NEED
def test_expectations_belong_to_the_track(row: Capability, need: Need) -> None:
    formal = {"successful", "empty", "rejected"}
    words = {"ambiguous", "underspecified", "uninterpretable"}
    assert need.expects in (formal | words if row.track == "NL" else formal)


def test_counts_add_up_to_the_needs() -> None:
    assert count(CAPABILITIES).total == len(NEEDS)
    by_track = [count(in_track(t)) for t in TRACKS]
    assert sum(c.total for c in by_track) == len(NEEDS)
    assert count(()) == Counts()


def test_a_closed_track_evaluates_nothing() -> None:
    assert TRACKS["NL"].gate and coverage("NL").count == 0 < coverage("NL").of
    assert 0 < coverage("SEM").count < coverage("SEM").of


# --------------------------------------------------------------------------
# The checks themselves
# --------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("cited", "supports", "why"),
    [
        ("cases:NOPE-*@duckdb-plan-ir", True, "no such cases"),
        ("cases:RJ-*,NOPE-*@duckdb-plan-ir", True, "no such cases"),
        ("cases:MON-*@duckdb-plan-ir", True, "no such cases"),  # oracle only
        ("cases:RJ-*@nowhere", True, "no such cases"),
        ("cases:SCD-TAU-01@duckdb-plan-ir", True, "no cited case passes"),
        ("cases:RJ-*@duckdb-plan-ir", False, "cited cases pass"),
        ("test:tests/dgm_ab/test_matrix.py::test_nope", True, "no such test"),
        ("test:tests/nope.py::test_nope", True, "no such test"),
        ("test:tests/supervisor/_fakes.py::succeed", True, "no such test"),
        (
            "test:tests/supervisor/test_llm_judge_evals.py::TestDeterministicPreChecks",
            True,
            "no such test",
        ),
        (
            "test:tests/supervisor/test_graph.py::TestDemoMode::test_demo_runs_are_marked",
            True,
            "demo",
        ),
        ("tool:dgm_validate_invariant", False, "available"),
        ("tool:dgm_nope", True, "no such tool"),
        ("docs:capabilities.md", True, "unknown kind"),
    ],
)
def test_evidence_that_does_not_hold(cited: str, supports: bool, why: str) -> None:
    problem = evidence.problem(cited, supports)
    assert problem is not None and why in problem


def test_a_tool_without_its_components_supports_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bare = {"default": build_registry()}
    monkeypatch.setattr(capabilities, "registries", lambda: bare)
    problem = evidence.problem("tool:dgm_correlate", True)
    assert problem is not None and "unavailable" in problem


def test_a_section_contains_its_subsections_only() -> None:
    text = evidence.sections()
    assert text["5.2.2"] in text["5.2"] and text["5.2.2"] not in text["5.3"]
    assert evidence.states("5.2.2", "COUNT of an absent branch is 0")
    assert not evidence.states("5.3", "COUNT of an absent branch is 0")
    assert not evidence.states("99.9", "COUNT")
