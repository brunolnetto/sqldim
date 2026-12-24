"""The per-backend matrix (#138) is current, and declarations match the evidence."""

from __future__ import annotations

from dataclasses import replace

import pytest

from sqldim.core.query.dgm.planner import QueryTarget, SinkTarget, Support
from sqldim.core.query.dgm.planner._capabilities import Declared
from tests.conformance import backend_matrix as bm
from tests.conformance.expectations import Status
from tests.conformance.oracle import REJECTED
from tests.conformance.reference import oracle_result
from tests.conformance.runners import BACKENDS

CELLS = [
    pytest.param(r, c, id=f"{r.label}::{c.value}")
    for r in bm.ROWS
    for c in (bm.QUERY_CAPS if r in bm.QUERY_ROWS else bm.SINK_CAPS)
]


def test_committed_matrix_is_current() -> None:
    assert bm.committed() == bm.render(), (
        "regenerate: PYTHONPATH=. python -m tests.conformance.backend_matrix --write"
    )


def test_every_target_and_sink_has_a_row() -> None:
    names = {r.profile.name for r in bm.ROWS}
    assert {t.value for t in QueryTarget} <= names
    assert {s.value for s in SinkTarget} <= names


def test_evidence_names_existing_backends() -> None:
    known = {b.name for b in BACKENDS}
    for r in bm.ROWS:
        assert set(r.evidence) <= known, r.label
        if not r.evidence:
            assert "not executed" in r.executed, r.label


@pytest.mark.parametrize(("row", "cap"), CELLS)
def test_declaration_agrees_with_evidence(row: bm.Row, cap: bm.Capability) -> None:
    assert bm.problem(row, cap) is None
    if row.profile.declared(cap).support is not Support.UNSUPPORTED:
        return
    for name, case, st in bm.evidence(row, cap):
        # a refusal, or a pass where the specification itself rejects
        assert st in (Status.REFUSED, Status.NOT_EXPRESSIBLE) or (
            st is Status.PASS and oracle_result(case) == REJECTED
        ), f"{row.label} {cap.value}: {name}::{case.id} is {st.name}"


def _row(label: str, cap: bm.Capability, declared: Declared, *evidence: str) -> bm.Row:
    """The committed row *label*, with another declaration and evidence."""
    row = next(r for r in bm.SINK_ROWS if r.label == label)
    profile = replace(row.profile, capabilities={cap: declared})
    return replace(row, profile=profile, evidence=evidence)


SUPPORTED = Declared(Support.SUPPORTED)
MERGE, APPEND = bm.Capability.MERGE, bm.Capability.APPEND


def test_supported_needs_a_case_that_ran() -> None:
    """The gap of #264: with no case at all the check used to pass."""
    assert "no case ran" in str(bm.problem(_row("DuckDB", MERGE, SUPPORTED), MERGE))
    ran = _row("DuckDB", MERGE, SUPPORTED, "artifact-duckdb")
    assert bm.problem(ran, MERGE) is None


@pytest.mark.parametrize("evidence", ["sink-motherduck", "dgm-write-plan"])
def test_captured_sql_or_a_plan_does_not_carry_supported(evidence: str) -> None:
    row = _row("MotherDuck", APPEND, SUPPORTED, evidence)
    assert bm.evidence(row, APPEND)
    assert "no case ran" in str(bm.problem(row, APPEND))


def test_supported_with_a_refusal_is_a_problem() -> None:
    cap = bm.Capability.SCD2_CLOSE
    assert "do not pass" in str(
        bm.problem(_row("Delta", cap, SUPPORTED, "sink-delta"), cap)
    )


def test_partial_with_no_case_that_ran_says_so() -> None:
    silent = _row("Parquet", MERGE, Declared(Support.PARTIAL, "planned"))
    assert "does not say so" in str(bm.problem(silent, MERGE))
    honest = _row("Parquet", MERGE, Declared(Support.PARTIAL, "not executed"))
    assert bm.problem(honest, MERGE) is None


def test_a_case_that_wrote_nothing_is_counted_apart() -> None:
    row = next(r for r in bm.SINK_ROWS if r.label == "MotherDuck")
    assert bm.cell(row, APPEND) == "partial · *not executed*, 3 stated"
