"""The §11.10 traceability page is current and its evidence exists (#221)."""

from __future__ import annotations

from sqldim.core.query.dgm.nl.pipeline._topology import COMPONENTS
from tests.conformance import nl_pipeline
from tests.query import test_nl_pipeline as evidence


def test_committed_page_is_current() -> None:
    assert nl_pipeline.committed() == nl_pipeline.render(), (
        "regenerate: PYTHONPATH=. python -m tests.conformance.nl_pipeline --write"
    )


def test_every_component_names_an_existing_test() -> None:
    assert set(nl_pipeline.EVIDENCE) == set(COMPONENTS)
    for test in nl_pipeline.EVIDENCE.values():
        cls, name = test.split("::")
        assert callable(getattr(getattr(evidence, cls), name)), test
