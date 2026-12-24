"""The §11.10 traceability page, generated from the topology tables (#221).

``docs/reference/nl-pipeline.md`` maps each of the fifteen components to its
callable, schema, state contract and test.  Everything but the test column is
read from ``sqldim/core/query/dgm/nl/pipeline/_topology.py``, which the graph
is assembled from.  Regenerate with::

    PYTHONPATH=. python -m tests.conformance.nl_pipeline --write
"""

from __future__ import annotations

import sys
from pathlib import Path

from sqldim.core.query.dgm.nl.pipeline._topology import (
    BRANCHES,
    COMPONENTS,
    EDGES,
    Component,
)

DOC = Path(__file__).resolve().parents[2] / "docs" / "reference" / "nl-pipeline.md"
BEGIN = "<!-- BEGIN GENERATED: tests/conformance/nl_pipeline.py -->"
END = "<!-- END GENERATED -->"

TESTS = "tests/query/test_nl_pipeline.py"

#: One test of :data:`TESTS` that runs the component inside the whole graph.
EVIDENCE: dict[str, str] = {
    "entity_resolution": "TestRefinement::test_new_text_restarts_at_entity_resolution",
    "temporal_classification": "TestFailures::test_invalid_agent_output_ends_the_turn",
    "compositional_detection": "TestFailures::test_invalid_agent_output_ends_the_turn",
    "candidate_ranking": "TestConfirmation::test_ranking_reorders_and_versions_the_list",
    "explanation_rendering": "TestFailures::test_failed_explanation_keeps_the_result",
    "term_clarification": "TestTerms::test_the_meaning_continues_the_same_question",
    "candidate_generation": "TestRefinement::test_more_pages_without_resolving_again",
    "confirmation_loop": "TestConfirmation::test_stale_version_and_unknown_id_are_rejected",
    "apply_refinement": "TestRefinement::test_new_text_restarts_at_entity_resolution",
    "dag_construction": "TestConfirmation::test_nothing_runs_before_the_user_picks",
    "budget_gate": "TestDelivery::test_clarify_offers_refinements_and_gates_the_choice",
    "apply_rewrite": "TestRewrite::test_allowed_rewrite_runs_once_without_a_second_gate",
    "enqueue_async": "TestAsync::test_accepted_job_has_a_ticket_and_no_rows",
    "execution": "TestDelivery::test_every_row_is_delivered",
    "clarification": "TestDelivery::test_clarify_offers_refinements_and_gates_the_choice",
}


def _fields(names: tuple[str, ...]) -> str:
    return ", ".join(f"`{n}`" for n in names)


def _next(name: str) -> str:
    if name in BRANCHES:
        router, targets = BRANCHES[name]
        routes = "; ".join(f"{label} → `{t}`" for label, t in targets.items())
        return f"`{router.__name__}`: {routes}"
    target = EDGES[name]
    return "end of the turn" if target is None else f"`{target}`"


def _row(c: Component) -> str:
    module = c.fn.__module__.removeprefix("sqldim.core.query.dgm.nl.")
    cells = [
        f"`{c.name}`",
        c.stage.value.lower(),
        c.kind if c.agent is None else f"agent (`NLAgents.{c.agent}`)",
        f"`{module}.{c.name}`",
        f"`{c.schema.__name__}`",
        _fields(c.needs),
        _fields(c.writes),
        _next(c.name),
        f"`{EVIDENCE[c.name]}`",
    ]
    return "| " + " | ".join(cells) + " |"


def render() -> str:
    head = [
        "Component",
        "Stage",
        "Kind",
        "Callable",
        "Schema",
        "Needs",
        "Writes",
        "Next",
        "Test",
    ]
    lines = [
        BEGIN,
        "",
        "| " + " | ".join(head) + " |",
        "|" + "---|" * len(head),
        *(_row(c) for c in COMPONENTS.values()),
        "",
        f"Callables are relative to `sqldim.core.query.dgm.nl`; tests are in `{TESTS}`.",
        "",
        END,
    ]
    return "\n".join(lines) + "\n"


def committed() -> str:
    text = DOC.read_text(encoding="utf-8")
    return text[text.index(BEGIN) : text.index(END) + len(END)] + "\n"


def write() -> None:
    text = DOC.read_text(encoding="utf-8")
    start, end = text.index(BEGIN), text.index(END) + len(END)
    DOC.write_text(text[:start] + render().rstrip("\n") + text[end:], encoding="utf-8")


if __name__ == "__main__":
    if "--write" in sys.argv:
        write()
    else:
        sys.stdout.write(render())
