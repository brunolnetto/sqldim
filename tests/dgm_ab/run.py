"""One run of a track: every case observed, judged and reported (AB-07, #207).

    PYTHONPATH=. python -m tests.dgm_ab.run SEM DIS

writes ``reports/sem.json`` and ``reports/dis.json``, and the page ``docs/reference/dgm-benchmark-results.md``
from it.  A run is of a commit: it is refused while a tracked file is modified.

The NL track has no corpus yet.  Tracks are never merged.
"""

from __future__ import annotations

import hashlib
import platform
import re
import subprocess
import sys
from collections.abc import Iterator, Sequence
from datetime import datetime, timezone
from importlib.metadata import version
from pathlib import Path
from typing import Any

from tests.dgm_ab import corpus, dis_runtime, evidence, fixtures, metrics, sem_runtime
from tests.dgm_ab.capabilities import coverage
from tests.dgm_ab.page import _table
from tests.dgm_ab.schema import Case, CaseResult, Manifest, Rates, Report

ROOT = evidence.ROOT
SPEC = ROOT / "docs" / "motivation" / "dimensional_graph_modelling.md"
PAGE = ROOT / "docs" / "reference" / "dgm-benchmark-results.md"
REPORTS = Path(__file__).parent / "reports"

ENTRY = {
    "SEM": "DGMPlanner(model=…).plan_query(q) for SQL_DUCKDB on DuckDB; "
    "QuestionAlgebra.to_sql; dgm_validate_invariant",
    "DIS": "the contract tools of §12.3 through execute_tool; QuestionLattice; "
    "LatticeQuestionSpace on DuckDB; DGMRecommender.run_annotation_rules. The "
    "language model of dgm_query is scripted",
}
OBSERVE = {"SEM": sem_runtime.observe, "DIS": dis_runtime.observe}
"""The adapter of each track that has a corpus."""
AS_DUE = frozenset({"correct", "declared_gap"})
"""The verdicts of a runtime that does what the matrix says of it."""


def _git(*args: str) -> str:
    done = subprocess.run(
        ("git", "-C", str(ROOT), *args), capture_output=True, text=True, check=True
    )
    return done.stdout.strip()


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def manifest(track: str) -> Manifest:
    modified = _git("status", "--porcelain", "--untracked-files=no")
    if modified:
        raise SystemExit(f"commit first, a run is of a commit:\n{modified}")
    stated = re.search(r"\*\*Version ([\d.]+)", SPEC.read_text("utf-8"))
    assert stated is not None
    return Manifest(
        spec_version=stated[1],
        spec_sha256=_sha256(SPEC),
        runtime_version=version("sqldim"),
        runtime_commit=_git("rev-parse", "HEAD"),
        runtime_dirty=False,
        entry_point=ENTRY[track],
        corpus_version=corpus.VERSION[track],
        corpus_sha256=corpus.sha256(track),
        dataset_version=fixtures.DATASET_VERSION,
        dataset_sha256=fixtures.dataset_sha256(),
        seed=0,  # the shop is written by hand: nothing is drawn
        duckdb_version=version("duckdb"),
        python_version=platform.python_version(),
        platform=f"{platform.system()} {platform.machine()}",
        lock_sha256=_sha256(ROOT / "uv.lock"),
    )


def results(cases: Sequence[Case]) -> list[CaseResult]:
    return [metrics.judge(c, OBSERVE[c.track](c)) for c in cases]


def run(track: str) -> Report:
    about = manifest(track)
    seen = results(corpus.load(track))
    return Report(
        schema_version="1",
        run_id=f"{track.lower()}-{about.runtime_commit[:12]}",
        created_at=datetime.now(timezone.utc).replace(microsecond=0),
        track=track,  # type: ignore[arg-type]
        system="sqldim",
        manifest=about,
        results=tuple(seen),
        complete=True,
        rates=Rates.of(coverage(track), seen),
    )


def path(track: str) -> Path:
    return REPORTS / f"{track.lower()}.json"


def load(track: str) -> Report:
    return Report.model_validate_json(path(track).read_text("utf-8"))


# --------------------------------------------------------------------------
# The page
# --------------------------------------------------------------------------

_BEGIN = "<!-- BEGIN GENERATED: tests/dgm_ab/run.py report -->\n"
_END = "<!-- END GENERATED -->"


def _said(observed: Any) -> str:
    """What came, in one line."""
    match observed.kind:
        case "successful":
            shown = "; ".join(", ".join(map(str, r)) for r in observed.rows[:8])
            return f"{len(observed.rows)} rows: {shown}"
        case "rejected":
            return f"names {observed.rule or 'no rule'}: {observed.message}"
        case "unsupported":
            return f"{observed.error_type}: {observed.feature}"
        case "error":
            first = observed.message.splitlines()[:1]
            return f"{observed.error_type}: {''.join(first)}"
    return "no rows"


def _not_as_due(report: Report, cases: Sequence[Case]) -> Iterator[tuple[object, ...]]:
    known = {c.id: c for c in cases}
    for r in report.results:
        if r.verdict not in AS_DUE:
            c = known[r.case_id]
            text = _said(r.observed).replace("|", "\\|")
            yield c.id, f"`{c.capability}`, {c.need}", f"`{r.verdict}`", text


def _manifest_rows(report: Report) -> list[tuple[str, object]]:
    m = report.manifest
    return [
        ("Run", f"`{report.run_id}`, {report.created_at:%Y-%m-%d}"),
        ("Runtime", f"sqldim {m.runtime_version}, commit `{m.runtime_commit[:12]}`"),
        ("Specification", f"{m.spec_version}, `{m.spec_sha256[:12]}`"),
        ("Corpus", f"{m.corpus_version}, `{m.corpus_sha256[:12]}`"),
        ("Dataset", f"{m.dataset_version}, `{m.dataset_sha256[:12]}`"),
        ("DuckDB, Python", f"{m.duckdb_version}, {m.python_version}"),
    ]


def page_block(track: str) -> str:
    report, cases = load(track), corpus.load(track)
    body = metrics.render(report, cases).replace("\n## ", "\n### ")
    body = body.replace("# ", "## ", 1)
    odd = list(_not_as_due(report, cases))
    lines = [
        *_table(("What", "Which"), _manifest_rows(report)),
        "",
        body.rstrip(),
        "",
        "### Cases that did not end as the matrix says",
        "",
        *(_table(("Case", "Need", "Verdict", "What came"), odd) if odd else ["None."]),
        "",
    ]
    return "\n".join(lines)


def page_text() -> str:
    text = PAGE.read_text("utf-8")
    head, rest = text.split(_BEGIN, 1)
    blocks = "\n".join(map(page_block, OBSERVE))
    return head + _BEGIN + "\n" + blocks + "\n" + _END + rest.split(_END, 1)[1]


def main(argv: Sequence[str]) -> int:
    if "--page" not in argv:
        for track in argv:
            report = run(track)
            REPORTS.mkdir(exist_ok=True)
            path(track).write_text(report.model_dump_json(indent=1) + "\n", "utf-8")
    PAGE.write_text(page_text(), "utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
