"""One run of a track: every case observed, judged and reported (AB-07, AB-08).

    PYTHONPATH=. python -m tests.dgm_ab.run SEM DIS

writes ``reports/sem.json`` and ``reports/dis.json``, and from them the page
``docs/reference/dgm-benchmark-results.md``.  A run is of a commit: it is refused
while a tracked file is modified.  Tracks are never merged.

A part of a track is run with ``--case`` or ``--family``.  It prints the verdicts and
records nothing::

    PYTHONPATH=. python -m tests.dgm_ab.run SEM --family paths
    PYTHONPATH=. python -m tests.dgm_ab.run DIS --case AB-DIS-004

NL needs a language model, which is always named.  While the track is closed
(``capabilities.TRACKS``) only a part of it can be run, and no report is written::

    PYTHONPATH=. python -m tests.dgm_ab.run NL --model-provider P --model M --case …
"""

from __future__ import annotations

import argparse
import hashlib
import platform
import re
import subprocess
import sys
from collections.abc import Iterable, Iterator, Sequence
from datetime import datetime, timezone
from importlib.metadata import version
from pathlib import Path
from typing import Any

from tests.dgm_ab import corpus, dis_runtime, evidence, fixtures, metrics
from tests.dgm_ab import nl_runtime, sem_runtime
from tests.dgm_ab.capabilities import CAPABILITIES, TRACKS, coverage
from tests.dgm_ab.page import _table
from tests.dgm_ab.schema import Case, CaseResult, Language, Manifest, Rates, Report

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
    "NL": "dgm_query through execute_tool; the graph of §11.10 in open_session when a "
    "user is present; run_supervisor for several calls and for every reply",
}
OBSERVE = {"SEM": sem_runtime.observe, "DIS": dis_runtime.observe}
"""The adapter of each track that needs no language model."""
FAMILY = {c.id: c.family for c in CAPABILITIES}
AS_DUE = frozenset({"correct", "declared_gap"})
"""The verdicts of a runtime that does what the matrix says of it."""


def _git(*args: str) -> str:
    done = subprocess.run(
        ("git", "-C", str(ROOT), *args), capture_output=True, text=True, check=True
    )
    return done.stdout.strip()


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def manifest(track: str, language: Language | None = None) -> Manifest:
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
        language_model=language,
    )


def trials(cases: Iterable[Case], model: Any = None) -> Iterator[CaseResult]:
    """Every case as often as its track asks.  *model* reads the questions of NL."""
    for case in cases:
        for trial in range(1, metrics.TRIALS[case.track] + 1):
            if case.track in OBSERVE:
                yield metrics.judge(case, OBSERVE[case.track](case), trial)
            else:
                yield metrics.judge(case, *_heard(case, model, trial))


def _heard(case: Case, model: Any, trial: int) -> tuple[Any, int, Any]:
    if model is None:
        raise ValueError(f"{case.id} is a question in words: name a language model")
    observed, heard = nl_runtime.observe(case, model)
    return observed, trial, heard


def results(cases: Iterable[Case], model: Any = None) -> list[CaseResult]:
    return list(trials(cases, model))


def run(track: str, language: Language | None = None) -> Report:
    if TRACKS[track].gate:
        raise SystemExit(f"nothing is recorded, track {track} is {TRACKS[track].gate}")
    about = manifest(track, language)
    seen = results(corpus.load(track), _model(language))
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


def _model(language: Language | None) -> Any:
    """The model of a provider.  There is no provider of scripted ones."""
    from sqldim.core.query.dgm.nl._agents import make_model

    if language is None:
        return None
    return make_model(language.provider, language.model_id)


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
        case "ambiguous":
            return f"asks which one: {', '.join(observed.readings)}"
        case "underspecified":
            return f"misses {', '.join(observed.missing)}"
        case "uninterpretable":
            return f"does not know {', '.join(observed.terms)}"
    return "no rows"


def _which(r: CaseResult) -> str:
    many = metrics.TRIALS[r.case_id.split("-")[1]] > 1
    return f"{r.case_id}, trial {r.trial}" if many else r.case_id


def _not_as_due(report: Report, cases: Sequence[Case]) -> Iterator[tuple[object, ...]]:
    known = {c.id: c for c in cases}
    for r in report.results:
        if r.verdict not in AS_DUE:
            c = known[r.case_id]
            text = _said(r.observed).replace("|", "\\|")
            yield _which(r), f"`{c.capability}`, {c.need}", f"`{r.verdict}`", text


def _manifest_rows(report: Report) -> list[tuple[str, object]]:
    m = report.manifest
    return [
        ("Run", f"`{report.run_id}`, {report.created_at:%Y-%m-%d}"),
        ("Runtime", f"sqldim {m.runtime_version}, commit `{m.runtime_commit[:12]}`"),
        ("Specification", f"{m.spec_version}, `{m.spec_sha256[:12]}`"),
        ("Corpus", f"{m.corpus_version}, `{m.corpus_sha256[:12]}`"),
        ("Dataset", f"{m.dataset_version}, `{m.dataset_sha256[:12]}`"),
        ("DuckDB, Python", f"{m.duckdb_version}, {m.python_version}"),
        *_language_row(m.language_model),
    ]


def _language_row(language: Language | None) -> list[tuple[str, object]]:
    if language is None:
        return []
    return [("Language model", f"`{language.model_id}` of {language.provider}")]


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
    blocks = "\n".join(page_block(t) for t in corpus.CASES if path(t).exists())
    return head + _BEGIN + "\n" + blocks + "\n" + _END + rest.split(_END, 1)[1]


# --------------------------------------------------------------------------
# The command
# --------------------------------------------------------------------------


def chosen(track: str, ids: Sequence[str], families: Sequence[str]) -> list[Case]:
    """The cases of *track* that are named, or are of a family that is."""
    cases = corpus.load(track)
    unknown = {*ids} - {c.id for c in cases}
    unknown |= {*families} - {FAMILY[c.capability] for c in cases}
    if unknown:
        raise SystemExit(f"track {track} has no {', '.join(sorted(unknown))}")
    return [c for c in cases if c.id in ids or FAMILY[c.capability] in families]


def _show(results_: Iterable[CaseResult]) -> None:
    for r in results_:
        print(f"{_which(r)}: {r.verdict}; {_said(r.observed)}", flush=True)


def _record(track: str, language: Language | None) -> None:
    report = run(track, language)
    REPORTS.mkdir(exist_ok=True)
    path(track).write_text(report.model_dump_json(indent=1) + "\n", "utf-8")


def _arguments(argv: Sequence[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="python -m tests.dgm_ab.run")
    parser.add_argument("tracks", nargs="*", metavar="TRACK", help="SEM, DIS or NL")
    parser.add_argument("--page", action="store_true", help="only write the page again")
    parser.add_argument("--case", action="append", default=[], metavar="ID")
    parser.add_argument("--family", action="append", default=[])
    parser.add_argument("--model-provider", metavar="P")
    parser.add_argument("--model", metavar="M", help="the language model of NL")
    asked = parser.parse_args(argv)
    if bool(asked.tracks) == asked.page:
        parser.error("name a track, or --page alone")
    if strays := {*asked.tracks} - {*corpus.CASES}:
        parser.error(f"no track {', '.join(sorted(strays))}")
    if asked.page and (asked.case or asked.family):
        parser.error("--page takes no part of a track")
    if ("NL" in asked.tracks) != bool(asked.model_provider and asked.model):
        parser.error("NL needs --model-provider and --model, and only NL takes them")
    return asked


def main(argv: Sequence[str]) -> int:
    asked = _arguments(argv)
    spoken = None
    if asked.model:  # the runtime sets no parameter: they are the provider's own
        spoken = Language(
            provider=asked.model_provider, model_id=asked.model, parameters={}
        )
    for track in asked.tracks:
        language = spoken if track == "NL" else None
        if asked.case or asked.family:
            part = chosen(track, asked.case, asked.family)
            _show(trials(part, _model(language)))
        else:
            _record(track, language)
    if not (asked.case or asked.family):
        PAGE.write_text(page_text(), "utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
