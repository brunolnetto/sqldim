"""Does what the capability matrix cites exist, and does it say what it claims?

Three kinds of evidence, written as strings:

``cases:<glob>[,<glob>]@<backend>``
    conformance cases, executed by that backend and compared with the
    independent oracle of ``tests/conformance``; their declared status is
    checked by ``test_backends.py``;
``test:<path>::[<Class>::]<function>``
    a test of this repository;
``tool:<name>``
    a supervisor tool, as ``build_registry`` declares it outside demo mode.

A specification section is evidence of nothing: it says what is asked.
"""

from __future__ import annotations

import ast
import re
from collections import Counter
from fnmatch import fnmatch
from functools import cache
from pathlib import Path

from tests.conformance.cases import all_cases
from tests.conformance.expectations import Status as CaseStatus
from tests.conformance.expectations import status as case_status
from tests.conformance.runners import BACKENDS

ROOT = Path(__file__).resolve().parents[2]
SPEC = ROOT / "docs" / "motivation" / "dimensional_graph_modelling.md"

_HEADING = re.compile(r"^(#+)\s+(\d+(?:\.\d+)*)\s")
_FORBIDDEN = re.compile(r"demo\s*=\s*True")


# --------------------------------------------------------------------------
# Specification
# --------------------------------------------------------------------------


def _squash(text: str) -> str:
    return " ".join(text.split())


@cache
def sections() -> dict[str, str]:
    """Text of every numbered section, its subsections included."""
    lines = SPEC.read_text(encoding="utf-8").splitlines()
    heads = [
        (n, m.group(2)) for n, line in enumerate(lines) if (m := _HEADING.match(line))
    ]
    out = {}
    for k, (start, number) in enumerate(heads):
        later = (n for n, other in heads[k + 1 :] if not other.startswith(number + "."))
        out[number] = _squash("\n".join(lines[start : next(later, len(lines))]))
    return out


def states(section: str, rule: str) -> bool:
    """Whether the section contains the words of ``rule``."""
    return _squash(rule) in sections().get(section, "")


# --------------------------------------------------------------------------
# Evidence
# --------------------------------------------------------------------------


def _split_cases(ref: str) -> tuple[list[str], str]:
    globs, _, backend = ref.partition("@")
    return globs.split(","), backend


@cache
def case_counts(ref: str) -> Counter[str]:
    """Statuses of the cited cases; empty if the backend or a glob has none."""
    globs, backend = _split_cases(ref)
    if backend not in {b.name for b in BACKENDS}:
        return Counter()
    found: Counter[str] = Counter()
    for glob in globs:
        hits = [
            st.name
            for c in all_cases()
            if fnmatch(c.id, glob) and (st := case_status(c, backend)) is not None
        ]
        if not hits:
            return Counter()
        found.update(hits)
    return found


@cache
def _tests(path: str) -> dict[str, ast.AST]:
    """``name`` or ``Class::name`` of every test of a file."""
    file = ROOT / path
    if not file.is_file():
        return {}
    out: dict[str, ast.AST] = {}
    functions = (ast.FunctionDef, ast.AsyncFunctionDef)
    for node in ast.parse(file.read_text(encoding="utf-8")).body:
        if isinstance(node, functions):
            out[node.name] = node
        elif isinstance(node, ast.ClassDef):
            members = [m for m in node.body if isinstance(m, functions)]
            out.update({f"{node.name}::{m.name}": m for m in members})
    return out


def _test_problem(ref: str) -> str | None:
    path, _, name = ref.partition("::")
    node = _tests(path).get(name)
    if node is None or not name.split("::")[-1].startswith("test_"):
        return "no such test"
    marks = " ".join(ast.unparse(d) for d in node.decorator_list)  # type: ignore[attr-defined]
    if re.search(r"skip|xfail", marks):
        return "the test may not run or may fail"
    if _FORBIDDEN.search(ast.unparse(node)):
        return "a demo run is not evidence (D47)"
    return None


def _tool_problem(name: str, supports: bool) -> str | None:
    from tests.conformance.capabilities import registries

    contract = [regs for key, regs in registries().items() if key != "demo"]
    if name not in contract[0]:
        return "no such tool"
    available = any(r[name].capability_schema.available for r in contract)
    if available == supports:
        return None
    return "the tool is " + ("available" if available else "unavailable")


def _cases_problem(ref: str, supports: bool) -> str | None:
    counts = case_counts(ref)
    if not counts:
        return "no such cases on that backend"
    passed = counts[CaseStatus.PASS.name]
    if counts[CaseStatus.XFAIL.name]:
        return "a cited case is a known non-conformance"
    if supports and not passed:
        return "no cited case passes"
    if not supports and passed:
        return f"{passed} cited cases pass"
    return None


def problem(evidence: str, supports: bool) -> str | None:
    """Why ``evidence`` does not back a claim of support, or of its absence."""
    kind, _, ref = evidence.partition(":")
    if kind == "cases":
        return _cases_problem(ref, supports)
    if kind == "test":
        return _test_problem(ref)
    if kind == "tool":
        return _tool_problem(ref, supports)
    return f"unknown kind of evidence {kind!r}"
