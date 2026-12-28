"""The five specialist agents of §11.10.

Each takes :class:`DGMRuntime` as its dependency type and returns a typed
output.  What an agent names is checked against the runtime it was given:
an alias, property or key outside the declared schema is sent back to the
model, and after :data:`OUTPUT_RETRIES` attempts the node fails.
"""

from __future__ import annotations

import asyncio
import re
from dataclasses import dataclass
from typing import Any, NamedTuple, TypeVar

from pydantic_ai import Agent, ModelRetry, RunContext
from pydantic_ai.exceptions import ModelAPIError
from pydantic_ai.messages import RetryPromptPart, ToolReturnPart

from sqldim.core.query.dgm.model import PropType
from sqldim.core.query.dgm.nl.pipeline._errors import AgentTimeout, AgentUnavailable
from sqldim.core.query.dgm.nl.pipeline._runtime import DGMRuntime
from sqldim.core.query.dgm.nl.pipeline._schemas import (
    CandidateRankingResult,
    CompositionalDetectionResult,
    EntityResolutionResult,
    ExplanationRenderResult,
    PropRefModel,
    TemporalClassificationResult,
    ValueMention,
)
from sqldim.core.query.dgm.nl.pipeline._words import is_of_several_facts, says_something
from sqldim.core.query.dgm.runtime._compositions import join_questions
from sqldim.core.query.dgm.runtime._periods import period_words
from sqldim.core.query.dgm.runtime._relations import roots
from sqldim.core.query.dgm.runtime import (
    GroundedEntityRegistry,
    InexactValue,
    InvalidValue,
    NotConfigured,
    UnknownIdentifier,
    comparison_problem,
    function_problems,
    groups_by,
    may_rank,
    occurs,
    read_value,
    relation_problems,
    squash,
)

__all__ = ["AGENT_TIMEOUT_S", "OUTPUT_RETRIES", "NLAgents", "build_agents", "run_agent"]

AGENT_TIMEOUT_S: float = 30
OUTPUT_RETRIES = 2

Out = TypeVar("Out")
Ctx = RunContext[DGMRuntime]


@dataclass(frozen=True)
class NLAgents:
    """One agent per §11.2 task."""

    entity: Agent[DGMRuntime, EntityResolutionResult]
    temporal: Agent[DGMRuntime, TemporalClassificationResult]
    compositional: Agent[DGMRuntime, CompositionalDetectionResult]
    ranking: Agent[DGMRuntime, CandidateRankingResult]
    explanation: Agent[DGMRuntime, ExplanationRenderResult]


async def run_agent(
    agent: Agent[DGMRuntime, Out], prompt: str, runtime: DGMRuntime, timeout_s: float
) -> Out:
    """One awaited agent call; a timeout or an unreachable model fails the step."""
    try:
        result = await asyncio.wait_for(agent.run(prompt, deps=runtime), timeout_s)
    except TimeoutError as exc:
        raise AgentTimeout(f"no answer from the agent within {timeout_s}s") from exc
    except ModelAPIError as exc:
        raise AgentUnavailable(str(exc)) from exc
    return result.output


# ---------------------------------------------------------------------------
# Closed vocabulary (§11.8)
# ---------------------------------------------------------------------------


def _declared_refs(reg: GroundedEntityRegistry) -> set[str]:
    """``alias.prop`` for every bound alias."""
    return {p for t in set(reg.alias_types.values()) for p in reg.prop_refs(t)}


def _undeclared(reg: GroundedEntityRegistry, refs: list[PropRefModel]) -> list[str]:
    known = _declared_refs(reg)
    return [str(r) for r in refs if str(r) not in known]


def _declared_type(reg: GroundedEntityRegistry, ref: PropRefModel) -> PropType:
    node = reg.vocab.model.node(reg.alias_types[ref.alias])
    assert node is not None
    return node.properties[ref.prop]


class _Values(NamedTuple):
    """The values of an output: read, wrong, and stated but not exact."""

    read: list[ValueMention]
    problems: list[str]
    inexact: list[str]


def _read_values(ctx: Ctx, mentions: list[ValueMention]) -> _Values:
    """Each value as its words state it, and what is wrong with the others.

    Words that are read rightly and are not exact, such as "to 2024-07-01" for an
    instant, are the user's to make clear: the agent has nothing to correct.
    """
    found = _Values([], [], [])
    said = str(ctx.prompt or "")
    for m in mentions:
        if _undeclared(ctx.deps.entity_registry, [m.ref]):
            continue  # reported with the other references
        declared = _declared_type(ctx.deps.entity_registry, m.ref)
        wrong = comparison_problem(declared, m.op, m.words, m.comparison, said)
        try:
            value = read_value(declared, m.op, m.words, m.value, said)
        except InvalidValue as exc:
            if isinstance(exc, InexactValue) and not wrong:
                found.inexact.append(m.words)
            else:
                found.problems.append(f"{m.ref}: {wrong or exc}")
            continue
        if wrong:
            found.problems.append(f"{m.ref}: {wrong}")
        found.read.append(m.model_copy(update={"value": value}))
    return found


def _function_problems(ctx: Ctx, out: EntityResolutionResult) -> list[str]:
    """A function the words do not state, or one that was left out.

    With an unresolved term no question is built, so there is nothing to check.
    """
    if out.unresolved:
        return []
    reg = ctx.deps.entity_registry
    # the words of a map given the wrong way round are quoted too: it is sent
    # back for that, not for leaving them out
    known = _declared_refs(reg) | set(reg.alias_types)
    given = (*out.prop_terms.values(), *out.node_aliases.values())
    values = (v.words for v in out.values)
    turned = (w for w in given if w not in known)
    quoted = (*out.prop_terms, *out.node_aliases, *values, *turned)
    stated = [(f.fn, f.words) for f in out.functions]
    terms = reg.agg_terms
    return function_problems(str(ctx.prompt or ""), stated, quoted, terms)


def _relation_problems(ctx: Ctx, out: EntityResolutionResult) -> list[str]:
    """A relation that is not declared or that no word states."""
    reg = ctx.deps.entity_registry
    declared = {label for _, label, _ in reg.relations}
    stated = [(r.labels, r.words) for r in out.relations]
    return relation_problems(str(ctx.prompt or ""), stated, declared, reg.verb_terms)


def _turned(given: dict[str, str], known: set[str]) -> dict[str, str]:
    """The entries of a map with the reference where the words belong, corrected."""
    return {v: k for k, v in given.items() if k in known and v not in known}


def _echoes(given: dict[str, str], known: set[str]) -> dict[str, str]:
    """The entries that map the user's words to themselves, or to nothing."""
    same = {w: r for w, r in given.items() if squash(r) in ("", squash(w))}
    return {w: r for w, r in same.items() if r not in known}


def _without_empty_entries(
    reg: GroundedEntityRegistry, out: EntityResolutionResult
) -> EntityResolutionResult:
    """*out* without the entries that say only what another field says already, and
    without the relations that no word states ("by").

    That is an entry whose words are unresolved too, and one in the wrong map that
    the right one has as well.
    """
    asked = set(map(squash, out.unresolved))
    refs, aliases = _declared_refs(reg), set(reg.alias_types)

    def kept(
        given: dict[str, str], other: dict[str, str], misplaced: set[str]
    ) -> dict[str, str]:
        empty = {w for w in _echoes(given, refs | aliases) if squash(w) in asked}
        twice = {w for w, r in given.items() if r in misplaced and other.get(w) == r}
        return {w: r for w, r in given.items() if w not in empty | twice}

    parts = {
        "prop_terms": kept(out.prop_terms, out.node_aliases, aliases),
        "node_aliases": kept(out.node_aliases, out.prop_terms, refs),
        "relations": [r for r in out.relations if says_something(r, reg.verb_terms)],
    }
    return out.model_copy(update=parts)


def _unknown_refs(
    reg: GroundedEntityRegistry, out: EntityResolutionResult
) -> list[str]:
    """Every property and alias that the result names and that is not declared."""
    refs = [
        *out.resolved,
        *(m.ref for m in out.values),
        *(PropRefModel(alias=f.alias, prop=f.prop) for f in out.functions if f.prop),
    ]
    known = _declared_refs(reg)
    aliases = {f.alias for f in out.functions} | set(out.node_aliases.values())
    unknown = [
        *_undeclared(reg, refs),
        *(r for r in out.prop_terms.values() if r not in known),
        *sorted(aliases - set(reg.alias_types)),
    ]
    return list(dict.fromkeys(unknown))


_LISTED = "the declared properties of these records are"


def _split(ref: str) -> tuple[str, str]:
    """Its alias and its property; a name alone may be either."""
    alias, _, prop = ref.partition(".")
    return alias, squash(prop or alias)


def _declared_instead(reg: GroundedEntityRegistry, unknown: list[str]) -> str:
    """What the records of the *unknown* names have, and who has a property of that
    name.  Code only lists them: which one is meant, if any, is for the agent."""
    owners, names = map(set, zip(*map(_split, unknown), strict=True))
    refs = sorted(_declared_refs(reg))
    own = [r for r in refs if _split(r)[0] in owners]
    same = [r for r in refs if _split(r)[1] in names and r not in own]
    strange = not same and owners - set(reg.alias_types)
    told = (
        (own, f"{_LISTED} {own}"),
        (same, f"of that name there is {same}"),
        (strange, f"the aliases are {sorted(reg.alias_types)}"),
    )
    return "; ".join(text for found, text in told if found)


def _reference_problems(
    reg: GroundedEntityRegistry, out: EntityResolutionResult
) -> list[str]:
    """What stands in the wrong place of the two maps, and what is not declared."""
    refs, aliases = _declared_refs(reg), set(reg.alias_types)
    terms = _turned(out.prop_terms, refs)
    nodes = _turned(out.node_aliases, aliases)
    kinds = {w: a for w, a in out.prop_terms.items() if a in aliases}
    props = {w: r for w, r in out.node_aliases.items() if r in refs}
    echoes = _echoes({**out.prop_terms, **out.node_aliases}, refs | aliases)
    turned = "is the wrong way round: the user's words come first and"
    told = (
        (terms, f"prop_terms {turned} alias.prop second, so write {terms}"),
        (nodes, f"node_aliases {turned} an alias second, so write {nodes}"),
        (kinds, f"{kinds} are kinds of records: move them to node_aliases"),
        (props, f"{props} are properties: move them to prop_terms"),
        (
            echoes,
            f"{list(echoes)} stand for themselves: give what the tools return for "
            "them, or leave the entry out and list the words as unresolved",
        ),
    )
    problems = [problem for found, problem in told if found]
    explained = {*terms, *nodes, *kinds.values(), *props.values(), *echoes.values()}
    if left := [u for u in _unknown_refs(reg, out) if u not in explained]:
        problems.append(
            f"{left} are not declared: {_declared_instead(reg, left)}. Use one of "
            "these if it is what the user's words mean. If none is, list the words as "
            "unresolved, and in no other field"
        )
    return problems


_LOOK_UP = (
    "Look up what the kinds of records have with get_valid_prop_refs before you list "
    "a term as unresolved"
)


def _told(ctx: Ctx, text: str) -> bool:
    """Whether the model was sent back with *text* before in this question."""
    parts = [part for message in ctx.messages for part in message.parts]
    return any(isinstance(p, RetryPromptPart) and text in str(p.content) for p in parts)


def _given_up(ctx: Ctx, out: EntityResolutionResult) -> list[str]:
    """The terms left unresolved without looking any property up.

    It is said once: a model that insists has its terms asked back to the user.
    """
    parts = [part for message in ctx.messages for part in message.parts]
    looked = any(
        isinstance(p, ToolReturnPart) and p.tool_name == get_valid_prop_refs.__name__
        for p in parts
    )
    looked = looked or _told(ctx, _LOOK_UP) or _told(ctx, _LISTED)
    if looked or not out.unresolved:
        return []
    return [f"no property was looked up for {out.unresolved}"]


_USED = (
    "A word that a function uses is not unresolved: take it out of one of the two. If "
    "it only ranks or picks results, it is no function"
)


def _ranking_words(ctx: Ctx, out: EntityResolutionResult) -> list[str]:
    """The words of a MIN or MAX that may pick one of the results instead.

    "Which shop has the highest sales" groups by the shop and names no group: it is
    not known that the highest of each shop is wanted, so the user is asked.
    """
    measured = {f"{f.alias}.{f.prop}" for f in out.functions}
    if {str(r) for r in out.resolved} <= measured:
        return []  # one value for everything: there is nothing to rank
    stated = [(f.fn, f.words) for f in out.functions]
    return may_rank(str(ctx.prompt or ""), stated)


_GROUPED = (
    "List the property that names each of them in resolved, or list the words as "
    "unresolved"
)


def _without_key(ctx: Ctx, out: EntityResolutionResult) -> list[str]:
    """The terms that the result is grouped by, "each product", with no key for them.

    A record that a value picks, as in "sold by the carrier Fast", or that a function
    is over, as in "the cost per parcel", is no grouping.
    """
    if not out.functions:
        return []
    used: list[Any] = [*out.resolved, *(v.ref for v in out.values), *out.functions]
    known = {name for r in used for name in (r.alias, f"{r.alias}.{r.prop}")}
    text, terms = str(ctx.prompt or ""), {**out.prop_terms, **out.node_aliases}
    return [w for w, ref in terms.items() if ref not in known and groups_by(text, w)]


def _ungrouped(ctx: Ctx, out: EntityResolutionResult) -> list[str]:
    """It is said once: a model that insists has the terms asked back to the user."""
    terms = [] if out.unresolved or _told(ctx, _GROUPED) else _without_key(ctx, out)
    return [f"the result is grouped by {terms}"] if terms else []


_NAMED = (
    "Use the property of that name if it is what the user means, or list the words as "
    "unresolved"
)


def _name(text: str) -> set[str]:
    """The words of a declared name: ``unit_price``, ``OrderLine``."""
    return roots(re.sub(r"_|(?<=[a-z0-9])(?=[A-Z])", " ", text))


def _misnamed(
    reg: GroundedEntityRegistry, out: EntityResolutionResult
) -> dict[str, list[str]]:
    """The terms that are the name of a property and were read as one of another
    name, each with the properties of its name.

    "Region" read as the name of the records Region is no mistake.
    """
    names = {r: _name(r.partition(".")[2]) for r in sorted(_declared_refs(reg))}
    found = {}
    for words, ref in out.prop_terms.items():
        said = roots(words)
        same = [r for r, name in names.items() if name == said]
        kind = reg.alias_types.get(ref.partition(".")[0], "")
        if same and said not in (names.get(ref, said), _name(kind)):
            found[words] = same
    return found


def _renamed(ctx: Ctx, out: EntityResolutionResult) -> list[str]:
    """It is said once: a model that insists has the terms asked back to the user."""
    found = {} if _told(ctx, _NAMED) else _misnamed(ctx.deps.entity_registry, out)
    return [
        f"{words!r} is the name of {same}, not of {out.prop_terms[words]}"
        for words, same in found.items()
    ]


def _contradictions(ctx: Ctx, out: EntityResolutionResult) -> list[str]:
    """The terms that a function uses and that are unresolved too.  It is said once:
    a model that insists has them asked back to the user."""
    doubtful = _ranking_words(ctx, out)
    said = [f.words for f in out.functions if f.words not in doubtful]
    both = [t for t in out.unresolved if any(occurs(t, w) for w in said)]
    if not both or _told(ctx, _USED):
        return []
    return [f"{both} are used in functions and listed as unresolved"]


def _shared_measures(ctx: Ctx, out: EntityResolutionResult) -> list[str]:
    """The words for a measure that several facts have, if none says which one."""
    reg = ctx.deps.entity_registry
    kinds = reg.alias_types
    facts = {kinds[f.alias] for f in out.functions}
    used = [*out.resolved, *(v.ref for v in out.values)]
    beside = {kinds[r.alias] for r in used} - facts
    measured = dict.fromkeys((kinds[f.alias], f.prop) for f in out.functions if f.prop)
    text, model = str(ctx.prompt or ""), reg.vocab.model
    return [
        prop.replace("_", " ")
        for fact, prop in measured
        if is_of_several_facts(text, model, (fact, prop), beside, reg.verb_terms)
    ]


def _declared_entities(ctx: Ctx, out: EntityResolutionResult) -> EntityResolutionResult:
    """Send back an output with every problem that it has, each with its remedy."""
    out = _without_empty_entries(ctx.deps.entity_registry, out)
    values = _read_values(ctx, out.values)
    advice = {
        "Quote the user's exact words for a value and keep the comparison that they "
        "state. If that is not accepted, leave the value out and list its words as "
        "unresolved": values.problems,
        "State it in functions, or quote it in the term it belongs to, or list it as "
        "unresolved": _function_problems(ctx, out),
        "Quote the user's exact words for a relation and give the label alone, such as "
        "'ships', or leave the relation out": _relation_problems(ctx, out),
        _LOOK_UP: _given_up(ctx, out),
        _USED: _contradictions(ctx, out),
        _GROUPED: _ungrouped(ctx, out),
        _NAMED: _renamed(ctx, out),
    }
    problems = _reference_problems(ctx.deps.entity_registry, out)
    problems += [f"{'; '.join(p)}. {remedy}" for remedy, p in advice.items() if p]
    if problems:
        raise ModelRetry(". ".join(problems))
    asked = [*out.unresolved, *values.inexact]
    doubted = [
        *_ranking_words(ctx, out),
        *_shared_measures(ctx, out),
        *_without_key(ctx, out),
        *_misnamed(ctx.deps.entity_registry, out),
    ]
    asked += [w for w in doubted if not any(occurs(t, w) for t in asked)]
    unresolved = list(dict.fromkeys(asked))
    return out.model_copy(update={"values": values.read, "unresolved": unresolved})


_ONE_QUESTION = (
    "If the user asks one question, leave operation and join_key null: a filter, a "
    "grouping or a relation such as 'that left' is part of the same question"
)


def _quoted_join(
    ctx: Ctx, out: CompositionalDetectionResult
) -> CompositionalDetectionResult:
    """Send back a composition that no word of the question states.

    Words that code does not know are questioned once: an agent that quotes them
    again is believed, and the question is refused and not cut short.
    """
    if out.operation is None:
        return out
    if not occurs(out.words, str(ctx.prompt or "")):
        raise ModelRetry(
            f"words: {out.words!r} does not occur in the utterance. Quote the user's "
            f"exact words that join two questions. {_ONE_QUESTION}"
        )
    parts = [part for message in ctx.messages for part in message.parts]
    told = any(
        isinstance(p, RetryPromptPart) and _ONE_QUESTION in str(p.content)
        for p in parts
    )
    if not told and not join_questions(out.words):
        raise ModelRetry(f"{out.words!r} joins no two questions. {_ONE_QUESTION}")
    return out


def _declared_key(
    ctx: Ctx, out: CompositionalDetectionResult
) -> CompositionalDetectionResult:
    refs = [] if out.join_key is None else [out.join_key]
    if _undeclared(ctx.deps.entity_registry, refs):
        raise ModelRetry(f"join_key {out.join_key} is not a declared property")
    return out


def _quoted_time(
    ctx: Ctx, out: TemporalClassificationResult
) -> TemporalClassificationResult:
    """Send back words that are not in the question, and a period without any."""
    needed = period_words(out) or out.words
    if needed and not occurs(out.words, str(ctx.prompt or "")):
        raise ModelRetry(
            f"words: {out.words!r} does not occur in the utterance. Quote the user's "
            "exact words for the time"
        )
    return out


_NUMBER = re.compile(r"\d+(?:[.,]\d+)*")


def _numbers(text: str) -> dict[str, set[str]]:
    """Each number of *text* as written, with the ways to read it.

    The last separator starts the decimals.  Groups of three digits may instead
    be thousands, so ``1,234`` is 1.234 or 1234, but ``12.5`` is never 125.
    """

    def plain(whole: str, decimals: str = "") -> str:
        return f"{whole.lstrip('0') or '0'}.{decimals}".rstrip("0").rstrip(".")

    read = {}
    for n in _NUMBER.findall(text):
        first, *rest = re.split("[.,]", n)
        ways = {plain("".join([first, *rest[:-1]]), "".join(rest[-1:]))}
        if all(len(group) == 3 for group in rest):
            ways.add("".join([first, *rest]).lstrip("0") or "0")
        read[n] = ways
    return read


def _only_supplied_numbers(
    ctx: Ctx, out: ExplanationRenderResult
) -> ExplanationRenderResult:
    """Send back an explanation with a number that the facts do not have.

    The agent is not given the rows, so such a number is not from the query.
    """
    supplied = set().union(*_numbers(str(ctx.prompt or "")).values())
    said = _numbers(out.explanation)
    invented = [n for n, ways in said.items() if not ways & supplied]
    if invented:
        raise ModelRetry(
            f"{', '.join(invented)} is not in the supplied facts; you were not given "
            "the rows, so do not state their values"
        )
    return out


def _known_types(ctx: Ctx, exc: UnknownIdentifier) -> ModelRetry:
    return ModelRetry(f"{exc}; declared: {sorted(ctx.deps.schema.node_types)}")


def _declared_aliases(ctx: Ctx) -> str:
    """The node types the tools can be asked about, each with its alias."""
    bound = sorted(ctx.deps.entity_registry.alias_types.items())
    return "Declared aliases: " + ", ".join(f"{a} ({t})" for a, t in bound) + "."


def _declared_relations(ctx: Ctx) -> str:
    """Every relation that the user's words could mean, with its two ends."""
    reg = ctx.deps.entity_registry
    words: dict[str, list[str]] = {}
    for word, label in reg.verb_terms.items():
        words.setdefault(label, []).append(repr(word))
    also = {label: f", also said {' or '.join(ws)}" for label, ws in words.items()}
    told = ", ".join(
        f"{label} ({a} to {b}{also.get(label, '')})" for a, label, b in reg.relations
    )
    return f"Declared relations, each as its label and its two ends: {told}."


def _type_of(ctx: Ctx, name: str) -> str:
    """The node type that *name* is, or that it is an alias of."""
    return ctx.deps.entity_registry.alias_types.get(name, name)


def get_valid_prop_refs(ctx: Ctx, node_type: str) -> list[str]:
    """Every valid 'alias.prop' of a node type, given by its name or its alias."""
    try:
        return ctx.deps.entity_registry.prop_refs(_type_of(ctx, node_type))
    except UnknownIdentifier as exc:
        raise _known_types(ctx, exc) from exc


def get_value_type(ctx: Ctx, alias: str, prop: str) -> str:
    """The declared type of alias.prop, with its allowed values if it lists them."""
    ref = PropRefModel(alias=alias, prop=prop)
    if _undeclared(ctx.deps.entity_registry, [ref]):
        raise ModelRetry(f"{ref} is not a declared property")
    return str(_declared_type(ctx.deps.entity_registry, ref))


def get_verb_labels(ctx: Ctx, from_type: str, to_type: str) -> list[str]:
    """Verb labels of the edges declared from one node type to another."""
    pair = (_type_of(ctx, from_type), _type_of(ctx, to_type))
    try:
        return list(ctx.deps.entity_registry.verb_labels[pair])
    except UnknownIdentifier as exc:
        raise _known_types(ctx, exc) from exc


# ---------------------------------------------------------------------------
# Construction
# ---------------------------------------------------------------------------

_ENTITY = (
    "Map natural language terms to DGM PropRef values. "
    "Use get_valid_prop_refs to check what exists. "
    "Only return PropRef values the tool confirms. "
    "Put a value the user states for a property (a filter) in values: the "
    "property, the comparison, the user's exact words for the value alone and for "
    "the comparison, and the value they mean; get_value_type says what the "
    "property takes. "
    "Never supply a value the user did not state. "
    "List a property in resolved only if it is measured or grouped by, not "
    "because it is filtered. "
    "Give the user's words for each property in prop_terms. "
    "Put a function the user states in functions: SUM, AVG, MIN or MAX with the "
    "property it is computed over, or COUNT with the alias of the records "
    "counted, and the user's exact words for the function alone. "
    "Never supply a function the user did not state. "
    "Put a word that says how two kinds of records are connected, such as "
    "'handled', in relations: the user's exact words, and in labels every "
    "declared relation they could mean, not only the likeliest. "
    "Never supply a relation the user did not state. "
    "A word such as 'highest' that ranks the results, as in 'which shop has the "
    "highest sales', is not a function: list it as unresolved. In 'the highest sale "
    "of each shop' it is MAX. "
    "Mark anything not found as unresolved — do not guess."
)
_TEMPORAL = (
    "Classify temporal intent. Map to exactly one of: mode, property_ or "
    "window_type. PERIOD is a stretch of time that the user names, with dates "
    "('from March to May') or without ('in the period'). Give the user's exact "
    "words for it in words. Words that only group the result, such as 'by month' or "
    "'per year', are no temporal intent. If there is none, leave all of them "
    "null with confidence 0."
)
_COMPOSITIONAL = (
    "Detect multi-question composition. UNION='or'; INTERSECT='and both'; "
    "JOIN='compared to/alongside' (give its join_key); CHAIN='then/among those'. "
    "Give the user's exact words that join the questions in words. "
    "Leave operation null for atomic questions: one with a filter, a grouping or a "
    "relation, such as 'the total of what each shop sold in Lyon', is atomic."
)
_RANKING = (
    "Order the provided candidate ids by linguistic proximity to the utterance. "
    "Return every id exactly once. Do not add or remove ids. "
    "Assign one confidence score in [0,1] per id."
)
_EXPLANATION = (
    "Render the supplied facts about a query as natural language (2-4 sentences). "
    "State only what the supplied facts say: do not claim that a job was queued "
    "unless a job ticket is present, or that a result exists unless one is "
    "supplied. You are not given the rows: never state a value of the result. "
    "Repeat every warning. If there is an error, say what failed; if "
    "terms are unresolved, ask the user what they mean. If a part is missing, ask "
    "for it."
)


def _agent(model: Any, output: type[Out], text: str) -> Agent[DGMRuntime, Out]:
    return Agent(
        model,
        deps_type=DGMRuntime,
        output_type=output,
        instructions=text,
        output_retries=OUTPUT_RETRIES,
    )


def build_agents(model: Any) -> NLAgents:
    """The five agents on *model*; there is no default model (D42)."""
    if model is None:
        raise NotConfigured("the NL pipeline needs a model for its five agents")
    entity = _agent(model, EntityResolutionResult, _ENTITY)
    entity.instructions(_declared_aliases)
    entity.instructions(_declared_relations)
    entity.tool(get_valid_prop_refs)
    entity.tool(get_value_type)
    entity.tool(get_verb_labels)
    entity.output_validator(_declared_entities)
    compositional = _agent(model, CompositionalDetectionResult, _COMPOSITIONAL)
    compositional.output_validator(_quoted_join)
    compositional.output_validator(_declared_key)
    temporal = _agent(model, TemporalClassificationResult, _TEMPORAL)
    temporal.output_validator(_quoted_time)
    explanation = _agent(model, ExplanationRenderResult, _EXPLANATION)
    explanation.output_validator(_only_supplied_numbers)
    return NLAgents(
        entity=entity,
        temporal=temporal,
        compositional=compositional,
        ranking=_agent(model, CandidateRankingResult, _RANKING),
        explanation=explanation,
    )
