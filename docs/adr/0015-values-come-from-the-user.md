# ADR 0015 — Filter values are the user's words, read by code

- **Status:** Accepted
- **Date:** 2026-12-23
- **Issue:** #143
- **Spec sections:** §11.3, §11.6, §11.8, §11.10, §10.4 (D49)

## Context

A point of the question lattice is a skeleton: its filters are parameter slots, such as `Customer.region = ?`. No output of the §11.10 agents carried a value, although §11.5 shows "retail customers" becoming `c.segment = 'retail'`. Two consequences:

- Candidates could not be drawn from the lattice with a filter, because nothing could fill its slots.
- A value in the utterance was lost without a trace. "Revenue of EU customers" produced the same grounding as "revenue by region".

## Options

1. **The entity agent also returns values**: for each, the property, the comparison, the user's exact words and the value. Code checks the words and the value; the user sees the filter before anything runs.
2. Values are asked for after the user picks a candidate, one slot at a time.
3. A deterministic parser finds the values without a model.
4. The model writes the filter, and only its property names are checked.

## Decision

Option 1.

- `EntityResolutionResult.values` holds `ValueMention(ref, op, words, value)`. The field is required, so the agent states that there are none.
- The agent's output validator checks, for each value:
  - `ref` is a declared property;
  - the property's type admits `op` (§4.1);
  - `words` occur in the utterance, not inside a longer word or number;
  - `value` is what `words` say, as read by code for the declared type.
- An output that fails is sent back with the reason. Text the code cannot read, such as "two hundred" or "March 2024", is to be listed as unresolved, which asks the user. If the output is still invalid after the retry budget, the turn fails.
- A day alone against a `Timestamp` is accepted only with `>=` and `<`, where midnight is exact.
- Values travel in the grounding. A question that would not apply one of them is not offered, whatever the source of the questions.
- Every description drawn from the lattice states its filter, and says "no filter" when there is none.

`LatticeQuestionSpace` uses this to draw candidates from the lattice, and a skeleton is lowered to the plan IR through the mapping `M` (§2.6).

## Rationale

- Finding which words are a value, and of which property, is a language task. Reading `1,300` or `2024-03-01` is not, so code does it and the model's reading only has to agree.
- Option 2 asks again for something the user already said.
- Option 3 cannot tell that "retail" is a segment and not a store name.
- Option 4 allows an invented constant in a query that is otherwise valid.

## Consequences

- Two judgements stay with the model, and only the user can catch a mistake: the property and comparison chosen for the words, and whether words such as "active" mean true or false. The description shows both.
- A value the agent leaves out is not detected by code. The description then lacks that filter.
- A string filter uses the user's spelling, up to letter case. It is not compared with the data, so a value that does not exist gives an empty result, not an error.
- A question has one slot per property and operator, so "North or South" is refused, not turned into an impossible conjunction.
- The lattice space offers no refinements for `CLARIFY`, because a further filter would need a value the user has not given.
- Refused with a typed error for now: time windows and patterns, composed questions, constellations, versioned dimensions, and edges with a validity window.
