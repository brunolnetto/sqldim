# ADR 0035 — A composed question quotes the words that join it

- **Status:** Accepted
- **Date:** 2026-12-27
- **Issue:** #338
- **Spec sections:** §11.4, §11.10, §10.4 (D71)
- **Extends:** [ADR 0033](0033-the-words-state-the-comparison.md)

## Context

The compositional agent says whether a question is two questions, and a composed question is refused: its parts have to be asked one at a time. Its answer had an operation and a confidence, and nothing checked it. In a rehearsal with a real model it was the largest group of failures: "What was the total freight cost of the parcels that left the Main warehouse?" was read as an `INTERSECT` with confidence 1. A filter, a grouping and a relation were each taken for a second question.

## Decision

- **The agent quotes the user's words that join the questions**, in a field `words`. They have to be in the question.
- **Code checks that they can join two questions**: "and", "or", "then", "compared to" and others on a list.
- **Words that are not on the list are questioned once.** The agent is told what is not a second question. If it quotes them again it is believed, and the question is refused.
- **The instruction gives an example of a simple question** that has a filter, a grouping and a relation.

## Alternatives rejected

- **The instruction alone.** With this model it is most of the gain, but nothing checks the answer of another model.
- **Code decides alone, by the list.** A question composed in words that are not on the list would be answered in part.
- **Drop the agent.** "Main or Port" would then be read as a question about one of the two, or about both at once.

## Consequences

- A simple question costs at most one more call, when the agent is wrong the first time.
- "And" also joins two dates or two measures. The agent decides about those, as before.
- The list is English. In another language a composed question costs one more call, and is still refused.
- An operation `JOIN` still needs its key, and an agent that finds none ends the question with `AGENT_OUTPUT`, as before.
