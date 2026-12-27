# ADR 0034 — An open question is kept as data

- **Status:** Accepted
- **Date:** 2026-12-27
- **Issue:** #330
- **Spec sections:** §12.2, §12.4, §10.4 (D70)
- **Extends:** [ADR 0024](0024-readings-are-compared-before-an-answer.md)

## Context

`dgm_query` asks back when a question has readings with different answers, or a term without a meaning. The next message reached the planner as text, beside the earlier messages. The planner had to write the whole question again, and five agents had to read it again.

With a real model that worked in 3 of 12 trials. The planner wrote the question in the words of the reading, and the reading of that text failed.

The system already knew all that was needed: the question, how it was read, and the readings that it had just shown.

## Decision

- **A question that is asked back is kept** as an `OpenQuestion`: the dataset, the text, what was asked, and either the term or the interpretation. It holds no rows and no query. The host passes `asked_back` of one turn as `open_question` of the next, as it does with the history.
- **A language model only says what the message does**: whether it answers, and which reading it means. Code writes the step, `dgm_query` with `continues` and `reading`. If the message does more than answer, it is planned as before.
- **Code continues the question with the user's own message.** A term is replaced by it, as in a session. A reading is built again from the interpretation that was kept, and it must have the same id, which is made from its query. No agent reads the question again.
- **A pick that the message does not bear out is refused**, and the user is asked again: if the message states a relation, by a word declared for it (D68), that other readings use and the picked one does not; if it names another function, as "the maximum" for a total; if it holds a number, such as a year, that no reading takes up; and if it picks none.
- **Asking again is not planned again.** Only the user can say what they mean.
- The answer says which question it continued and which reading was taken.

## Alternatives rejected

- **Let the planner fill in `continues`.** Measured: it named the right reading in its reasons and then wrote the question anew or planned nothing, in 12 of 12 trials. With the longer instructions it also refused a new question in 6 of 6.
- **Drop the numbers and functions that the picked reading lacks.** The user would get an answer to less than they said.
- **Match the message to the readings by code alone.** "The second one" and "those that delivered them" name no declared word.
- **Keep the query of each reading.** A host could then pass a query that nobody derived from a question.
- **Keep the session of the pipeline open.** It holds the dataset open between two messages.

## Consequences

- A turn after a question back has one more call to the model, and the reading agents are not called if a reading is picked.
- If the model of the data changed in between, the reading is not found and the call fails.
- Only the first question that a turn asks back is kept. If two steps of one plan ask, the second needs its own message.
- A question that lacks several terms is not kept: nobody can say which of them a message explains. The planner writes it again, as before.
- The cheaper forms that the gate offers (`CLARIFY`) are not continued yet.
- A wrong pick is possible if the message holds no declared word, and so is a filter in words that nobody notices ("only for lost parcels"). The answer always names the reading taken and its filter.
