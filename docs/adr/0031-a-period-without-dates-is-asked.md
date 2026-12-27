# ADR 0031 — A period without dates is asked

- **Status:** Accepted
- **Date:** 2026-12-27
- **Issue:** #320
- **Spec sections:** §11.2, §11.3, §11.10, §10.4 (D67)

## Context

"Total revenue in the period" names a period and gives no dates. The contract calls it `underspecified`: a period is never a default. The runtime had no place for a part that is named and has no value. The user was told that "the period" is not in the data, or that a window is not supported, or was asked about something else.

## Decision

- **The temporal agent quotes the words of the time** it classifies. Code checks that they are in the question, as it does for a value.
- **Code decides whether a period has dates.** It has them if one property is held between two dates, or at one. The dates are values that the entity agent quotes and code reads (ADR 0015), and they stand inside the words of the period. A date elsewhere in the question is about something else.
- **A period without dates ends as `UNDERSPECIFIED`** with `missing = ["period"]`, and the message gives the form that is accepted: "from 2024-04-01 and before 2024-07-01".
- **With a user, the turn waits for the dates.** They take the place of the words, and the question is read again (D59). The node `term_clarification` asks both kinds of question.
- **A period with dates is answered.** Its dates are filters, and the description of the question names them. Before, a period was refused also when its dates were stated.

## Alternatives rejected

- **A list of missing parts in the grounding** (period, value, number of rows). It covers more, and it changes the schema and the prompt of the entity agent. Nothing measured asks for it yet.
- **Change the message only.** The outcome would still be `uninterpretable`, which means that a word has no counterpart in the model.
- **Turn "April to June 2024" into dates.** It is how people reply, and it is a separate decision: it needs rules for the last day, the year that is left out and the fiscal calendar.

## Consequences

- If the temporal agent does not report the period, nothing is asked about it. The word "period" is then left over: it is listed as unused, or other routes are compared (D65).
- If the entity agent also lists the period as unknown and a user is there, the user is asked what the word means, before the time is read. Without a user, the period is what is missing.
- An end that is given as a whole day with "to" is still not accepted for an instant, because it is not exact. The message says which form is.
