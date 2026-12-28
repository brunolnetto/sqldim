# ADR 0038 — "The date on the order" is a date of the order

- **Status:** Accepted
- **Date:** 2026-12-27
- **Issue:** #364
- **Spec sections:** §12.2, §10.4 (D74)
- **Narrows:** [ADR 0030](0030-a-stated-relation-holds.md), the rule on a word left over

## Context

A word left over brings back every route through a type that no word names, because it may be the word that names it (D65, D66). A stated relation excludes such a route, but only if its words are the name of the relation or are declared for it (D68).

"What was the total revenue by month, going by the date on the order?" leaves "going" over and states no such relation. The question was asked back with four dates: the two of the order, and those of the shipment and of the return.

## Decision

- **"On" and "of" between the names of two records say that one belongs to the other.** A name is that of the node type, or a term that the entity agent mapped to a record of it.
- **A route that connects the two only through other records is then not a reading**, if at least one reading connects them by one edge. It is set aside whatever word is left over, and the answer names it.
- **The words do not choose between two edges.** An order has the day it was placed and the day it was promised for. Both stay, and the user is asked.
- **If no edge connects the two, nothing is set aside.**

This does not contradict D68. "On" and "of" still name no relation.

## Alternatives rejected

- **Add "going" to the words that need no mention.** D66 rejects it: it repairs one phrase.
- **Ask the language model what the word left over means.** Only the model would say that it means nothing, and by D68 that sets nothing aside.
- **Drop the rule on words left over.** "How many units did each carrier handle?" would be answered from the direct edge without asking.

## Consequences

- The two words are English. In another language, or in another phrase ("the order's date"), more routes are compared, never fewer.
- A question that joins two records in this way and means a longer route is answered from the direct edge. The answer names the route that was set aside.
