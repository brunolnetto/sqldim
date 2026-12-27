# ADR 0029 — A route is a reading only if the words support it

- **Status:** Accepted; the fourth rule is narrowed by [ADR 0030](0030-a-stated-relation-holds.md)
- **Date:** 2026-12-27
- **Issue:** #316
- **Spec sections:** §11.3, §11.6, §11.10, §12.2, §10.4 (D65)

## Context

Without a user, all readings of a question run and must agree (D58, ADR 0024). Every route between the types of the question counted as a reading. "What was the total revenue of each brand?" was therefore asked back: the model also connects a brand to an order line through its returns, and that gives another number. The question mentions no return.

Taking the shortest route is no solution. In "how many units did each carrier handle?", the carrier that scanned a parcel is reached by the longer route, and the question may well mean it.

## Decision

- **The entity agent quotes the words that state a relation**, with every declared relation that they could mean: "handle" is `carries` or `reports`. Code checks that the words are in the question and that the relations are declared.
- **The words support a route** if each type on the way is an anchor or is reached by a stated relation, and if the route uses every stated relation. A direct edge needs no words, because the question names both of its ends.
- **A route without support is not compared.** The answer names it and says what the words do not state.
- **One word left over keeps every route.** If the supported questions do not account for every word, the word may be the one that states the longer route. All routes are then compared, as before.
- **If no route is supported, all are compared.** If no route uses a stated relation, the question is refused as `UNSUPPORTED`.
- **With a user, nothing is hidden.** The supported questions come first in the list.

## Alternatives rejected

- **Take the direct edge, and disclose the others.** It is simpler, and it answers the question about carriers without asking. A wrong answer reported as a success is the failure that D58 exists to prevent.
- **Ask always, as before.** Most questions about a brand or a product would be asked back in a model with more than one fact.
- **Drop a route that does not use the stated relation without a word about it.** The meaning of a verb comes from the language model, which can be wrong. The user has to see what was left out.

## Consequences

- A language model that gives one meaning to a verb that has two hides the second from the comparison. The answer still names the route that was left out. How often this happens is not known before a run with a real model.
- A language model that leaves the verb out does no harm: the verb is a word left over, and the question is asked back.
- The words that need no mention are a list in English. In another language more words are left over, so more questions are asked back.
