# ADR 0030 — A word left over does not take back a stated relation

- **Status:** Accepted
- **Date:** 2026-12-27
- **Issue:** #319
- **Spec sections:** §11.3, §12.2, §10.4 (D66)
- **Narrows:** [ADR 0029](0029-a-route-needs-words.md), the rule "one word left over keeps every route"

## Context

ADR 0029 sets aside two kinds of route: one through a type that no word names, and one that does not use a relation that the words state. It keeps both when a word of the question is left unexplained, because that word may state the longer route.

"What was the total revenue by month, going by the date on the order?" states `ordered_on` or `promised_on`. When the language model quotes "the date on the order" and leaves "going", the question was asked back with four dates. Two of them are the dates of the shipment and of the return, which are not on the order.

## Decision

- **A route that does not use a stated relation is never compared**, whether or not a word is left over. The answer names it and says why, as before.
- **A word left over still brings back a route through a type that no word names.** It may be the word that names it.
- **The word left over is still told**, in `unused_words`.

## Alternatives rejected

- **Add words such as "going" to the words that need no mention.** It repairs one phrase in one language.
- **Tell the language model to quote the whole phrase.** Code cannot check that it did.

## Consequences

- If the language model ties a relation to the wrong label, or misses one of two meanings, the right route is not compared even when a word is left over. Before, the word left over caused a question back. The answer names the route and the word.
- If a question states two relations and the language model reports one, the other word no longer causes a question back. "Ordered and returned", reported as `ordered_in` only, is answered from the orders, and "returned" is listed as unused.
- How often either happens is not known before a run with a real model.
