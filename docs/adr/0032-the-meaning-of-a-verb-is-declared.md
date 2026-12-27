# ADR 0032 — The meaning of a verb is declared, not taken from the language model

- **Status:** Accepted
- **Date:** 2026-12-27
- **Issue:** #325
- **Spec sections:** §2.6, §11.3, §12.2, §10.4 (D68)
- **Narrows:** [ADR 0030](0030-a-stated-relation-holds.md), the rule "a route that does not use a stated relation is never compared"

## Context

"How many units did each carrier handle?" can mean the units that a carrier carried or those that it scanned. The entity agent is asked for every declared relation that a word could mean. In a rehearsal with a real model it gave `carries` alone in every valid output, so the other route was set aside and the question was answered. The answer named the other route, but the two numbers differ, and D58 says that such a question is asked back.

ADR 0029 foresaw this and left its frequency to be measured. The model was wrong each time.

## Decision

- **A word excludes routes only if its meaning does not come from the language model alone.** That is so if it is the name of the relation ("carry" for `carries`), or if the schema declares it for the relation.
- **An edge type can declare `words`**, the user's words that state it besides its label. They fill `verb_terms` of §11.3. A word is declared for one relation only: one that could mean two is left out, and is asked back.
- **For any other word, every route is compared**, as when a word is left unexplained. The question is asked back if the answers differ.
- **A declared word is checked**: an agent that gives it another relation is asked again.
- **Words of the grammar alone**, such as "of", are not a relation with a hidden second meaning. They change nothing here. At first they still set aside the routes that did not use the relation that the model read into them. Since #353 code leaves such a relation out, unless the schema declares the words or they are the whole name of the relation.
- **Declared words are no part of `schema_version`.** They change how a question is read, never what a query means.

## Alternatives rejected

- **Compare the routes for every word that is not the name of a relation, with nothing declared.** The user who is asked and says "scan" is asked again, because "scan" is not the name of `reports` either. The conversation never ends.
- **Ask the language model about each other relation.** One more call for each, and the same model decides.
- **Keep the answer with its notice.** It chooses a reading for the user, against D58.

## Consequences

- The owner of a schema writes the words of each relation once. Without them, a verb that is not a name is asked back whenever the routes give different numbers, also when a person would find it clear.
- Forms of a word are compared by an English root ("scanned", "scans"). An irregular form, such as "sent" for `sends`, has to be declared.
- A language model that quotes the verb inside another term, "carrier handle" for a carrier, hides it: no relation is stated and no word is left over, so the question is answered.
- The name of a relation is trusted as before: if "ordered" could also mean another relation and the model leaves that out, the other one is set aside and named.
- A word that names a kind of record in the same question is not the name of a relation, although the roots are the same (#351): "the date on the order" does not state `ordered_on`, and "ordered" does. This rests on the agent naming the record.
