# Interpretation contract

This page defines what the system owes to a question in words: how a reading is
described, when it may run, and what is said when it may not (issue #215,
AB-13.2). It uses the terms of the
[benchmark protocol](dgm-benchmark.md#questions-in-words) and the findings of the
[audit](nl-interpretation-audit.md).

It is a contract, not a description of the code. [What exists today](#what-exists-today)
says which parts are met. It names no language model: any program that fills the
fields below can be used.

| Question | Where |
|---|---|
| What is known about a reading? | [A reading](#a-reading) |
| How can a question end? | [Outcomes](#outcomes) |
| When does a query run? | [Policy](#policy) |
| What may the system assume? | [Defaults](#defaults) |
| What does it ask, and what does it disclose? | [What the user is told](#what-the-user-is-told) |
| How does this look on real questions? | [Examples](#examples) |

## Four separate judgements

| Judgement | Question | Decided by |
|---|---|---|
| **valid** | does the query break a rule of the specification? | code, from the model |
| **admissible** | do the words allow this query? | the language model proposes, code checks what it can, and the user decides |
| **sufficient** | is every parameter known? | code |
| **correct** | is the answer right for the query? | the runtime and its tests |

None of them implies another. A rank or a confidence is none of the four: it only
orders the options that are shown.

## A reading

| Field | Content |
|---|---|
| `query` | the formal query, as `(q, π)` of §8.15 |
| `words` | for each part of the query (type, property, function, value, relation), the words of the user behind it, or “not stated” |
| `parameters` | the value of each slot, and where it came from: this question, an earlier one, or a default |
| `missing` | the slots that have no value |
| `assumed` | every part that the words do not state, with the default that filled it |
| `violates` | the rule that the query breaks, if it breaks one |

The question as a whole also has `unused`: the words that no reading uses. Code
computes it from `words`. The language model is not asked to confess it.

A reading with `violates` is not offered, but it is kept: it is the reason for a
refusal.

## Outcomes

The first row that applies decides.

| Condition | Outcome | What happens |
|---|---|---|
| a word that matters has no counterpart in the model | `uninterpretable` | name the word and ask what it means |
| no reading is admissible, and one breaks a rule | `rejected` | name the rule. Another query is never run in its place |
| no admissible reading is sufficient | `underspecified` | ask for what is missing |
| one admissible reading, and it is sufficient | runs | answer, with the reading |
| several admissible readings, all sufficient, same answer | runs | answer, and say that the readings agree |
| several admissible readings, anything else | `ambiguous` | ask which one |

Two more outcomes concern the system and not the question:

- `unsupported`: the reading is valid, and the runtime cannot run it. If another
  reading can run, the outcome is still `ambiguous`, because the two cannot be
  compared.
- `inconclusive`: a step was not carried out before the readings were known, for
  example because the language model could not be reached. A stage that did its
  work and broke is an error of that stage, and not this.

An answer to a question back adds to the same question. It does not start
another one.

## Policy

**With a user present**, nothing runs before the user picks. This is what
`sqldim nl ask` does. The list says in what the readings differ.

**Without a user** (`dgm_query`, and so the supervisor), the readings are compared
(D58, [ADR 0024](../adr/0024-readings-are-compared-before-an-answer.md)):

1. Collect every admissible reading. If the search stopped at a limit, ask. A
   route that [the words do not support](#a-relation-needs-words) is left out.
2. If one lacks a parameter or cannot be run, ask.
3. Add the estimated costs. If the sum does not fit the budget of the call, or if
   one reading would have to be approximated or queued, ask. Nothing has run yet.
4. Run them all and compare the answers.
5. If all agree, return the answer and say that they do. If not, ask, and show
   the readings.

Two answers are equal when they have the same grouping columns and the same rows.
The order of rows does not count, unless the question asks for one. Whole numbers,
decimals, dates and text must be identical. Floating-point numbers may differ by
one part in 10⁹, because the same sum can be added in another order.

Agreement is a fact about today's data. It is not stored as if the readings meant
the same.

### A relation needs words

Two types are often connected in more than one way. The words decide which ways
are readings (D65, [ADR 0029](../adr/0029-a-route-needs-words.md)):

| The route | Is it a reading? |
|---|---|
| a direct relation between two types that the question names | yes |
| goes through a third type, and words of the question state that relation | yes |
| goes through a third type that no word is about | no. It is not compared, and the answer names it |
| does not use a relation that the words state | no. The same, if the meaning of the words is known |

If the readings do not account for every word, the word left over may name the third
type. Then the routes of the third row are compared too, and so they are if no route
is supported. Those of the last row are not: a word that is left over does not take
back a relation that the words state (D66,
[ADR 0030](../adr/0030-a-stated-relation-holds.md)). The answer lists the word left
over.

A detour does not come back either if the text joins the two records itself. "The date on
the order" is a date that an edge connects to the order, and no date of a shipment (D74,
[ADR 0038](../adr/0038-a-record-of-another-record.md)). Which of the dates of the order is
meant is still asked.

The meaning of the words is known if they are the name of the relation (“carry”
for `carries`) or if the schema declares them for it (“scan” for `reports`). The
meaning of any other word comes from the language model alone, which may leave out a
second one. Every route is then compared (D68,
[ADR 0032](../adr/0032-the-meaning-of-a-verb-is-declared.md)).

“Revenue of each brand” is therefore answered from the orders, although a brand
also leads to an order through its returns. “Units that each carrier handled” is
asked back: “handled” can mean carried or scanned. “Revenue by month, going by the
date on the order” is asked back with two dates, ordered and promised. The dates of
its shipments and returns are not on the order, although “going” explains nothing.

With a user, the routes that the words support come first, and all are listed.

## Defaults

A default fills a part that the user did not state. It can be used only if it is
on this list, and the answer always names it. A part that a default fills has one
reading: what the default leaves out is not compared, and the notice tells the
user how to ask for it.

| Default | State |
|---|---|
| no filter, when no value is stated | in use. The description says “no filter” |
| the total, when no function is stated and the measure can be summed (`ADDITIVE`) | in use without a user (D58). A user picks the function from the options |

Without the second one, “revenue by region” would be ambiguous: the total and the
average differ on almost any data, so the system would ask each time. It does not
apply to a price or to a stock level, where the words must say what is meant. The
risk is that someone who wanted the average does not read the notice.

These are never defaults: a period, a value, a relation between two types, a
number of rows, and the meaning of “last” or “recent”.

## What the user is told

**A question back** (`clarification`) has:

| Field | Content |
|---|---|
| `reason` | the answers differ, not every reading could be compared, a parameter is missing, a word is unknown, or the cost is too high |
| `about` | the one part that is asked: a function, a relation, a grouping, a value, a period or a word |
| `options` | the readings, each with its description, or none if the answer is free text |

It asks for one part at a time. If the readings differ in several, it asks for the
part that leaves the fewest readings in the worst case. Ties follow the order of
the table above.

**An answer** discloses the reading taken, every entry of `assumed`, the words in
`unused`, whether other readings exist and whether they agree, and the routes that
the words do not support.

## Examples

The questions are about the [reference model](dgm-benchmark-model.md). The outcome
is computed from the readings, by the schema of the benchmark. They show what the
contract asks for, not what the system does today. The answers are invented: only whether two of them
are equal matters here.

<!-- BEGIN GENERATED: tests/dgm_ab/interpretation.py examples -->

| About | Question | Readings | Outcome | What to ask |
|---|---|---|---|---|
| measure | “average revenue by region” | average revenue by region | `successful` |  |
| measure | “revenue by region” | total revenue by region (by default) | `successful` |  |
| measure | “unit price by product” | average unit price by product<br>lowest unit price by product<br>highest unit price by product | `ambiguous` | The average, the lowest or the highest price? |
| measure | “total unit price by product” | SUM(unit_price) by product (breaks AD3) | `rejected` |  |
| grain | “average order value” | average revenue of a line<br>average of the total of each `order_number` | `ambiguous` | The average for each order, or for each line? |
| path | “total parcels by warehouse in Brazil” | total parcels of each warehouse, country = Brazil | `successful` |  |
| path | “products by warehouse” | products with stock in each warehouse<br>products in the parcels each warehouse shipped | `ambiguous` | Products in stock there, or shipped from there? |
| path | “customers by region who ordered” | customers with an order, by region<br>customers with an order line, by region | `successful` |  |
| time | “total revenue of last quarter” | total revenue, `ordered_on` in the last full quarter<br>total revenue, `ordered_on` in the last 90 days | `ambiguous` | The last calendar quarter, or the last 90 days? |
| time | “total revenue in the period” | total revenue, `ordered_on` in a period (lacks: period) | `underspecified` | Which period? |
| composition | “total ordered and returned quantity by month” | both totals by month, each over its own date | `successful` |  |
| composition | “total parcels and number of scans by carrier” | both counts by carrier (breaks DA2) | `rejected` |  |
| context | “and in the South?”<br>after “total revenue in the North” | total revenue, region = South | `successful` |  |
| context | “and in the South?” | a measure, region = South (lacks: measure) | `underspecified` | What do you want to know about the South? |
| mixed | “total revenue of recent customers” | total revenue of the customers in their current version<br>total revenue of customers whose first order is recent (lacks: since when) | `ambiguous` | Customers as they are now, or new customers? If new, since when? |
| none | “churn propensity by region” | none | `uninterpretable` | What does “churn propensity” mean here? |

<!-- END GENERATED -->

## What exists today

*Reuse* means that the type holds the field as it is. A *contract gap* has no
place for it. An *implementation gap* has a place or a rule, and no code that
uses it. The gaps G1 to G8 are those of the audit.

<!-- BEGIN GENERATED: tests/dgm_ab/interpretation.py fields -->

| Contract | Today | State | What is missing |
|---|---|---|---|
| the question | `NLInterfaceState.utterance`, `NLInterfaceState.utterance_version` | reuse |  |
| the context | `ToolContext.user_text` | partial | the graph sees the question and the meaning of its terms, not the questions before it |
| `query` | `QueryCandidate.spec`, `QueryCandidate.point` | reuse |  |
| `words` for a value | `ValueMention.words` | reuse |  |
| `words` for a function | `FunctionMention.words` | reuse |  |
| `words` for a relation | `RelationMention.words` | reuse |  |
| `words` for a type or property | `EntityResolutionResult.node_aliases`, `EntityResolutionResult.prop_terms` | partial | the words are not checked: one that is not in the question is accepted |
| `unused` | `NLTurnResult.unused_words` | reuse |  |
| `parameters` | `QueryCandidate.point` | reuse |  |
| `missing` | `TurnError.missing`, `EntityResolutionResult.unresolved`, `Neighbour.needs` | partial | a period without dates; any other part only if the question has words for it |
| `words` for a time | `TemporalClassificationResult.words` | reuse |  |
| `assumed` | `QueryCandidate.assumed`, `NLTurnResult.unstated_values` | reuse |  |
| `violates` | `TurnError.cause`, `TurnError.rule` | reuse |  |
| the other readings | `OtherReadings.descriptions`, `OtherReadings.total`, `OtherReadings.complete` | reuse |  |
| the order | `CandidateRankingResult.order` | reuse |  |
| the user's choice | `Selection.candidate_id` | reuse |  |
| the routes left out | `QueryCandidate.unsaid`, `OtherReadings.set_aside` | reuse |  |
| whether answers agree | `OtherReadings.agree` | reuse |  |
| `clarification` | `OptionSet.items`, `Selection.text`, `AskReason.ANSWERS_DIFFER` | partial | without a user, an unknown word is an error that names it |

<!-- END GENERATED -->

### Outcomes

| Outcome | Today |
|---|---|
| `uninterpretable` | with a user, the turn asks what the word means and goes on. Without one, cause `UNINTERPRETABLE`, with the words that the language model listed |
| `rejected` | cause `REJECTED`, with the rule when the code can name it |
| `unsupported` | cause `UNSUPPORTED` |
| `underspecified` | a period without dates (D67, [ADR 0031](../adr/0031-a-period-without-dates-is-asked.md)): with a user, the turn asks for the dates and goes on. Without one, cause `UNDERSPECIFIED` and `missing`. The same cause when two roles of one type are not told apart. Any other part that the question has words for is asked as a word |
| `ambiguous` | with a user, the options. Without one, `NEEDS_CLARIFICATION` with `reason`, `about` and `options` |
| `inconclusive` | a typed error, `TIMEOUT` or `TOOL_FAILURE`, and `INCONCLUSIVE` in the [trace](nl-pipeline.md#trace) |

### New types

The contract needs four additions. Nothing else is justified. All of them
exist now, as `FunctionMention`, `RelationMention`, `Refusal` and `AskReason`:

| Addition | Why the types before it were not enough |
|---|---|
| a mention of the aggregate function | `ValueMention` ties words to a value of a property, and a function is neither |
| a mention of a relation | a route had no words, so none could be told apart from what the user said (#316) |
| a cause in `NoCandidates` | five causes share one code, and only the text tells them apart |
| `reason` and `about` in a question back | `OptionSet` says what can be picked, not what is asked |

A type for “reading” is not needed: `QueryCandidate` gains the fields that it lacks.

## Order of work

1. **G2 and G3**, done: the function, the words that nothing used, and the refusal
   of an invalid function. Before this, every question about a measure had about
   four readings.
2. **G5**, done: the cause of a refusal, as data.
3. **G1b**, done: the comparison, and the question back.
4. **G7**, done: the answer to a question back continues the same question.

Can be tested now, without a change: that no invalid query is offered, that nothing
runs before a user picks, that a value comes from the words, and that other
readings are disclosed.

## Limits

- Whether the words allow a reading is a judgement about language. Code can check
  that the words exist and that each is used. It cannot prove that they mean what
  the reading says.
- The language model says what a verb can mean. If it gives “handled” one meaning
  only, the other route is not compared. The answer still names that route.
- A reading that nobody proposed cannot be compared. Agreement covers the readings
  that were found.
- A question back names one part in `about`. When the readings differ in more
  than one, the caller still has to find the words that settle the others.
- A part that the question never mentions, such as the measure in “and in the
  South?”, is not asked. The user sees the options that the words allow.
- Whether a word is unknown is for the language model to say. One that it maps to
  the wrong property is not asked.
- The supervisor may plan again after a question back, and its planner may pick a
  reading. The reply shows the question back all the same.
- No run with a real language model supports this page yet.
