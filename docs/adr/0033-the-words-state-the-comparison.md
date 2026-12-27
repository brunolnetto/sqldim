# ADR 0033 — The user's words state the comparison of a value

- **Status:** Accepted
- **Date:** 2026-12-27
- **Issue:** #328
- **Spec sections:** §11.3, §11.10, §10.4 (D69)
- **Extends:** [ADR 0015](0015-values-come-from-the-user.md)

## Context

A value comes from the user's words, and code reads it (D49). Its operator came from the language model, and nothing checked it. In a rehearsal with a real model, "from 2024-04-01 to 2024-07-01" was read as `< 2024-07-01` in 4 of 4 trials, after code had refused `<=` for a whole day on an instant. That leaves the first of July out, and nothing says so.

The refusal named the operators that would be accepted. Without them the model still gave `<` in 2 of 4 trials, once with no refusal at all.

## Decision

- **Code reads the comparison from the words beside the value**: "more than 1000", "5 or more", "between 5 and 10". An operator that they do not state is refused.
- **If no words beside the value are known, the agent's quote counts.** `ValueMention` has a field `comparison` for it. The quote has to be in the question.
- **An operator other than `=` needs words.** A value with no words for a comparison is an equality.
- **Words that are not on the list are trusted if they are quoted**, as those of a function are (D58). They are listed among the unused words.
- **"From", "to" and "by" before a name are no limit**: "customers from Lyon" is `=`.
- **A whole day that is not exact for an instant is asked back by code.** The agent read it rightly and has nothing to correct. The day is listed as unresolved. In a period, the user is told the form that is exact.
- **The reason of a refusal does not name the operator that fits.** The agent keeps the comparison or lists the words as unresolved, and the user is asked.

## Alternatives rejected

- **Check only what the agent quotes.** It can quote other words of the question, and every question needs the field filled.
- **Read "to" and a day, on an instant, as "before the next day".** It is a rule about meaning. ADR 0015 leaves it out, and this decision does not change that.
- **Refuse words that are not on the list.** Every question in another language that compares would be asked back.

## Consequences

- "To 2024-07-01" on an instant is not answered. The user is asked, and "before 2024-07-01" is.
- The list is English. In another language the operator is the agent's, as before, and its words are listed as unused.
- A phrase in an unusual place, "above, say, 10", needs the quote.
- The words beside a value can belong to something else. The question is then asked back although it was clear.
