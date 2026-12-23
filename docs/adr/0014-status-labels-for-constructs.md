# ADR 0014 — Status labels for constructs live in one table of the specification

- **Status:** Proposed
- **Date:** 2026-12-08
- **Issue:** none yet
- **Spec sections:** §10.3, §10.5, §10.7, §10.4 (D48)

## Context

The specification mixes constructs taken from the literature (Kimball, Allen, CTL, BDDs), constructs adapted from it, constructs it proposes and claims it has not evaluated. Only Diamond (D39) and a few theorems state which of these they are. A reader, or a reviewer, cannot tell what the specification claims as its own. Related work also omitted four lines of prior art: Data Vault, temporal databases, semantic layers with text-to-SQL, and OLAP query recommendation.

## Options

1. **One table in the specification** (§10.7) with four labels, plus the missing related work in §10.3.
2. Labels written inside each section.
3. A separate review document outside the specification.

## Decision

Option 1.

- The labels are Established, Adapted, Novel and Conjectured, defined in §10.7.
- §10.3 gains four entries and §10.5 the references [21]–[30].
- No companion document is kept.

## Rationale

- One table lets a reader see the whole classification at once and lets a change to a section be matched against one row.
- Labels spread over twelve sections would need twelve edits whenever a status changes, and would drift.
- A separate document would be a second place to keep in step with the text.

## Consequences

- A section that changes status (a conjecture that gets an evaluation, a construct found in the literature) updates its row in §10.7.
- The rows for §3–§7 are provisional until checked against the text.
- The maintainer confirms or changes each label; the first classification is a proposal.
