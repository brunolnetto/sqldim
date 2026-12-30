# ADR 0039 — A degree criterion is judged once

- **Status:** Accepted
- **Date:** 2026-12-30
- **Issue:** #139
- **Spec sections:** §5.2.1, §6.2 (Rule 9), §8.13, §10.1 (Example 7), §10.4 (D75)

## Context

`TrimJoin` takes MIN_DEGREE, SINK_FREE and SOURCE_FREE. §5.2.1 gave their names and no meaning. Removing a node takes its edges away, so another node may stop meeting the criterion. The text did not say whether that node goes too. It also did not say which tuples of the Join are dropped. The code of `sqldim` only writes the names of the criteria and computes none.

## Decision

- **One pass.** Every node is judged on the same graph, the one before the trim. A node that met the criterion stays, also if its only neighbour goes.
- **A TrimJoin around another reads the graph that the inner one left.** Nesting is how a query asks for a second pass.
- **A TrimJoin only drops tuples.** A tuple stays if every alias that is not NULL is bound to a node that stays. A PathJoin or a Where reads the whole graph, before or after a trim.
- **The degree counts edges of every type**, in the snapshot of the Join. BOTH is the sum of the two directions.

## Alternatives rejected

- **Repeat until nothing changes.** On a graph without a cycle, repeating SINK_FREE removes every node. The verb edges of a star schema go from dimension to fact and have no cycle, so the criterion would have no use there.
- **A PathJoin after a trim reads only the graph that is left.** A fact is often a sink, so no path to a fact could follow SINK_FREE.
- **Judge only one alias.** That needs an alias in the grammar. `TrimJoin(Anchor(Customer, c), SINK_FREE)`, before the paths, already says it.

## Consequences

- The result of SINK_FREE can hold a node whose every target was removed.
- SINK_FREE around an alias whose type is never the source of an edge leaves no tuple. Example 7 of §10.1 did this with sales and stores; its trim is now around the customer.
- Rule 9 merges two cones only if no degree criterion stands between them.
- Every criterion has a stratified Datalog program, so TrimJoin is in the fragment `F_D` of §8.13.
