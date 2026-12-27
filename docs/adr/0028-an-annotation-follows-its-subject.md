# ADR 0028: An annotation follows its subject into the scope

Status: accepted (2026-12-27, issue #305, D63)

## Context

A question space has a hop bound, and `G_𝒜` holds the types within it (§3.4.6). `Σ|_𝒜` was the set of annotations of which every named type is in `G_𝒜`.

That loses facts about types that are in scope. `Conformed(Product, {OrderLine, ReturnLine, InventorySnapshot})` says that sales and returns share the product. With two hops, `InventorySnapshot` is not in `G_𝒜`, so the declaration was dropped. The two facts then formed one branch and were joined row to row. The revenue of a product that nobody returned was missing, with no warning (AB-DIS-037 of DGM-AB).

The same happened to `Additivity(f, key, SEMI_ADDITIVE over {TIME, Warehouse})` without `Warehouse` in scope. The lattice already read the measures from the whole declaration to avoid it.

## Decision

An annotation belongs to `Σ|_𝒜` when its **subject**, the first argument in §2.4, is in `G_𝒜`. It is kept whole. The other types that it names may be outside.

`Σ|_AB` of §3.4.5 follows the same rule.

## Alternatives rejected

- **Cut the annotation down to the types in scope.** It gives the same result for `Conformed`. For `Additivity` it is wrong: a level that is not summable across warehouses stays so when `Warehouse` is not in scope.
- **Read `Conformed` from the whole declaration, like the measures.** It repairs one annotation and leaves the definition as it was.
- **Enlarge `G_𝒜` with every type that an annotation names.** It would add questions beyond the hop bound.

## Consequences

- The hop bound decides which questions are listed, and no longer what they mean.
- Two facts over a conformed dimension are always two branches. A question over them needs a drill-across, which has no lowering from a skeleton yet, so `LatticeQuestionSpace` does not offer it. Before, it could offer a wrong answer.
- `question_key` does not change: it depends on the whole declaration.
