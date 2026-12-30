# DGM claims register

This register lists the theorems, propositions and stated bounds of the DGM
specification (`docs/motivation/dimensional_graph_modelling.md`, `docs/adr/`)
and the evidence behind each. It was built for issue #139 (AUD-11).

## Kinds of evidence

- **Exhaustive check on a bounded domain.** A test in
  `tests/conformance/test_claims.py` decides the statement for every input of
  the named domain (every directed graph on three nodes, every Boolean function
  of three atoms, …). It uses the reference semantics of
  `tests/conformance/oracle/` (see `dgm-conformance.md`) or code written in
  the test from the definitions; nothing imports `sqldim`. One check,
  `test_claim_question_enumeration`, compares sqldim's question lattice with
  an enumeration written from the spec in `tests/conformance/qvalid.py`: it
  reads `sqldim` only for the output under test.
- **Values stated by the spec, reproduced by the oracle.** Conformance cases
  whose expected value is a worked example or table of the specification.
- **Executable witness.** One fixture that exhibits a boundary or a
  counterexample.
- **Cited proof.** The claim rests on a published result; nothing here checks it.
- **Proof in the specification, not checked.** The specification gives a
  proof; no independent check exists.
- **Not independently evidenced.** Neither.

A check is evidence, not a proof. It shows the statement on its domain and on
nothing larger; the domain is stated with each claim. A counterexample is
recorded as found and is not fixed here: the specification decides. When
the specification is corrected, the claim states the corrected text and the
old counterexample stays as a witness of why it changed (§8.6 and §8.16.6,
corrected in #140).

Run the checks with `PYTHONPATH=. pytest tests/conformance/test_claims.py`.
The register below is generated from `tests/conformance/claims.py`; regenerate
it with `PYTHONPATH=. python -m tests.conformance.claims --write`. A test fails
when the committed text is stale, when a claim names a check or case that does
not exist, or when a check is not referenced by any claim.

## Register

<!-- BEGIN GENERATED: tests/conformance/claims.py -->

30 claims: 28 hold on their checked domain, 0 have a counterexample, 2 only cited, 0 are not independently evidenced.

| Claim | Clause | Evidence | Status | Artifacts |
|---|---|---|---|---|
| `CLM-3.3-ORDER` | §3.3 Refinement order | exhaustive check on a bounded domain; executable witness (a single fixture) | holds on the checked domain | `tests/conformance/test_claims.py::test_claim_strategy_refinement_order`<br>`tests/conformance/test_claims.py::test_claim_min_weight_incomparable` |
| `CLM-3.4.2-CONE-SUBGRAPH` | §3.4.2 RelationshipSubgraph by reachability | exhaustive check on a bounded domain; values stated by the spec, reproduced by the oracle | holds on the checked domain | `tests/conformance/test_claims.py::test_claim_cone_intersection_identity`<br>cases `CONE-*` |
| `CLM-3.4.5-PROJ` | §3.4.5 Projection lemma | exhaustive check on a bounded domain; proof in the specification, not checked | holds on the checked domain | `tests/conformance/test_claims.py::test_claim_projection_lemma`<br>`tests/conformance/test_claims.py::test_claim_projection_lemma_for_anchor_sets`<br>`tests/conformance/test_claims.py::test_claim_projection_of_a_reverse_hop_counterexample` |
| `CLM-4.1-DUAL` | §4.1 FORALL elimination; ADR 0001 Duality and construction | exhaustive check on a bounded domain; values stated by the spec, reproduced by the oracle | holds on the checked domain | `tests/conformance/test_claims.py::test_claim_ctl_dualities`<br>`tests/conformance/test_claims.py::test_claim_dualities_need_nottrue`<br>cases `BDD-F-*` |
| `CLM-ADR1-VALUES` | ADR 0001 Worked values (Graphs A and B) | values stated by the spec, reproduced by the oracle | holds on the checked domain | cases `CTL-A-*`<br>cases `CTL-B-*` |
| `CLM-6.3-HOEFF` | §6.3 Strategy 3 — sampling with error bounds | cited proof from the literature; exhaustive check on a bounded domain | holds on the checked domain | `tests/conformance/test_claims.py::test_claim_hoeffding_sample_size`<br>`tests/conformance/test_claims.py::test_claim_hoeffding_exact` |
| `CLM-8.1-KRIPKE` | §8.1 Derived Kripke structure | exhaustive check on a bounded domain; executable witness (a single fixture) | holds on the checked domain | `tests/conformance/test_claims.py::test_claim_kripke_paths_are_instances`<br>`tests/conformance/test_claims.py::test_claim_kripke_without_memory_counterexample` |
| `CLM-8.2-PC` | §8.2 Propositional completeness | exhaustive check on a bounded domain; values stated by the spec, reproduced by the oracle; proof in the specification, not checked | holds on the checked domain | `tests/conformance/test_claims.py::test_claim_propositional_completeness`<br>`tests/conformance/test_claims.py::test_claim_filters_over_nullable_atoms`<br>cases `THM-PC-*` |
| `CLM-8.3-CUBE` | §8.3 Minterms, maxterms, canonical form | exhaustive check on a bounded domain | holds on the checked domain | `tests/conformance/test_claims.py::test_claim_cubes_and_bdd_paths` |
| `CLM-8.4-DIAMOND` | §8.4 PathPred as compact quantification | exhaustive check on a bounded domain | holds on the checked domain | `tests/conformance/test_claims.py::test_claim_diamond_chain_and_tree` |
| `CLM-8.5-COLLAPSE` | §8.5 EXISTS/FORALL duality | exhaustive check on a bounded domain | holds on the checked domain | `tests/conformance/test_claims.py::test_claim_strategy_refinement_order` |
| `CLM-8.6-SIMPLE-BOUND` | §8.6 Finite traversal space | exhaustive check on a bounded domain; executable witness (a single fixture) | holds on the checked domain | `tests/conformance/test_claims.py::test_claim_simple_path_bound_one_label`<br>`tests/conformance/test_claims.py::test_claim_simple_path_bound_parallel_edges`<br>`tests/conformance/test_claims.py::test_claim_simple_path_bound_with_reverse_hops`<br>`tests/conformance/test_claims.py::test_claim_simple_path_bound_counterexample`<br>`tests/conformance/test_claims.py::test_claim_simple_path_bound_reverse_counterexample` |
| `CLM-8.6-PATTERNS` | §8.6 Finite traversal space | exhaustive check on a bounded domain | holds on the checked domain | `tests/conformance/test_claims.py::test_claim_pattern_count`<br>`tests/conformance/test_claims.py::test_claim_pattern_count_counterexample` |
| `CLM-8.7-CONE` | §8.7 Cone intersection theorem; §6.2 Rule 9 | exhaustive check on a bounded domain; values stated by the spec, reproduced by the oracle | holds on the checked domain | `tests/conformance/test_claims.py::test_claim_cone_intersection_identity`<br>`tests/conformance/test_claims.py::test_claim_cone_old_counterexample_now_holds`<br>`tests/conformance/test_claims.py::test_claim_cone_rule_on_nested_trims`<br>cases `CONE-*` |
| `CLM-8.8-ALLEN` | §8.8 Allen exhaustiveness | exhaustive check on a bounded domain; values stated by the spec, reproduced by the oracle; proof in the specification, not checked | holds on the checked domain | `tests/conformance/test_claims.py::test_claim_allen_exhaustive`<br>cases `TO-THM-*` |
| `CLM-8.9-HIER` | §8.9 Temporal property class hierarchy | cited proof from the literature | rests on the citation | — |
| `CLM-8.10-ENTROPY` | §8.10 SIGNATURE_ENTROPY | exhaustive check on a bounded domain | holds on the checked domain | `tests/conformance/test_claims.py::test_claim_entropy` |
| `CLM-8.11-QC` | §8.11 Question completeness theorem | exhaustive check on a bounded domain; proof in the specification, not checked | holds on the checked domain | `tests/conformance/test_claims.py::test_claim_question_membership`<br>`tests/conformance/test_claims.py::test_claim_question_coverage`<br>`tests/conformance/test_claims.py::test_claim_two_refs_compared_both_ways`<br>`tests/conformance/test_claims.py::test_claim_question_coverage_counterexample` |
| `CLM-8.11-ENUM` | §8.11 Question completeness, part 1; §12.3 `dgm_what_can_i_answer` enumeration | exhaustive check on a bounded domain | holds on the checked domain | `tests/conformance/test_claims.py::test_claim_question_enumeration`<br>`tests/conformance/test_claims.py::test_claim_enumerated_filters_are_distinct_questions`<br>`tests/conformance/test_claims.py::test_claim_enumerated_filters_counterexample` |
| `CLM-8.11-QH` | §8.11 Outside the claim (each hypothesis is used) | executable witness (a single fixture) | holds on the checked domain | `tests/conformance/test_claims.py::test_claim_question_hypotheses_are_used` |
| `CLM-8.13-WALK` | §8.13 Theorem 1 (key step) and Theorem 2 | exhaustive check on a bounded domain; executable witness (a single fixture) | holds on the checked domain | `tests/conformance/test_claims.py::test_claim_walk_equals_simple_one_hop`<br>`tests/conformance/test_claims.py::test_claim_walk_min_one_counterexample` |
| `CLM-8.13-D4` | §8.13 Why D4 is needed | executable witness (a single fixture); cited proof from the literature | holds on the checked domain | `tests/conformance/test_claims.py::test_claim_two_hop_body_breaks_walk_reading`<br>`tests/conformance/test_claims.py::test_claim_unbounded_repeat_before_another_element_counterexample` |
| `CLM-8.13-FD` | §8.13 Why each condition of F_D is there | executable witness (a single fixture); cited proof from the literature | holds on the checked domain | `tests/conformance/test_claims.py::test_claim_fragment_conditions_are_used` |
| `CLM-8.13-T1` | §8.13 Theorem 1 (F_D ⊆ Datalog¬,≤) | exhaustive check on a bounded domain; proof in the specification, not checked | holds on the checked domain | `tests/conformance/test_claims.py::test_claim_datalog_inclusion_of_joins`<br>`tests/conformance/test_claims.py::test_claim_datalog_inclusion_of_joins_at_an_instant`<br>`tests/conformance/test_claims.py::test_claim_datalog_inclusion_of_nested_paths`<br>`tests/conformance/test_claims.py::test_claim_datalog_inclusion_of_long_bodies`<br>`tests/conformance/test_claims.py::test_claim_datalog_inclusion_of_compositions`<br>`tests/conformance/test_claims.py::test_claim_datalog_inclusion_of_trims`<br>`tests/conformance/test_claims.py::test_claim_trim_criteria_are_judged_once`<br>`tests/conformance/test_claims.py::test_claim_trim_example_of_a_star`<br>`tests/conformance/test_claims.py::test_claim_fragment_reference_reads_paths_as_the_oracle`<br>`tests/conformance/test_claims.py::test_claim_datalog_inclusion_counterexample` |
| `CLM-8.13-TRANSL` | §8.13 Theorem 1, the translation of its proof | exhaustive check on a bounded domain | holds on the checked domain | `tests/conformance/test_claims.py::test_claim_datalog_translation`<br>`tests/conformance/test_claims.py::test_claim_datalog_translation_after_min_iterations`<br>`tests/conformance/test_claims.py::test_claim_datalog_translation_of_an_unbounded_last_element`<br>`tests/conformance/test_claims.py::test_claim_walk_min_one_counterexample` |
| `CLM-8.13-PTIME` | §8.13 Corollary (data complexity of F_D) and table | cited proof from the literature | rests on the citation | — |
| `CLM-8.14-CANON` | §8.14 Canonical form theorem (soundness) | exhaustive check on a bounded domain; proof in the specification, not checked | holds on the checked domain | `tests/conformance/test_claims.py::test_claim_canonical_form_is_sound`<br>`tests/conformance/test_claims.py::test_claim_canonical_form_counterexample` |
| `CLM-8.15-PARAM` | §8.15 Parameter completeness; finite parametric skeleton | exhaustive check on a bounded domain; proof in the specification, not checked | holds on the checked domain | `tests/conformance/test_claims.py::test_claim_parameters_are_characterized`<br>`tests/conformance/test_claims.py::test_claim_parameters_annotations_alone_counterexample` |
| `CLM-8.16.6-NBHD` | §8.16.6 Neighbourhood size under local moves | exhaustive check on a bounded domain; executable witness (a single fixture) | holds on the checked domain | `tests/conformance/test_claims.py::test_claim_neighbourhood_bound`<br>`tests/conformance/test_claims.py::test_claim_neighbourhood_bound_on_a_toy_space`<br>`tests/conformance/test_claims.py::test_claim_neighbourhood_bound_counterexample` |
| `CLM-ADR7-METRIC` | ADR 0007 d_S | exhaustive check on a bounded domain | holds on the checked domain | `tests/conformance/test_claims.py::test_claim_shortest_path_metric`<br>`tests/conformance/test_claims.py::test_claim_move_graph` |

### Statements and checked domains

- **`CLM-3.3-ORDER`** — SHORTEST = K_SHORTEST(1) ⊑ K_SHORTEST(k) ⊑ K_SHORTEST(k') ⊑ ALL for 1 ≤ k ≤ k', and MIN_WEIGHT ⊑ ALL, where s ⊑ s' iff s(I) ⊆ s'(I); MIN_WEIGHT is incomparable with every K_SHORTEST(k).
  *Domain:* instance sets of every one-label graph on 3 nodes (self-loops included) under SIMPLE Repeat, k ≤ 4; incomparability by one weighted witness per k ≤ 3.
- **`CLM-3.4.2-CONE-SUBGRAPH`** — G_AB, G_A* and G_*B are subgraphs (every edge has both ends in the node set), and G_AB ⊆ G_A* ⊆ G_**, G_AB ⊆ G_*B ⊆ G_**.
  *Domain:* every directed graph on ≤ 3 nodes, self-loops included, every (A, B).
- **`CLM-3.4.5-PROJ`** — h maps G_ab^I into G_AB^S: h_N(N_ab^I) ⊆ N_AB^S and h_E(E_ab^I) ⊆ E_AB^S. For walks of at most h hops, reversed or not, the same holds with G_𝒜 (§3.4.6).
  *Domain:* every graph with one edge label on ≤ 3 nodes, self-loops included, every typing of its nodes up to renaming the types, every (a, b); the schema graph is the image of the instance graph, the smallest that satisfies H1; for G_𝒜 every walk of ≤ h hops, h ≤ 3.
  *Note:* a larger schema graph only adds walks, so its G_AB^S contains the one checked.
- **`CLM-4.1-DUAL`** — Under on_empty = VACUOUS, AG φ = ¬EF ¬φ, AF φ = ¬EG ¬φ, AX φ = ¬EX ¬φ and A(φ U ψ) = ¬E(¬ψ U (¬φ ∧ ¬ψ)) ∧ ¬EG ¬ψ over maximal traces, and FORALL PREVIOUSLY φ = ¬EXISTS PREVIOUSLY ¬φ on G^T; under REQUIRE_WITNESS each FORALL form is its construction conjoined with EF TRUE (EX TRUE for NEXT, EXISTS PREVIOUSLY TRUE for PREVIOUSLY). The inner ¬ must be NotTrue.
  *Domain:* every one-label graph on 3 nodes without self-loops, every two-valued labelling of φ and ψ, start node fixed by symmetry, patterns Repeat(0|1, UNBOUNDED, SIMPLE) and one hop (one hop on G^T for PREVIOUSLY); finite traces only (the lasso of ADR 0001 is not modelled).
  *Note:* with Kleene ¬ instead of NotTrue the AG duality fails at a node where φ is UNKNOWN — the reason §4.1 reads the inner NOT as NotTrue.
- **`CLM-ADR1-VALUES`** — The truth tables of ADR 0001 for EF, EG, EX, AF, AG, AX under both empty-domain policies.
  *Domain:* the two graphs of the ADR.
- **`CLM-6.3-HOEFF`** — For n anchors drawn uniformly without replacement, P(|X̄ − μ| ≥ t) ≤ 2·exp(−2nt²/(hi − lo)²); n* = ⌈log(2k/δ)/(2ε²)⌉ gives error_bound ≤ ε, and k = 1, δ = 0.05, ε = 0.05 gives n* = 738.
  *Domain:* the inequality by Hoeffding [15] (§6 for sampling without replacement); checked exactly (hypergeometric, rational arithmetic) for every population of N ≤ 16 values in {0, 1}, every n ≤ N and t on a grid; n* minimal for k ≤ 5, δ ∈ {0.01, 0.05, 0.1}, ε ∈ {0.01, 0.02, 0.05, 0.1}.
  *Note:* values in a general [lo, hi] rest on the citation; the union bound over k aggregates is elementary and not checked.
- **`CLM-8.1-KRIPKE`** — Paths of K_π from (start, 0, ∅) to an accepting state correspond one to one to path instances of π, where a state holds the node, the position in the pattern and the memory of the current Repeat.
  *Domain:* K_π built from the text of §8.1, its paths compared as a multiset with the oracle's instances: 18 patterns — one hop in either direction, two hops, Repeat(e, 0|1|2, UNBOUNDED, SIMPLE|TRAIL), Repeat(e, 0|2, 3, SIMPLE|TRAIL|WALK), a Repeat after a hop, before a hop and after another Repeat — on every one-label graph on 3 nodes without self-loops and on 2 with them, every start.
- **`CLM-8.2-PC`** — Every Boolean function of a finite atom set A is expressed by a filter tree over A with AND, OR, NOT; a condition that is not a function of the atoms (x > 3 over {x > 5}) is not. Over nullable atoms the filters are the monotone functions of p⁺ and p⁻ other than constant TRUE.
  *Domain:* all 2^(2^m) functions for m ≤ 3 atoms, by the proof's minterm construction; the scope counterexample at x = 4 and x = 0; every filter over 1 and 2 nullable atoms, by closure under Kleene AND, OR and NOT.
  *Note:* the scope note said that the theorem holds over p⁺ and p⁻. It does not: when every atom is UNKNOWN no filter tree is TRUE, so "p is not TRUE" has none (#282).
- **`CLM-8.3-CUBE`** — A cube with j literals over |V| = m variables covers 2^(m−j) minterms; a BDD's paths to TRUE are pairwise disjoint cubes whose union is the formula's minterm set.
  *Domain:* every cube over 3 variables; every function of 3 variables, with a reduced decision diagram built in the check (not sqldim's BDD).
- **`CLM-8.4-DIAMOND`** — The diamond chain D_n has |N| = 3n + 1, |E| = 4n and 2^n simple paths from s to v_n; in a tree there is one path between two nodes, so no gain.
  *Domain:* D_n for n ≤ 6 (path instances by the oracle); a binary tree of depth 3.
- **`CLM-8.5-COLLAPSE`** — SHORTEST and MIN_WEIGHT select at most one instance, so EXISTS and FORALL collapse to a single term.
  *Domain:* as CLM-3.3-ORDER.
- **`CLM-8.6-SIMPLE-BOUND`** — The number of simple path instances in G_I is at most Σ_k |N_I|!/(|N_I|−k)! · m^k, where m ≥ 1 is the maximum number of edges between two distinct nodes in both directions (1 without edges); in one direction if no hop is reversed.
  *Domain:* k read as the number of nodes, 1 ≤ k ≤ |N_I|; every one-label graph on ≤ 4 nodes (m = 1); every graph on ≤ 3 nodes with up to 2 parallel edges of distinct labels per ordered pair, and on 2 nodes with up to 3 (m ≤ 6 with reverse hops).
  *Note:* simple path instances are counted by §3.3 key, so parallel edges are distinct instances.
- **`CLM-8.6-PATTERNS`** — There are Σ_{j=0}^{k} F(2j+1)·(2·|E_S|)^j ≤ Σ_{j=0}^{k} (6·|E_S|)^j path patterns of at most k hops, F the Fibonacci numbers.
  *Domain:* |E_S| ≤ 3, k ≤ 4: every pattern generated from the grammar of §3.2, equal in number to the first sum.
- **`CLM-8.7-CONE`** — G_A* ∩ G_*B = G_AB, for node and edge sets; Rule 9 is therefore exact.
  *Domain:* every directed graph on ≤ 3 nodes, self-loops included, every (A, B); Rule 9 on the tuples of nested TrimJoins, for every shape of at most 3 edges with two labels on 3 nodes.
  *Note:* false under the simple-path reading of §3.4.2 before #139 (A→X, X→B, B→n, n→X); the spec now defines the cones by reachability.
- **`CLM-8.8-ALLEN`** — For two intervals of the domain (s < e, NULL bounds as ±∞) exactly one of the 13 relations holds, and the three-comparison tree of the proof picks it; a degenerate interval satisfies none.
  *Domain:* every pair of intervals with bounds in {0, …, 5, NULL}.
- **`CLM-8.9-HIER`** — On one infinite trace SAFETY is Π₁ (safety), LIVENESS Σ₁ (guarantee), RESPONSE and RECURRENCE without a window Π₂ (recurrence), PERSISTENCE Σ₂ (persistence); RECURRENCE with a fixed window is Π₁.
  *Note:* Manna and Pnueli [31]; the correspondence of the classes with Σ and Π is Theorem 6 of Sickert and Esparza [32]. That a fixed window makes RECURRENCE a safety property is argued in the text, not cited. Until #282 the text named RECURRENCE's class GF, which is a form of formula.
- **`CLM-8.10-ENTROPY`** — H = 0 iff one signature type occurs; H = log₂ k for k equally frequent types, the maximum over k types.
  *Domain:* every count vector of ≤ 4 types with counts ≤ 4.
- **`CLM-8.11-QC`** — Under QH1–QH6 Q_valid(A, B) is finite and enumerable from the schema, membership is decidable, and every concrete query whose Join connects A and B over G_AB is q(π), up to the canonical form.
  *Domain:* the seven schemas and the Join of CLM-8.11-ENUM, grade ≤ 2. Membership: `tests/conformance/questions.py` judges 182,122 skeletons as written, right or wrong, one at a time by the clauses of §2.4, §4.1, §4.2 and §5.2.3; those it accepts are the 6,496 of the enumeration. Coverage: every one that breaks no rule, with each of five constants in a slot (three where there are two slots), 71,088 queries; 29,660 can be constructed, and each is a listed skeleton with valid values that has the same clauses and keeps the same tuples, NULL included; 34,666 are refused, and none of them is.
  *Note:* part 1 is CLM-8.11-ENUM. The check covers the part of Q_valid that §12.3 lists; 6,762 of the queries are valid and outside it: a Real compared with an Int, one operator with two constants, an AVG with a warning, two Refs compared both ways. Longer paths, expressions of depth ≥ 1, In, IsNull, IsNotNull, Holds, SignaturePred, nested PathPreds and grade ≥ 3 rest on the proof. A query about one type alone lies in no question space.
- **`CLM-8.11-ENUM`** — The construction (a)–(e) of §12.3, with its Σ rules, lists each skeleton of the part of Q_valid(𝒜) it describes exactly once and in non-decreasing grade.
  *Domain:* an enumeration written from §8.11, §12.3, §4.1, §4.2 and §5.2.3 in `tests/conformance/qvalid.py` (no `sqldim`), compared as a set and a count with the lattice's generator: every skeleton of grade ≤ 2 over two anchors and one edge type with h = 1 (one Join), for seven schemas — no properties; a numeric dimension attribute; a String property on a BRONZE dimension and a Boolean; an ADDITIVE measure; a NON_ADDITIVE measure; a Degenerate attribute; an Integer and a Real — 6,496 skeletons, none missing, none extra, none twice; every filter of at most two BDD nodes over the six operators on a slot, the six on two Refs and one PathPred, compared after the rewriting of §6.1 and up to renaming slots.
  *Note:* evidence that sqldim's enumeration meets the definition on this domain. Grade ≤ 2 keeps every filter to two atoms, where the reduced BDD size does not depend on the variable order that §8.14 leaves to the atoms' encoding. Outside the domain: properties of a FactlessFact, constellations (DA1–DA3), time-ordered bridges and Joins of more than one hop.
- **`CLM-8.11-QH`** — Without any one of QH1–QH6 the set of questions has an infinite family of distinct members, so part 1 fails.
  *Domain:* the first members of one family per hypothesis — QH1: 0 … 3 Boolean properties; QH2: paths of 1 … 6 hops, told apart by chains, and Joins of 1 … 6 paths, by their number of tuples; QH3: sums of 1 … 6 terms, told apart by x = 1, EX nested 1 … 6 times, told apart by chains, and x = c₁ OR … with 1 … 6 constants; QH4: 1 … 6 aggregate functions; QH5: x > c for six constants, told apart by the values of x; QH6: six spellings p, NOT NOT p, … of one Boolean function.
  *Note:* the check shows that the members compared are distinct (QH1 and QH4: that their number grows). That each family continues for every n is evident from its definition and is not checked.
- **`CLM-8.13-WALK`** — For a one-hop body under Repeat(·, 0, UNBOUNDED), SIMPLE, TRAIL and walk semantics (the Datalog rules of Theorem 1, as a least fixpoint) agree on EF φ, EX φ and E(φ U ψ); with min = 1 SIMPLE and walks differ.
  *Domain:* every one-label graph on 3 nodes (self-loops included for EF and EX, excluded for E(φ U ψ)), every two-valued labelling of φ, ψ, start node fixed by symmetry; min = 1 by the witness s ⇄ t.
- **`CLM-8.13-D4`** — For a body of two or more hops, walk and simple-path existence differ. For an UNBOUNDED Repeat before another element, EF φ along walks differs from EF φ over SIMPLE and over TRAIL instances.
  *Domain:* one witness each: (a·a)* from s to t on s→t, t→u, u→v, v→t; Repeat(e, 0, UNBOUNDED)·f from s with φ at p only, on s ⇄ p with an f-edge from s (SIMPLE) and on s→q→r→p→q with an f-edge from r (TRAIL). NP-completeness of the first case is cited [19]; that of the second, under SIMPLE, is a reduction in the specification from two disjoint paths [33].
- **`CLM-8.13-FD`** — Without any one of D1–D6 a step of the proof of Theorem 1 fails.
  *Domain:* one witness per condition — D1, D2: SUM and × of the values 2 and 3 give a value that no program derives; D3: EG φ on s ⇄ t → w holds for walks and not for maximal simple traces; D4: the witnesses of CLM-8.13-D4; D5: EF φ on s → t → u differs under ALL and SHORTEST; D6: P = N EXCEPT P is refused as unstratified and has no solution.
  *Note:* the witnesses show that the translation of the proof does not carry over. Only for D1 and D2 does that rule out every program, by [20], and for D2 only where the created value is part of the result. For D4 the literature does so if PTIME ≠ NP; for D3, D5 and D6 no claim is made that no program exists.
- **`CLM-8.13-T1`** — Every query in F_D has a stratified Datalog program computing it.
  *Domain:* the program of the proof, built and run by `tests/conformance/fragment.py`, against the meaning of the query on sets, for 1,544 queries: a Join of one or two PathJoins, optional or not, or a CrossJoin, with eight conditions over two aliases (IN, IsNull and IsNotNull included) and results with NULL; the same at four instants over edges with a validity; a PathPred, or its negation, on either alias, whose sub_filter reads the tuple of the Join or nests a second PathPred; bodies of two hops; one TrimJoin, or one around another, with each of nine criteria; and JOIN, UNION, INTERSECT, EXCEPT and WITH over them. 26 patterns: hops in both directions, Repeats of one and of two hops, finite and UNBOUNDED, in every mode. On graphs with labels e and f: every shape of at most 3 edges on 3 nodes, with a part of the choices of x ∈ {NULL, 0, 1, 2}, and a chain of 5 nodes with each other edge — 124,329 comparisons.
  *Note:* a sample of F_D, not all of it: one property, at most one nested PathPred, and each family on a part of the graphs. MIN_DEGREE above 2, a trim inside a CrossJoin, three anchors, TemporalOrdering, properties of edges and versions of nodes rest on the proof.
- **`CLM-8.13-TRANSL`** — The proof's translation — conditions in the T⁺ form with NULL as an absent fact, a fixed-length path or finite-max Repeat as a union of edge conjunctions with ≠ literals for SIMPLE and TRAIL, the recursion after the first min iterations for an UNBOUNDED one-hop Repeat, which may follow other elements, a negated PathPred and EXCEPT as a negated IDB literal — is a safe, stratified Datalog¬,≤ program whose perfect model is the query's result.
  *Domain:* unary queries anchored on one node type, against the reference semantics: 392 conditions (comparison with a constant and of two properties under all six operators, IsNull, NOT, AND, OR to depth 2) on a node with x, y ∈ {NULL, 0, 1, 2}; 51 queries — EXISTS with EVENTUALLY, UNTIL and NEXT over one hop, two hops, Repeat(e, 0|1|2, UNBOUNDED, SIMPLE|TRAIL), Repeat(e, 0, 2, SIMPLE|WALK) and Repeat(e, 1, 2, TRAIL), with a sub_filter that is UNKNOWN on NULL, their negations, two mixed conditions, UNION, INTERSECT and EXCEPT — on every graph with one edge label and x ∈ {NULL, 0, 1}, on 3 nodes without self-loops and on 2 with them, up to isomorphism (406 graphs); 18 queries — EVENTUALLY, UNTIL and NEXT over Repeat(e, 1|2|3, UNBOUNDED, SIMPLE|TRAIL) — on every graph of 4 edges that touches 4 nodes, x ∈ {0, 1, 2}, up to renaming of the unlabelled graph (1,863 graphs); 120 queries — EVENTUALLY and UNTIL, their negations, and NEXT over one hop f, one hop e, Repeat(f, 0, 2, SIMPLE) or Repeat(f, 2, 2, SIMPLE), followed by Repeat(e, 0|1|2, UNBOUNDED, SIMPLE|TRAIL) — on every graph with edge labels e and f, 3 nodes and 1 to 3 edges without self-loops, x ∈ {0, 1, 2}, up to renaming of the unlabelled graph (1,458 graphs). The stratified evaluator is `tests/conformance/datalog.py`, which refuses an unsafe or unstratified program.
- **`CLM-8.13-PTIME`** — F_D has polynomial data complexity; simple regular paths are NP-complete; counting simple paths is #P-complete; Immerman–Vardi does not make Q_algebra capture PTIME.
  *Note:* Abiteboul, Hull, Vianu [20]; Mendelzon and Wood [19]; Valiant [18]; Immerman [16], Vardi [17].
- **`CLM-8.14-CANON`** — Two composed queries that reduce to the same query DAG node are equivalent.
  *Domain:* the `make` and `contains` of §8.14 written again in the check: every UNION and INTERSECT up to two operators deep over 8 Band 1 leaves (a dimension alone or joined to a fact, with 4 filters over one atom), on the instance with one entity of each kind.
  *Note:* JOIN nodes, Bands 2 and 3 and filters over several atoms are outside the domain and rest on the proof.
- **`CLM-8.15-PARAM`** — An algorithm reads q and Σ|_AB and gives the slots of q, their domains and a decidable predicate for Π_valid(q); its projection on the slots of finite domain is finite.
  *Domain:* the algorithm written from §8.15 in `tests/conformance/params.py` for the slots of a path (strategy, k, min, max, mode) and of a TemporalOrdering (relation, tolerance): one path with or without Repeat and promotion, one ordering for every pair of grains, both together, and two paths; every value of a finite domain, ℕ up to 3, tolerance −1, 0 and 1. For each assignment its predicate is compared with the oracle, which judges the values by the clauses of §3.2, §3.3 and §3.5.
  *Note:* filters, windows, resolution and algorithm arguments are outside the domain. They rest on the proof. AggFn and GroupBy are fixed by the skeleton, so their rules decide whether q is in Q_valid (CLM-8.11-ENUM).
- **`CLM-8.16.6-NBHD`** — The neighbourhood has at most m + g·(|V_P| − g) + 2L·|E_AB| + a·|AggFn| + 2|P_ord| + Σ(|D_p| − 1) elements, one line per move kind, where g is the number of GroupBy keys of q.
  *Domain:* the GroupBy line exactly, for every key set of every size g over |V_P| ≤ 6 properties; all six lines together by comparing pairs of points of a toy space of 18,432 (2 atoms, 3 properties, 2 hops, 1 aggregate, an ordered and an unordered parameter), from 96 of them; the §8.16.8 arithmetic (56).
- **`CLM-ADR7-METRIC`** — d_S, the unit-weight shortest-path distance in the undirected move graph M, is a metric on each connected component of M; BFS to depth k visits at most Σ_{j≤k} N^j skeletons; the ADR's example has d_S = 3.
  *Domain:* every undirected graph on ≤ 5 nodes; a toy move graph of 3 atoms × 3 keys × 2 hops × 3 AggFns.
  *Note:* the example reads 'order count' as COUNT over the same argument; a change of measure argument is not one of the four moves.

### Counterexamples

None open.

### Corrected after a counterexample

- **`CLM-3.4.5-PROJ`** (§3.4.5 Projection lemma): the text after the lemma said that every path instance between a and b is over G_AB^S; Sale ← Customer → Return is not, because the directed G_AB^S is empty there. The sentence now speaks of forward paths (#139).
- **`CLM-8.1-KRIPKE`** (§8.1 Derived Kripke structure): the states were (node, position). On s ⇄ t with Repeat(e, 0, UNBOUNDED) that K_π has a cycle, and the only SIMPLE instances from s are (s) and (s, t) (#282).
- **`CLM-8.6-SIMPLE-BOUND`** (§8.6 Finite traversal space): the bound was Σ_k |N_I|!/(|N_I|−k)!, which counts node sequences: nodes a, b and edges (a,b,x), (a,b,y), (a,b,z) give 5 simple path instances (2 of length 0, 3 of length 1) against 4; the corrected bound is 24. Then m counted an ordered pair only: edges (a,b) and (b,a) with reverse hops give 6 instances against 4 for m = 1; the bound for m = 2 is 12 (#282).
- **`CLM-8.6-PATTERNS`** (§8.6 Finite traversal space): the bound Σ_j (2·|E_S|)^j counts hop sequences and not how Repeats group them: one edge type and one hop give 5 patterns against 3 (#282).
- **`CLM-8.11-QC`** (§8.11 Question completeness theorem): the hypotheses did not bound the nesting of PathPreds, the joins, the slots per atom or the length of lists (#282). Part 3 covered a query on A alone; §8.15 had no slot for the arguments of NTILE, LEAD, LAG and the percentiles, nor for scd_resolution and time_zone, and gave a threshold the property's domain, which has no 0.5 for an Int; the bounds of QH3 were not said to count the canonical form; the construction left out IsNull, IsNotNull and Holds (#139).
- **`CLM-8.11-ENUM`** (§8.11 Question completeness, part 1; §12.3 `dgm_what_can_i_answer` enumeration): the enumeration listed every Boolean function of the atoms, so x ≠ ? also as NOT(x = ?), which §6.1 makes one predicate; a negated comparison is now written with the opposite operator (#283).
- **`CLM-8.13-WALK`** (§8.13 Theorem 1 (key step) and Theorem 2): the proof used the agreement for every min, which s ⇄ t with φ at s only refutes under SIMPLE; the spec now starts the recursion after the first min iterations (#282).
- **`CLM-8.13-D4`** (§8.13 Why D4 is needed): D4 let an UNBOUNDED Repeat stand anywhere in the pattern of a PathPred. On s ⇄ p with an f-edge from s, EF φ over Repeat(e, 0, UNBOUNDED, SIMPLE)·f with φ at p is false, and the proof's program derived it; the query is NP-complete, so the theorem and its corollary were false unless PTIME = NP. D4 now admits such a Repeat only as the last element (#139).
- **`CLM-8.13-T1`** (§8.13 Theorem 1 (F_D ⊆ Datalog¬,≤)): D2 spoke of ScalarConds only, so CONCURRENT with a tolerance was in F_D, and no program computes it. The proof did not treat TrimJoin, whose degree criteria had no definition (now D75); nor did it treat an optional PathJoin, NULL in a result, or a sub_filter that reads the Join (#139). An UNBOUNDED Repeat before another element: see CLM-8.13-D4.
- **`CLM-8.13-TRANSL`** (§8.13 Theorem 1, the translation of its proof): the recursion was the same for every min and the domain named Repeat(e, 1, UNBOUNDED, SIMPLE) without testing it; there it differed from the reference in 157 of 812 cases (#282).
- **`CLM-8.14-CANON`** (§8.14 Canonical form theorem (soundness)): `contains` compared the filters of two leaves and not their joins: UNION(customers with x > 5, customers joined to a sale) reduced to the second and lost a customer with no sale. sqldim compares the joins (#282).
- **`CLM-8.15-PARAM`** (§8.15 Parameter completeness; finite parametric skeleton): Π_valid(q) was defined by the annotation constraints alone, so it held Repeat(p, 3, 2) and a WALK without a finite max, which no query can have; the construction rules are now part of it. Two rows of the annotation table named no condition (SCD1, CAUSAL) (#139).
- **`CLM-8.16.6-NBHD`** (§8.16.6 Neighbourhood size under local moves): the line read 'replace one GroupBy key ≤ |V_P|', which fails when q groups by g ≥ 2 keys: replacing one of them gives g·(|V_P| − g) neighbours, 6 > 5 for g = 2, |V_P| = 5. Polynomiality is unaffected.

<!-- END GENERATED -->

## The cone definitions (resolved in #139)

§3.4.2 defined `G_AB`, `G_A*` and `G_*B` by simple paths, while the proof of
the §8.7 cone intersection theorem used reachability. On the graph with edges
`A→X, X→B, B→n, n→X` the two disagree: `n` is in both cones but on no simple
path from `A` to `B`. The maintainer chose reachability: §3.4.2 now defines
`N_AB = {n | A →* n →* B}`, `N_A* = {n | A →* n}`, `N_*B = {n | n →* B}`,
with an edge in a cone when its source is reachable from `A` (or `B` is
reachable from its target, or both for `G_AB`). The oracle gained
`oracle/cones.py` and the cases `CONE-*` as a consequence of that change, and
`test_claim_cone_old_counterexample_now_holds` reproduces the old
counterexample.

## Independent review

This table is for an independent human review of each claim: of the statement
against the specification, of the checked domain and of the check's code.
**No claim has had one.** Every check above was written by the same process
that wrote this register, and a check can share a misreading with the text it
checks.

On 2026-12-25 two AI agents (Claude Fable, "A" and "B") reviewed all 30
claims, each without seeing the other's report. `AI only` marks these rows:
the claim still awaits a human reviewer. Two agents of one model can share a
mistake, so their agreement is weak evidence. Neither opened the cited papers.
"Confirmed" means that a third AI session (Claude Opus) reproduced the
objection by running it or by reading the clause and the code; the other
notes are the agents' own. The verdicts are about the text of that day (commit
`8d53dd9`) and stay as written. #282 corrects the specification and the checks
clause by clause; the register above records each earlier statement and its
counterexample.

A human reviewer replaces `AI only` by `done`, with their name or handle, the
date, a verdict (`agrees`, `disagrees` or `partial`) and a note or link. The
table is kept by hand and is not generated; `test_claims.py` fails when a
claim of the register is missing from it or listed twice.

| Claim | Review | Reviewer | Date | Verdict and note |
|---|---|---|---|---|
| `CLM-3.3-ORDER` | AI only | A, B | 2026-12-25 | `agrees`. True by definition of the prefixes. The domain has at most two instances per pair and unit weights, so k > 2 and MIN_WEIGHT rest on the three witnesses. |
| `CLM-3.4.2-CONE-SUBGRAPH` | AI only | A, B | 2026-12-25 | `agrees`. Follows from the reachability definitions; the domain is adequate. |
| `CLM-3.4.5-PROJ` | AI only | A, B | 2026-12-25 | `agrees`. Proof followed step by step. The sentence after the lemma fails for reverse hops; it is outside the claim. |
| `CLM-4.1-DUAL` | AI only | A, B | 2026-12-25 | `agrees`. True. The check is two-valued; the NotTrue case under UNKNOWN rests on the argument alone. |
| `CLM-ADR1-VALUES` | AI only | A, B | 2026-12-25 | `agrees`. Both tables of the ADR recomputed by hand. |
| `CLM-6.3-HOEFF` | AI only | A, B | 2026-12-25 | `agrees`. 738 and the citation are correct. Not settled: NULLs under AVG and a percentage SAMPLE make n random. |
| `CLM-8.1-KRIPKE` | AI only | A, B | 2026-12-25 | `disagrees`. Confirmed. The states of K_π do not record visited nodes, edges or iterations: on s ⇄ t, `Repeat(e, 0, UNBOUNDED)` under SIMPLE has two instances from s, and K_π has a cycle. True without Repeat. |
| `CLM-8.2-PC` | AI only | A, B | 2026-12-25 | A `agrees`, B `partial`. True for two-valued atoms. Confirmed against the clause's last scope bullet: over p⁺ and p⁻ it fails, because AND, OR and NOT of UNKNOWN atoms are UNKNOWN, so "p is not TRUE" has no filter tree. |
| `CLM-8.3-CUBE` | AI only | A, B | 2026-12-25 | `agrees`. Standard facts; the check builds its own diagram. B reports a shallow review. |
| `CLM-8.4-DIAMOND` | AI only | A, B | 2026-12-25 | `agrees`. Counts are correct. The tree part is tested from the root of one tree. B reports a shallow review. |
| `CLM-8.5-COLLAPSE` | AI only | A, B | 2026-12-25 | `agrees`. Follows from the cardinalities of §3.3, so the check cannot fail. |
| `CLM-8.6-SIMPLE-BOUND` | AI only | A, B | 2026-12-25 | `partial`. True along edge direction. Confirmed: with reverse hops, edges a → b and b → a (m = 1) give 6 simple instances against the bound 4. |
| `CLM-8.6-PATTERNS` | AI only | A, B | 2026-12-25 | A `disagrees`, B `partial`. Confirmed: the check asserts the size of a product it builds, so it cannot fail. The bound counts hop sequences; `Repeat(e)·Repeat(e)` and `Repeat(e·e)` are two patterns over one sequence. |
| `CLM-8.7-CONE` | AI only | A, B | 2026-12-25 | `agrees`. Follows from the reachability definitions. |
| `CLM-8.8-ALLEN` | AI only | A, B | 2026-12-25 | `agrees`. All 13 leaves compared with the table of §3.2. "Degenerate satisfies none" is a stipulation. |
| `CLM-8.9-HIER` | AI only | A, B | 2026-12-25 | `partial`. No proof or citation. In the Manna–Pnueli hierarchy Σ₁ is "guarantee", not "liveness"; recurrence is the class Π₂, and GF is a form of formula, not a class. The hierarchy is for infinite linear traces, and §4.1 has CTL over finite ones. Original paper not opened. |
| `CLM-8.10-ENTROPY` | AI only | A, B | 2026-12-25 | `agrees`. True. The empty distribution is not covered. |
| `CLM-8.11-QC` | AI only | A, B | 2026-12-25 | `disagrees`. Confirmed. QH1–QH6 do not bound the nesting of PathPred: EX φ, EX EX φ, … are all distinct, so finiteness or coverage fails. §12.3 adds "predicate nesting 0" itself. |
| `CLM-8.11-ENUM` | AI only | A, B | 2026-12-25 | `partial`. §12.3 enumerates a sub-space (no Repeat, TrimJoin, In, IsNull or nesting), not all of Q_valid. Confirmed in sqldim's output: `x ≠ ?` and `NOT(x = ?)` are both listed, although §6.1 makes them one predicate; the witness of the check does the same. |
| `CLM-8.11-QH` | AI only | A, B | 2026-12-25 | `agrees`. Each family is infinite; the checks illustrate it, as the register says. |
| `CLM-8.13-WALK` | AI only | A, B | 2026-12-25 | `partial`. True as stated (min = 0). The step of the proof in §8.13 is for any min and fails for min = 1 under SIMPLE. |
| `CLM-8.13-D4` | AI only | A, B | 2026-12-25 | `agrees`. Witness and citation are correct. |
| `CLM-8.13-FD` | AI only | A, B | 2026-12-25 | `agrees`. Each witness derived again. D1–D6 are shown necessary, not sufficient. |
| `CLM-8.13-T1` | AI only | A, B | 2026-12-25 | `partial`. Confirmed: the step "SIMPLE, TRAIL and walk semantics agree" is false for min ≥ 1 under SIMPLE. On s ⇄ t with φ only at s, the walk returns to s and no simple path does. The theorem looks repairable. |
| `CLM-8.13-TRANSL` | AI only | A, B | 2026-12-25 | `disagrees`. Confirmed. The domain reads as four combinations of min and mode; the check runs (0, SIMPLE) and (1, TRAIL). With (1, SIMPLE) the translation differs from the reference in 157 of 812 cases; (0, TRAIL) agrees in all. |
| `CLM-8.13-PTIME` | AI only | A, B | 2026-12-25 | `partial`. The citations are correct. The corollary leans on the equivalence that fails for min ≥ 1 under SIMPLE; the bound should survive a corrected translation. |
| `CLM-8.14-CANON` | AI only | A, B | 2026-12-25 | A `partial`, B `disagrees`. Confirmed for the pseudo-code of §8.14: `contains` compares the filters of two leaves, never their joins. sqldim does compare them (`_dag.py`, `_band1_skeleton`). |
| `CLM-8.15-PARAM` | AI only | A, B | 2026-12-25 | `partial`. "Constructively characterizable" is not defined. "Discrete part finite" holds only for slots of finite domain, by definition. AggFn and GroupBy are parameters here and structure in §8.11. |
| `CLM-8.16.6-NBHD` | AI only | A, B | 2026-12-25 | `partial`. The bound looks right. Confirmed: the check enumerates the GroupBy line only; the "toy skeleton space" of its domain is not in the test. |
| `CLM-ADR7-METRIC` | AI only | A, B | 2026-12-25 | `agrees`. Textbook fact. Not settled: whether an AggFn replacement that merges two aggregates has an inverse. |
