"""Register of the DGM's theoretical claims and of the evidence for each (#139).

Each :class:`Claim` states one theorem, proposition or worked bound of
``docs/motivation/dimensional_graph_modelling.md`` or an ADR, the kind of
evidence that backs it, the artifact that reproduces the evidence and its
status.  The register is rendered into ``docs/reference/dgm-claims.md`` between
two markers; ``test_claims.py`` fails when the committed text differs, when an
artifact names a check or a case that does not exist, or when a check in
``test_claims.py`` is not referenced by any claim.  Regenerate with::

    PYTHONPATH=. python -m tests.conformance.claims --write

A check is evidence, not a proof: it decides the statement on the bounded
domain it names and on nothing larger.
"""

from __future__ import annotations

import sys
from dataclasses import dataclass
from enum import Enum
from pathlib import Path

DOC = Path(__file__).resolve().parents[2] / "docs" / "reference" / "dgm-claims.md"
BEGIN = "<!-- BEGIN GENERATED: tests/conformance/claims.py -->"
END = "<!-- END GENERATED -->"
CHECKS = "tests/conformance/test_claims.py"


class Kind(Enum):
    EXHAUSTIVE = "exhaustive check on a bounded domain"
    ORACLE = "values stated by the spec, reproduced by the oracle"
    WITNESS = "executable witness (a single fixture)"
    CITED = "cited proof from the literature"
    SPEC_PROOF = "proof in the specification, not checked"
    NONE = "not independently evidenced"


class Status(Enum):
    HOLDS = "holds on the checked domain"
    COUNTEREXAMPLE = "**counterexample**"
    CITED = "rests on the citation"
    UNCHECKED = "not evidenced"


@dataclass(frozen=True)
class Claim:
    id: str
    clause: str
    statement: str
    kinds: tuple[Kind, ...]
    status: Status
    artifacts: tuple[str, ...] = ()
    """``check:<test function in test_claims.py>`` or ``cases:<id glob>``."""
    domain: str = ""
    note: str = ""
    corrected: str = ""
    """The earlier statement and the counterexample that made the spec change it."""


E, R, W, C, P, N = (
    Kind.EXHAUSTIVE,
    Kind.ORACLE,
    Kind.WITNESS,
    Kind.CITED,
    Kind.SPEC_PROOF,
    Kind.NONE,
)

CLAIMS: tuple[Claim, ...] = (
    Claim(
        "CLM-3.3-ORDER",
        "§3.3 Refinement order",
        "SHORTEST = K_SHORTEST(1) ⊑ K_SHORTEST(k) ⊑ K_SHORTEST(k') ⊑ ALL for "
        "1 ≤ k ≤ k', and MIN_WEIGHT ⊑ ALL, where s ⊑ s' iff s(I) ⊆ s'(I); "
        "MIN_WEIGHT is incomparable with every K_SHORTEST(k).",
        (E, W),
        Status.HOLDS,
        (
            "check:test_claim_strategy_refinement_order",
            "check:test_claim_min_weight_incomparable",
        ),
        "instance sets of every one-label graph on 3 nodes (self-loops "
        "included) under SIMPLE Repeat, k ≤ 4; incomparability by one "
        "weighted witness per k ≤ 3",
    ),
    Claim(
        "CLM-3.4.2-CONE-SUBGRAPH",
        "§3.4.2 RelationshipSubgraph by reachability",
        "G_AB, G_A* and G_*B are subgraphs (every edge has both ends in the "
        "node set), and G_AB ⊆ G_A* ⊆ G_**, G_AB ⊆ G_*B ⊆ G_**.",
        (E, R),
        Status.HOLDS,
        ("check:test_claim_cone_intersection_identity", "cases:CONE-*"),
        "every directed graph on ≤ 3 nodes, self-loops included, every (A, B)",
    ),
    Claim(
        "CLM-3.4.5-PROJ",
        "§3.4.5 Projection lemma",
        "h maps G_ab^I into G_AB^S: h_N(N_ab^I) ⊆ N_AB^S and h_E(E_ab^I) ⊆ E_AB^S. "
        "For walks of at most h hops, reversed or not, the same holds with G_𝒜 "
        "(§3.4.6).",
        (E, P),
        Status.HOLDS,
        (
            "check:test_claim_projection_lemma",
            "check:test_claim_projection_lemma_for_anchor_sets",
            "check:test_claim_projection_of_a_reverse_hop_counterexample",
        ),
        "every graph with one edge label on ≤ 3 nodes, self-loops included, every "
        "typing of its nodes up to renaming the types, every (a, b); the schema "
        "graph is the image of the instance graph, the smallest that satisfies H1; "
        "for G_𝒜 every walk of ≤ h hops, h ≤ 3",
        "a larger schema graph only adds walks, so its G_AB^S contains the one checked",
        "the text after the lemma said that every path instance between a and b is "
        "over G_AB^S; Sale ← Customer → Return is not, because the directed G_AB^S "
        "is empty there. The sentence now speaks of forward paths (#139)",
    ),
    Claim(
        "CLM-4.1-DUAL",
        "§4.1 FORALL elimination; ADR 0001 Duality and construction",
        "Under on_empty = VACUOUS, AG φ = ¬EF ¬φ, AF φ = ¬EG ¬φ, AX φ = ¬EX ¬φ and "
        "A(φ U ψ) = ¬E(¬ψ U (¬φ ∧ ¬ψ)) ∧ ¬EG ¬ψ over maximal traces, and "
        "FORALL PREVIOUSLY φ = ¬EXISTS PREVIOUSLY ¬φ on G^T; under "
        "REQUIRE_WITNESS each FORALL form is its construction conjoined with "
        "EF TRUE (EX TRUE for NEXT, EXISTS PREVIOUSLY TRUE for PREVIOUSLY). The "
        "inner ¬ must be NotTrue.",
        (E, R),
        Status.HOLDS,
        (
            "check:test_claim_ctl_dualities",
            "check:test_claim_dualities_need_nottrue",
            "cases:BDD-F-*",
        ),
        "every one-label graph on 3 nodes without self-loops, every two-valued "
        "labelling of φ and ψ, start node fixed by symmetry, patterns Repeat(0|1, UNBOUNDED, "
        "SIMPLE) and one hop (one hop on G^T for PREVIOUSLY); finite traces only "
        "(the lasso of ADR 0001 is not modelled)",
        "with Kleene ¬ instead of NotTrue the AG duality fails at a node where φ "
        "is UNKNOWN — the reason §4.1 reads the inner NOT as NotTrue",
    ),
    Claim(
        "CLM-ADR1-VALUES",
        "ADR 0001 Worked values (Graphs A and B)",
        "The truth tables of ADR 0001 for EF, EG, EX, AF, AG, AX under both "
        "empty-domain policies.",
        (R,),
        Status.HOLDS,
        ("cases:CTL-A-*", "cases:CTL-B-*"),
        "the two graphs of the ADR",
    ),
    Claim(
        "CLM-6.3-HOEFF",
        "§6.3 Strategy 3 — sampling with error bounds",
        "For n anchors drawn uniformly without replacement, P(|X̄ − μ| ≥ t) ≤ "
        "2·exp(−2nt²/(hi − lo)²); n* = ⌈log(2k/δ)/(2ε²)⌉ gives error_bound ≤ ε, "
        "and k = 1, δ = 0.05, ε = 0.05 gives n* = 738.",
        (C, E),
        Status.HOLDS,
        ("check:test_claim_hoeffding_sample_size", "check:test_claim_hoeffding_exact"),
        "the inequality by Hoeffding [15] (§6 for sampling without replacement); "
        "checked exactly (hypergeometric, rational arithmetic) for every "
        "population of N ≤ 16 values in {0, 1}, every n ≤ N and t on a grid; "
        "n* minimal for k ≤ 5, δ ∈ {0.01, 0.05, 0.1}, ε ∈ {0.01, 0.02, 0.05, 0.1}",
        "values in a general [lo, hi] rest on the citation; the union bound over "
        "k aggregates is elementary and not checked",
    ),
    Claim(
        "CLM-8.1-KRIPKE",
        "§8.1 Derived Kripke structure",
        "Paths of K_π from (start, 0, ∅) to an accepting state correspond one to one "
        "to path instances of π, where a state holds the node, the position in the "
        "pattern and the memory of the current Repeat.",
        (E, W),
        Status.HOLDS,
        (
            "check:test_claim_kripke_paths_are_instances",
            "check:test_claim_kripke_without_memory_counterexample",
        ),
        "K_π built from the text of §8.1, its paths compared as a multiset with the "
        "oracle's instances: 18 patterns — one hop in either direction, two hops, "
        "Repeat(e, 0|1|2, UNBOUNDED, SIMPLE|TRAIL), Repeat(e, 0|2, 3, "
        "SIMPLE|TRAIL|WALK), a Repeat after a hop, before a hop and after another "
        "Repeat — on every one-label graph on 3 nodes without self-loops and on 2 "
        "with them, every start",
        "",
        "the states were (node, position). On s ⇄ t with Repeat(e, 0, UNBOUNDED) "
        "that K_π has a cycle, and the only SIMPLE instances from s are (s) and "
        "(s, t) (#282)",
    ),
    Claim(
        "CLM-8.2-PC",
        "§8.2 Propositional completeness",
        "Every Boolean function of a finite atom set A is expressed by a filter tree "
        "over A with AND, OR, NOT; a condition that is not a function of the atoms "
        "(x > 3 over {x > 5}) is not. Over nullable atoms the filters are the "
        "monotone functions of p⁺ and p⁻ other than constant TRUE.",
        (E, R, P),
        Status.HOLDS,
        (
            "check:test_claim_propositional_completeness",
            "check:test_claim_filters_over_nullable_atoms",
            "cases:THM-PC-*",
        ),
        "all 2^(2^m) functions for m ≤ 3 atoms, by the proof's minterm "
        "construction; the scope counterexample at x = 4 and x = 0; every filter "
        "over 1 and 2 nullable atoms, by closure under Kleene AND, OR and NOT",
        "the scope note said that the theorem holds over p⁺ and p⁻. It does not: "
        'when every atom is UNKNOWN no filter tree is TRUE, so "p is not TRUE" '
        "has none (#282)",
    ),
    Claim(
        "CLM-8.3-CUBE",
        "§8.3 Minterms, maxterms, canonical form",
        "A cube with j literals over |V| = m variables covers 2^(m−j) minterms; a "
        "BDD's paths to TRUE are pairwise disjoint cubes whose union is the "
        "formula's minterm set.",
        (E,),
        Status.HOLDS,
        ("check:test_claim_cubes_and_bdd_paths",),
        "every cube over 3 variables; every function of 3 variables, with a "
        "reduced decision diagram built in the check (not sqldim's BDD)",
    ),
    Claim(
        "CLM-8.4-DIAMOND",
        "§8.4 PathPred as compact quantification",
        "The diamond chain D_n has |N| = 3n + 1, |E| = 4n and 2^n simple paths from "
        "s to v_n; in a tree there is one path between two nodes, so no gain.",
        (E,),
        Status.HOLDS,
        ("check:test_claim_diamond_chain_and_tree",),
        "D_n for n ≤ 6 (path instances by the oracle); a binary tree of depth 3",
    ),
    Claim(
        "CLM-8.5-COLLAPSE",
        "§8.5 EXISTS/FORALL duality",
        "SHORTEST and MIN_WEIGHT select at most one instance, so EXISTS and FORALL "
        "collapse to a single term.",
        (E,),
        Status.HOLDS,
        ("check:test_claim_strategy_refinement_order",),
        "as CLM-3.3-ORDER",
    ),
    Claim(
        "CLM-8.6-SIMPLE-BOUND",
        "§8.6 Finite traversal space",
        "The number of simple path instances in G_I is at most "
        "Σ_k |N_I|!/(|N_I|−k)! · m^k, where m ≥ 1 is the maximum number of "
        "edges between two distinct nodes in both directions (1 without edges); in "
        "one direction if no hop is reversed.",
        (E, W),
        Status.HOLDS,
        (
            "check:test_claim_simple_path_bound_one_label",
            "check:test_claim_simple_path_bound_parallel_edges",
            "check:test_claim_simple_path_bound_with_reverse_hops",
            "check:test_claim_simple_path_bound_counterexample",
            "check:test_claim_simple_path_bound_reverse_counterexample",
        ),
        "k read as the number of nodes, 1 ≤ k ≤ |N_I|; every one-label graph on "
        "≤ 4 nodes (m = 1); every graph on ≤ 3 nodes with up to 2 parallel "
        "edges of distinct labels per ordered pair, and on 2 nodes with up to 3 "
        "(m ≤ 6 with reverse hops)",
        "simple path instances are counted by §3.3 key, so parallel edges are "
        "distinct instances",
        "the bound was Σ_k |N_I|!/(|N_I|−k)!, which counts node sequences: nodes "
        "a, b and edges (a,b,x), (a,b,y), (a,b,z) give 5 simple path instances "
        "(2 of length 0, 3 of length 1) against 4; the corrected bound is 24. Then m counted an ordered pair only: "
        "edges (a,b) and (b,a) with reverse hops give 6 instances against 4 for "
        "m = 1; the bound for m = 2 is 12 (#282)",
    ),
    Claim(
        "CLM-8.6-PATTERNS",
        "§8.6 Finite traversal space",
        "There are Σ_{j=0}^{k} F(2j+1)·(2·|E_S|)^j ≤ Σ_{j=0}^{k} (6·|E_S|)^j path "
        "patterns of at most k hops, F the Fibonacci numbers.",
        (E,),
        Status.HOLDS,
        (
            "check:test_claim_pattern_count",
            "check:test_claim_pattern_count_counterexample",
        ),
        "|E_S| ≤ 3, k ≤ 4: every pattern generated from the grammar of §3.2, "
        "equal in number to the first sum",
        "",
        "the bound Σ_j (2·|E_S|)^j counts hop sequences and not how Repeats group "
        "them: one edge type and one hop give 5 patterns against 3 (#282)",
    ),
    Claim(
        "CLM-8.7-CONE",
        "§8.7 Cone intersection theorem; §6.2 Rule 9",
        "G_A* ∩ G_*B = G_AB, for node and edge sets; Rule 9 is therefore exact.",
        (E, R),
        Status.HOLDS,
        (
            "check:test_claim_cone_intersection_identity",
            "check:test_claim_cone_old_counterexample_now_holds",
            "check:test_claim_cone_rule_on_nested_trims",
            "cases:CONE-*",
        ),
        "every directed graph on ≤ 3 nodes, self-loops included, every (A, B); Rule 9 on "
        "the tuples of nested TrimJoins, for every shape of at most 3 edges with two "
        "labels on 3 nodes",
        "false under the simple-path reading of §3.4.2 before #139 (A→X, X→B, B→n, "
        "n→X); the spec now defines the cones by reachability",
    ),
    Claim(
        "CLM-8.8-ALLEN",
        "§8.8 Allen exhaustiveness",
        "For two intervals of the domain (s < e, NULL bounds as ±∞) exactly one of "
        "the 13 relations holds, and the three-comparison tree of the proof picks "
        "it; a degenerate interval satisfies none.",
        (E, R, P),
        Status.HOLDS,
        ("check:test_claim_allen_exhaustive", "cases:TO-THM-*"),
        "every pair of intervals with bounds in {0, …, 5, NULL}",
    ),
    Claim(
        "CLM-8.9-HIER",
        "§8.9 Temporal property class hierarchy",
        "On one infinite trace SAFETY is Π₁ (safety), LIVENESS Σ₁ (guarantee), "
        "RESPONSE and RECURRENCE without a window Π₂ (recurrence), PERSISTENCE Σ₂ "
        "(persistence); RECURRENCE with a fixed window is Π₁.",
        (C,),
        Status.CITED,
        (),
        note="Manna and Pnueli [31]; the correspondence of the classes with Σ and Π "
        "is Theorem 6 of Sickert and Esparza [32]. That a fixed window makes "
        "RECURRENCE a safety property is argued in the text, not cited. Until #282 "
        "the text named RECURRENCE's class GF, which is a form of formula",
    ),
    Claim(
        "CLM-8.10-ENTROPY",
        "§8.10 SIGNATURE_ENTROPY",
        "H = 0 iff one signature type occurs; H = log₂ k for k equally frequent "
        "types, the maximum over k types.",
        (E,),
        Status.HOLDS,
        ("check:test_claim_entropy",),
        "every count vector of ≤ 4 types with counts ≤ 4",
    ),
    Claim(
        "CLM-8.11-QC",
        "§8.11 Question completeness theorem",
        "Under QH1–QH6 Q_valid(A, B) is finite and enumerable from the schema, "
        "membership is decidable, and every concrete query whose Join connects A and "
        "B over G_AB is q(π), up to the canonical form.",
        (E, P),
        Status.HOLDS,
        (
            "check:test_claim_question_membership",
            "check:test_claim_question_coverage",
            "check:test_claim_two_refs_compared_both_ways",
            "check:test_claim_question_coverage_counterexample",
        ),
        "the seven schemas and the Join of CLM-8.11-ENUM, grade ≤ 2. Membership: "
        "`tests/conformance/questions.py` judges 182,122 skeletons as written, right "
        "or wrong, one at a time by the clauses of §2.4, §4.1, §4.2 and §5.2.3; those "
        "it accepts are the 6,496 of the enumeration. Coverage: every one that breaks "
        "no rule, with each of five constants in a slot (three where there are two "
        "slots), 71,088 queries; 29,660 can be constructed, and each is a listed "
        "skeleton with valid values that has the same clauses and keeps the same "
        "tuples, NULL included; 34,666 are refused, and none of them is",
        "part 1 is CLM-8.11-ENUM. The check covers the part of Q_valid that §12.3 "
        "lists; 6,762 of the queries are valid and outside it: a Real compared with "
        "an Int, one operator with two constants, an AVG with a warning, two "
        "Refs compared both ways. Longer paths, expressions of depth ≥ 1, In, "
        "IsNull, IsNotNull, Holds, SignaturePred, nested PathPreds and grade ≥ 3 rest "
        "on the proof. A query about one type alone lies in no question space",
        "the hypotheses did not bound the nesting of PathPreds, the joins, the slots "
        "per atom or the length of lists (#282). Part 3 covered a query on A alone; "
        "§8.15 had no slot for the arguments of NTILE, LEAD, LAG and the "
        "percentiles, nor for scd_resolution and time_zone, and gave a threshold the "
        "property's domain, which has no 0.5 for an Int; the bounds "
        "of QH3 were not said to count the canonical form; the construction left "
        "out IsNull, IsNotNull and Holds (#139)",
    ),
    Claim(
        "CLM-8.11-ENUM",
        "§8.11 Question completeness, part 1; §12.3 `dgm_what_can_i_answer` "
        "enumeration",
        "The construction (a)–(e) of §12.3, with its Σ rules, lists each skeleton "
        "of the part of Q_valid(𝒜) it describes exactly once and in non-decreasing "
        "grade.",
        (E,),
        Status.HOLDS,
        (
            "check:test_claim_question_enumeration",
            "check:test_claim_enumerated_filters_are_distinct_questions",
            "check:test_claim_enumerated_filters_counterexample",
        ),
        "an enumeration written from §8.11, §12.3, §4.1, §4.2 and §5.2.3 in "
        "`tests/conformance/qvalid.py` (no `sqldim`), compared as a set and a "
        "count with the lattice's generator: every skeleton of grade ≤ 2 over "
        "two anchors and one edge type with h = 1 (one Join), for seven schemas "
        "— no properties; a numeric dimension attribute; a String property on "
        "a BRONZE dimension and a Boolean; an ADDITIVE measure; a NON_ADDITIVE "
        "measure; a Degenerate attribute; an Integer and a Real — 6,496 skeletons, none missing, "
        "none extra, none twice; every filter of at most two BDD nodes over the six "
        "operators on a slot, the six on two Refs and one PathPred, compared "
        "after the rewriting of §6.1 and up to renaming slots",
        "evidence that sqldim's enumeration meets the definition on this "
        "domain. Grade ≤ 2 keeps every filter to two atoms, where the reduced "
        "BDD size does not depend on the variable order that §8.14 leaves to "
        "the atoms' encoding. Outside the domain: properties of a "
        "FactlessFact, constellations (DA1–DA3), time-ordered bridges and "
        "Joins of more than one hop",
        "the enumeration listed every Boolean function of the atoms, so x ≠ ? also "
        "as NOT(x = ?), which §6.1 makes one predicate; a negated comparison is now "
        "written with the opposite operator (#283)",
    ),
    Claim(
        "CLM-8.11-QH",
        "§8.11 Outside the claim (each hypothesis is used)",
        "Without any one of QH1–QH6 the set of questions has an infinite family "
        "of distinct members, so part 1 fails.",
        (W,),
        Status.HOLDS,
        ("check:test_claim_question_hypotheses_are_used",),
        "the first members of one family per hypothesis — QH1: 0 … 3 Boolean "
        "properties; QH2: paths of 1 … 6 hops, told apart by chains, and Joins "
        "of 1 … 6 paths, by their number of tuples; QH3: sums of 1 … 6 terms, told "
        "apart by x = 1, EX nested 1 … 6 times, told apart by chains, and "
        "x = c₁ OR … with 1 … 6 constants; QH4: 1 … 6 aggregate functions; "
        "QH5: x > c for six constants, told apart by the values of x; QH6: six "
        "spellings p, NOT NOT p, … of one Boolean function",
        "the check shows that the members compared are distinct (QH1 and QH4: "
        "that their number grows). That each family continues for every n is "
        "evident from its definition and is not checked",
    ),
    Claim(
        "CLM-8.13-WALK",
        "§8.13 Theorem 1 (key step) and Theorem 2",
        "For a one-hop body under Repeat(·, 0, UNBOUNDED), SIMPLE, TRAIL and walk "
        "semantics (the Datalog rules of Theorem 1, as a least fixpoint) agree on "
        "EF φ, EX φ and E(φ U ψ); with min = 1 SIMPLE and walks differ.",
        (E, W),
        Status.HOLDS,
        (
            "check:test_claim_walk_equals_simple_one_hop",
            "check:test_claim_walk_min_one_counterexample",
        ),
        "every one-label graph on 3 nodes (self-loops included for EF and EX, "
        "excluded for E(φ U ψ)), every two-valued labelling of φ, ψ, start node "
        "fixed by symmetry; min = 1 by the witness s ⇄ t",
        "",
        "the proof used the agreement for every min, which s ⇄ t with φ at s only "
        "refutes under SIMPLE; the spec now starts the recursion after the first "
        "min iterations (#282)",
    ),
    Claim(
        "CLM-8.13-D4",
        "§8.13 Why D4 is needed",
        "For a body of two or more hops, walk and simple-path existence differ. For "
        "an UNBOUNDED Repeat before another element, EF φ along walks differs from "
        "EF φ over SIMPLE and over TRAIL instances.",
        (W, C),
        Status.HOLDS,
        (
            "check:test_claim_two_hop_body_breaks_walk_reading",
            "check:test_claim_unbounded_repeat_before_another_element_counterexample",
        ),
        "one witness each: (a·a)* from s to t on s→t, t→u, u→v, v→t; "
        "Repeat(e, 0, UNBOUNDED)·f from s with φ at p only, on s ⇄ p with an f-edge "
        "from s (SIMPLE) and on s→q→r→p→q with an f-edge from r (TRAIL). "
        "NP-completeness of the first case is cited [19]; that of the second, under "
        "SIMPLE, is a reduction in the specification from two disjoint paths [33]",
        corrected="D4 let an UNBOUNDED Repeat stand anywhere in the pattern of a "
        "PathPred. On s ⇄ p with an f-edge from s, EF φ over Repeat(e, 0, "
        "UNBOUNDED, SIMPLE)·f with φ at p is false, and the proof's program derived "
        "it; the query is NP-complete, so the theorem and its corollary were false "
        "unless PTIME = NP. D4 now admits such a Repeat only as the last element "
        "(#139)",
    ),
    Claim(
        "CLM-8.13-FD",
        "§8.13 Why each condition of F_D is there",
        "Without any one of D1–D6 a step of the proof of Theorem 1 fails.",
        (W, C),
        Status.HOLDS,
        ("check:test_claim_fragment_conditions_are_used",),
        "one witness per condition — D1, D2: SUM and × of the values 2 and 3 "
        "give a value that no program derives; D3: EG φ on s ⇄ t → w holds for "
        "walks and not for maximal simple traces; D4: the witnesses of "
        "CLM-8.13-D4; D5: EF φ on s → t → u differs under ALL and SHORTEST; "
        "D6: P = N EXCEPT P is refused as unstratified and has no solution",
        "the witnesses show that the translation of the proof does not carry "
        "over. Only for D1 and D2 does that rule out every program, by [20], "
        "and for D2 only where the created value is part of the result. For D4 "
        "the literature does so if PTIME ≠ NP; for D3, D5 and D6 no claim is made "
        "that no program exists",
    ),
    Claim(
        "CLM-8.13-T1",
        "§8.13 Theorem 1 (F_D ⊆ Datalog¬,≤)",
        "Every query in F_D has a stratified Datalog program computing it.",
        (E, P),
        Status.HOLDS,
        (
            "check:test_claim_datalog_inclusion_of_joins",
            "check:test_claim_datalog_inclusion_of_joins_at_an_instant",
            "check:test_claim_datalog_inclusion_of_nested_paths",
            "check:test_claim_datalog_inclusion_of_long_bodies",
            "check:test_claim_datalog_inclusion_of_compositions",
            "check:test_claim_datalog_inclusion_of_trims",
            "check:test_claim_trim_criteria_are_judged_once",
            "check:test_claim_trim_example_of_a_star",
            "check:test_claim_fragment_reference_reads_paths_as_the_oracle",
            "check:test_claim_datalog_inclusion_counterexample",
        ),
        "the program of the proof, built and run by `tests/conformance/fragment.py`, "
        "against the meaning of the query on sets, for 1,544 queries: a Join of one or "
        "two PathJoins, optional or not, or a CrossJoin, with eight conditions over "
        "two aliases (IN, IsNull and IsNotNull included) and results with NULL; the "
        "same at four instants over edges with a validity; a PathPred, or its "
        "negation, on either alias, whose sub_filter reads the tuple of the Join or "
        "nests a second PathPred; bodies of two hops; one TrimJoin, or one around another, "
        "with each of nine criteria; and JOIN, UNION, INTERSECT, EXCEPT "
        "and WITH over them. 26 patterns: hops in both directions, Repeats of one and "
        "of two hops, finite and UNBOUNDED, in every mode. On graphs with labels e and f: "
        "every shape of at most 3 edges on 3 nodes, with a part of the choices of "
        "x ∈ {NULL, 0, 1, 2}, and a chain of 5 nodes with each other edge — "
        "124,329 comparisons",
        "a sample of F_D, not all of it: one property, at most one nested PathPred, and "
        "each family on a part of the graphs. MIN_DEGREE above 2, a trim inside a "
        "CrossJoin, three anchors, TemporalOrdering, "
        "properties of edges and versions of nodes rest on the proof",
        "D2 spoke of ScalarConds only, so CONCURRENT with a tolerance was in F_D, and "
        "no program computes it. The proof did not treat TrimJoin, whose degree "
        "criteria had no definition (now D75); nor did it treat an optional PathJoin, NULL in a result, or a sub_filter that "
        "reads the Join (#139). An UNBOUNDED Repeat before another element: see "
        "CLM-8.13-D4",
    ),
    Claim(
        "CLM-8.13-TRANSL",
        "§8.13 Theorem 1, the translation of its proof",
        "The proof's translation — conditions in the T⁺ form with NULL as an "
        "absent fact, a fixed-length path or finite-max Repeat as a union of "
        "edge conjunctions with ≠ literals for SIMPLE and TRAIL, the recursion "
        "after the first min iterations for an UNBOUNDED one-hop Repeat, which may "
        "follow other elements, a negated PathPred and EXCEPT as a "
        "negated IDB literal — is a safe, stratified Datalog¬,≤ program whose "
        "perfect model is the query's result.",
        (E,),
        Status.HOLDS,
        (
            "check:test_claim_datalog_translation",
            "check:test_claim_datalog_translation_after_min_iterations",
            "check:test_claim_datalog_translation_of_an_unbounded_last_element",
            "check:test_claim_walk_min_one_counterexample",
        ),
        "unary queries anchored on one node type, against the reference "
        "semantics: 392 conditions (comparison with a constant and of two "
        "properties under all six operators, IsNull, NOT, AND, OR to depth 2) "
        "on a node with x, y ∈ {NULL, 0, 1, 2}; 51 queries — EXISTS with "
        "EVENTUALLY, UNTIL and NEXT over one hop, two hops, Repeat(e, 0|1|2, "
        "UNBOUNDED, SIMPLE|TRAIL), Repeat(e, 0, 2, SIMPLE|WALK) and "
        "Repeat(e, 1, 2, TRAIL), with "
        "a sub_filter that is UNKNOWN on NULL, their negations, two mixed "
        "conditions, UNION, INTERSECT and EXCEPT — on every graph with one edge "
        "label and x ∈ {NULL, 0, 1}, on 3 nodes without self-loops and on 2 "
        "with them, up to isomorphism (406 graphs); 18 queries — EVENTUALLY, "
        "UNTIL and NEXT over Repeat(e, 1|2|3, UNBOUNDED, SIMPLE|TRAIL) — on "
        "every graph of 4 edges that touches 4 nodes, x ∈ {0, 1, 2}, up to "
        "renaming of the unlabelled graph (1,863 graphs); 120 queries — EVENTUALLY and "
        "UNTIL, their negations, and NEXT over one hop f, one hop e, "
        "Repeat(f, 0, 2, SIMPLE) or Repeat(f, 2, 2, SIMPLE), followed by "
        "Repeat(e, 0|1|2, UNBOUNDED, SIMPLE|TRAIL) — on every graph with edge labels "
        "e and f, 3 nodes and 1 to 3 edges without self-loops, x ∈ {0, 1, 2}, up to "
        "renaming of the unlabelled graph (1,458 graphs). The stratified evaluator "
        "is `tests/conformance/datalog.py`, which refuses an unsafe or "
        "unstratified program",
        "",
        "the recursion was the same for every min and the domain named "
        "Repeat(e, 1, UNBOUNDED, SIMPLE) without testing it; there it differed "
        "from the reference in 157 of 812 cases (#282)",
    ),
    Claim(
        "CLM-8.13-PTIME",
        "§8.13 Corollary (data complexity of F_D) and table",
        "F_D has polynomial data complexity; simple regular paths are NP-complete; "
        "counting simple paths is #P-complete; Immerman–Vardi does not make "
        "Q_algebra capture PTIME.",
        (C,),
        Status.CITED,
        (),
        note="Abiteboul, Hull, Vianu [20]; Mendelzon and Wood [19]; Valiant [18]; "
        "Immerman [16], Vardi [17]",
    ),
    Claim(
        "CLM-8.14-CANON",
        "§8.14 Canonical form theorem (soundness)",
        "Two composed queries that reduce to the same query DAG node are equivalent.",
        (E, P),
        Status.HOLDS,
        (
            "check:test_claim_canonical_form_is_sound",
            "check:test_claim_canonical_form_counterexample",
        ),
        "the `make` and `contains` of §8.14 written again in the check: every UNION "
        "and INTERSECT up to two operators deep over 8 Band 1 leaves (a dimension "
        "alone or joined to a fact, with 4 filters over one atom), on the instance "
        "with one entity of each kind",
        "JOIN nodes, Bands 2 and 3 and filters over several atoms are outside the "
        "domain and rest on the proof",
        "`contains` compared the filters of two leaves and not their joins: "
        "UNION(customers with x > 5, customers joined to a sale) reduced to the "
        "second and lost a customer with no sale. sqldim compares the joins (#282)",
    ),
    Claim(
        "CLM-8.15-PARAM",
        "§8.15 Parameter completeness; finite parametric skeleton",
        "An algorithm reads q and Σ|_AB and gives the slots of q, their domains and a "
        "decidable predicate for Π_valid(q); its projection on the slots of finite "
        "domain is finite.",
        (E, P),
        Status.HOLDS,
        (
            "check:test_claim_parameters_are_characterized",
            "check:test_claim_parameters_annotations_alone_counterexample",
        ),
        "the algorithm written from §8.15 in `tests/conformance/params.py` for the "
        "slots of a path (strategy, k, min, max, mode) and of a TemporalOrdering "
        "(relation, tolerance): one path with or without Repeat and promotion, one "
        "ordering for every pair of grains, both together, and two paths; every "
        "value of a finite domain, ℕ up to 3, tolerance −1, 0 and 1. For each "
        "assignment its predicate is compared with the oracle, which judges the "
        "values by the clauses of §3.2, §3.3 and §3.5",
        "filters, windows, resolution and algorithm arguments are outside the "
        "domain. They rest on the proof. AggFn and GroupBy are fixed by the "
        "skeleton, so their rules decide whether q is in Q_valid (CLM-8.11-ENUM)",
        "Π_valid(q) was defined by the annotation constraints alone, so it held "
        "Repeat(p, 3, 2) and a WALK without a finite max, which no query can have; "
        "the construction rules are now part of it. Two rows of the annotation "
        "table named no condition (SCD1, CAUSAL) (#139)",
    ),
    Claim(
        "CLM-8.16.6-NBHD",
        "§8.16.6 Neighbourhood size under local moves",
        "The neighbourhood has at most m + g·(|V_P| − g) + 2L·|E_AB| + a·|AggFn| "
        "+ 2|P_ord| + Σ(|D_p| − 1) elements, one line per move kind, where g is "
        "the number of GroupBy keys of q.",
        (E, W),
        Status.HOLDS,
        (
            "check:test_claim_neighbourhood_bound",
            "check:test_claim_neighbourhood_bound_on_a_toy_space",
            "check:test_claim_neighbourhood_bound_counterexample",
        ),
        "the GroupBy line exactly, for every key set of every size g over "
        "|V_P| ≤ 6 properties; all six lines together by comparing pairs of points "
        "of a toy space of 18,432 (2 atoms, 3 properties, 2 hops, 1 aggregate, an "
        "ordered and an unordered parameter), from 96 of them; "
        "the §8.16.8 arithmetic (56)",
        "",
        "the line read 'replace one GroupBy key ≤ |V_P|', which fails when q "
        "groups by g ≥ 2 keys: replacing one of them gives g·(|V_P| − g) "
        "neighbours, 6 > 5 for g = 2, |V_P| = 5. Polynomiality is unaffected",
    ),
    Claim(
        "CLM-ADR7-METRIC",
        "ADR 0007 d_S",
        "d_S, the unit-weight shortest-path distance in the undirected move graph "
        "M, is a metric on each connected component of M; BFS to depth k visits at "
        "most Σ_{j≤k} N^j skeletons; the ADR's example has d_S = 3.",
        (E,),
        Status.HOLDS,
        ("check:test_claim_shortest_path_metric", "check:test_claim_move_graph"),
        "every undirected graph on ≤ 5 nodes; a toy move graph of 3 atoms × 3 "
        "keys × 2 hops × 3 AggFns",
        "the example reads 'order count' as COUNT over the same argument; a "
        "change of measure argument is not one of the four moves",
    ),
)


def _artifact(a: str) -> str:
    kind, _, ref = a.partition(":")
    if kind == "check":
        return f"`{CHECKS}::{ref}`"
    return f"cases `{ref}`"


def render() -> str:
    n = {s: sum(c.status is s for c in CLAIMS) for s in Status}
    lines = [
        BEGIN,
        "",
        f"{len(CLAIMS)} claims: {n[Status.HOLDS]} hold on their checked domain, "
        f"{n[Status.COUNTEREXAMPLE]} have a counterexample, {n[Status.CITED]} "
        f"only cited, {n[Status.UNCHECKED]} are not independently evidenced.",
        "",
        "| Claim | Clause | Evidence | Status | Artifacts |",
        "|---|---|---|---|---|",
    ]
    for c in CLAIMS:
        kinds = "; ".join(k.value for k in c.kinds)
        arts = "<br>".join(_artifact(a) for a in c.artifacts) or "—"
        lines.append(f"| `{c.id}` | {c.clause} | {kinds} | {c.status.value} | {arts} |")
    lines += ["", "### Statements and checked domains", ""]
    for c in CLAIMS:
        lines.append(f"- **`{c.id}`** — {c.statement}")
        if c.domain:
            lines.append(f"  *Domain:* {c.domain}.")
        if c.note:
            lines.append(f"  *Note:* {c.note}.")
    lines += ["", "### Counterexamples", ""]
    open_ = [c for c in CLAIMS if c.status is Status.COUNTEREXAMPLE]
    for c in open_:
        lines.append(f"- **`{c.id}`** ({c.clause}): {c.note}.")
    if not open_:
        lines.append("None open.")
    lines += ["", "### Corrected after a counterexample", ""]
    lines += [
        f"- **`{c.id}`** ({c.clause}): {c.corrected}." for c in CLAIMS if c.corrected
    ]
    lines += ["", END]
    return "\n".join(lines) + "\n"


def committed() -> str:
    text = DOC.read_text(encoding="utf-8")
    start, end = text.index(BEGIN), text.index(END) + len(END)
    return text[start:end] + "\n"


def write() -> None:
    text = DOC.read_text(encoding="utf-8")
    start, end = text.index(BEGIN), text.index(END) + len(END)
    DOC.write_text(text[:start] + render().rstrip("\n") + text[end:], encoding="utf-8")


if __name__ == "__main__":
    if "--write" in sys.argv:
        write()
    else:
        sys.stdout.write(render())
