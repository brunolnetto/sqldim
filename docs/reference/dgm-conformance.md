# DGM semantic conformance suite

`tests/conformance/` checks the DGM core against an executable reading of its
specification (`docs/motivation/dimensional_graph_modelling.md`, `docs/adr/`).
It was built for issue #137 (AUD-09) and is the common oracle for the
per-backend matrix (#138) and the theoretical claims (#139).

## How it is built

- **Oracle** (`tests/conformance/oracle/`). A small reference semantics in
  pure Python over tiny in-memory graphs, written from the definitions: maximal
  finite traces and the empty-domain policy (ADR 0001), Kleene logic and
  `NotTrue` (§4.1, §6.1), the Allen relations with open and degenerate
  intervals (§3.2, §8.8), `version`/`valid` and AS_WAS/AS_IS (§2.5, §2.6),
  AD1–AD4, fan-out and drill-across (§2.4, §4.2, §5.2.2), anchor sets by walk
  enumeration (§3.4.6), the RelationshipSubgraph cones by reachability (§3.4.2), and the §6.1 BDD questions decided by enumerating the
  atoms' meaning. It imports nothing from `sqldim`; a test enforces this.
- **Cases** (`tests/conformance/cases/`). Data: id, clause, rule, fixture,
  inputs and, where the specification states one (a worked example or table),
  the expected value. `test_oracle.py` checks the oracle against every stated
  value. Other cases are derived from the definitions and decided by the oracle.
- **Backends** (`tests/conformance/runners/`). An adapter per implementation
  path: `DGMQuery.to_sql()` and `DGMPlanner.plan_query()` executed on DuckDB,
  `TemporalOrdering.to_sql()` on DuckDB, `DGMPredicateBDD`, `DGMModel` with the
  anchor-set functions, and `Grain`. A new backend is one `Backend` and its
  expectations; cases and oracle do not change. #138 added PostgreSQL through
  DuckDB, the refusals of the targets without an emitter, write planning
  (Rules 8 and 10) and the sinks. Their capability matrix, per target and
  sink, is `docs/reference/dgm-backend-matrix.md`.
- **Expectations** (`tests/conformance/expectations.py`). A disagreement is
  never fixed in the oracle. It is a strict `xfail` with its reason; a
  wholesale rejection by the implementation is *refused*; a missing construct
  is *not expressible*. All three are checked, so the matrix cannot go stale.

A passing case shows the observed value equals the specified one on that
fixture, and no more. Where a backend's code is wrong in general but happens to
give the right value on a fixture, the case passes; a sibling case exposes it
(before #173, `CTL-A-c-AF` exposed the FORALL templates that `to_sql()`
then rendered for a temporal mode; it now refuses every mode).

Run it with `PYTHONPATH=. pytest tests/conformance -n 4`. Regenerate the
matrix below with `PYTHONPATH=. python -m tests.conformance.matrix --write`;
`test_matrix.py` fails when it is out of date.

## Traceability matrix

Cells count cases per status: *pass*, **non-conf.** (strict xfail), *refused*
(fail-closed rejection), *n/e* (no construct). `—`: the backend does not
implement the area.

<!-- BEGIN GENERATED: tests/conformance/matrix.py -->

469 cases; 249 carry a value stated by the specification, the others are derived by the oracle from the definitions. Every case is checked against the oracle.

| Clause | Cases | `duckdb-dgmquery` | `duckdb-plan-ir` | `duckdb-ordering` | `dgm-bdd` | `duckdb-question-algebra` | `dgm-model` | `dgm-annotations` | `dgm-planner-model` | `pg-duckdb-plan-ir` | `planner-refusals` | `dgm-write-plan` | `sink-duckdb` | `sink-parquet` | `sink-postgresql` | `sink-motherduck` | `sink-delta` | `sink-iceberg` | `artifact-duckdb` | `artifact-postgresql` | `artifact-iceberg` |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| ADR 0001 Empty-domain policy; §4.1 Empty domain | `CTL-A-c0-AF-REQ` … `CTL-B-a2-AX-VAC` (12) | 4 pass, 2 refused, 6 n/e | 6 pass, 6 n/e | — | — | — | — | — | — | 6 pass, 6 n/e | 6 refused, 6 n/e | — | — | — | — | — | — | — | — | — | — |
| ADR 0001 Truth conditions (UNTIL is strong) | `PP-UNTIL-01`, `PP-UNTIL-02` | 2 pass | 2 pass | — | — | — | — | — | — | 2 pass | 2 refused | — | — | — | — | — | — | — | — | — | — |
| ADR 0001 Truth conditions (UNTIL is strong); §4.1 | `CTL-U-01` … `CTL-U-05` (5) | 5 refused | 5 pass | — | — | — | — | — | — | 5 pass | 5 refused | — | — | — | — | — | — | — | — | — | — |
| ADR 0001 Truth conditions; §4.1 Path semantics | `CTL-A-c-EF` … `CTL-B-a2-EX-VAC` (30) | 14 pass, 10 refused, 6 n/e | 24 pass, 6 n/e | — | — | — | — | — | — | 24 pass, 6 n/e | 24 refused, 6 n/e | — | — | — | — | — | — | — | — | — | — |
| ADR 0003 / §5.1 one reference instant τ | `SCD-TAU-01` | 1 refused | 1 refused | — | — | — | — | — | — | 1 refused | 1 refused | — | — | — | — | — | — | — | — | — | — |
| §2.1 / §3.1 Edge types of a hop | `HOP-01` … `HOP-08` (8) | — | — | — | — | — | — | — | 8 pass | — | — | — | — | — | — | — | — | — | — | — | — |
| §2.1 Structural invariants (V_S ⊆ D_S × F_S) | `MOD-08`, `MOD-09`, `MOD-10`, `MOD-11` | — | — | — | — | — | 4 pass | — | — | — | — | — | — | — | — | — | — | — | — | — | — |
| §2.4 Additivity AD1–AD4 and grain defaults | `ADD-01` … `ADD-15` (15) | — | — | — | — | — | — | 12 pass, 3 refused | 13 pass, 2 n/e | — | — | — | — | — | — | — | — | — | — | — | — |
| §2.4 Numeric dimension attributes | `DIMA-01` … `DIMA-05` (5) | — | — | — | — | — | — | — | 5 pass | — | — | — | — | — | — | — | — | — | — | — | — |
| §2.4 write_mode REFRESH (MERGE, atomic swap); §6.2 Rule 10 | `SINK-MG-01`, `SINK-MG-02`, `SINK-MG-03`, `SINK-MG-04` | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | 4 pass | 4 pass | 4 pass |
| §2.5 SCD resolution: as-was and as-is | `SCD-01` … `SCD-05` (5) | 5 pass | 5 pass | — | — | — | — | — | — | 5 pass | 5 refused | — | — | — | — | — | — | — | — | — | — |
| §2.5 SCD2 versions; §2.6 M2 (a closed version has valid_to set) | `SINK-CL-01`, `SINK-CL-02`, `SINK-CL-03`, `SINK-CL-04` | — | — | — | — | — | — | — | — | — | — | — | 4 pass | 4 pass | 4 pass | — | 4 refused | 4 pass | — | — | — |
| §2.6 Declared model (well-formedness at construction); §2.4 argument kinds | `MOD-01` … `MOD-07` (7) | — | — | — | — | — | 7 pass | — | — | — | — | — | — | — | — | — | — | — | — | — | — |
| §2.6 Declared model: §2.1 invariants are not construction checks | `MOD-12` | — | — | — | — | — | 1 pass | — | — | — | — | — | — | — | — | — | — | — | — | — | — |
| §2.6 Version and validity at an instant (half-open windows) | `SCD-V-01` … `SCD-E-06` (13) | 13 pass | 13 pass | — | — | — | — | — | — | 13 pass | 13 refused | — | — | — | — | — | — | — | — | — | — |
| §3.2 Alias uniqueness (C ∩ L ≠ ∅ rejected) | `PP-ALIAS-04` | 1 pass | 1 pass | — | — | — | — | — | — | 1 pass | 1 refused | — | — | — | — | — | — | — | — | — | — |
| §3.2 Repeat well-formedness | `CON-R2-01` … `CON-R-02` (7) | 7 pass | 7 pass | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — |
| §3.2 Repetition and RepeatMode; PathJoin under ALL | `RJ-01` … `RJ-06` (6) | 6 refused | 6 pass | — | — | — | — | — | — | 6 pass | 6 refused | — | — | — | — | — | — | — | — | — | — |
| §3.2 TemporalOrdering semantics (Allen, half-open, NULL bounds) | `TO-PRECEDES-proper` … `TO-EQUALS-degenerate` (39) | — | — | 39 pass | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — |
| §3.2 Typing of TemporalOrdering (TO1–TO4) | `TO-TYPE-01`, `TO-TYPE-02`, `TO-TYPE-03`, `TO-TYPE-04` | — | — | 3 pass, 1 n/e | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — |
| §3.2 point relations (NULL TimePoint is UNKNOWN) | `TO-BEFORE-pt`, `TO-AFTER-pt`, `TO-CONCURRENT-pt`, `TO-CONCURRENT-tol1` | — | — | 4 pass | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — |
| §3.3 Strategy (deterministic ≺ order) | `PP-STR-01`, `PP-STR-02`, `PP-STR-03`, `PP-STR-04` | 1 pass, 3 refused | 4 pass | — | — | — | — | — | — | 4 pass | 4 refused | — | — | — | — | — | — | — | — | — | — |
| §3.4.2 RelationshipSubgraph by reachability | `CONE-01`, `CONE-02`, `CONE-05`, `CONE-06` | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — |
| §3.4.6 Anchor sets (AS1–AS3, N_𝒜, E_𝒜, Σ|_𝒜) | `AS-01` … `AS-GEN-11-edges` (50) | — | — | — | — | — | 50 pass | — | — | — | — | — | — | — | — | — | — | — | — | — | — |
| §3.5 Evaluation contexts (Refs in C ∪ L) | `PP-ALIAS-01`, `PP-ALIAS-02`, `PP-ALIAS-03` | 3 pass | 3 pass | — | — | — | — | — | — | 3 pass | 3 refused | — | — | — | — | — | — | — | — | — | — |
| §3.5 L-promotion | `PP-PROM-01` | 1 pass | 1 pass | — | — | — | — | — | — | 1 pass | 1 n/e | — | — | — | — | — | — | — | — | — | — |
| §4.1 AF and AG are distinct; FORALL elimination | `CTL-G1-AF` … `CTL-G2-NOT-EF` (8) | 8 n/e | 8 n/e | — | — | — | — | — | — | 8 n/e | 8 n/e | — | — | — | — | — | — | — | — | — | — |
| §4.1 Band table (B3: window, QUALIFY); §4.1 NULL rules | `WIN-01`, `WIN-02`, `WIN-03` | 3 pass | 3 pass | — | — | — | — | — | — | 3 pass | 3 refused | — | — | — | — | — | — | — | — | — | — |
| §4.1 Band table; §5.2 cross-band Ref rules | `CON-B-01` … `CON-B-10` (10) | 10 pass | 10 pass | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — |
| §4.1 Empty domain; ADR 0001 Empty-domain policy | `PP-EX-02`, `PP-FA-02`, `PP-FA-03`, `PP-NOT-03` | 3 pass, 1 n/e | 3 pass, 1 n/e | — | — | — | — | — | — | 3 pass, 1 n/e | 3 refused, 1 n/e | — | — | — | — | — | — | — | — | — | — |
| §4.1 FORALL elimination (CTL duality, NotTrue, REQUIRE_WITNESS guard) | `BDD-F-01`, `BDD-F-02`, `BDD-F-03`, `BDD-F-04` | — | — | — | 4 pass | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — |
| §4.1 FORALL with ONCE/SINCE; past-time modes need a time-ordered path | `PP-PAST-01`, `PP-PAST-02`, `PP-PAST-03` | 3 pass | 3 pass | — | — | — | — | — | — | 3 pass | 3 n/e | — | — | — | — | — | — | — | — | — | — |
| §4.1 NULL rules (NULL is not a literal) | `CON-N-01`, `CON-N-02` | 2 pass | 2 pass | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — |
| §4.1 Path-order modes and temporal modes (G^T); ADR 0001 Past-time modes | `CTL-PAST-ONCE-01` … `CTL-PAST-REJ-02` (18) | 2 pass, 15 refused, 1 n/e | 17 pass, 1 n/e | — | — | — | — | — | — | 17 pass, 1 n/e | 16 refused, 2 n/e | — | — | — | — | — | — | — | — | — | — |
| §4.1 PathPred; FORALL elimination with NotTrue; ADR 0001 | `PP-EX-01` … `PP-NULL-04` (8) | 8 pass | 8 pass | — | — | — | — | — | — | 8 pass | 8 refused | — | — | — | — | — | — | — | — | — | — |
| §4.1 Recorded traces and monitoring verdicts | `MON-01` … `MON-15` (15) | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — |
| §4.1 Temporal mode with a strategy; §3.3; ADR 0001 | `CTL-STR-01` … `CTL-STR-11` (11) | 11 refused | 11 pass | — | — | — | — | — | — | 11 pass | 11 refused | — | — | — | — | — | — | — | — | — | — |
| §4.1 evaluation position; ADR 0001 Definitions (path without a Repeat) | `CTL-POS-01` … `CTL-POS-10` (10) | 10 pass | 10 pass | — | — | — | — | — | — | 10 pass | 10 refused | — | — | — | — | — | — | — | — | — | — |
| §4.2 TemporalWindow LATEST / EARLIEST | `TAGG-01`, `TAGG-02` | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — |
| §4.2 What an aggregate counts (ENTITIES / PATHS) | `AGG-OVER-01`, `AGG-OVER-02`, `AGG-OVER-03`, `AGG-OVER-04` | 4 pass | 4 pass | — | — | — | — | — | — | 4 pass | 4 refused | — | — | — | — | — | — | — | — | — | — |
| §5.2.2 Drill-across (steps 1–3, DA4) | `DA-01`, `DA-02` | 2 pass | 2 pass | — | — | — | — | — | 2 pass | 2 pass | 2 refused | — | — | — | — | — | — | — | — | — | — |
| §5.2.2 Well-formedness of a constellation (DA1–DA3) | `DA-WF-01`, `DA-WF-02`, `DA-WF-03`, `DA-WF-04` | 4 pass | 4 pass | — | — | — | — | — | 4 pass | — | — | — | — | — | — | — | — | — | — | — | — |
| §6.1 / §8.3 propositional equivalence, tautology, implication | `BDD-P-01` … `BDD-P-GEN-23` (31) | — | — | — | 31 pass | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — |
| §6.1 Order theory of atoms (Δ_ord, O1–O6) | `BDD-O-01` … `BDD-O-08` (8) | — | — | — | 8 pass | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — |
| §6.1 Order theory of atoms: String equality always, order under a collation | `BDD-S-01` … `BDD-S-12` (12) | — | — | — | 12 pass | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — |
| §6.1 Three-valued logic (T⁺/T⁻ encoding, Δ_excl, Δ_null) | `BDD-K-01` … `BDD-K-08` (8) | — | — | — | 8 pass | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — |
| §6.1 Variables (canonical form of atoms) | `BDD-C-01`, `BDD-C-02`, `BDD-C-03` | — | — | — | 3 pass | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — |
| §6.2 Rule 10 with Delta and Iceberg writes (MERGE) | `WP-DELTA-merge`, `WP-ICEBERG-merge` | — | — | — | — | — | — | — | — | — | — | 2 pass | — | — | — | — | — | — | — | — | — |
| §6.2 Rule 8 APPEND (INSERT INTO); §2.4 write_mode | `SINK-RT-01`, `SINK-RT-02`, `SINK-RT-03` | — | — | — | — | — | — | — | — | — | — | — | 3 pass | 3 pass | 3 pass | — | 3 pass | 3 pass | — | — | — |
| §6.2 Rule 8 sink-aware write planning; Delta and Iceberg writes | `WP-DUCKDB-target` … `WP-ICEBERG-catalog` (14) | — | — | — | — | — | — | — | — | — | — | 14 pass | — | — | — | — | — | — | — | — | — |
| §6.2 Rule 8, §6.4 sink write semantics: statements executed by DuckDB | `SINK-SQL-W`, `SINK-SQL-C` | — | — | — | — | — | — | — | — | — | — | — | 2 pass | 2 pass | 2 pass | 2 pass | 1 pass, 1 refused | — | — | — | — |
| §8.13 Semiring structure (elements are sets); §6.2 Rule 11 extended | `ALG-01` … `ALG-08` (8) | — | — | — | — | 8 pass | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — |
| §8.2 Propositional completeness (proof by minterm construction) | `THM-PC-0000` … `THM-PC-1111` (16) | — | — | — | 16 pass | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — |
| §8.3 A BDD's paths to TRUE are disjoint cubes covering its minterms | `THM-CUBE-00` … `THM-CUBE-07` (8) | — | — | — | 8 pass | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — |
| §8.7 Cone intersection theorem (G_A* ∩ G_*B = G_AB) | `CONE-03` … `CONE-09` (5) | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — |
| §8.8 Allen exhaustiveness theorem | `TO-THM-01` | — | — | 1 pass | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — |
| §8.8 Outside the domain | `TO-THM-02` | — | — | 1 pass | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — |

### Non-conformances (strict xfail)

| Case | Backend | Observed vs. specified |
|---|---|---|

### Refused (fail-closed) and not expressible

| Case | Backend | Status | Reason |
|---|---|---|---|
| `CTL-A-c-EF` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-A-c-EG` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-A-c-EX` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-A-c-AF` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-A-c-AG` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-A-c-AX` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-A-c0-EF-REQ` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-A-c0-EG-REQ` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-A-c0-EX-REQ` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-A-c0-AF-REQ` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-A-c0-AG-REQ` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-A-c0-AX-REQ` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-A-c0-EF-VAC` | `duckdb-dgmquery` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-A-c0-EF-VAC` | `duckdb-plan-ir` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-A-c0-EF-VAC` | `pg-duckdb-plan-ir` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-A-c0-EF-VAC` | `planner-refusals` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-A-c0-EG-VAC` | `duckdb-dgmquery` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-A-c0-EG-VAC` | `duckdb-plan-ir` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-A-c0-EG-VAC` | `pg-duckdb-plan-ir` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-A-c0-EG-VAC` | `planner-refusals` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-A-c0-EX-VAC` | `duckdb-dgmquery` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-A-c0-EX-VAC` | `duckdb-plan-ir` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-A-c0-EX-VAC` | `pg-duckdb-plan-ir` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-A-c0-EX-VAC` | `planner-refusals` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-A-c0-AF-VAC` | `duckdb-dgmquery` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-A-c0-AF-VAC` | `duckdb-plan-ir` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-A-c0-AF-VAC` | `pg-duckdb-plan-ir` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-A-c0-AF-VAC` | `planner-refusals` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-A-c0-AG-VAC` | `duckdb-dgmquery` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-A-c0-AG-VAC` | `duckdb-plan-ir` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-A-c0-AG-VAC` | `pg-duckdb-plan-ir` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-A-c0-AG-VAC` | `planner-refusals` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-A-c0-AX-VAC` | `duckdb-dgmquery` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-A-c0-AX-VAC` | `duckdb-plan-ir` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-A-c0-AX-VAC` | `pg-duckdb-plan-ir` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-A-c0-AX-VAC` | `planner-refusals` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-B-a0-EF` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() reads no model: a Repeat PathJoin and a temporal mode over a Repeat's iterations need node identities, so it raises (plan with DGMPlanner(model=…)) |
| `CTL-B-a0-EF` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-B-a0-EG` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() reads no model: a Repeat PathJoin and a temporal mode over a Repeat's iterations need node identities, so it raises (plan with DGMPlanner(model=…)) |
| `CTL-B-a0-EG` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-B-a0-EX` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-B-a0-AF` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() reads no model: a Repeat PathJoin and a temporal mode over a Repeat's iterations need node identities, so it raises (plan with DGMPlanner(model=…)) |
| `CTL-B-a0-AF` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-B-a0-AG` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() reads no model: a Repeat PathJoin and a temporal mode over a Repeat's iterations need node identities, so it raises (plan with DGMPlanner(model=…)) |
| `CTL-B-a0-AG` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-B-a0-AX` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-B-a1-EF` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() reads no model: a Repeat PathJoin and a temporal mode over a Repeat's iterations need node identities, so it raises (plan with DGMPlanner(model=…)) |
| `CTL-B-a1-EF` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-B-a1-EG` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() reads no model: a Repeat PathJoin and a temporal mode over a Repeat's iterations need node identities, so it raises (plan with DGMPlanner(model=…)) |
| `CTL-B-a1-EG` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-B-a1-EX` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-B-a1-AF` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() reads no model: a Repeat PathJoin and a temporal mode over a Repeat's iterations need node identities, so it raises (plan with DGMPlanner(model=…)) |
| `CTL-B-a1-AF` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-B-a1-AG` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() reads no model: a Repeat PathJoin and a temporal mode over a Repeat's iterations need node identities, so it raises (plan with DGMPlanner(model=…)) |
| `CTL-B-a1-AG` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-B-a1-AX` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-B-a2-EF-REQ` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() reads no model: a Repeat PathJoin and a temporal mode over a Repeat's iterations need node identities, so it raises (plan with DGMPlanner(model=…)) |
| `CTL-B-a2-EF-REQ` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-B-a2-EG-REQ` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() reads no model: a Repeat PathJoin and a temporal mode over a Repeat's iterations need node identities, so it raises (plan with DGMPlanner(model=…)) |
| `CTL-B-a2-EG-REQ` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-B-a2-EX-REQ` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-B-a2-AF-REQ` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() reads no model: a Repeat PathJoin and a temporal mode over a Repeat's iterations need node identities, so it raises (plan with DGMPlanner(model=…)) |
| `CTL-B-a2-AF-REQ` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-B-a2-AG-REQ` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() reads no model: a Repeat PathJoin and a temporal mode over a Repeat's iterations need node identities, so it raises (plan with DGMPlanner(model=…)) |
| `CTL-B-a2-AG-REQ` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-B-a2-AX-REQ` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-B-a2-EF-VAC` | `duckdb-dgmquery` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-B-a2-EF-VAC` | `duckdb-plan-ir` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-B-a2-EF-VAC` | `pg-duckdb-plan-ir` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-B-a2-EF-VAC` | `planner-refusals` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-B-a2-EG-VAC` | `duckdb-dgmquery` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-B-a2-EG-VAC` | `duckdb-plan-ir` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-B-a2-EG-VAC` | `pg-duckdb-plan-ir` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-B-a2-EG-VAC` | `planner-refusals` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-B-a2-EX-VAC` | `duckdb-dgmquery` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-B-a2-EX-VAC` | `duckdb-plan-ir` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-B-a2-EX-VAC` | `pg-duckdb-plan-ir` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-B-a2-EX-VAC` | `planner-refusals` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-B-a2-AF-VAC` | `duckdb-dgmquery` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-B-a2-AF-VAC` | `duckdb-plan-ir` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-B-a2-AF-VAC` | `pg-duckdb-plan-ir` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-B-a2-AF-VAC` | `planner-refusals` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-B-a2-AG-VAC` | `duckdb-dgmquery` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-B-a2-AG-VAC` | `duckdb-plan-ir` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-B-a2-AG-VAC` | `pg-duckdb-plan-ir` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-B-a2-AG-VAC` | `planner-refusals` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-B-a2-AX-VAC` | `duckdb-dgmquery` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-B-a2-AX-VAC` | `duckdb-plan-ir` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-B-a2-AX-VAC` | `pg-duckdb-plan-ir` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-B-a2-AX-VAC` | `planner-refusals` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-G1-AF` | `duckdb-dgmquery` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-G1-AF` | `duckdb-plan-ir` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-G1-AF` | `pg-duckdb-plan-ir` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-G1-AF` | `planner-refusals` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-G1-NOT-EG` | `duckdb-dgmquery` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-G1-NOT-EG` | `duckdb-plan-ir` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-G1-NOT-EG` | `pg-duckdb-plan-ir` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-G1-NOT-EG` | `planner-refusals` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-G1-AG` | `duckdb-dgmquery` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-G1-AG` | `duckdb-plan-ir` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-G1-AG` | `pg-duckdb-plan-ir` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-G1-AG` | `planner-refusals` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-G1-NOT-EF` | `duckdb-dgmquery` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-G1-NOT-EF` | `duckdb-plan-ir` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-G1-NOT-EF` | `pg-duckdb-plan-ir` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-G1-NOT-EF` | `planner-refusals` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-G2-AF` | `duckdb-dgmquery` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-G2-AF` | `duckdb-plan-ir` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-G2-AF` | `pg-duckdb-plan-ir` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-G2-AF` | `planner-refusals` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-G2-NOT-EG` | `duckdb-dgmquery` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-G2-NOT-EG` | `duckdb-plan-ir` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-G2-NOT-EG` | `pg-duckdb-plan-ir` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-G2-NOT-EG` | `planner-refusals` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-G2-AG` | `duckdb-dgmquery` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-G2-AG` | `duckdb-plan-ir` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-G2-AG` | `pg-duckdb-plan-ir` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-G2-AG` | `planner-refusals` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-G2-NOT-EF` | `duckdb-dgmquery` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-G2-NOT-EF` | `duckdb-plan-ir` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-G2-NOT-EF` | `pg-duckdb-plan-ir` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-G2-NOT-EF` | `planner-refusals` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-U-01` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() reads no model: a Repeat PathJoin and a temporal mode over a Repeat's iterations need node identities, so it raises (plan with DGMPlanner(model=…)) |
| `CTL-U-01` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-U-02` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() reads no model: a Repeat PathJoin and a temporal mode over a Repeat's iterations need node identities, so it raises (plan with DGMPlanner(model=…)) |
| `CTL-U-02` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-U-03` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() reads no model: a Repeat PathJoin and a temporal mode over a Repeat's iterations need node identities, so it raises (plan with DGMPlanner(model=…)) |
| `CTL-U-03` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-U-04` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() reads no model: a Repeat PathJoin and a temporal mode over a Repeat's iterations need node identities, so it raises (plan with DGMPlanner(model=…)) |
| `CTL-U-04` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-U-05` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() reads no model: a Repeat PathJoin and a temporal mode over a Repeat's iterations need node identities, so it raises (plan with DGMPlanner(model=…)) |
| `CTL-U-05` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-POS-01` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-POS-02` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-POS-03` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-POS-04` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-POS-05` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-POS-06` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-POS-07` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-POS-08` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-POS-09` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-POS-10` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-STR-01` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() renders only strategy ALL (UnsupportedConstruct): ≺ (§3.3) breaks ties by entity keys, and to_sql() reads no model |
| `CTL-STR-01` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-STR-02` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() renders only strategy ALL (UnsupportedConstruct): ≺ (§3.3) breaks ties by entity keys, and to_sql() reads no model |
| `CTL-STR-02` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-STR-03` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() renders only strategy ALL (UnsupportedConstruct): ≺ (§3.3) breaks ties by entity keys, and to_sql() reads no model |
| `CTL-STR-03` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-STR-04` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() renders only strategy ALL (UnsupportedConstruct): ≺ (§3.3) breaks ties by entity keys, and to_sql() reads no model |
| `CTL-STR-04` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-STR-05` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() renders only strategy ALL (UnsupportedConstruct): ≺ (§3.3) breaks ties by entity keys, and to_sql() reads no model |
| `CTL-STR-05` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-STR-06` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() renders only strategy ALL (UnsupportedConstruct): ≺ (§3.3) breaks ties by entity keys, and to_sql() reads no model |
| `CTL-STR-06` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-STR-07` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() renders only strategy ALL (UnsupportedConstruct): ≺ (§3.3) breaks ties by entity keys, and to_sql() reads no model |
| `CTL-STR-07` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-STR-08` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() renders only strategy ALL (UnsupportedConstruct): ≺ (§3.3) breaks ties by entity keys, and to_sql() reads no model |
| `CTL-STR-08` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-STR-09` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() renders only strategy ALL (UnsupportedConstruct): ≺ (§3.3) breaks ties by entity keys, and to_sql() reads no model |
| `CTL-STR-09` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-STR-10` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() renders only strategy ALL (UnsupportedConstruct): ≺ (§3.3) breaks ties by entity keys, and to_sql() reads no model |
| `CTL-STR-10` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-STR-11` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() renders only strategy ALL (UnsupportedConstruct): ≺ (§3.3) breaks ties by entity keys, and to_sql() reads no model |
| `CTL-STR-11` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-PAST-ONCE-01` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() reads no model: whether a bridge is time-ordered (§2.3) is its BridgeSemantics, so a past-time mode on G^T is refused (plan with DGMPlanner(model=…)) |
| `CTL-PAST-ONCE-01` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-PAST-ONCE-02` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() reads no model: whether a bridge is time-ordered (§2.3) is its BridgeSemantics, so a past-time mode on G^T is refused (plan with DGMPlanner(model=…)) |
| `CTL-PAST-ONCE-02` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-PAST-ONCE-03` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() reads no model: whether a bridge is time-ordered (§2.3) is its BridgeSemantics, so a past-time mode on G^T is refused (plan with DGMPlanner(model=…)) |
| `CTL-PAST-ONCE-03` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-PAST-ONCE-04` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() reads no model: whether a bridge is time-ordered (§2.3) is its BridgeSemantics, so a past-time mode on G^T is refused (plan with DGMPlanner(model=…)) |
| `CTL-PAST-ONCE-04` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-PAST-ONCE-05` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() reads no model: whether a bridge is time-ordered (§2.3) is its BridgeSemantics, so a past-time mode on G^T is refused (plan with DGMPlanner(model=…)) |
| `CTL-PAST-ONCE-05` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-PAST-ONCE-06` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() reads no model: whether a bridge is time-ordered (§2.3) is its BridgeSemantics, so a past-time mode on G^T is refused (plan with DGMPlanner(model=…)) |
| `CTL-PAST-ONCE-06` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-PAST-ONCE-07` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() reads no model: whether a bridge is time-ordered (§2.3) is its BridgeSemantics, so a past-time mode on G^T is refused (plan with DGMPlanner(model=…)) |
| `CTL-PAST-ONCE-07` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-PAST-PREV-01` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() reads no model: whether a bridge is time-ordered (§2.3) is its BridgeSemantics, so a past-time mode on G^T is refused (plan with DGMPlanner(model=…)) |
| `CTL-PAST-PREV-01` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-PAST-PREV-02` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() reads no model: whether a bridge is time-ordered (§2.3) is its BridgeSemantics, so a past-time mode on G^T is refused (plan with DGMPlanner(model=…)) |
| `CTL-PAST-PREV-02` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-PAST-PREV-03` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() reads no model: whether a bridge is time-ordered (§2.3) is its BridgeSemantics, so a past-time mode on G^T is refused (plan with DGMPlanner(model=…)) |
| `CTL-PAST-PREV-03` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-PAST-PREV-04` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() reads no model: whether a bridge is time-ordered (§2.3) is its BridgeSemantics, so a past-time mode on G^T is refused (plan with DGMPlanner(model=…)) |
| `CTL-PAST-PREV-04` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-PAST-PREV-05-VAC` | `duckdb-dgmquery` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-PAST-PREV-05-VAC` | `duckdb-plan-ir` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-PAST-PREV-05-VAC` | `pg-duckdb-plan-ir` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-PAST-PREV-05-VAC` | `planner-refusals` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `CTL-PAST-PREV-06` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() reads no model: whether a bridge is time-ordered (§2.3) is its BridgeSemantics, so a past-time mode on G^T is refused (plan with DGMPlanner(model=…)) |
| `CTL-PAST-PREV-06` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-PAST-SINCE-01` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() reads no model: whether a bridge is time-ordered (§2.3) is its BridgeSemantics, so a past-time mode on G^T is refused (plan with DGMPlanner(model=…)) |
| `CTL-PAST-SINCE-01` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-PAST-SINCE-02` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() reads no model: whether a bridge is time-ordered (§2.3) is its BridgeSemantics, so a past-time mode on G^T is refused (plan with DGMPlanner(model=…)) |
| `CTL-PAST-SINCE-02` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-PAST-SINCE-03` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() reads no model: whether a bridge is time-ordered (§2.3) is its BridgeSemantics, so a past-time mode on G^T is refused (plan with DGMPlanner(model=…)) |
| `CTL-PAST-SINCE-03` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-PAST-REJ-01` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `CTL-PAST-REJ-02` | `planner-refusals` | n/e | the query is rejected while it is built (§3.5, §4.1), before planning: it says nothing about the targets |
| `PP-EX-01` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `PP-EX-02` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `PP-FA-01` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `PP-FA-02` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `PP-FA-03` | `duckdb-dgmquery` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `PP-FA-03` | `duckdb-plan-ir` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `PP-FA-03` | `pg-duckdb-plan-ir` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `PP-FA-03` | `planner-refusals` | n/e | PathPred has no `on_empty` field, so VACUOUS cannot be requested |
| `PP-NOT-01` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `PP-NOT-02` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `PP-NOT-03` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `PP-NULL-01` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `PP-NULL-02` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `PP-NULL-03` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `PP-NULL-04` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `PP-STR-01` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() renders only strategy ALL (UnsupportedConstruct): ≺ (§3.3) breaks ties by entity keys, and to_sql() reads no model |
| `PP-STR-01` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `PP-STR-02` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `PP-STR-03` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() renders only strategy ALL (UnsupportedConstruct): ≺ (§3.3) breaks ties by entity keys, and to_sql() reads no model |
| `PP-STR-03` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `PP-STR-04` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() renders only strategy ALL (UnsupportedConstruct): ≺ (§3.3) breaks ties by entity keys, and to_sql() reads no model |
| `PP-STR-04` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `PP-ALIAS-01` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `PP-ALIAS-02` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `PP-ALIAS-03` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `PP-ALIAS-04` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `PP-PROM-01` | `planner-refusals` | n/e | the query is rejected while it is built (§3.5, §4.1), before planning: it says nothing about the targets |
| `PP-PAST-01` | `planner-refusals` | n/e | the query is rejected while it is built (§3.5, §4.1), before planning: it says nothing about the targets |
| `PP-PAST-02` | `planner-refusals` | n/e | the query is rejected while it is built (§3.5, §4.1), before planning: it says nothing about the targets |
| `PP-PAST-03` | `planner-refusals` | n/e | the query is rejected while it is built (§3.5, §4.1), before planning: it says nothing about the targets |
| `PP-UNTIL-01` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `PP-UNTIL-02` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `RJ-01` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() reads no model: a Repeat PathJoin and a temporal mode over a Repeat's iterations need node identities, so it raises (plan with DGMPlanner(model=…)) |
| `RJ-01` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `RJ-02` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() reads no model: a Repeat PathJoin and a temporal mode over a Repeat's iterations need node identities, so it raises (plan with DGMPlanner(model=…)) |
| `RJ-02` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `RJ-03` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() reads no model: a Repeat PathJoin and a temporal mode over a Repeat's iterations need node identities, so it raises (plan with DGMPlanner(model=…)) |
| `RJ-03` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `RJ-04` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() reads no model: a Repeat PathJoin and a temporal mode over a Repeat's iterations need node identities, so it raises (plan with DGMPlanner(model=…)) |
| `RJ-04` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `RJ-05` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() reads no model: a Repeat PathJoin and a temporal mode over a Repeat's iterations need node identities, so it raises (plan with DGMPlanner(model=…)) |
| `RJ-05` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `RJ-06` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() reads no model: a Repeat PathJoin and a temporal mode over a Repeat's iterations need node identities, so it raises (plan with DGMPlanner(model=…)) |
| `RJ-06` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `AGG-OVER-01` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `AGG-OVER-02` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `AGG-OVER-03` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `AGG-OVER-04` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `TO-TYPE-04` | `duckdb-ordering` | n/e | arguments are untyped SQL text: Date and Timestamp cannot be told apart |
| `SCD-01` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `SCD-02` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `SCD-03` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `SCD-04` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `SCD-05` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `SCD-V-01` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `SCD-V-02` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `SCD-V-03` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `SCD-V-04` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `SCD-V-05` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `SCD-V-06` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `SCD-V-07` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `SCD-E-01` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `SCD-E-02` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `SCD-E-03` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `SCD-E-04` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `SCD-E-05` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `SCD-E-06` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `SCD-TAU-01` | `duckdb-dgmquery` | refused | DGMQuery.to_sql() raises UnsupportedConstruct for a TemporalContext (fail-closed, as the plan IR) |
| `SCD-TAU-01` | `duckdb-plan-ir` | refused | the plan IR refuses TemporalContext (edge_resolution cannot be stated) |
| `SCD-TAU-01` | `pg-duckdb-plan-ir` | refused | the plan IR refuses TemporalContext (edge_resolution cannot be stated) |
| `SCD-TAU-01` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `ADD-03` | `dgm-planner-model` | n/e | DGMQuery has no LATEST or EARLIEST aggregate (§4.2) |
| `ADD-07` | `dgm-annotations` | refused | the question lattice does not offer AVG over a NON_ADDITIVE measure: AD3 accepts it only with a warning, and a skeleton of the enumeration has no field to carry one (§12.3) |
| `ADD-09` | `dgm-annotations` | refused | the question lattice does not enumerate SUM over a SEMI_ADDITIVE measure: AD2 decides it by the period of the fact or the entity of a dimension, which the declaration does not identify (Grain names no period property; §12.3); rejected for that reason, not by AD2 |
| `ADD-10` | `dgm-annotations` | refused | the question lattice does not enumerate SUM over a SEMI_ADDITIVE measure: AD2 decides it by the period of the fact or the entity of a dimension, which the declaration does not identify (Grain names no period property; §12.3) |
| `ADD-12` | `dgm-planner-model` | n/e | DGMQuery has no LATEST or EARLIEST aggregate (§4.2) |
| `DA-01` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `DA-02` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `SINK-CL-01` | `sink-delta` | refused | §6.2 Delta writes: DuckDB's delta extension rejects UPDATE, DELETE and MERGE INTO (still on DuckDB 2.0.1), so DeltaLakeSink.close_versions() raises SinkUnsupported and sends nothing |
| `SINK-CL-02` | `sink-delta` | refused | §6.2 Delta writes: DuckDB's delta extension rejects UPDATE, DELETE and MERGE INTO (still on DuckDB 2.0.1), so DeltaLakeSink.close_versions() raises SinkUnsupported and sends nothing |
| `SINK-CL-03` | `sink-delta` | refused | §6.2 Delta writes: DuckDB's delta extension rejects UPDATE, DELETE and MERGE INTO (still on DuckDB 2.0.1), so DeltaLakeSink.close_versions() raises SinkUnsupported and sends nothing |
| `SINK-CL-04` | `sink-delta` | refused | §6.2 Delta writes: DuckDB's delta extension rejects UPDATE, DELETE and MERGE INTO (still on DuckDB 2.0.1), so DeltaLakeSink.close_versions() raises SinkUnsupported and sends nothing |
| `SINK-SQL-C` | `sink-delta` | refused | §6.2 Delta writes: DuckDB's delta extension rejects UPDATE, DELETE and MERGE INTO (still on DuckDB 2.0.1), so DeltaLakeSink.close_versions() raises SinkUnsupported and sends nothing |
| `WIN-01` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `WIN-02` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |
| `WIN-03` | `planner-refusals` | refused | every target without an emitter (SQL_POSTGRESQL, CYPHER, SPARQL, DGM_JSON, DGM_YAML) raises UnsupportedCapability |

### Not covered

| Clause | Why no executable case |
|---|---|
| §4.1 Monitor verdicts | sqldim has no Monitor construct; the cases `MON-*` run against the oracle only |
| §4.2 LATEST / EARLIEST | sqldim has no LATEST or EARLIEST TemporalWindow; `TAGG-*` run against the oracle only |
| ADR 0001 infinite traces (lasso) | the oracle does not model infinite traces and no backend executes a cyclic temporal PathPred; no case is written |
| §4.1 typing rules of ScalarPred (Int/String/Enum mixes) | PropRef and ScalarPred carry no property types; a typing error cannot be posed |
| §5.1 Q_delta, §2.5 SCD3/SCD6, TRAILING/ROLLING/YTD at τ | DeltaQuery and the windows render placeholders only; nothing is executable to compare |
| §3.3 K_SHORTEST / MIN_WEIGHT over weighted bridges | covered by the oracle on unweighted hops only; no backend executes a non-ALL strategy |
| §3.4.2 RelationshipSubgraph cones; §8.7 cone intersection | sqldim represents REACHABLE_FROM / REACHABLE_TO / REACHABLE_BETWEEN symbolically and computes no cone; `CONE-*` run against the oracle only, and `docs/reference/dgm-claims.md` checks the identity exhaustively |

<!-- END GENERATED -->

## Cones (#139)

§3.4.2 now defines the three RelationshipSubgraph cases by reachability, the
reading the §8.7 proof uses; the earlier simple-path definition broke the cone
intersection identity on `A→X, X→B, B→n, n→X`. As a consequence of that
specification change, and only of it, the oracle gained `oracle/cones.py` and
the cases `CONE-*`. The theorem itself is checked exhaustively in
`docs/reference/dgm-claims.md`.
