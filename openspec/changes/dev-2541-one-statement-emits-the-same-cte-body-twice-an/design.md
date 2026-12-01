## Context

See proposal.md — Why. The census (AST equality of every emitted statement's CTE bodies over the unit suite, `main` at
`9eb4d791f`) found 277 statements in 86 tests, by cause:

- **Grain spelled two ways.** A top-level aggregate plans its producer with no grain; the same aggregate as a transform
  or re-aggregation operand plans one with the query grain defaulted (`default_nested_grains`) or written equal to it.
  The two producer fingerprints (`regroup_producer_identity`) differ only in the producer plan's aggregate slot key.
  `_strip_redundant_partitions` already canonicalises this for local roots only. Every same-named `_cm_` pair in the
  census is this cause.
- **A frame the producer never reads.** `time_shift`'s moved-frame evaluation re-plans an axis-free producer
  (`avg(amount, partition_by=customer_id)` in a filter) carrying the moved `SpineFactor`; the producer's SQL never
  reads the spine, so its body is identical while its identity differs.
- **Equal relations from separate plans.** Each plan renders its own row relations and only producers are interned
  (`_gen_rendered_producers`, keyed by plan identity): two producers' `_base` at one root and grain, nested producers'
  row supply (`_keys`, `_base_host`), a spine stage's branch rows against its host rows, the unit row, a self-join
  `time_shift` with no frame to move (`shifted_time_shift` = `base`), a query-backed model's embedded CTE spliced
  twice, two equal user stages, a host-row relation equal to a producer. These relations have no plan-level identity.
- **One producer anchored two ways** (`_cm_orders__x` against `_cm_x`): DEV-2539's cause, not this change's.

Principles that apply: sql P1 (AST end to end), P3 (one naming authority), P6 (declared dependencies, never scanned),
P10 (producers substituted by structural identity), P11 (one flat WITH, one allocator); engine P4 (interning is the
dedup mechanism); semantics Axiom 5 (an aggregate's grain defaults to the query's dimensions), Axiom 11.3 (an axis-free
constituent keeps its in-frame value), Compositionality and Lowering soundness.

## Goals / Non-Goals

**Goals:**
- Every emitted statement holds each distinct relation once, by construction, on every statement path.
- The two plan-level causes (grain spelling, unread frame) fixed where the duplicate is planned, so one value has one
  producer identity.
- A suite-wide law that fails any test emitting two shareable equal CTEs.

**Non-Goals:**
- DEV-2539's plan-level cause (one producer anchored two ways). Its emission duplicate disappears through sharing; its
  plan-level duplicate stays for DEV-2539.
- Planning-level sharing of kernel-requiring (ranked, windowed, custom-kernel) twins whose grain is spelled two ways:
  their CTEs are shared at assembly; their duplicate planning stays.
- Sharing equal derived tables inside one CTE body (not CTEs).
- Sharing relations that are equal only up to column aliases, or recursive CTEs.

## Decisions

### D1 — Relations are shared at the statement's outermost assembly, by their definition (user)
At the outermost assembly of each statement — the one that produces its final `WITH`, on the single-stage and
multi-stage paths alike, so the type probe, dimension values and EXPLAIN see the shared statement — before
reachability, the kept-stage computation and splice-conflict checks:

1. Order the entries by their declared dependencies.
2. Walk them in order. Rebind each entry's references (and the column qualifiers bound to them) through the rename map
   built so far, by SQL scoping (the binding rule of `rename_embedded_ctes`), never by spelling.
3. An entry whose definition — body, column list, quoting — equals a kept entry's is dropped and mapped to it; its
   `depends_on` names are re-keyed through the map (declared, never rediscovered). A recursive entry is never shared.
4. The survivor is the first in dependency order, except that a stage relation survives in place of a non-stage twin.
5. Rebind the final select through the map. Keep an original→survivor map so a stage's reported name stays its own.

Alternative rejected (user): an identity per row-relation kind derived from the plan (dataset, grain, masks, spine,
row supply) interned like producers — one identity definition per relation kind, each kept in step with the renderer
by hand, and a new relation kind silently reintroduces the duplicate.

### D2 — A suite-wide law, and sql P11 states it (user)
`tests/_one_relation_law.py`, installed by the conftest autouse fixture like `tests/_statement_render_law.py`, fails
any test whose final emitted statement (after dialect adjustment and type probe) holds two CTEs that D1 would share;
it uses D1's shareability rule, so recursive entries are exempt. `tests/test_law_one_relation_per_statement.py` proves
it trips on a hand-built duplicate. arc42 edit (user, approved wording), `architecture/python.sql.arc42.md` P11:
"…so no two statements' private names meet; each distinct relation is emitted once per statement; fusion of adjacent
phases is an emission decision, never semantic. [review] [enforced: test:tests/test_law_one_relation_per_statement.py]"

Alternative rejected (user): case tests only — the guarantee would hold only where a test counts CTEs.

### D3 — DEV-2539 keeps its cause; this change tells it how to test (user)
A comment on DEV-2539 records that after this change its CTE-count test passes without its fix, so it must assert one
producer identity at the plan level. Alternatives rejected (user): fold DEV-2539's plan-level fix in (another issue's
untraced cause, two issues in one PR); leave DEV-2539 untouched (its stated test would prove nothing).

### D4 — One canonical grain spelling at producer synthesis (default; narrowed by codex; narrowed to defaulted grains (user))
In the one producer-synthesis entry (`_regroup_producer_prebound`), a consumed aggregate that needs no kernel
(`is_kernel_requiring` false) and whose defaulted grain equals the producer's own grain is synthesised ungrained — at
the top level or as a transform operand — so the producer registry interns both spellings to one plan. An explicit
original→canonical key map is carried through slot creation, answer-slot lookup and substitutions, so consumers keep
their original keys. Ranked, windowed and custom-kernel aggregates keep their grain (a ranked grain drops its ranking
key; a windowed one always holds the time bucket). A written grain keeps its spelling too: its attribution (an
unattributable written grain refused, a written twin resolving a defaulted inner as written, no diagnostic naming an
unwritten grain — queries/transforms) is checked in the producer's own planning; D1 shares any equal bodies.

Alternatives rejected (default): give every aggregate an explicit grain (changes every key everywhere); make the
producer fingerprint grain-spelling-insensitive (keeps two spellings alive downstream).

### D5 — A plan carries the spine frame only if it reads the spine (default; made precise by codex)
A plan keeps its `SpineFactor` only when one of its slot keys, masks, grain keys, order keys, row supply or domain reads
a spine field. Otherwise no spine join is emitted for it, and the statement's sequence size comes from the plans that
read the spine. A moved frame then re-plans an axis-free producer identically and the in-frame producer is reused
(Axiom 11.3); one whose rows the frame restricts — through its domain, a filter, a window or spine buckets — keeps its
factor and stays separate. The requirement's "different frame-bound rewrite" clause is narrowed to rewrites of the rows
the producer reads.

### D6 — The remaining shapes need no plan-level fix (default)
The self-join shift with no frame to move, the twice-spliced embedded CTE, equal user stages and a host-row relation
equal to a producer are separate plans rendering equal relations; D1 shares them.

### Codex review
- Final select not rebound — folded into D1 step 5 (codex).
- Column list, quoting and recursion outside the comparison — folded into D1 step 3 (codex).
- Spelling-based rename unsafe — folded: scope-resolved rebinding, qualifiers included (codex).
- 1a canonicalisation too broad — folded into D4: kernel-requiring aggregates excluded, key map carried (codex).
- 1b predicate vague — folded into D5's precise predicate with negative tests (codex).
- Bookkeeping before sharing — folded: sharing precedes reachability, kept stages and splice checks (codex).
- Law predicate and placement — folded into D2: production's shareability rule, final statement (codex).
- Volatile functions and materialisation in equal bodies — rejected (codex): a relation is the value of its definition
  (Compositionality); producer interning already shares equal definitions whatever user SQL they hold; a volatile
  function has no per-reference guarantee even inside one CTE read twice; SLayer emits no materialisation hints.

## Risks / Trade-offs

- [A survivor rename breaks a reference the rebinding misses] → scope-resolved rebinding, the law's "no dropped name
  bound anywhere" assertion, parse-and-execute on SQLite and DuckDB plus render on every Tier-1 dialect.
- [D4 changes a producer's slot key and a lookup still uses the original] → explicit key map; plan-identity and executed
  value tests for first/last, rank, windowed, written vs defaulted grains and nested aggregates.
- [D5 drops a factor a plan needed] → the predicate names every reader; negative tests per reader.
- [Golden SQL and suffixed-name pins change] → re-blessed and aligned mechanically, each file approved at pr-tests.
- [Comparison cost] → one pass per statement over its CTEs, compared by AST hash.
