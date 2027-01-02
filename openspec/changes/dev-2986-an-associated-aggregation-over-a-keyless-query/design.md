## Context

The association arm of the compiler is built only with the home as its producer's root
(`slayer/engine/compile/stages.py`, `_association_entity(..., target_path=())`): every row the producer's level 1 reads
is a home row, so every row is an entity. Its entity keys come from `_identity_keys`: the owner's `primary_key`, else
the per-query row number; for a list child, its parent's and the element's position.

The generator then keeps a level-1 row only when every entity key is non-NULL, in two places: the association
producer's level 1 and the ranked association path (`slayer/sql/generator.py`). The re-aggregation kernel reusing the
same body is `null_safe` and already skips the filter. Entity keys are otherwise only grouped on, never joined with
`=`.

`dataset_from_stage_schema` (`slayer/ir/source_bundle.py`) declares a composite grain as the stage dataset's
`primary_key` and a single-field grain as a unique key, and both as a key unique by construction. So a composite grain
is used as the entity key and loses its NULL rows to the filter, while a single-field grain is numbered.

Probes on `main` at `f9d54794a` (DuckDB and SQLite, seed `tests/_conditioned_fixtures.py`):

- Removing the two filters alone returns the table's values for the issue's repro. Of 20,943 tests over association,
  lists, nullable keys, conditioned relationships, products and composites, only 20 golden-SQL cases of
  `tests/test_dev2218_fanning_axis.py` fail, on text.
- With `_identity_keys` also reading `row_identity_key`, `count`, `count(*)`, `max`, `first` and `last` over `tier_qb`
  equal the table's, and 1,634 association tests pass.
- The windowed association over `tier_qb` already returns the table's values.
- A sibling stage reproduces: `[{name: s, population: tier_history, dimensions: <its four fields>}, {population:
  orders, dimensions: [orders.account_id], metrics: [count(orders.customer.s.*)]}]` returns 1, 1, 0 for 2, 3, 1.
- An alias whose operand is `tier_qb` or the stage already returns Ann 2, Bob 1 (a joined alias is numbered by a
  `DENSE_RANK` over its identity).
- A hop from an alias into a query-backed dataset (`o.tiers_qb.tier`, `o` an alias of `orders`) resolves since DEV-2985
  and returns the short counts on `main`. The same hop over one of `orders`' three parallel edges to `tier_history`
  (`o.tiers`) is refused as ambiguous: DEV-2847.
- A single-field grain's NULL row cannot be reached over an equality relationship on that field (NULL never joins), so
  the single-field scenario pins the values and the absence of numbering, not a NULL row.

Principles that apply: semantics Axioms 4, 5, 6, 8 and 16; sql P9 (fail closed), sql P10 (one composition primitive);
engine P5 (stages compose only through schemas); system P4 (SQL built as AST).

## Goals / Non-Goals

**Goals:**

- An association counts every row of its home, whatever its identity holds.
- One definition of row identity (Axiom 5) for `D.*`, joined aliases and association.

**Non-Goals:**

- How a stage declares its grain: unchanged.
- Joined aliases' identity and the windowed association path: unchanged.
- A hop from an alias over one of several parallel edges: DEV-2847's, verified here only by a strict xfail.
- Rows sharing one declared key (data violating the declaration): they merge as they do today for a non-NULL key.

## Decisions

1. **The producers never test an entity key for NULL.** The symptom is one instance of a presence test read from a
   key's values; the producer is home-rooted, so no presence test is needed. Alternative: keep the filter and give
   stages a non-NULL identity — patches the instance, leaves the test. `(default)`
2. **A stage's grain stays declared as it is today.** A grain identifies its rows, NULL being a value; it differs from
   a SQL primary key only in allowing NULL. The proposal to stop declaring it a primary key was withdrawn. `(user)`
3. **The association reads the dataset's row identity** (primary key, else a key unique by construction), else the
   per-query row number, so single-field and composite grains behave alike and a single-field-grain stage is no longer
   numbered. Alternative: leave single-field grains numbered and only remove the filters — correct values, two routes
   for no semantic reason. `(user)`
4. **The alias-hop scenario asserts its values over `o.tiers_qb`; the same hop over `o.tiers` is a strict xfail
   against DEV-2847**, and the other alias shapes are ordinary passing tests. Alternatives: treat DEV-2847 as in scope;
   compare against a single-edge table (`o.tiers_pk`). `(user)`
5. **Axiom 8 wording:** "associate (the default: per-cell aggregation over the distinct associated home rows, told
   apart by the home's row identity (Axiom 5), a keyless home's by a per-query row number)", with the added tag
   `[enforced: test:tests/test_association_row_identity.py]`. `(user, approved wording)`
6. **Axiom 16 wording:** "Each alias `a` is a to-one hop `J.a` on its operand's row identity (Axiom 5, else a
   per-query row number), absent where `a` is null-padded". `(user, approved wording)`
7. **A table whose declared primary key holds a NULL has that row counted** in an association (it was dropped): an
   extension beyond the issue, the consequence of decision 1, matching `queries/joined-relations` › An alias's row
   identity. `(user)`
8. **No new capability**: the change is to `queries/attribution-modes`, an added requirement and three modified ones.
   `(default)`
9. **Rows sharing a NULL key tuple merge** — rejected `(codex)`: a stage's grain has one row per combination, and for
   a table it needs two rows with one declared primary key, data violating the declaration, which merge today for a
   non-NULL key too.
10. **Removing the filters could count a NULL-extended row** — rejected as a defect `(codex)`: no lowering roots the
    association producer anywhere but its home. Folded as a guard `(codex)`: a scenario over list children with an
    empty list.
11. **Joined aliases merge repeated NULL identity tuples** — rejected `(codex)`: same premise as 9, and alias identity
    is not changed here.
12. **Coverage** — folded in part `(codex)`: the route-parity scenario compares each route with the table's values.
    Rejected `(codex)`: duplicate-NULL cases (9, 11) and new per-dialect emission tests — the re-blessed golden SQL
    pins emission on every dialect and the change adds no dialect-specific SQL.

## Risks / Trade-offs

- Entity keys may now hold NULL → every comparison of them must stay NULL-safe. Today they are only grouped on; the
  new test file's scenarios over NULL grain values fail if an equality join on them is ever introduced.
- Emitted SQL changes for every associated aggregation → golden SQL is re-blessed; values are unchanged except the
  rows this fixes.
