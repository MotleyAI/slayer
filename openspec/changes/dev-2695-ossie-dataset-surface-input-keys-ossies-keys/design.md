## Context

Key-ness sits on fields (`DatasetField.primary_key` / `unique`) and the table or SQL source in two attributes (`SlayerDataset.sql_table` / `sql`), while storage, export and Ossie use dataset-level keys and one `source`. Every boundary converts between the two by hand, and one conversion (the document load) drops composite unique keys. The symptom in the issue is one instance of that structural cause; the fix is one representation in memory, the one storage already uses.

Facts the plan rests on (surveyed 2026-12-16):
- Every input surface ends in `SlayerDataset.model_validate`; unknown keys are refused by `known_keys` from the model's own fields. The MCP SDK's argument model ignores extra arguments, so a top-level tool argument SLayer does not declare is dropped before the tool runs.
- `relationship_walker.unique_key_sets` (primary key plus one-field unique flags) feeds both to-one proofs and determination. `ontology/rewrite.py` reads the primary key only. Stage outputs (`ir/source_bundle.py`) mark a composite grain with per-field flags.
- Converting `sql_table` to `source` needs the datasource's dialect for the quote character (`sql/ossie_source.py::ossie_source`), and `core` may not import `sql`.
- Nothing after v2.3.1 is released: no user store holds a version-4 `SLAYER` payload.

## Goals / Non-Goals

**Goals:**
- One in-memory representation of a dataset's source and keys, equal to the stored one.
- Every older spelling converts with a deprecation on every surface, pinned in the 3.0 tripwire.
- Composite keys count wherever a key does.
- No surface drops an argument silently.

**Non-Goals:**
- NULLs in unique keys: a grain covering a nullable unique key is still taken to determine its dataset, for one-field and composite keys alike. DEV-2701 rules on it.
- Row identity from a unique key, and identifier status for composite-key members: unchanged by existing specs.
- `source_queries` and SLayer's own `meta`: unchanged.
- A fresh body carrying `version` still reads as stored (DEV-1607 ruling of 2026-11-15).

## Decisions

1. **The dataset object and its outputs are Ossie-keyed; the old attributes are deprecated twins.** Weighed: converting on input only and keeping today's attributes and outputs. Taken because a spelling SLayer deprecates cannot also be what it prints, and composite unique keys need a dataset-level home anyway. `(user)`
2. **`source_queries` stays a SLayer-only key, exclusive with `source`.** Folding the stages into `source` would print a value Ossie does not define. `(default)`
3. **`meta` stays SLayer's own key; only its `osi_*` entries convert.** `(default)`
4. **Ingestion declares reflected composite unique keys in `unique_keys` and `enforced_keys`; drift clears the enforcement record.** Weighed: leaving ingestion as it is. Taken because the database enforces the constraint, and an ingested dataset should not be weaker than a hand-written one. `(user)`
5. **A `SLAYER` entry in a dataset given to a dataset surface is read as a document load reads it; an entry failing its fingerprint check is refused, not skipped.** Weighed: refusing every such entry. Taken so a dataset from any valid Ossie document means the same on a dataset surface. `(user)`
6. **Payload version 4 is amended before it ships**: the dataset payload gains `primary_key` and `unique_keys` for keys core cannot hold, and field members carry no flags. Weighed: payload version 5. Taken because no user store holds version 4. `(user)`
7. **Removing a member field drops the whole key and reports it; a full replacement still listing the key is refused.** Weighed: refusing the removal. Taken because drift must drop the key anyway, and one rule on both paths is simpler. `(user)`
8. **Every MCP tool refuses an undeclared argument**, not only the dataset tools: one dispatch point, core P8. `(default)`
9. **Unique keys are never row identity; composite-key members are not identifiers.** Existing specs `queries/attribution-modes` and `models/identifier-columns`. `(default)`
10. **`sql_table` is held as given until the datasource's dialect is known, then converted at save**, as a field's deprecated `sql` is today. Core P7. `(default)`
11. **Shape changes are made by hand under the type-check gate; `trmv:rename-move` is used only for pure renames.** DEV-1607 split ruling: never mix a rename with a restructuring. `(default)`
12. **The key requirements live in a new spec `models/dataset-keys`** inside the already-mapped `models` group, so the existing requirements they touch stay short. `(default)`
13. **Composite unique keys follow today's one-field rule for determination; the NULL gap is DEV-2701.** Weighed: fixing nullable unique keys here for both. Taken because the fix changes what a grain determines (semantics Axiom 5) and needs stored nullability SLayer does not have. `(user)`
14. **Document load assigns dataset-level keys directly**, with a composite round-trip test. `(codex)`
15. **The deprecated twins are properties, never pydantic fields**, so no serialization prints them. `(codex)`
16. **One key API, and a law test that no production code reads the deprecated twins.** `(codex)`
17. **Stage outputs declare a composite grain as the stage's `primary_key` and a one-field grain as a `unique_keys` entry**, the existing contract of `models/join-cardinality` › Stage outputs carry their provable uniqueness. `(codex)`
18. **A legacy `sql` Ossie's rule would read as a table name converts to `SELECT * FROM <text>`.** `(codex)`
19. **The undeclared-argument refusal is proven with a raw `tools/call`**; the check sits wherever that test shows the arguments are still visible. `(codex)`
20. **Every SLayer call site and test is respelled to the Ossie keys; files testing the old spellings keep them as input dicts.** Weighed: a typed constructor declaring the old keywords as deprecated. Taken because the type checker refuses an undeclared keyword, and restating every field in a signature until 3.0 costs more than one respelling. `(user)`
21. **Payload version 5** — rejected `(codex)`: decision 6; the freeze corpus holds no flag-carrying member and gains the two new keys.
22. **A REST freshness contract for bodies carrying `version`** — rejected `(codex)`: "stored = carries `version`" is the DEV-1607 ruling.
23. **A query-backed dataset's keys are the ones its backing query determines; a declared key it does not determine is refused at save.** Weighed: keeping declared keys beside the derived ones, and an MCP-only refusal. Taken because a declared key on a derived dataset is an unverified claim that determination and fan-out-safe aggregation would trust, and the save otherwise replaced it silently on every surface. `(user)`

## Risks / Trade-offs

- Output keys change in a 2.x minor with no warning channel → listed in the migration guide as a change to output keys; input keeps converting.
- Many readers of the per-field flags (engine, catalogs, importers, tests) → the twins are not fields, so the type checker and the law test of decision 16 find every reader.
- Re-ingestion adds composite unique keys to stored datasets, so some queries that associated now determine → results are equal on data respecting the constraint, which the database enforces; only the SQL changes.
- The determination gap on nullable unique keys widens from fields to tuples → DEV-2701.
- An unresolved `sql_table` exists between construction and save → every reader of the physical table goes through one accessor that resolves it with the dialect.
