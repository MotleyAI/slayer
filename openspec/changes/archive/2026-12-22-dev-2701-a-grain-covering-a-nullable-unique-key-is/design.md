## Context

See proposal.md › Why. Determination seeds from `_entity_seeded` (`slayer/engine/cardinality/relationship_safety.py`), which reads `SlayerDataset.key_sets` — the declared primary key and unique keys, also read by every uniqueness proof (to-one hops, Ossie steps, export cardinality, ontology identifier checks). Keys unique by construction already live apart, in `constructed_keys` (a stage's complete grain, the per-query row number), and the database's enforcement of keys in `enforced_keys`. The ontology rewrite's `direct` (`slayer/ontology/rewrite.py`) reads a dataset's rows as objects when a key set equals the identifier. SLayer reflects no column nullability today: `ReflectedColumn` has no such field, and each dialect's column reflection (inspector, `information_schema` fallback, DuckDB `duckdb_columns`, SQLite `pragma_table_xinfo`, overrides) drops it.

Structural cause: both consumers read a uniqueness proof ("no two rows share a non-NULL value") as "one row per value". The fix introduces that second notion once — the cell key — and only the consumers that need it read it.

Principles that apply: semantics Axiom 1 (provably) and Axiom 5 (edited: members pin a dataset by covering a cell key); system P10 one typing, P11 fail at save time, P14 carriers hold; core P6 structured warnings, P8 input refuses unknown keys, P9 every write checked; engine P3 resolution is pure (nullability is read from the dataset, never from the database at query time); live_schema P1 ingestion additive-only; storage P3 versioned persistence; sql P2 dialect quirks in `dialects/`; ontology P5 concept queries are ordinary, P6 exact or refused. No `.c4` or `index.yaml` change: the touched specs are the cross-cutting `models` and `ontologies` groups, and no import crosses a boundary not already declared.

## Goals / Non-Goals

**Goals:**
- One cell-key helper on the dataset and one non-null-evidence predicate, the only things `_entity_seeded` and the ontology direct read consult.
- Nullability reflected, tri-state, on every dialect path.

**Non-Goals:**
- Any change to `key_sets` or its consumers (to-one proofs, Ossie steps, export cardinality, identifier checks, row identity).
- Determination of a singleton stage (no dimensions) by an arbitrary grain: it has no key today and keeps its own path.
- Importers setting `not_null` (Ossie has no slot; the dbt importer reads no tests).
- Checking a declared `not_null` against the data.
- A stored-format version bump or a migration filling `enforced_not_null`.
- Exactness on data violating a declared primary key (SQLite permits NULL in a non-`INTEGER` primary-key column).

## Decisions

1. **Unique-key seeding is fail-closed** — a unique key seeds determination only when every member has non-null evidence; unknown counts as nullable. Rejected: fail-open (seed unless a member is declared nullable), unsound by default and against `models/join-cardinality` › Unknown arity fails closed. (user)
2. **Evidence is split as `enforced_keys` / `trusted` are** — an author declaration `not_null` on the field, never touched by drift or re-ingest, and a database record `enforced_not_null` that ingestion fills and drift clears. Rejected: one declared flag managed like a key (goes stale after `DROP NOT NULL`); one flag following the database (clobbers an author's claim on a view, which Postgres and DuckDB report nullable). (user)
3. **`enforced_not_null` is a dataset-level list beside `enforced_keys`**, sharing its save, drift and source-change rules. Rejected: a field-level `enforced_not_null` flag, which would split the enforcement rules across two code paths. (user)
4. **Ingestion records only unique-key members**, never every `NOT NULL` column and never primary-key members. Rejected: recording every `NOT NULL` column — long unread lists and drift noise. (user)
5. **The ontology direct read's NULL-identifier bug is in scope**, fixed by an `IS NOT NULL` test on each identifier field without evidence: tuples with no NULL member are unique under `UNIQUE`, so the read is exact without nullability knowledge. Rejected: a separate issue. (user)
6. **Axiom 5 wording** (user, approved wording) — replaces "a field its members pin over provably to-one hops (Axiom 1)," with: "a field its members pin over provably to-one hops (Axiom 1) — members pin a dataset by covering one of its **cell keys**, keys no cell holds two rows of: its primary key, a key unique by construction, or a unique key whose members are all known non-null (a NULL member's cell can hold several rows)," plus `[enforced: test:tests/test_nullable_unique_key_determination.py]`.
7. **The association warning and the refusal explain a non-cell unique key** as structured fields (dataset, key members, members without evidence) and suggest `not_null` or re-ingestion. Rejected: no new message, leaving the new warnings unexplained. (user)
8. **A primary key stays a cell key by declaration, but its membership is not non-null evidence.** Evidence is only `not_null` or `enforced_not_null`, so the ontology direct read tests primary-key members too (a stage's composite grain is stored as `primary_key` and can hold a NULL group). A unique key holding the whole primary key needs no evidence, being covered by the primary key. Rejected: a primary key determining only with evidence — every hand-authored and imported primary key would stop determining, contradicting row identity. A legal NULL primary key is essentially SQLite-only; elsewhere it is data violating an unenforced declaration. (user, from codex)
9. **A separate cell-key helper; `key_sets` unchanged**, so no uniqueness proof can change. (codex)
10. **Singleton stages: no change** — today they carry no key set either and keep their own path; making any grain determine them is unrelated to NULLs. rejected (codex)
11. **Reflected nullability is tri-state** (`nullable: bool | None` on `ReflectedColumn`): every dialect path fills it where its catalog states it; a path or read that cannot tell — a failed catalog read included — yields unknown, which records nothing and is no drift evidence. (codex)
12. **The explanation is structured**: the `associated` warning payload and the `to_many_handling: error` refusal gain a list of non-cell keys, each with its dataset, members and unproven members, with human rendering and serialization; tests assert the fields. (codex)
13. **Lifecycle coverage**: scenarios for unknown nullability, nullable drift, source and query changes, field re-pointing, field and last-key removal, an author declaration surviving re-ingest and drift, query-backed refusal, and a `not_null` round trip through every surface and store. (codex)
14. **Regression coverage for unchanged consumers**: a nullable unique key still proves a to-one hop and still agrees as an ontology identifier. (codex)
15. **Every dialect reflects nullability**, so ingested `NOT NULL` unique keys keep determining on every backend. (default)
16. **`enforced_not_null` mirrors `enforced_keys`' save, edit and source-change rules** (`models/save-validation`). (default)
17. **Unknown live nullability is no drift evidence.** (default)
18. **Payload version stays 4**: `not_null` and `enforced_not_null` are additive and minimal payloads omit their defaults, as DEV-2695 added `primary_key` and `unique_keys` to the dataset payload at version 4. Datasets ingested before this release gain the record on re-ingest; the docs say so. (default)
19. **Importers set neither attribute.** (default)
20. **Stage grains and the row number are cell keys through `constructed_keys`**; a stage's NULL group is one row by GROUP BY. (default)
21. **`not_null` has no other effect**; data violating it gives an undefined result, as for a trusted relationship. (default)

## Risks / Trade-offs

- [Datasets ingested before this release, and every hand-authored or imported unique key, stop determining until evidence exists] → the structured explanation names the key and members and suggests `not_null` or re-ingestion; the docs say so.
- [Existing tests pin unique-key determination without evidence, e.g. `tests/test_dataset_keys_executed.py` › the composite-unique-key determination tests] → aligned to declare `not_null` on the members, with per-file approval in pr-tests.
- [A dialect's reflection path misses nullability] → unknown records nothing (fail-closed); each local path and the Tier-1 suites test it.
- [Direct concept reads over a primary key gain a redundant `IS NOT NULL`] → values unchanged; goldens pinning that SQL are re-blessed.
