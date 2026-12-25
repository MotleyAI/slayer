## Context

See proposal.md for the motivation. Facts established while planning (2026-12-23); the probe scripts were scratch
files and are not kept, so the facts are recorded here.

**The code today.**
- `DatasetRelationship` (`slayer/core/models.py`) carries `from_columns` / `to_columns`; `column_pairs` zips them.
  `OrientedRelationship` (`slayer/core/relationship_walker.py`) carries oriented `column_pairs`, a `product` kind and
  a `lateral` list hop. `provably_to_one` / `trusted_to_one` test whether the target-side pair fields cover a key.
- Every stored relationship's `ON` is built in one place, `SQLGenerator._hop_join` (`slayer/sql/generator.py`), from
  `relationship_key_fields`. Semi-join hops (`SemiJoinHop.join_pairs`) and grain join-backs build their own.
- A joined population's `on` (`RelationJoin.on`, `slayer/engine/joined.py`) already accepts any field predicate; it is
  parsed and bound as a `ValueKey` and rendered by `_joined_condition`.
- A windowed column `lead(valid_from) over (partition by customer_id order by valid_from)` saves, is computed over the
  dataset's filtered rows before any join (`models/field-expressions`), and is readable inside a join condition on
  DuckDB and SQLite. The keyword form `lead(x, partition_by=…)` is refused.
- `validate_datasets` (`SlayerQueryEngine._validate_datasource`) reports schema drift, retype and ontology findings;
  the ontology checks already run data queries there. It has no key-uniqueness scan.
- The `SLAYER` payload is version 4 (`slayer/core/slayer_extension.py`). A relationship core cannot hold already goes
  to `DatasetPayload.relationships` / `DocumentPayload.relationships` (`storage/document_mapping.py`).
- `DbtValidityParams` (`slayer/dbt/models.py`) is parsed and read by nothing.

**MetricFlow v2** (`metricflow-sql` 0.8.0, the newest on PyPI; source read, models compiled).
- A condition is a part of a key of the versioned dataset: `primary_key: [customer_id, {on: ':as_of >= valid_from AND
  (valid_to IS NULL OR :as_of < valid_to)'}]`. A relationship binds fields and placeholders by name to expressions of
  the referring dataset. The `on` text is arbitrary SQL; placeholders are arbitrary names.
- Cardinality is by name coverage only; no data is read. Overlapping versions double counted in a run (266 against a
  true 166). An unbound placeholder gives all versions, one-to-many.
- Emitted SQL is a plain `LEFT JOIN` with the equalities and the substituted condition in `ON`.
- The instant passes to a later hop only when that relationship binds `":as_of"` explicitly, and only from the hop
  that reached the dataset; a dataset with no such key in the middle breaks the chain (`has no parameter or key
  as_of`), and a root or plainly reached dataset errors.
- The instant is always the bound row-level expression; buckets, windows and offsets never change it.
- MetricFlow v1: `validity_params` on two time dimensions plus a `natural` entity; the instant is the left side's
  metric time; closed start, open end, NULL end open; no measures and no primary entity on such a model.

**Ossie** (apache/ossie; vendored corpus at `225f0d1b`, 0.3.0.dev0; nothing merged or voted).
- Layer 2 §11.3: a relationship "MAY additionally use an arbitrary boolean `ON` expression, an extension beyond
  Ossie"; "ASOF and range relationships … are future extensions".
- Discussion #4 (2026-12-14), the maintainer driving the core spec: "I'd prefer to support arbitrary boolean
  expressions as an alternative to from_columns / to_columns … keep the existing column-pair representation as a
  convenient shorthand for equi-joins", then "Separately extend the spec to support ASOF joins". Agreed there: a
  consumer that cannot honour a relationship must refuse, never approximate.
- Issue #1186 (2026-12-22) proposes an optional `condition`. The Foundations draft reserved `condition`, `asof`,
  `range`.
- `:name` bind parameters were dropped from the drafts and the validator rejects them; parameterization is out of
  scope. Nothing upstream carries an instant along a path.
- Snowflake semantic views: `relationship_columns[].type: asof | range`, and a table constraint
  `DISTINCT RANGE BETWEEN start AND end EXCLUSIVE`.
- dev@ossie.apache.org, read in full (1,462 messages, 2026-07-08 to 2026-12-23), adds nothing that changes the
  shape:
  - the same positions as Discussion #4, mirrored on the list; a request there for configurable bound inclusivity
    (closed intervals on DATE keys), which `end_inclusive` covers;
  - range keys appear only as Julian Hyde's "constraints … primary keys, foreign keys, range keys"; nobody proposes a
    key name for the predicate, a derived as-of end, or an instant carried along a path;
  - Chris Eubank: "each setting [on relationships] should come with a corresponding change to the Layer 3 query
    semantics";
  - the 0.3.0 spec froze on 2026-12-13, so a relationship predicate lands in 0.4.0 at the earliest;
  - Hyde's own direction puts join conditions in metrics and treats relationships as hints.
- Not reachable: Slack working groups.

**Database probes.**
- DuckDB 1.5.2, 1M orders × 8 versions per key: `end IS NULL OR instant < end` plans as `BLOCKWISE_NL_JOIN`, 7.8 s;
  `instant < COALESCE(end, DATE '9999-12-31')` plans as `HASH_JOIN`, 0.016 s; the same holds over a `LEAD` subquery;
  native `ASOF` 0.02 s.
- Native as-of against the `LEAD` form, on DuckDB, ClickHouse 24.10 / 25.8 and Snowflake: identical rows except on a
  tie in `start`, where each form returns one row and may pick a different one. Before the first version, NULL
  instant, NULL start and a key with no versions all give no match.
- Native as-of limits: a constant instant is refused on all three; ClickHouse needs at least one equality; an extra
  conjunct is accepted by DuckDB and ClickHouse but filters candidates before the pick, and is refused by Snowflake;
  Snowflake has only the outer form (`ASOF JOIN … MATCH_CONDITION (…) ON …`).
- sqlglot 30.17 builds an as-of join as a tree but renders it per construction, not per dialect:
  `exp.Join(kind="ASOF", side="LEFT")` gives `LEFT ASOF JOIN` (ClickHouse only); `join_type="ASOF LEFT"` gives
  `ASOF LEFT JOIN` (DuckDB and ClickHouse); `match_condition=` gives Snowflake's form. It emits as-of text for any
  dialect without raising.
- ClickHouse: a range test in a `LEFT JOIN`'s `ON` is refused by default on 24.10 (the test image) and accepted on
  25.8; it is refused under `join_use_nulls=1` on both. `LEAD` is missing on 24.10; `leadInFrame` needs an explicit
  full frame; a non-nullable `Date` gives `1970-01-01`, not NULL, for the last version.
- Other Tier 1 databases with an as-of join: Spark (behind `spark.sql.join.asofJoin.enabled`), Trino (`NEAREST`, from
  release 481). Not used here.

**Architecture.** Applying principles: system 4 (SQL as a syntax tree), 11 (fail at save time), 16 (minted names);
semantics Axioms 1, 3, 4 and Principles 2, 3, 4; core 8, 9; engine 5, 8, 10; sql 13; importers 1; storage 3. One new
clause, semantics 3.5; no change to `model.c4`. The new spec files sit under the existing `models`, `queries`, `sql`
and `importers` groups, already mapped in `architecture/index.yaml`.

## Goals / Non-Goals

**Goals:**
- One declaration that covers interval keys, as-of keys and general boolean conditions, in the shape Ossie is heading
  for.
- A to-one proof SLayer can check against data, unlike MetricFlow v2.
- Every reader of relationship key pairs decides explicitly what it does with a condition.

**Non-Goals:**
- A range key as a time-spine axis (snapshots per bucket with no calendar dataset).
- Native as-of joins on Spark and Trino.
- An instant set at query time (dataset parameters).
- Cube and LookML importers mapping their non-equality joins onto conditions.

## Decisions

1. **Scope: all three stages in one change.** Options: all; stages 1–2; stage 1. The carried instant fixes the shape
   of the binding, and the audit of pair readers is done once. (user)
2. **Spelling: a predicate on the relationship and a range key on the dataset.** Options: a structured binding by
   name; MetricFlow v2's key conditions with placeholders. Chosen for alignment with Ossie's stated direction; the
   range key keeps the structure the checks need. (user)
3. **Any boolean condition is accepted**, not only interval tests; equality pairs may be empty. This widens the
   issue's scope. As expressive as MetricFlow v2, and stricter on cardinality. (user)
4. **The carried instant is that of the nearest earlier interval hop**, over the immediately preceding hop only. Same
   as MetricFlow v2 wherever v2 accepts a path; wider on a path with an unversioned dataset in the middle. (user)
5. **The time spine never binds an instant.** A per-period snapshot uses a calendar dataset and a conditioned
   relationship. (user)
6. **An as-of key's end is a windowed column**, over a range key with an implicit end. Stage 2 reduces to stage 1.
   (user)
7. **Names: `condition`, `range_keys`, `as_of()`.** (user)
8. **An open end on a date or timestamp range key is compared with the type's greatest value**, over an exact form
   everywhere. A NULL end is defined as that value, so the lowering is the meaning. (user)
9. **Clause 3.5 of `architecture/semantics.arc42.md`**, inserted after 3.4: (user, approved wording)

   > - **3.5 Conditioned relationships.** A relationship may carry a **condition**, a boolean row-level expression over its two datasets' rows: the rows it relates are those satisfying its key equalities and its condition, and a conditioned hop belongs to no path identity (3.4). A dataset's **range key** — key fields, a start and an end, a NULL end reading as the greatest value of its type — states that rows agreeing on the key fields have disjoint ranges. A hop whose key equalities cover a range key's fields and whose condition tests one value of the source row, its **instant**, for membership in that range is provably to-one (Axiom 1), and trusted (Axiom 4) when the end is by definition the next start of the same key. In a condition, `as_of()` is the instant of the nearest earlier such hop on the path; a path with none is refused. [enforced: test:tests/test_conditioned_relationships.py]

10. **Range keys over any orderable type**, not only temporal. (user)
11. **A condition is typed as a field's `expression` is** (`str | ExpressionObject`): a string is shorthand for
    `{sql: …}`, and `nonportable_dialects` entries are accepted. Options: a plain portable string (first approved,
    then withdrawn: it diverged from Ossie's expression shape for no gain). All analysis reads the portable `sql`; a
    condition with dialect entries only is opaque. (user)
12. **Native as-of on MotherDuck** as well as DuckDB, ClickHouse and Snowflake; not on Spark or Trino. (user)
13. **A ClickHouse server-version floor** for conditioned hops, over a workaround on older servers. (user)
14. **The dbt importer drops, with a report,** a relationship whose instant is not one field of the referring model.
    (user)
15. **Tier 1 is every database so marked in `docs/database-support.md`** (fifteen); the issue says nine. (user)
16. **How a condition names its two sides:** the existing canonical hop spelling — the relationship's name, else the
    target's. An unnamed self-relationship with a condition is refused. (default)
17. **A range key is its own declaration**, not a part inside `primary_key` / `unique_keys`, whose core form holds
    field names only. End exclusive by default, `end_inclusive` declarable; `contiguous` drives the gap check only.
    (default)
18. **A relationship with no condition into a versioned dataset reads all versions**, as Ossie and MetricFlow v2 read
    it. (default)
19. **`as_of()` is explicit and fails closed.** Resolving a plain relationship at a carried instant would change the
    result of Ossie-valid input (semantics Principle 4). (default)
20. **The instant is a row-level value**; `time_shift`, windows and filters never move it. (default)
21. **Native as-of only for the pure form**: an as-of key, exactly the two interval tests, a non-constant instant.
    (default)
22. **An interval hop on a stored range key is provable, not trusted**; `trusted: true` opts in. (default)
23. **Storage:** a conditioned relationship lives only in the `SLAYER` entry. Version 5 is written only for a payload
    holding a condition or a range key, so every other entity stays byte for byte as stored (`models/stored-format` ›
    The format-freeze corpus loads with no migration). (default)
24. **The data check runs in every `validate_datasets`**, report-only, like the ontology checks. (default)
25. **A condition is stored as written**, as an expression in the payload; its portable `sql` is not rewritten to
    `OSSIE_SQL_2026`, which has no `as_of()`. (default)
26. **The oriented edge carries the condition** with its declared direction; reversal, inheritance and alias copies
    keep it; SQL, inspect and route identity read it from there. (codex)
27. **`as_of()` is resolved once per join path, before SQL,** into the instant's expression and the alias that bound
    it; each branch of a path resolves its own. (codex)
28. **A condition-only edge is an association with no key:** route search treats it as opaque, as it treats keyless
    edges; "matched" is tested on the target row's presence. Every planner site that assumes a first key pair gets a
    band-table test. (codex)
29. **A joined-population step following a stored relationship uses its pairs and condition.** `as_of()` there has no
    earlier hop, so the general refusal applies. (codex)
30. **A conditioned hop is identical only to itself** in route counting, canonical paths and home selection. (codex)
31. **The greatest value is the greatest the database's type holds**: infinity on Postgres and DuckDB, where it is a
    value of the type, the greatest finite date or timestamp elsewhere; the boundary instant is tested live. (codex)
    ; on Snowflake, whose timestamps have no greatest value, the last instant of its greatest date. (user)
32. **Stage inheritance extracts the fields a condition reads on each side** and remaps the stage side to the
    stage's pass-through fields. (codex)
33. **Stored-format mechanics:** a version-5 reader and writer, the relationship fingerprint covers the condition,
    `range_keys` in the dataset payload; a conditioned relationship never has a core twin. (codex)
34. **dbt mapping:** start and end from the `is_start` / `is_end` dimensions, key from the natural entity, end
    exclusive, not contiguous, instant the referring model's aggregation time dimension. (codex)
35. **An audit checklist of pair-reading sites** in tasks.md, each stating whether it reads pairs, the condition or
    both. (codex)
36. **rejected (codex): "trusted by construction is unsafe for an as-of key".** With the end defined as the next
    start, ranges cannot overlap on any data: of two rows with one start the first gets an empty range, and a NULL
    start matches nothing. The probe returned one row per order on a tie on all three databases. The test Codex asks
    for is added (`models/range-keys` › An as-of hop is trusted).

37. **A query-declared condition is portable only**; a dialect entry there is refused (semantics Principle 2.3).
    (codex)
38. **A dialect entry is never rewritten:** the open-end bound and the native as-of join apply only where the
    portable form is the one emitted. (codex)
39. **A dialect entry is checked at save time** for aggregates, window functions and subqueries; whether it is
    boolean is left to the database. (codex)
40. **An empty condition object is refused**, as an empty field expression is. (codex)
41. **An as-of key with `end_inclusive: true` is refused at save time:** its ranges would overlap by construction,
    which also voids the argument of decision 36. (codex)
42. **As-of recognition reads the end field's portable definition only.** (codex)

## Risks / Trade-offs

- [A site that reads `column_pairs` is missed and silently treats a conditioned hop as a plain one] → the audit
  checklist in tasks.md, each entry with a condition-only and an interval regression test.
- [The interval form is not recognised in a spelling an author uses, so the hop is unproven] → the recognised
  spellings are specified and listed in the docs; an unrecognised form is still correct, read by association, and
  `inspect` shows the hop as not to-one.
- [A database's planner does not use a hash or merge join for the emitted form] → the open-end bound removes the
  `OR`; timings are spot-checked live on the Tier 1 databases that run locally.
- [ClickHouse semantics for a range in `LEFT JOIN … ON` differ by version and by `join_use_nulls`] → a live probe
  pins the floor before the dialect work; below it the query is refused before it runs.
- [Ossie standardises a different shape, e.g. Ossie's predicate replaces the column pairs where ours adds to them,
  or it names the key differently] → everything is in the `SLAYER` entry under its own payload version, so the
  follow-up is a payload upgrade, not a change of meaning.
- [An instant equal to the type's greatest value matches no open-ended row] → by definition (decision 8), documented.

## Migration Plan

No migration: stored models hold no condition and no range key, and are written back unchanged. A release older than
this one refuses a version-5 payload, as the format rule intends.
