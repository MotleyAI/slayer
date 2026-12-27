## Context

See proposal.md for the motivation. What shapes the approach:

- The engine already runs every construct a composite needs, verified by probe on SQLite and DuckDB at `main`
  `3fe0de6f3`: key stages under a `union` set query with query-local relationships to each member; raw-row stages
  under `union` with `all` and one-to-one relationships back to each member; query-local `inner` and multi-hop
  relationships; joined-relation populations.
- A concept query is already rewritten into an ordinary query list before planning (`slayer/ontology/rewrite.py`,
  called from `slayer/engine/concept_queries.py`); stored datasets holding one are rewritten when read, through the
  `read_dataset` hook the source bundle uses.
- A dataset's time axis is read off the dataset object at about twenty sites (`SlayerDataset.
  effective_default_time_dimension`, `core/time_spine.py`). No query input sets it.
- Several sites assume a dataset has a table, SQL or saved stages: `core/models.py`
  `_validate_source_mode_exclusivity`, `sql/generator.py` `_backing_relation`, `engine/dataset_reads.py`
  `_is_placeholder`, `engine/bundle_builder.py` `_split_query_backed`, `engine/population/stage_reading.py`
  `with_query_backed`, `engine/slayer_sql.py` `StorageCatalog`, `storage/document_mapping.py` `dataset_payload`,
  `storage/ossie_render.py` `_source`, `live_schema/schema_drift.py`, the inspect and search renderers.
- Principles that bind the work: system §3 items 4, 5, 6, 7, 8, 11, 14; core §3 items 5, 7, 8, 9; engine §3 items 3,
  5, 8, 11; ontology §3 item 5; semantics Axioms 1, 2, 3.3, 4, 12, 14, 15, 16, 17, Laws 3, 7, 9, Principles 1, 2.3.

## Goals / Non-Goals

**Goals:**

- One stored object for entities, multi-fact surfaces, explores and views, with the behaviour of specs
  `models/composite-datasets` and `queries/composite-datasets`.
- No new evaluation rule: every value comes from the existing algebra applied to the query a composite stands for.
- The Cube importer writes composites for every view.

**Non-Goals:**

- The LookML importer (DEV-2725).
- Exporting a `key` composite as an Ossie concept and mapping (DEV-2776).
- A per-query time-axis setting a query author can write (an option recorded on DEV-2767).
- The dropped `<dataset>_<field>` dimension alias (DEV-2783). The rewrite never generates such an alias.
- A MetricFlow v2 importer. None exists and the issue asks for none.
- Inheritance between composites (`extends`). Composition is supported: a composite may be a member.

## Decisions

### Approach

**A1. One rewrite, beside the concept rewrite.** A query-list entry that reads a composite is rewritten before stage
ordering, population inference and binding, at the point `rewritten()` runs today (`engine/query_engine.py`
`_normalize_input`, `_read_stages`, and the `read_dataset` hook for stored datasets). The single-query fast path that
skips the rewrite step today must detect composite reads too. After the rewrite no code reads `SlayerDataset.
composite`; `tests/test_law_composites_are_ordinary.py` enforces it over the same downstream file list
`tests/test_law_concept_queries_are_ordinary.py` uses, plus `sql/generator.py`, type inference and profiling.

**A2. Every composite reduces to a row stage plus member readings.**

- *Row stage.* `key`: one key stage per member (non-NULL, distinct), their `union`, a wrapper; with a `complete`
  member, that member's key stage alone. `shared`: one raw-row stage per member projecting a member tag, the member's
  row identity and each shared relationship (NULL where unbound), their `union` with `all`, a wrapper. `base`: a
  raw-row stage over the base. `relation`: the joined relation itself as the population. The composite's `filters`
  are applied inside the row stage, so they are part of its rows (Axiom 3.3) and never restrict a sibling term.
- *Member reading.* A member read through the composite is a private reading of its dataset, linked from the row
  stage by a query-local relationship: to-one or to-many on the key (`key`), one-to-one on row identity (`shared`,
  and `base` for the base itself), the composite's own joins (`base`). Private means: a copy of the member dataset
  under a name of the rewrite's own, in the source bundle, as joined operands are copied today (`engine/joined.py`).
  The copy carries the composite's assigned axis, so the rule of Axiom 15 needs no new input at any axis reader.
- *References.* Each `C.…` reference is respelled as an explicit route from the row stage. A written route is taken as
  written (Principle 1), so no stored relationship is searched.
- *Shared relationship with `to`.* A pass-through stage over the target, keyed by its primary key, reached from the
  row stage on the bound columns.

Alternatives considered: teaching the planner a composite dataset kind (a new concept at every pipeline stage, and
against "nothing downstream reads it"); reducing `base` composites to `extensions` on the stored datasets alone (the
member would not be a distinct reading, so a sibling direct read would be restricted — Law 3).

**A3. The boundary is checked in the rewrite.** A reference is resolved against what the composite declares before it
is respelled; anything else raises the typed boundary error. A member's own definitions are not checked: they
evaluate on the member's reading as the member defines them.

**A4. Exposure is resolved on read.** A composite stores its lists as written. Its resolved fields and metrics are
computed when it is loaded for a query, `inspect`, search or the catalog, so a member edit is seen at once. Nothing is
cached on the stored object.

**A5. One tuple-union builder in `core`.** `Node`, `_Edge`, `_Names` and the `stage` / `unioned` / `reach` / `edge`
helpers of `ontology/rewrite.py` depend only on `core` and move to a new `core` module; `ontology/rewrite.py` and the
composite rewrite both import it. `mapped_stage`, `mapped_concept` and `direct` stay in `ontology`. No arrow is added
to `architecture/model.c4`; if `la-arch-check` reports one, stop and ask.

**A6. Saving.** `engine` save validates a composite by resolving it and planning one read of each member (as
query-backed datasets are planned at save). `storage` `_guard_dependents` gains composites beside ontology mappings
and model-scoped metrics, judged on the before and after scopes it already computes, so a batch is judged on its end
state. `datasets_read_by` follows members and shared-relationship targets, which gives access filtering and
`_is_placeholder` the right answer.

**A7. Storage.** `SourceStructure` in the `SLAYER` payload gains `composite`; a payload holding it is version 5, every
other payload stays version 4, and the dataset schema version is unchanged; no stored migration. The core `source` of a composite in a document is its name, as a
query-backed dataset's is; `export-osi` without extensions renders its SQL through the engine.

**A8. Cube conversion.** Views convert after cubes, from the imported datasets:

1. Flatten `extends` (as today).
2. Split `cubes` entries by root cube. One root: `base`. Several roots and no shared dimension: roots that another
   root joins become shared-relationship targets, the rest members. Any `shared: true` dimension: `shared`, one
   member per entry.
3. For each `join_path`, walk hop by hop; each hop's member join copies `from_columns`, `to_columns`, join type,
   cardinality and name from the relationship that cube join imported as. A hop whose join was dropped at cube import
   drops the view, reported.
4. Exposure: `includes` and `excludes` become member lists; each included member gets its view name as a composite
   field or metric by reference, carrying per-member overrides. A dimension of a member reached over a to-many join
   keeps no view name: it is read through its member, and reported.
5. `dimension_remap`: the cube's own dimension binds that field; a path through a join binds the path expression,
   and for a time dimension the join's own key field.
6. View `measures` and `dimensions`: `{CUBE.x}` and `{x}` read the view's names.
7. `default_filters`: each `member` / `operator` / `values` to a Mode B predicate on the view's name.

The parsers (`cube/parser.py`, `cube/js_parser.py`) and `CubeView` / `CubeViewCubeRef` gain `dimensions`, `measures`,
`shared`, `dimension_remap` and join `alias`.

### Decisions log

1. One object with several row definitions, not separate entity and surface objects. Weighed: two objects (a keyed
   dataset and a surface). Taken because members, exposure and the rewrite are shared. (user)
2. A composite's rows are declared and never depend on what a query reads. Weighed: Looker's joins that apply only
   when read, and a per-member "only when read" flag; both need a Law 7 exception. (user: "I absolutely don't want to
   break the algebra, ever")
3. A base with joins has two forms, chosen by how it is written: `base` with relationships of its own, or
   `relation`. Weighed: either alone. `base` alone cannot hold full, cross or non-equality joins; `relation` alone
   multiplies ad hoc aggregates. (user)
4. The composite assigns each member's time axis, and this stays in DEV-2723. Weighed: the time value as an ordinary
   key with a mismatch against the spine refused. (user)
5. Axiom 15 wording, second sentence: "A dataset's axis — the time column a composite dataset it is read through
   assigns it, else its declared default time column, else its sole one — joins it to-one;" with the tag
   `[enforced: test:tests/test_composite_time_axis.py]` added to the axiom's list. (user, approved wording)
6. A `key` composite may declare one complete member, checked by `validate_datasets`. Weighed: always the union.
   (user)
7. A composite is a boundary everywhere. Weighed: a shortcut, and a boundary with a per-member opt-in. (user:
   "Loosening the boundary later is less of a breaking change than the other way around")
8. The name is "composite dataset". Weighed: surface (already means SLayer's interfaces), view (already means a
   database view), perspective. (user)
9. The Cube importer also reads multi-fact views and shared view dimensions. Weighed: reporting them as
   unsupported. (user)
10. The ontology link is the shared tuple-union builder only. Weighed: also exporting an entity as a concept and
    mapping (DEV-2776), and reading a mapped concept as a dataset. (user)
11. A `shared` composite's rows are its members' rows, stacked. Weighed: its distinct tuples of shared values. (user)
12. "Role" is not a SLayer concept: it is a shared relationship. (user asked "Are roles basically a named join?";
    adopted)
13. The assigned axis is internal: no query input sets a dataset's axis. Weighed: a public `extensions` setting,
    recorded on DEV-2767 as an option there. (user)
14. New Axiom 17, after Axiom 16: "**Composite datasets**: a composite dataset is a dataset defined over **member**
    datasets and read as the query over them it stands for, reaching only the members, fields, metrics and
    relationships it declares; a member read through it holds the rows its rows reach. Its rows are: by **key**, the
    distinct key tuples with no NULL part its members hold (those of a member declared **complete** alone), each
    member related on the key; by **shared relationships**, its members' rows stacked, a shared relationship — to a
    dataset, else to the distinct values its members bind — followed from each row through its own member; by
    **base**, its base member's rows, the other members reached over relationships it declares; else those of the
    joined relation (Axiom 16) it declares." followed by `[enforced: test:tests/test_composite_datasets.py]`
    `[enforced: test:tests/test_law_composites_are_ordinary.py]`. (user, approved wording)
15. The dropped `<dataset>_<field>` alias is DEV-2783, not fixed here. (user)
16. Entity and constellation need different row definitions: independent shared relationships with partial bindings
    are not a key. Corrects an earlier claim that they differed only by named and inferred population. (default)
17. A composite is a third source mode of a dataset, in the datasource's one namespace. (default)
18. A read through a composite is rewritten into an ordinary query before planning. (default)
19. Names: member aliases as hops, plus the composite's own names. (default)
20. A member with no list exposes everything; an exposed item may depend on an unexposed one. (default, stated to the
    user)
21. Composites stay valid under explicit changes, as ontology mappings do. (default, stated to the user)
22. A caller who cannot see anything a composite reads cannot see the composite. Weighed: hiding only the fields that
    read the hidden member; dropped because the existing rule for a dataset reading a hidden dataset hides it whole
    (`storage/access_filtered.py`). (default)
23. Composite expressions, bindings and filters are Mode B only: they become parts of queries (Principle 2.3).
    (default)
24. A `shared` composite's filter reads only shared relationships; a filter on one member's field belongs on that
    member dataset. (default)
25. A binding is any row-level expression, except a time binding, which is a field: Axiom 15 keeps "an expression is
    never an axis". (default)
26. `dry_run` and `explain` show plan and SQL, as for any query. (default)
27. Specs attach as `models/composite-datasets` and `queries/composite-datasets`, inside the existing cross-cutting
    groups `models` and `queries`; `architecture/index.yaml` does not change. (default)
28. One PR for the issue. (default)
29. A member that leaves a shared relationship unbound reads NULL for it, so its aggregates fall in the NULL row.
    Follows from decision 11's rows ("NULL for the rest"); replaces a line of the approved draft that had such a
    member repeat across the dimension with the unrelated-dataset warning. (default)
30. Stored form and precedence: `composite` is an exclusive third mode in the model and in document mapping; in a
    document the `SLAYER` entry defines the dataset while the core SQL is unchanged. (codex, finding 1)
31. Access and placeholder code follow members; a composite with a missing or hidden member fails closed. (codex,
    finding 2)
32. The assigned axis holds for references through the composite only; a direct read in the same query keeps its
    own axis, and two composites may bind one dataset differently. Replaces the approved draft's per-query-object
    scope and its conflict refusal, which would have let one term move a sibling's value (Law 3). (codex, finding 3)
33. The boundary bounds what a query spells, not what a member's own definitions read. (codex, finding 4)
34. The dependents guard covers composites and judges a batch on its end state. (codex, finding 5)
35. One rewrite entry point, and a law test that no composite reaches planning or SQL generation. (codex, finding 6)
36. A composite's filters decide its rows (Axiom 3.3), and a member read through a composite holds the rows its rows
    reach — the clause added to Axiom 17 in decision 14. Weighed: filters deciding the composite's rows only, which
    leaves member metrics unrestricted and fails "filters that always apply". (codex, finding 7; wording approved by
    the user)
37. A member edit re-validates its dependent composites; one that breaks a composite is refused. Weighed: freezing
    `'*'` at save, which would stop exposure following the member. (codex, finding 8)
38. The Cube conversion is the algorithm in A8, with one scenario per mapping and per reported case. (codex,
    finding 9)
39. Scenarios added for a composite as relationship target, member and operand, flatten collisions, documents holding
    both, the REST and CLI save paths, catalog and search output, and key validation. (codex, finding 10)

40. The tests that pin the copied-facade output of a Cube view are aligned with the composite a view now imports as,
    file by file and test by test as tasks.md 1.14 lists; values a view returns stay as asserted. The
    `VIEW_FANOUT_RISK` warning goes: a composite counts each member's rows once. (user)
41. A composite's own definitions and filters take `{var}` placeholders, defaulted by its `query_variables`. Weighed:
    refusing them, which drops a Looker explore whose always-applied filter takes a parameter. (user)
42. A Cube view's dimension across a to-many join stays on its member, reported, because a composite field reads its
    members to-one. Weighed: a view field (refused by the save rule) and dropping the view. (default)
43. A composite's payload is version 5, the version that also first reads conditions and range keys; every other
    payload stays version 4, and this change leaves the dataset schema version as it is. A payload's version names the
    oldest reader that reads its shape, so one model may hold both versions, as it already holds released ones beside
    current ones. Weighed: bumping every payload and the dataset schema version, which restamps unchanged shapes; no
    bump, which changes the version-4 shape; and a version 6 of its own, though no release reads version 5 yet. (user)
44. A query with no population that reads a member's field relies on DEV-2525's single bind of an inferred stage;
    its scenarios are strict expected failures here until DEV-2525 lands. Weighed: binding the second pass through the
    aggregate's frame here, in code DEV-2525 deletes. (user)
45. A member read through a composite is reached only by a path spelled through it: never a population candidate,
    never a hop of a route the engine finds unaided. Weighed: a separate issue, leaving those reads failing with
    private names. (user)
46. A composite's row columns have one definition, owned by its resolution: key parts, shared relationships and a
    `base` composite's base fields. A relationship declared on a composite or onto one keys on them, else the save is
    refused; the composite's relationships are checked at save as any dataset's. Weighed: own fields that read only
    the rows as columns too, and own fields as declared derived fields of the reading (DEV-2807). (user)
47. A composite becomes SQL through the query-backed expansion of a dataset projecting its resolved fields as rows;
    the bespoke rendering is removed, and the save dry-runs the same fields with `count(*)`. Weighed: patching the
    bespoke rendering, and planning before writing. (user)
48. With extensions a composite exports as stored, its core `source` its name, in one report line; without, it is
    rendered as its rows; one with no field of its own is left out and reported, and a star over it refused. Weighed:
    SQL as core with extensions, a star over the members' fields, and its row-key columns. (user)
49. A bare YAML `on` key stays a quoting rule in the docs; one YAML reader typing every key as a string is DEV-2806.
    Weighed: renaming the key, and accepting a `True` key as `on`. (user)
50. A composite declaring `enforced_keys`, `enforced_not_null` or `range_keys` is refused at save: ingestion sets the
    first two, and the reading does not read range keys. Weighed: carrying range keys into the reading, and storing all
    three unread. (user)

## Risks / Trade-offs

- [A reduction does not deliver a spec scenario on the current engine] → the probe covered the shapes, not every
  scenario (a member's reached rows under a `complete` member, filters inside a raw-row stage, a composite as a
  joined-relation operand). If a scenario needs behaviour the engine lacks, stop and ask; never narrow the scenario.
- [A private member reading is a second copy of a dataset in one statement] → its SQL reads the same table twice
  where a direct read sits beside it. Accepted: the two readings may differ in rows and axis by definition.
- [Resolving exposure on every load costs time on wide members] → resolve once per query bundle; measure before
  caching anything across queries.
- [Reading one member's field of a `key` composite still scans every member in the union] → a `complete` member
  removes it; documented.
- [Cube's multi-fact view syntax is weeks old and Tesseract only] → parsed fields are optional; an unrecognised shape
  is reported, never guessed.
- [Existing tests pin the copied-facade output of Cube views] → aligned as tasks.md states, with the user's approval
  recorded there.
- [Size] → one PR by decision 28; tasks are ordered so each group leaves the suite green.

## Migration Plan

No stored data changes. A dataset written before this change loads as before. A Cube project imported again writes
composites where it wrote facade datasets; the old datasets remain until deleted.
