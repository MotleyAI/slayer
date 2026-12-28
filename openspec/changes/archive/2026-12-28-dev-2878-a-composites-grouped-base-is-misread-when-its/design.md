## Context

See proposal.md (Why). Facts probed on `76f557c3b` (DuckDB):

- A query-backed dataset's save derives its keys from its last stage's grain (`dataset_from_stage_schema`). One
  grain field becomes `unique_keys: [[f]]`, several become `primary_key`. `_validate_and_populate_cache` stores
  exactly those keys, and `_refuse_undetermined_keys` refuses any other declared key. So every key a grouped
  query-backed dataset carries is its grain, under the names its fields have (`payer_id_0` for an unaliased
  `orders.payer_id + 0`, `customer_id` for `orders.CUSTOMER_ID`).
- `grain_key` ignores those keys. It works the names out again from the query text and compares them to `unique_keys`
  by length and subset. `_Reduction.base` treats the key as a grain only if no primary key is declared, so a
  multi-column grain is matched by plain equality and loses its NULL group.
- The reading hard-codes `_slayer_reached`, `_slayer_row_*`, `_slayer_on_*`, `_slayer_key_*`,
  `_slayer_<purpose>_<out>_<alias>`, `_slayer_member__…` (`COPY_PREFIX`) and `_slayer_boundary`. `composite_checks`
  and `query_engine` (`_COMPOSITE_ROWS`) hard-code more. `key_fields`/`key` read a field's role from
  `startswith("_slayer_key_")`. `is_copy` reads a copy's role from `COPY_PREFIX`. Users may declare every one of
  these names.
- The row stage's population is the base's stored name, and each hop's extension edge is declared on the stored name
  of the dataset before it. When that dataset is a composite, the stage reads the composite's ordinary reading. That
  reading refuses an edge declared on it (`CompositeBoundaryError`) and has only its row columns as fields. The plain
  copy (`self.plain`) of a composite member is the stored composite renamed, with no source.

## Goals / Non-Goals

**Goals:**
- One definition of a grouped base's grain: the key its stage's schema gave it.
- No generated composite name equals a declared name. No role is read from a name.
- Every composite the row stage reads is read through its own reading, under a private name.

**Non-Goals:**
- Making a composite's own and flattened fields columns of its reading. That is DEV-2807; until then a `base` join
  from such a name is refused at save.
- Generated `_slayer_` names outside the composite subsystem, and widening `test_law_minted_names` to the
  single-underscore prefix: DEV-2879.
- How save derives keys for query-backed datasets (a multi-column grain stays a `primary_key`).

## Decisions

### 1. The grain is the dataset's own derived key — (default)
`grain_key(dataset)`: for a query-backed dataset whose last stage groups, return the dataset's derived key, that is,
its single entry of `key_sets`, whether it is the primary key or a unique key. Return none when it has no key. It
never reads a name from the query. `row_key` keeps its order: primary key, then grain, then the first cell key.
`_Reduction.base` treats a key equal to `grain_key` as a grain whatever its label (drop the
`not base.dataset.primary_key` condition): the copy is matched null-safely and reached by a column that is never
NULL.
- *Why:* engine principle 5 says a later reader reads a stage only as the dataset its schema defines. Every key a
  grouped query-backed dataset carries is its grain, because the save refuses any other.
- *Rejected:* mirroring the engine's output naming in core. That keeps two definitions of one name that must agree
  by hand.

A key's nullable columns are a property of its dataset, defined in one core function: a table- or SQL-backed
dataset and a `key` composite have none; a grouped query-backed dataset's are its grain; a `base` composite's are
each row-key field that flattens a base column, taken from that column in the base, recursively. `_Reduction.base`
matches the copy null-safely, with the reached marker, when the base's row key has a nullable column. A composite
base gains no row key from its base's grain: it still declares one (decision 6). — (user, Fable review)
- *Why:* engine principle 5 (a dataset is read only as its schema defines it) and core principle 7.
- *Rejected:* always null-safe, or null-safe whenever `not_null` evidence is missing: quadratic on Postgres, Trino,
  Presto, BigQuery, SQL Server, Oracle and Redshift, refused on ClickHouse, and no key index on table bases
  (DEV-2809). Refusing the base at save: the composite base reads correctly on its own (system principle 11).
  Inheriting a row key from the base's grain: a new capability, not this bug.

### 2. A multi-column grain's NULL group is fixed here — (default)
It is the same function and the same symptom ("a grouped base is misread"), found by probing. Decision 1 fixes it.

### 3. Every composite-generated name is minted — (default; system principle 16)
Each generated name comes from `mint` with `taken` = every name it can meet. For a reading's columns and edges, that
is the composite's names plus its members' fields, metrics and relationships. For dataset names (copy, plain copy,
boundary dataset), it is the datasource's dataset names. Minting is deterministic: the same stored state mints the
same names on every resolution, so a reading and its copies always agree. The scope:
- the reading's columns: reached marker, row identities, join columns, added key fields;
- its edge names: stage, filter, member;
- copy and plain-copy names, and the boundary key and its datasets;
- `composite_checks`' stage and edge names;
- `_COMPOSITE_ROWS`.

### 4. Roles are data — (default; system principle 16)
- An added key field is known from the copy's recorded `fields` map, never from its spelling.
- A member's private reading carries a runtime-only marker on `SlayerDataset` (a private attribute, never stored or
  dumped). `is_copy` reads that marker from the dataset object. Every caller passes the dataset: `relationship_search`,
  population inference, `query_engine` and `CompositeReadView`.
- The copy role is runtime-only because it is an in-memory concept. A stored attribute would change the stored
  format.

### 5. A stored dataset is found before a private reading — (codex)
`CompositeReadView.get_dataset(name)` first asks the inner storage. Only when no stored dataset has that name does it
look among the datasource's readings and copies. A user dataset spelled like a copy therefore reads as itself, and a
minted copy name never equals a stored name.

### 6. A composite on the row stage's route is read through its private reading — (default)
One helper (today `_Reduction.originals`) reduces a composite member under a private name and returns that reading
plus its private dependencies. It is used for:
- each member copy (as today);
- the base, when the base is a composite: the row stage's population is the base's private reading;
- each hop whose source or target is a composite: the extension edge is declared on that private reading;
- each plain copy (`self.plain`) of a composite member, which takes the returned reading as its source and appends
  every returned dependency (codex).

A composite base's row key is its resolved key: its key parts for `key`, else its declared primary key or unique key;
its nullable columns follow decision 1.

### 7. A join from a composite's non-column name is refused at save, until DEV-2807 — (default; system principle 11)
A `base` join's `on` side that is a composite may name only a column of that composite's rows. This mirrors the
existing refusal of a relationship keyed on a composite's non-column name. Today such a join saves and then fails every
read. A code comment points to DEV-2807, which lifts the refusal.

### 8. Principle 16 is fixed for the composite subsystem only — (user, option B)
The other sites and the law's single-underscore widening are DEV-2879, filed with its own worktree.

### 9. The plain-query reads of a nullable multi-column derived primary key stay as they are — (default)
Probes on DuckDB and SQLite (group counts and sums, by a field and through a relationship) lost no NULL group outside
composites.

### Codex findings
- (codex) The copy lookup must find a stored dataset first (decision 5).
- (codex) The plain-copy path must reduce a composite member and append its dependencies (decision 6).
- rejected (codex): "S2 cannot claim principle-16 compliance repo-wide". The plan claims compliance only for the
  composite subsystem. The user chose that scope, and DEV-2879 holds the rest.

## Risks / Trade-offs

- [Minted names change the generated SQL's aliases] → No golden pins composite internal names (checked:
  `tests/` holds none). Result keys use the names a query writes, never generated ones.
- [A minted copy name depends on the datasource's dataset names] → Copies are rebuilt on every read and never stored
  or written by a user. A new dataset can change a copy's name, never a result.
- [The runtime marker is lost by a path that rebuilds a dataset with `model_validate`] → Copies are built and passed
  as objects (system 14, carriers hold). A test reads a copy through `CompositeReadView` and checks the marker.
- [A composite base's private reading adds a level of nesting to the SQL] → Same shape member copies already have.
- [The null-safe base match is quadratic on seven Tier-1 engines and refused on ClickHouse (a condition edge with no
  key pair)] → Shared with every grain join-back; fixed in the dialect layer by DEV-2809.
  Tier-1 runs cover it through the existing composite suites.
