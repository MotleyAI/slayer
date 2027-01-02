# SLayer — system architecture

## 1. Purpose & context

SLayer is a semantic layer for AI agents: agents describe measures, dimensions,
and filters; SLayer generates and executes the SQL. This file is the root of the
living-architecture layer — present-tense structure and principles, updated in
place. Behaviour lives in `openspec/specs/`; decision history lives in
`openspec/changes/archive/` and git (there is no ADR log).

## 2. Building blocks

The `landscape` view ([views.c4](views.c4), model in
[model.c4](model.c4)):

<!-- likec4:landscape -->
```mermaid
flowchart TD
  %% landscape: SLayer landscape
  core["Core domain models"]
  sql["SQL generation"]
  engine["Query engine"]
  database["Database access"]
  live_schema["Live schema"]
  ir["Intermediate representation"]
  storage["Storage backends"]
  ontology["Ontologies and mappings"]
  lang["SLayer SQL"]
  importers("Importers")
  search("Search & embeddings")
  help["Help topics"]
  memories("Agent memories")
  protocols("BI wire protocols")
  usage_reporting["Usage reporting"]
  otel["OpenTelemetry"]
  evals["Agent evals"]
  surfaces("User-facing surfaces")
  core -.-> sql
  core -.-> storage
  engine --> core
  database --> core
  database --> sql
  engine --> database
  engine --> live_schema
  engine --> ir
  engine --> memories
  engine --> sql
  engine --> storage
  importers --> core
  importers --> database
  importers --> live_schema
  importers --> engine
  importers --> sql
  importers --> storage
  ir --> core
  live_schema --> core
  live_schema --> database
  live_schema --> engine
  live_schema --> memories
  live_schema --> search
  live_schema --> sql
  live_schema --> storage
  memories --> core
  memories --> engine
  memories --> search
  memories --> storage
  protocols --> core
  protocols --> engine
  protocols --> storage
  protocols --> lang
  search --> core
  search --> engine
  search --> memories
  search --> storage
  sql --> core
  sql --> ir
  storage --> core
  storage --> database
  storage --> engine
  storage --> live_schema
  storage --> memories
  storage --> search
  storage --> sql
  surfaces --> core
  surfaces --> database
  surfaces --> engine
  surfaces --> importers
  surfaces --> live_schema
  surfaces --> memories
  surfaces --> protocols
  surfaces --> search
  surfaces --> storage
  protocols --> usage_reporting
  surfaces --> usage_reporting
  usage_reporting --> core
  usage_reporting --> sql
  protocols --> otel
  surfaces --> otel
  otel --> core
  ontology --> core
  storage --> ontology
  importers --> ontology
  surfaces --> ontology
  engine --> ontology
  live_schema --> ontology
  search --> ontology
  lang --> core
  engine --> lang
  surfaces --> help
  search --> help
  memories --> help
  help --> core
  evals --> core
  surfaces --> evals
```
*Dashed arrows: legacy edges slated to die.*
<!-- /likec4:landscape -->

Nodes, package claims and spec mapping are node metadata in [model.c4](model.c4); the
legacy-arrow baseline is in [index.yaml](index.yaml).

## 3. Principles

All code, old and new, MUST obey these.

1. **Every top-level `slayer.*` package/module belongs to exactly one node.**
   A new top-level package must be claimed in a node's model metadata in the same change.
   [enforced: arch_check:claims-exactly-once]
2. **Model truth**: the LikeC4 relation set covers the AST-measured runtime
   import edges at every declared granularity — each module attributes to its
   finest declared child else its node, every edge is licensed by its
   most-specific arrow, and TYPE_CHECKING-guarded imports are excluded. The
   model describes the code as it IS; `#legacy` marks edges slated to die.
   [enforced: arch_check:model-truth]
3. **Ratchet**: `#legacy` arrows are only ever removed; their count equals the
   `legacy_arrows` baseline in index.yaml, so deleting one lowers the baseline
   in the same commit. The count check is a stateless backstop — review of the
   paired `.c4` + index diff owns monotonicity. Adding a legacy arrow means the
   architecture is changing: do it deliberately, with explicit user OK.
   [enforced: arch_check:baseline-ratchet]
4. **Database SQL is built as sqlglot AST**, never by string concatenation of fragments,
   save a keyword prefix before one rendered statement (a dialect's EXPLAIN, or the
   DESCRIBE reading a result's column types), which sqlglot cannot represent without
   re-parsing that statement.
   [review] [enforced: test:tests/test_law_sql_built_as_ast.py]
5. **Async-first**: engine and storage methods are async; sync entry points
   bridge via `execute_sync` / `run_sync`. [review]
6. **Pydantic v2 for all models; never dataclasses.** [review]
7. **Row-level security fails closed**: anything a session policy cannot
   confirm is rejected, never passed through unscoped. [review]
8. **One reader and writer of Mode B**: Mode B text, expression or SLayer SQL statement, is
   parsed only by `core.syntax`, which also writes every SLayer SQL statement from its tree; no consumer
   re-tokenises or composes it. [enforced: test:tests/test_dev2172_one_mode_b_reader.py]
   [enforced: test:tests/test_dev2187_one_reader_law.py] [enforced: test:tests/test_law_sql_built_as_ast.py]
9. **One writer of result values**: every output path encodes result values
   with one codec in `core.format`; none encodes a value itself.
   [enforced: test:tests/test_dev2172_value_codec.py]
10. **One typing**: a value's type is derived from its key in one place; every
    check, coercion and metadata lift reads that derivation. [target: DEV-2180]
11. **Fail at save time**: a stored definition guaranteed to fail every query that reads it is refused when saved, wherever the check is affordable; query time keeps the same check as a fail-closed backstop for definitions stored without it. [review]
12. **Zoned reads**: under a query zone, every read of a timestamp from a dataset — a derived field's reads included — yields the query zone's wall clock, converted once at the read; the predicates defining the dataset (its filters, field filters, row-level security) see stored values, and the query's "now" is one clock reading taken in its zone. [enforced: test:tests/test_law_zoned_reads.py]
13. **One SQL front end**: SLayer SQL is a concrete syntax of `SlayerQuery`; every Layer 2 query in it has Ossie Layer 2's meaning, and every SQL door converts through `lang`. `FROM` *captures* a name that begins with one of its aliases or relations, or is a column of one; a captured name is read by SQL scope, and every other name as a query reads it (semantics Principle 1), by the query's reader alone. [enforced: test:tests/test_law_one_sql_front_end.py] [enforced: test:tests/test_law_one_name_reader.py]
14. **Carriers hold, never re-check**: a model that carries an already-valid dataset or query object holds it as is; only input is validated. [enforced: test:tests/test_law_carriers_hold_domain_objects.py]
15. **One schema identity**: a schema travels as its catalog and name, never as text joining them; every schema spelling a user types or SLayer prints is read and written by SLayer's identifier rule; live names are compared only by the database's own name equality. [enforced: test:tests/test_law_one_schema_identity.py]
16. **Internal names are minted, never reserved**: a name SLayer mints is distinct from every declared name it can meet, and its role is data, never read from its spelling. [enforced: test:tests/test_law_minted_names.py]
17. **Errors and warnings speak the query's language**: a refusal or a warning on a query names its place and its fix in the language its query was written in, and each field as the query wrote it, never by a name SLayer generated or a term of its internals. [enforced: test:tests/test_law_errors_speak_query_language.py] [enforced: test:tests/test_law_refusals_name_fields_as_written.py]
18. **One reader of SLayer text**: every YAML text SLayer owns is read by one reader in `core`, under which a mapping key is always a string; an edit of such text sees what that reader reads. [enforced: test:tests/test_law_one_text_reader.py]
19. **One behaviour per SLayer version**: on every sqlglot release the dependency range allows, SLayer renders the same SQL and reads every text the same. [review]

## 4. Enforcement

The enforcement bundle — `la-arch-check` (the one import law, from
MotleyAI/living-architecture; pinned in pyproject.toml) runs in CI; the full bundle
runs at the pr-review gate and the arch-slice move gate:

```bash
la-arch-check                                # also runs in CI
npx -y likec4@1.47.0 validate architecture   # pinned; run from the repo root
poetry run basedpyright                      # gate = no new errors vs baseline
```

`arch_check`'s `diagrams-fresh` goes red when a mapped doc's embedded mermaid
drifts from the model or views — the one fix is `la-arch-diagrams`.

Every numbered principle item in an arc42 file carries at least one
square-bracketed status tag (all three kinds validated by arch_check, per
clause where clauses differ):

- an `enforced:` tag — an automatic check trips on violation; its id names an
  arch_check check (`arch_check:<check-id>`) or a test (`test:<pytest path>`,
  taken on trust). Several may accumulate; tag the strongest available
  (structural > static > generative > example matrix) and upgrade over time.
- `[review]` — true today, unenforced; a standing candidate for a fitness
  function (the DEV-1869 law harness for the semantics laws).
- a `target:` tag naming a `DEV-<number>` issue — envisioned, not yet true;
  that issue flips the tag in its own PR.

## 5. Model & diagram authoring convention

`likec4 validate` owns syntax; living-architecture's `arch_diagrams` is the one
parser of the constrained convention `arch_check` enforces (`model-identity`, `model-truth`,
`diagrams-fresh`):

- every element declared as `<id> = <kind> '<title>'`, one per line; children
  nest inside the parent's `{ }` body and are addressed by dotted FQN
  (`core.query`) everywhere else; every node is a child of the one language
  root `python`, and findings print ids qualified with it (`python.core.query`);
- all relations flat in the `python` root body, one `<src> -> <dst>` per line
  (dotted endpoints relative to the root allowed), never inside node bodies,
  never `this`/`it`; `#legacy`
  on the same line. `from pkg import name` measures both the `pkg` and the
  `pkg.name` edge — a re-exported attribute sharing a child's name attributes to
  that child (accepted fuzz);
- each node declares its mapping in one `metadata { }` block (`package` and
  `claims` for precise nodes, `packages` for buckets, plus `arc42`/`specs`);
  nested elements map to `<package>.<id>` by convention and carry no metadata.
  The one law measures imports at the finest modelled granularity, so an arrow
  is required between any two modelled children;
- every view is `view <id> of python`; includes support only `include *`, listed top-level ids, and the
  focus predicates `x -> *` / `* -> x`; a per-view `view_depth:` in index.yaml
  (default 3) sets how many levels each view expands — deeper elements collapse
  into their cutoff ancestor with edges rolled up, and shown children render as
  nested mermaid subgraphs;
- each mapped doc (the `diagrams:` block in [index.yaml](index.yaml)) carries a
  `<!-- likec4:<view_id> -->` … `<!-- /likec4:<view_id> -->` marker pair placed
  once by hand, and `la-arch-diagrams` fills the mermaid
  between the markers.

## 6. Rationale

The wedge is focused on the query pipeline because that is where boundary
violations accumulate (see `python.sql.arc42.md`); buckets stay coarse until real work
touches them.
