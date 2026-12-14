## Why

Upstream apache/ossie changed its specification between 2026-11-26 and 2026-12-01, and the scheduled Ossie runs of 2026-11-30 failed (DEV-2547). Two changes break documents SLayer loads: a relationship may declare `cardinality`, and an expression's `dialects` key is renamed `nonportable_dialects`. Upstream also reserved `METRIC()`, tightened its validator, and added wide-table cases. One BigQuery expectation is wrong for a float result.

## What Changes

- The change is built on DEV-2463's branch (the Ossie stored format, PR #681) and merges there, so users migrate their stores once; its payload edits fold into DEV-2463's unreleased `SLAYER` payload version 4.
- Re-vendor the corpus from apache/ossie main. `scripts/ossie_schema_drift.py --vendor` also writes the three schema copies the package ships.
- A relationship's `cardinality` (`ManyToOne`, `OneToMany`, `OneToOne`; absent means `ManyToOne`) is read, stored, exported and imported. One step-direction rule serves Layer 3 paths and native Ossie precedence: `from`→`to` for many-to-one and one-to-one, `to`→`from` for one-to-many and one-to-one.
- Writes and exports keep a relationship's declared direction with the core key, instead of flipping a one-to-many. A relationship's `SLAYER` entry no longer carries a cardinality.
- **BREAKING** (strict Layer 3 only): a one-to-one relationship also steps backwards, and a many-to-many or unset-cardinality relationship of a document is no longer in the core `relationships` list, so it gives no step. Existing documents upgrade in memory (payload version 4).
- `nonportable_dialects` is the stored and exported key. The old `dialects` key still reads: fresh input converts it with a deprecation warning (until 3.0), stored documents, datasets and payloads upgrade in memory with the upgrade warning, and `slayer import-osi` converts it with a report entry. An expression carrying both keys is refused.
- `METRIC` is a reserved function name, as `AGG` is. A stored custom aggregation named `metric` is renamed. A field, column, saved measure or metric named `metric` or `agg` is legal, model-scoped metrics included.
- **BREAKING**: the native validity check follows upstream's tightened validator at load and at save. An alias at the root of an expression is invalid in every dialect; in `OSSIE_SQL_2026`, `::` casts, `[...]`, `{...}`, `?` / `:name` / `@name` parameters, `LIKE ... ESCAPE` and a `*` outside a function call are invalid. A stored document holding one is unloadable until edited.
- The BigQuery `VARIANCE`, `VAR_POP` and `VAR_SAMP` manifest rows compare approximately.
- A stored document in a form an earlier SLayer wrote (an expression's `dialects`, a released relationship entry) upgrades through one closed list in `models/stored-upgrade`; every other unknown key still refuses the document.
- `dataset_refs`, a split-model shape only DEV-2463's unreleased branch wrote, is no longer read: the code, spec and tests for it are removed. The format-freeze corpus is regenerated once in this release's final form.
- Docs follow: relationship direction, the expression key, the MCP `edit_semantic_model` description, DEV-2463's upgrade page (`docs/upgrading/stored-format.md`) and the compliance page.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `models/semantic-model-documents`: relationship cardinality in the core document; the deprecated `dialects` key; where non-Ossie relationships are stored; the tightened validity rules; the delete cascade for relationships held in a dataset's `SLAYER` entry; earlier stored forms referenced from one list; DEV-2463's wording reconciled; `dataset_refs` no longer read.
- `models/stored-format`: relationships Ossie cannot express live in their dataset's `SLAYER` entry in the datasource model too; the stored constructs and payload say `nonportable_dialects` and `cardinality`; the `dataset_refs` requirement is removed.
- `queries/ossie-l3-binding`: the Ossie step follows the declared cardinality in both directions.
- `importers/osi-export`: relationships export in their declared direction with `cardinality`; expressions export `nonportable_dialects`.
- `importers/osi-import`: `cardinality` imports; the earlier `dialects` key keeps importing.
- `models/field-expressions`: the expression key is `nonportable_dialects`; `dialects` is a deprecated spelling.
- `models/stored-upgrade`: one closed list of earlier stored forms; stored `dialects` keys, stored `metric` aggregations and released relationship entries upgrade; a 2.0 store's unset relationship upgrades into its dataset's `SLAYER` entry.
- `models/aggregation-names`: `metric` is reserved for metric definition.
- `queries/model-scoped-metrics`: a model-scoped metric may be named `agg` or `metric`.

## Impact

- Base: DEV-2463's branch; the PR targets it, not `main`.
- Code: `slayer/core` (document model, validity check, expression models, step direction, reserved names), `slayer/engine` (Layer 3, Ossie precedence), `slayer/storage` (document writer and loader, payload version 4, `SlayerModel` v33 with matching `SlayerQuery` and `Memory` steps), `slayer/osi` (import, export), `slayer/mcp` (tool description), `scripts/ossie_schema_drift.py`.
- Data: stored semantic-model documents, standalone datasets and `SLAYER` payloads written by 2.0 and 2.1 upgrade in memory on load; `slayer storage upgrade` persists the new form.
- Tests: the vendored corpus and its hand-kept ledgers, the gate's case table, the required-constructs manifest, every test fixture spelling the `dialects` key, DEV-2463's stored-format tests, per-file goldens and format-freeze corpus, and the version pins.
- No dependency change. The sqlglot cap stays (DEV-2468 lifts it).
