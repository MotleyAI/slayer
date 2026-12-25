## Context

See proposal.md — Why. Three structural causes sit behind the two symptoms (verified on `de383471f`, DuckDB):

1. **Row identity is computed several ways.** `binding._dataset_partition_keys` reads the primary key only; `joined._identity` the primary key, else the first constructed key; `stages._identity_keys` the primary key, else a per-query row number; `lang/lower.py` (a list of an enclosing row as a subquery's `FROM`) the *listed* fields flagged primary key, so a hidden key counts as none. A stage grouped by one dimension has a constructed key and no primary key (`dataset_from_stage_schema`), so `partition_by=s1.*` is refused, naming the internal `__slayer_stage_s1`.
2. **The query's grain is a slice of its shown columns.** `bind_inputs` and `compile/stages` take the grain as `declared_metrics[:n_dims + n_tds]` / `public_projection[:n_dims + n_tds]`, so a grain member without a column cannot be expressed.
3. **A dataset star is resolved only inside the `partition_by=` binder**, and `core/query.py` refuses `D.*` as a dimension before binding starts (`core.syntax` reads `D.*` only as a call argument).

Principles that bind this change: system 4 (SQL as AST), 8 (one reader of Mode B), 13 (one SQL front end), 16 (minted names), 17 (errors speak the query's language); engine 1, 2, 4 (hidden slots), 5 (stages compose through schemas), 7 (one slack pass), 9 (algebra type errors raise in the checker as `QueryTypeError`), 11; core 4 (one key kind per meaning), 8; semantics Axioms 5, 12, 13 and Principle 1. No model or import-law change is expected; the specs stay in the existing `queries` and `lang` groups, so `architecture/index.yaml` is untouched.

## Goals / Non-Goals

**Goals:**
- One definition of a dataset's row identity key, read by every consumer that needs one.
- The query's grain carried as data, so a member needs no column.
- One expansion of a dataset star, shared by partition keys and dimensions.

**Non-Goals:**
- A general "unshown dimension" flag on any dimension entry (decision 2).
- Grouping by a keyless dataset's per-query row number (decision 9).
- A unique key as row identity; association over a unique-key-only home keeps its row number (`models/dataset-keys`; decision 8).
- A primary key over a source column that is no declared field (decision 7).
- Moving SLayer SQL's own non-selected grouping keys onto the new mechanism.

## Decisions

### Approach

- **Row identity key.** `SlayerDataset` exposes one property: its primary key, else its first constructed key, else nothing. Readers: the dataset-star expansion, `joined._identity` (which becomes that property), `stages._identity_keys` (the property, else the row number — a stage home with a constructed key is then told apart by its grain, as `queries/joined-relations` already specifies for stage operands), and `lang/lower.py`'s list-subquery parent (so a hidden primary-key field counts). Cell keys (`models/join-cardinality`) stay a separate, wider notion.
- **Dataset-star expansion.** One function turns a star (or, after ordinary binding fails, a bare dataset) into the identity fields bound along the written path, recording the `DATASET_PARTITION_KEY` spelling as it binds. `partition_by=` and dimension binding both call it. `dataset_key_spellings`, which re-binds every partition key only to respell it for metric naming, is deleted; metric naming reads the recorded spelling.
- **A dataset dimension has its own bound result.** A dimension entry binds to a list of grain members, each shown or not. A dataset dimension yields zero result columns and N unshown members; alias and label are refused at query validation. Unshown members are hidden slots (engine principle 4). A star expands to ordinary field keys: no new key kind (core principle 4).
- **Grain as data.** The bound query carries its grain members explicitly, and every reader of the grain takes that list instead of a positional slice: the relative-grain context, fill normalization, list-read analysis, producer row keys, ranking candidates, the projection's grain slots, the stage schema's grain and the default order. Readers that genuinely need "the declared dimension columns" (result naming, column metadata) keep reading the shown entries.
- **Text readers before binding.** `core.syntax` reads a dimension's `D.*` text and `QueryDimension` exposes it. Population inference, extensions, unrelated-dataset detection and model-scoped metrics read a dataset dimension through one helper as a reference to its dataset.
- **Stages.** `_emit_stage_schema` emits a dataset dimension's key slots as hidden stage fields under minted names (system principle 16), marked pass-through, and the schema's grain names them. `dataset_from_stage_schema` already accepts a grain over fields present in the schema and already keeps hidden stage columns out of what a later stage can name; `stage_edges.inherited_edges` then derives the edge to `D` from the pass-through. Nothing about the key is stored: a saved query keeps `D.*` and the schema is derived per run.
- **SLayer SQL.** The grouping-key parser accepts `<relation>.*`; lowering emits the native dataset dimension (no alias, never a written part). The `ossie` conformance check refuses it.
- **Refusals** that are algebra type errors (keyless dataset, raw-row mode, a result with no column) raise in the checker as `QueryTypeError` subclasses; alias and label are input validation in `core.query`.

### Decisions log

1. **A dataset dimension groups and shows no column.** Options: no column / expand to the key fields as columns / keep refusing. Taken: no column — the only one that delivers GitHub 579 ("the key stays out of the result and out of the agent's vocabulary") and gives `D.*` one meaning in both positions. (user)
2. **Only `D.*` is unshown.** Options: the star alone / a `show: false` flag on any dimension. Taken: the star alone — no new public query field. (user)
3. **A bare dataset in dimension position is read as its star form**, under the existing `DATASET_PARTITION_KEY` rule id. Options: same rule in both positions / star only. (user)
4. **Axiom 5 gains:** "A dataset written as a member (`D.*`) is its **row identity**: its primary key, else a key unique by construction, a dataset with neither refused." with the tag `[enforced: test:tests/test_dataset_grain_dimensions.py]`, inserted after the sentence ending "…or a row-level combination of these (2.2)." This replaces the earlier wording "one of its cell keys, a dataset with none refused", withdrawn after Codex finding 1. (user, approved wording)
5. **Axiom 13's first sentence gains:** "; a dataset as a dimension (`D.*`) is a member of the query's grain (Axiom 5) and returns nothing", appended after "order sorts by it", with the same tag. (user, approved wording)
6. **SLayer SQL accepts `GROUP BY <relation>.*`** under the default conformance, refused under `ossie`. Options: in this change / native queries only. (user)
7. **A key must be a declared field; a hidden field is the answer.** Ossie's core spec defines `primary_key` as "Dataset fields that uniquely identify rows" (`core-spec/spec.md` §Datasets and §Name Resolution). (default)
8. **Row identity is the primary key, else a key unique by construction.** Options weighed: any cell key (rejected — `models/dataset-keys` rules that a unique-key-only dataset is identified by its row number, because a unique key may hold NULLs) / primary key only with a one-field stage grain promoted to a primary key (rejected — a single-field primary key restricts that field's aggregations). (codex; approved by the user)
9. **A keyless dataset stays refused** as a grain member; the issue does not ask for grouping by a row number. (default)
10. **`PartitionKeyWithoutPrimaryKeyError` keeps its name**, reworded for both positions and naming a stage as the query spells it; callers match on the class. (default)
11. **The default order appends each dataset dimension's row identity**, so rows alike in every shown column page deterministically. (default)
12. **An outermost result with no column is refused; a stage with none is legal** (it is read through its edges). (default)
13. **Beyond the issue, approved:** the list-subquery parent reads the row identity key (a hidden primary-key field counts); the second partition-key bind is deleted; a stage home with a constructed key is told apart by its grain in association. (user)
14. **Stage key representation** — physical hidden stage fields, pass-through, named by the schema grain; nothing stored. Folded from Codex finding 2. (codex)
15. **A dedicated bound result for a dataset dimension**; only the star expansion is shared with `partition_by=`. Folded from Codex finding 3. (codex)
16. **Every positional grain reader is enumerated and moved to the bound grain list** (tasks 3.x). Folded from Codex finding 4. (codex)
17. **Default-order scenarios** for composite identity, rows alike under `limit`/`offset`, a NULL-holding stage-grain identity and an explicit order. Folded from Codex finding 5. (codex)

## Risks / Trade-offs

- [A positional grain reader is missed, so a dataset dimension groups in one phase and not another] → tasks 3.x list each known reader; after the move, no `n_dims + n_tds` slice may remain in `bind_inputs.py` or `compile/stages.py` outside result naming, checked by grep in task 3.6; the executed-value scenarios cover attribution, relative grains and stages.
- [A stage home's association SQL changes where its identity moves from a row number to its grain] → values are unchanged (Law 6); affected goldens are re-blessed and listed in the PR.
- [The minted stage key names collide with a user alias] → minted through the existing minting helper against the stage's taken names (system principle 16).
- [The saved-query path cannot carry `D.*`] → the round-trip scenario is the first stage test implemented (task 4.4); if storage refuses the text, stop and ask.
