## 1. Tests (pr-tests)

- [ ] 1.1 Add the twins fixture (`customers`, `orders`, and a keyless `notes`; SQLite and DuckDB) and write `tests/test_dataset_grain_dimensions.py` covering every scenario of `queries/dataset-dimensions` by executed values; verify each test fails for the stated reason before implementation
- [ ] 1.2 Extend `tests/test_dataset_partition_keys.py` with the three new scenarios of › A dataset as a partition key is its row identity (one-dimension stage, unique key refused, keyless stage named as written); verify they fail today (the first with `PartitionKeyWithoutPrimaryKeyError`)
- [ ] 1.3 Add the default-order scenarios of `queries/result-order` and the inherited-edge scenario of `queries/multi-stage` to their existing test files; verify they fail today
- [ ] 1.4 Add the three `lang/conformance` scenarios to the SLayer SQL conformance tests; verify they fail today (a parse error)
- [ ] 1.5 Add a test that a list of an enclosing row as a subquery's `FROM` works when the parent's primary-key field is `hidden`; verify it fails today
- [ ] 1.6 Add the new raise sites to `tests/_dev1871_raise_ledger.py` as the checker tests require; verify `tests/test_dev1871_raise_parity.py` collects them

## 2. Row identity key and the star expansion

- [ ] 2.1 Add the row identity key property to `SlayerDataset` (primary key, else first constructed key) and make `joined._identity`, `stages._identity_keys` (property, else row number) and the list-subquery parent in `lang/lower.py` read it; verify 1.5 passes and the joined-relation and association suites are unchanged in values
- [ ] 2.2 Make the dataset-star expansion read the property and record the `DATASET_PARTITION_KEY` spelling as it binds; delete `dataset_key_spellings` and its second bind; verify 1.2 and the existing sibling-reads-the-key test pass
- [ ] 2.3 Reword `PartitionKeyWithoutPrimaryKeyError` for both positions and name a stage by its display name; verify the keyless-stage test of 1.2 passes

## 3. Grain as data

- [ ] 3.1 Let `core.syntax` read a dimension's `D.*` text and `QueryDimension` expose it; refuse `alias` and `label` on it in `core/query.py`; verify the alias/label scenario passes and `tests/test_dev2172_one_mode_b_reader.py` stays green
- [ ] 3.2 Bind a dimension entry to its grain members (shown or not) through the shared star expansion, with the bare-dataset rewrite; carry the grain list on the bound query; verify the bare-form scenarios pass
- [ ] 3.3 Move `bind_inputs.py`'s positional grain readers to the grain list: the relative-grain context, fill normalization, list-read analysis, partition-key validation and the `partition_declared_metrics` split; verify the relative-grain and determination scenarios pass
- [ ] 3.4 Move `compile/stages.py`'s readers to the grain list: `grain_sids`, `_cell_read_slots`, `_carry_attach_keys`, producer row keys, ranking candidates and the schema grain; verify the executed-value scenarios of › A dataset as a dimension groups by its row identity pass
- [ ] 3.5 Route the pre-binding text readers (population inference, extensions, unrelated-dataset detection, model-scoped metrics, legacy references) through one helper reading a dataset dimension as a reference to its dataset; verify the anchor scenario passes
- [ ] 3.6 Raise the raw-row and no-column refusals in the checker; then grep `bind_inputs.py` and `compile/stages.py` for `n_dims + n_tds` and confirm every remaining use is result naming or column metadata, noting each in the PR description
- [ ] 3.7 Append each dataset dimension's row identity to the default order; verify 1.3's order scenarios pass

## 4. Stages

- [ ] 4.1 Emit a dataset dimension's key slots as hidden, pass-through stage fields under minted names, named by the schema grain; verify the stage scenarios of `queries/dataset-dimensions` pass
- [ ] 4.2 Verify `tests/test_law_stage_dataset_parity.py` and `tests/test_law_stage_output_names.py` stay green and the key is absent from the stage's listed fields (inspect)
- [ ] 4.3 Verify the inherited-edge scenario of 1.3 passes
- [ ] 4.4 Implement the saved-query round-trip scenario first among the stage tests; if storage refuses the `D.*` text, stop and ask

## 5. SLayer SQL

- [ ] 5.1 Accept `<relation>.*` as a grouping key in the parser and lower it to the native dataset dimension; refuse it under `ossie`; verify 1.4 passes and `tests/test_law_one_sql_front_end.py` stays green

## 6. Architecture, docs, reply

- [ ] 6.1 Apply the two approved arc42 clauses to `architecture/semantics.arc42.md` verbatim from design.md decisions 4 and 5; verify `poetry run la-arch-check` passes
- [ ] 6.2 Update `docs/concepts/queries.md`, `docs/concepts/expressions.md`, the queries and aggregations help topics, the SLayer SQL reference and the query tool's `dimensions` description (one short clause); state that a key must be a declared field and may be `hidden`; verify the help-topic and MCP surface budget tests pass
- [ ] 6.3 Draft the GitHub issue 579 reply (what works, the two former limits and their answers) in the PR description; post it only with the user's go-ahead

## 7. Gates

- [ ] 7.1 Run the local test scope (`la-affected-tests --base main` plus the goldens the association identity change reaches); re-bless only goldens whose values are unchanged and list them in the PR
- [ ] 7.2 Run `poetry run ruff check slayer/ tests/`, `poetry run basedpyright`, `poetry run la-arch-check` and `npx -y likec4@1.47.0 validate architecture`; verify all pass with no new baseline entries
