## 1. Tests first (pr-tests)

- [ ] 1.1 Reader unit tests in `slayer/core/document_text.py`'s test module, over the key set `on`, `no`, `yes`, `~`, `null`, `2024`, `1.0`, `2024-02-30`, `=` and `<<`. Separate cases: `1:`, `!!int 1:`, `!!str 1:`, `"1":`, and tagged values; duplicates (`on:` + `'on':` refused; `on:` + `true:` distinct); `flag: on` reads as `true`. Verify they fail on the current code.
- [ ] 1.2 Editor parity tests (spec R3): a callback over `flag: on` sees `true`; editing only `description` leaves the `2024:` and `null:` lines byte-identical; two consecutive edits, with and without tree-cache reuse, over `on`, `2024`, `null`, `flag: on` and a `<<` merge (design 12). The same parity for `renamed_keys` and `edit_list_items`. Verify they fail on the current code.
- [ ] 1.3 Key-writing tests (spec R2, design 13): an edit adding the key `on` writes `'on':`, and `yaml.safe_load` reads the key back as `"on"`; a new stored document holding `no` writes it quoted; an existing quoted key stays quoted; a non-string desired key is refused.
- [ ] 1.4 Spec R1 scenario tests: composite bare `on:` from `slayer datasets create` and from a hand-edited stored YAML file; joined relation with a bare `on:` in a query-backed dataset and in a memory's attached query; a `{no: order_no}` binding round-trips; YAML and SQLite stores load one document equal; a datasource config repeating a key is unreadable.
- [ ] 1.5 Per-site contract tests (design 14): every switched read site in `yaml_storage.py`, `cli.py` and `v4_migration.py` keeps today's handling of unreadable text (the "invalid YAML in …" `ValueError`, `None`, a skip, or fail loud).
- [ ] 1.6 Memory `.md` byte-stability regression test (design 15): a SLayer-written memory whose attached query holds `on`, `no`, `2024` and `null` keys round-trips byte-identically.
- [ ] 1.7 Law test `tests/test_law_one_text_reader.py`: an AST scan of `slayer/**` (following `tests/test_law_database_door.py`) bans `yaml.load`, `yaml.safe_load`, `yaml.full_load`, their `*_all` variants and ruamel loading outside `slayer/core/document_text.py`, with `slayer/cube/` and `slayer/dbt/` exempt. Verify it fails today, listing the 13 sites.

## 2. Reader (pr-implement)

- [ ] 2.1 The key rule in `_Loader`, applied at composition where `event.tag` shows explicitness (design 11), and in the problems pass. The `=` special case is subsumed, and `<<` keeps merging. Verify with 1.1.
- [ ] 2.2 Editor parity (design 3 and 12): probe ruamel's YAML 1.1 mode for a `%YAML` directive and for value parity with PyYAML, then pick the mechanism. `plain()` no longer `str()`-converts keys. Verify with 1.2.
- [ ] 2.3 One key-writing rule used by `_written`, `_apply`, `renamed_keys` and `edit_list_items`' new items (design 13). Verify with 1.3.

## 3. One reader at every site (pr-implement)

- [ ] 3.1 Switch the 10 `yaml_storage.py` reads, the 2 `cli.py` reads and the `v4_migration.py` read to `parse_document_text`, mapping `UnreadableDocumentError` to each site's current contract. Verify with 1.4, 1.5, 1.6 and 1.7.

## 4. Harnesses and docs (pr-implement)

- [ ] 4.1 Add system §3 item 18 to `architecture/system.arc42.md` exactly as quoted in design.md decision 7 (user, approved wording). Verify `la-arch-check` passes.
- [ ] 4.2 `docs/concepts/composite-datasets.md`: remove the "Quote `'on'` in YAML" note and unquote every `'on'` key in its examples. Grep `docs/` for other quoted `'on'`, `'no'` or `'yes'` keys and unquote them. Verify the docs examples still load in their doc tests, if any.

## 5. Performance and gates (pr-implement)

- [ ] 5.1 Measure a cold `get_dataset` read and folder classification through `_PARSES` before and after (design 16). Record the numbers in the PR description. If the slowdown is more than marginal, stop and report to the user.
- [ ] 5.2 Enforcement bundle (`la-arch-check`, `npx -y likec4@1.47.0 validate architecture`, `poetry run basedpyright` with no new errors), `poetry run ruff check slayer/ tests/`, and the local test scope. All green.
