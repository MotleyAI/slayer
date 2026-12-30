## Context

See proposal.md, Why. Current readers of SLayer-owned YAML:

- `slayer/core/document_text.py` `parse_document_text`: a PyYAML `SafeLoader` subclass (`_Loader`) with a problems pass
  that reports duplicate keys and unbuildable scalars. It is wrapped in an `lru_cache` with a deepcopy, and
  `stored_layout._PARSES` memoises it a second time. It already reads the `=` key (`tag:yaml.org,2002:value`) as a
  string.
- Raw `yaml.safe_load` calls:
  - `slayer/storage/yaml_storage.py`: memory front matter (`_md_to_memory_dict`), legacy memory rows, raw dataset
    reads, the datasource listing, `get_dataset`, `update_field_sampled`, `_legacy_raw`, `_config_raw`,
    `get_datasource`, the priority file;
  - `slayer/cli.py`: `datasets create` and `semantic-models edit --metrics`;
  - `slayer/storage/v4_migration.py`: flat-file reads.
- The editor (`edit_text`, `renamed_keys`, `edit_list_items`) loads the text with ruamel's round-trip loader (YAML 1.2)
  and hands edit callbacks `plain(tree)`; `plain()` converts keys with `str()`. A round-trip tree cache (`_trees`)
  reuses the tree for the next edit of the text it dumped.
- SQLite rows are JSON decoded by `json.loads`, so their keys are always strings.

PyYAML's composer resolves an implicit tag and builds a `ScalarNode` that keeps no record of whether the tag was
explicit (`Composer.compose_scalar_node`). Explicitness is visible only on the event, `event.tag`.

Principles that apply: system §3.1–3.3 (no new import edges: `core` already owns the reader, and storage and the CLI
already import `core`), §3.11 (fail at save time: a save holding an explicitly tagged non-string key is refused with the
load's reasons), the new §3.18, storage §3.1 (a load never writes), core §7 (`core` imports no other node).

## Goals / Non-Goals

**Goals:**
- One reader and one key rule, so the YAML and SQLite forms of a document, and a load and an edit of a text, can no
  longer disagree.
- A law test that keeps new code from adding another YAML reader.

**Non-Goals:**
- Value typing: values keep YAML 1.1 typing, as Ossie reads them.
- JSON reads of SQLite rows: JSON keys are strings by grammar.
- Cube and dbt parsers: foreign formats.
- CSafeLoader speed-up: DEV-1463.

## Decisions

The decisions log. Tags: `(user)` the user's choice, `(default)` an obvious default, `(codex)` a folded Codex finding.

1. **Fix the class, not the instance.** One reader, one key rule, a law test and a system principle, instead of patching
   the `on` key at each refusal site. Grounding: system §3.8 and §3.9, the existing "one reader" / "one writer"
   pattern. (default; structural)
2. **Datasource configs and the priority file use the one reader too.** The issue said they "may follow". Leaving them
   on `yaml.safe_load` keeps a second reader and YAML/SQLite drift. (default; structural)
3. **The editor's data equals the one reader's parse, keys and values.** This extends the issue's keys-only scope: the
   editor hands callbacks YAML 1.2 data, such as `flag: on` as `'on'` and the key `null` as `'None'`, so upgrades
   written as edit callbacks act on different data than loads. Mechanism, settled by probing during implementation:
   ruamel configured with YAML 1.1 typing plus the key rule, without printing a `%YAML` directive, or callbacks handed
   the parse while ruamel only carries the formatting. (user)
4. **Values keep YAML 1.1 typing;** only keys change. This matches the issue's scope and Ossie's loader. (default)
5. **An explicitly tagged non-string key is refused** as "a mapping key must be a string". Building it with its tag
   would break YAML/SQLite equality. Building it as bare text would silently ignore the author's tag. (default, stated
   to the user without objection)
6. **A switched read site handles unreadable text as it handles invalid YAML today**: `None`, skipped, `ValueError`, or
   fail loud. (default, stated to the user without objection)
7. **arc42 system §3, new item 18, verbatim:** "18. **One reader of SLayer text**: every YAML text SLayer owns is read
   by one reader in `core`, under which a mapping key is always a string; an edit of such text sees what that reader
   reads. [enforced: test:tests/test_law_one_text_reader.py]" (user, approved wording)
8. **The composite scenario and the docs edit belong in this change:** DEV-2723 (#848) merged on 2026-12-27 and was
   merged into this branch. (user)
9. **The spec delta lives in `models/semantic-model-documents` alone,** including the datasource and memory scenarios,
   as the issue names it. (default)
10. **CSafeLoader stays with DEV-1463.** This change only measures cost. (default)
11. **The key rule applies at composition,** where `event.tag` shows whether a tag was written. Tests cover `1:`,
    `!!int 1:`, `!!str 1:`, `"1":` and tagged values separately. (codex)
12. **Cached round-trip trees hold the reader's logical keys and values,** so a cached edit cannot miss the key `"2024"`
    in a tree holding the integer `2024` and add a duplicate. Tests cover two consecutive edits, with and without cache
    reuse, over `on`, `2024`, `null`, `flag: on` and a `<<` merge. (codex)
13. **One key-writing rule:** it quotes a key a YAML 1.1 reader would retype, keeps existing quotes and refuses
    non-string desired keys. `_written`, `_apply`, `renamed_keys` and new items in `edit_list_items` all use it.
    (codex)
14. **Every switched read site gets a test** that it keeps today's contract on unreadable text: the "invalid YAML in …"
    `ValueError` for datasets, `None` from `_legacy_raw` and `_config_raw`, a skip in the datasource listing. (codex)
15. **Memory `.md` byte stability gets a regression test:** a SLayer-written memory whose attached query holds `on`,
    `no`, `2024` and `null` keys round-trips byte-identically. Behaviour does not change: front matter is already
    re-dumped canonically on every save. (codex)
16. **Performance is measured on the paths that parse:** a cold `get_dataset` read, and folder classification through
    `_PARSES`, noting the double copy. The dataset cache hides warm reads. If the slowdown is more than marginal,
    implementation stops and reports the numbers. (codex)
17. **The arc42 clause and R1 say "YAML text", not "YAML or JSON text".** SQLite rows stay on `json.loads`, whose keys
    are always strings, so "YAML or JSON" would be untrue and unenforceable. Text written as JSON that SLayer reads as
    YAML is still covered. (codex; wording re-approved by the user)
18. **Rejected: comparing parsed documents in the `v4_migration` resume check.** The only case that newly fails is a
    target that old code wrote from a misread source (`true:` for a source `on:`). It holds wrong data, so refusing it
    for manual resolution is correct, and comparing parsed documents would not match it either. (rejected (codex))
19. **An edit's result reads as the desired data.** When the round-trip tree cannot carry the desired data (an anchor
    and its alias given different values), the edit writes the desired data fresh, losing that text's formatting.
    (user)

## Risks / Trade-offs

- [ruamel's YAML 1.1 mode prints a `%YAML 1.1` directive, or retypes values differently from PyYAML] → Probe first. If
  it can't match PyYAML exactly, hand callbacks the parse and keep ruamel for formatting only, mapping logical keys to
  tree nodes.
- [Cold reads get slower: the problems pass plus a deepcopy, versus a bare `safe_load`] → Measure (decision 16). The
  dataset cache keeps warm reads unchanged, and DEV-1463 can swap the parser under `_Loader` later.
- [A stored datasource config or memory that repeats a key now fails to read instead of keeping the last value] →
  Intended (fail loud). It is handled as invalid YAML is today (decision 6).
- [Vendor payloads read differently from upstream Ossie] → Documented in the spec. Ossie-level keys are all schema
  properties, so core content reads the same.

## Migration Plan

No stored-format change. A file that today reads `on:` as `True` was already refused or misread, and now reads as
written. No upgrade step is needed.
