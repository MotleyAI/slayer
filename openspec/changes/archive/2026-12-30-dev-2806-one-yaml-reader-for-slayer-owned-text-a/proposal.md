## Why

SLayer reads its own YAML through four readers that disagree: `parse_document_text` (PyYAML's YAML 1.1 rules plus
duplicate-key checks), 13 raw `yaml.safe_load` calls (1.1 rules, the last duplicate silently wins), ruamel's YAML 1.2
round-trip loader inside the editor, and `json.loads` for SQLite rows. Under YAML 1.1 a plain mapping key such as `on`,
`no`, `null` or `2024` reads as a bool, None or int, while every SLayer key is a string. Hand-written YAML therefore
breaks:

- a composite member `on: {id: id}` or a joined relation's `on: "o.customer_id = c.id"` is refused as `Unknown key True`;
- a `{no: order_no}` binding reads as `{False: order_no}`;
- a hand-edited stored dataset with a bare `on:` makes `get_dataset` return `None`;
- an edit that only adds a `description` rewrites `2024:` as `'2024':` and `null:` as `None:`;
- `yaml.safe_load` drops an `on:` value when the same mapping also has `true:`.

## What Changes

- One key rule: an untagged plain scalar mapping key reads as its text; `<<` keeps its merge meaning; an explicitly
  tagged non-string key makes the text unreadable, naming its line. Duplicate detection uses the same rule. Values keep
  YAML 1.1 typing.
- One reader: every YAML text SLayer owns is read by `parse_document_text`. That covers stored datasets, datasource
  configs, the datasource priority file, memory front matter, legacy memory rows, the legacy flat-model migration, and
  the CLI's dataset and metrics files. Cube and dbt keep their own parsers.
- The editor reads as the one reader does: the data an edit sees equals the load of the same text, and keys and lines
  the edit does not touch keep their text.
- SLayer writes a mapping key quoted whenever a YAML 1.1 reader would retype it.
- A law test bans YAML loading outside the one reader. A new system principle, §3.18 "One reader of SLayer text", states
  the rule.
- Docs: the "Quote `'on'` in YAML" note goes, and the examples use bare `on:`.
- **BREAKING** (only for text that was already wrong): a plain key such as `on`, `no`, `yes`, `null` or `2024` now reads
  as that string instead of a bool, None or int. A key with an explicit non-string tag (`!!int 1:`) is refused. A stored
  datasource config or memory that repeats a key is now unreadable instead of silently keeping the last value.

## Capabilities

### New Capabilities

_None._

### Modified Capabilities

- `models/semantic-model-documents`: adds three requirements: a mapping key always reads as a string, SLayer quotes a
  key a YAML 1.1 reader would retype, and an edit sees what a load reads.

## Impact

- `slayer/core/document_text.py`: the loader's key rule, editor parity, key quoting.
- `slayer/storage/yaml_storage.py`, `slayer/storage/v4_migration.py`, `slayer/cli.py`: reads switched to the one
  reader.
- `architecture/system.arc42.md`: new principle §3.18.
- `tests/test_law_one_text_reader.py`: new law test.
- `docs/concepts/composite-datasets.md`.
- Upstream Ossie's PyYAML loader still types such keys inside vendor payloads. Every Ossie-level key is a schema
  property, so core content reads the same in both.
