## Why

`slayer query` joins its cells with ` | ` and never pads them, so columns do not line up.

## What Changes

- `slayer query --format box` prints an aligned table with borders: numbers to the right, text to the left.
- On a terminal, long text is cut with `…` to fit the width.
- The default stays `table`; `--format json`, `--format table` and `--explain` output do not change.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `cli/commands`: the `box` format and its layout.
