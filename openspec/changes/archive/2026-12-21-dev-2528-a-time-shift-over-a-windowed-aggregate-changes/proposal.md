## Why

Over the time spine, a windowed aggregate inside a `time_shift` loses a group whose moved frame holds none of its home rows, even when the window reaches back to the group's earlier rows. The same cell then reads a value with one frame start and NULL (or 0, or no row at all) with another. A windowed outer in the same shifted producer takes its cells by a second rule, bounds widened over the window, so a group whose rows only lie in the widened slack joins a ranking it has no cell in. Both violate Axiom 11.3 (`time_shift(E, k)` reads `E` with the frame moved) and the spine rule that bounds remain frame bounds.

## What Changes

- Inside a shift, a windowed producer's tuples — an inner windowed aggregate's and a windowed outer aggregation's alike — are the tuples whose window holds a home row for a visible bucket of the moved frame: the row supply's witness rule, one rule for both.
- A cell's value under `time_shift`, `change`, `change_pct` and every transform nesting a shift over a windowed aggregate no longer depends on where the spine frame starts.
- An inferred spine query gets the rows its shifted windowed measures supply: a group whose window, moved by the shift, reaches a visible bucket is a row.
- A rank-family transform or `first` / `last` under a shift over a windowed outer no longer ranks groups whose every window is empty.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `queries/transforms`: *Transforms evaluate over their operand's domain* states how a spine domain's tuples are judged — as the row supply judges them, a windowed constituent by its window, in the frame the operand is evaluated in — and adds scenarios for shifted windowed operands.

## Impact

- Code: `slayer/engine/compile/stages.py` (`_windowed_attach_endpoints` own-cells branch; the windowed outer's own cells under a shift), possibly `slayer/sql/generator.py` where the outer's cell base is rendered.
- Results change only for shifted windowed operands over the spine. No API, storage or wire-format change. SQL goldens covering shifted windowed spine shapes may change; each changed golden is shown to the user before it is re-blessed.
- Architecture: no `arc42` or `.c4` edit.
- Issues: closes DEV-2528. DEV-2747 (a named population widening a transform's domain on the spine) and DEV-2705 (a shift's read over an empty moved period) stay separate.
