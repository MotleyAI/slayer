## Why

Any read of a CTE whose body joins relations fails: `WITH x AS (SELECT e.ename, d.dname FROM scott_model.emp e JOIN
scott_model.dept d ON e.deptno = d.deptno) SELECT x.dname FROM x` raises `UnknownReferenceError: Cannot resolve
reference 'x.d__dname'`, and so do `y.dname` over `FROM x y`, the bare `dname`, a grouped joined CTE, and a joined CTE
selecting two aliases' same-named field. Saving a query-backed dataset whose stage has a joined population fails the
same way, with an internal `ValueError`. The cause is one disagreement: the readers of a stage's column names (the
static namer, the flat-rename wrapper) ignore a joined population's aliases, while the compiled stage schema drops them.

## What Changes

- A stage over a joined population names each column by its result key with the alias the key starts with removed
  (`e.ename` → `ename`, `d.dname` → `dname`), as its compiled schema already does; every static reader of a stage's
  column names (the SLayer SQL lowering, the SQL catalog, qualified references, legacy reference conversion) agrees.
- A CTE or a stage over a joined population is read by those names: qualified, under an alias, or bare.
- Two aliases' same-named field in a SLayer SQL CTE are named as a field selected twice over one relation is
  (`deptno`, `deptno_1`); in a native stage read by name they are refused with `NameCollisionError`, as today.
- Saving a query-backed dataset whose stage has a joined population succeeds; its fields carry those names.

## Capabilities

### New Capabilities

### Modified Capabilities
- `queries/references`: a stage's column names drop the alias a key starts with when its population is a joined
  relation; a joined stage is read by those names, and a saved query-backed dataset over one carries them.
- `lang/query-results`: a CTE whose body joins relations is the relation its statement returns, read qualified, under
  an alias or bare.

## Impact

- `slayer/engine/extensions.py` (the static stage namer), `slayer/sql/stage_wrapper.py` (the flat-rename wrapper),
  `slayer/sql/generator.py` and `slayer/engine/query_engine.py` (its call sites).
- Tests: `tests/test_law_stage_output_names.py` (joined-population parity cases), a new
  `tests/test_joined_stage_names.py`.
- Docs: `docs/concepts/queries.md` § Joined population.
- No API or storage-format change; no architecture change.
