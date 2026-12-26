## Why

A refusal of a query over a joined population names the population's flattened column (`c__job`) where the query
wrote `c.job`, and lists the query's dimensions by their internal flattened names (`d__dname`,
`emp_to_dept__dname`). It happens in native queries and in SLayer SQL statements, in summaries, fixes and errors
outside the query type-error family (DEV-2802).

## What Changes

- Every error raised for a query over a joined population names each of the population's fields as `alias.field`, an
  alias's row identity as `alias._id`, in every line of its text.
- A fix that lists the query's dimensions names each as the same error's summary would: an aliased dimension by its
  alias, an unaliased reference as its reference displays (`emp_to_dept.dname`, `d.dname`). This holds over a plain
  population too.
- A suggestion to qualify a name never offers a joined relation's generated dataset name.
- Generated SQL, result column names, result keys, response metadata and every message over a single-dataset query
  stay byte for byte.
- System principle 17 states the rule and names the law test that enforces it.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `queries/type-errors`: adds the requirement that an error names fields as the query wrote them.

## Impact

- `slayer/core/keys.py`, `slayer/core/refs.py`, `slayer/core/models.py`, `slayer/core/errors.py`: a joined relation's
  field and its key carry the written `(alias, field)`; one display spells it.
- `slayer/engine/binding.py`, `slayer/engine/joined.py`, `slayer/engine/bind_inputs.py`,
  `slayer/engine/elaborate_env.py`, `slayer/engine/compile/stages.py`, `slayer/lang/remedies.py`: the binding door
  sets it; the per-site recovery (`field_reference`, `RemedyReference.field`, `joined_column_owner`) is removed.
- `architecture/system.arc42.md`: principle 17.
- Error text over joined populations, and the dimension list of a fix over a population reading a second dataset,
  change. No API, storage or dependency change.
