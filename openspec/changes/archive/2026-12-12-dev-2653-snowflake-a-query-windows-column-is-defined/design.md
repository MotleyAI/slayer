## Context

See proposal.md — Why. SLayer's rule for a column of its own relation is: defined quoted, read through an exactly
spelled field (`DatasetField.exactly_spelled()`), as stage outputs (`slayer/ir/source_bundle.py`) and joined relations
(`slayer/engine/joined.py`) do. The query-window layer breaks it: `generator._population_window_layers` defines each
column with a hard-coded `.as_(c, quoted=True)`, while the plan reads it through the field `planned.window_field`
builds, which is not exactly spelled, so `naming.base_identifier` renders it unquoted. Two independent spelling
decisions diverged. The same holds for a nested window's column (`__slayer_wn_{i}`).

`slayer/sql/scope_check.py` C2 cannot see the mismatch: `_projects` / `_udtf_alias_names` / `_selects_project` compare
with `casefold`, and any star exports every name.

Reproduced offline: a `dry_run` over a Snowflake datasource with the `tests/_dev2530_fixtures` datasets emits
`orders.__slayer_w_0` read against `AS "__slayer_w_0"`, and `check_scope_closed(dialect="snowflake")` reports closed.

Principles that apply: python.sql P1 (AST end to end), P3 (one naming authority), P5 (one ValueKey renderer), P9
(fail closed; the scope validator backstops emission), P13 (one relation door); system P4. Import law: only the
existing engine → sql and sql → ir edges are used; ir imports nothing new. No arc42 or `.c4` edits.

## Goals / Non-Goals

**Goals:**

- One spelling per window-layer column, derived from one field, on every dialect.
- The validator flags, offline, any column SLayer defines in one spelling and reads in another — exactly where the
  database would reject it, never where it accepts it.

**Non-Goals:**

- Respelling SLayer's other minted columns (`__slayer_row_id`, `__slayer_position`, materialised
  `__slayer_w_<field>`): each is defined and read unquoted today, consistently; the validator backstop now guards them.
- Any spec delta (`skip_specs: true`).

## Decisions

1. **Quoted and exactly read, per the own-relation rule** — over unquoted on both sides, which would leave the window
   layer the only own relation with its own convention. (default)
2. **The definition derives from the field**: `window_field` returns an exactly spelled field, and
   `_population_window_layers` aliases each window column with `base_identifier(field, name=c)` of the field its plan
   reads, instead of a hard-coded `quoted=True`. Only marking the field exact would leave two decisions that happen
   to agree; deriving one from the other makes them unable to diverge. (default)
3. **Minted names from the naming authority** (python.sql P3): `slayer/sql/naming.py` mints the window-layer column
   (`__slayer_w_{i}`, `stages._route_anchor_windows`), the nested window column (`__slayer_wn_{i}`, generator) and the
   window producer's declared names (`__slayer_id_{i}` / `__slayer_w_{i}`, `stages._window_producer`). Spellings
   unchanged. (default)
4. **Validator backstop** in `scope_check.py` C2 (user):
   - a reference matches a projected name as the database resolves column names: exactly after sqlglot's per-dialect
     `normalize_identifiers`, except where that normalisation disagrees with the database's own column rule (e.g.
     MySQL column names are case-insensitive), where the checker follows the database — it never flags what the
     database accepts; `casefold` goes from `_projects`, `_udtf_alias_names` and `_selects_project`;
   - a star exports a reserved `__slayer_`-prefixed name only through a source that projects it; a non-reserved name
     through any star stays unverifiable, as today.
5. **Star source resolution** (codex): `q.*` resolves `q` among the scope's sources; an unqualified `*` covers every
   source of the scope; a `Scope` source (derived table, CTE, set operation — left leg's names, as today) is followed
   recursively through `_projects`; a UDTF source answers by its alias column list, and without one stays
   unverifiable (exports); a physical `exp.Table` never exports a reserved name (the prefix is refused at save time).
6. **Dialect matrix for the validator** (codex): tests over the Tier-1 dialects cover quoted / unquoted mixed-case
   aliases read through an explicit projection, an `n(k)` column list, `EXCEPT`, a set operation and a UDTF column
   list; each expectation is the database's actual resolution, probed live (testcontainers) where possible, never
   guessed.
7. **Exact spelling pinned at the field** (codex): a unit test proves a `window_field(...)` field keeps
   `physical_quoted` / a quoted `base_identifier` through `model_copy`, `PopulationWindows.extended` and `rerooted`.
8. **Every reader of the window column covered** (codex): Snowflake SQL-shape cases assert one spelling for a grouped
   query ordering by a window (the `_wrapped_window_orders` MIN/MAX wrap), a window layer under a semi-join filter,
   and a multi-stage query whose stage population carries a window layer — besides the offset, orderless,
   value-function (`ties`) and nested shapes.
9. **Validator fallout is raised, never routed around**: any other emitted SQL the stricter check flags is presented to
   the user as an in-scope fix or a separate gap; never xfailed or narrowed unasked. (default)
10. **Other minted columns keep their spelling** — consistent today (Non-Goals). (default)
11. **`skip_specs: true`** — a bug fix restoring behaviour `queries/window-functions` already requires. (default)
12. **The time spine's column follows Decisions 1–2** (user, validator fallout per Decision 9): `time_spine.spine_field()`
    is exactly spelled and builds the spine dataset's field; `generator._spine_relation` aliases the series column with
    `base_identifier(spine_field(), name=TIME_SPINE_FIELD)` instead of a hard-coded `quoted=True`.

## Risks / Trade-offs

- [The stricter validator flags existing emitted SQL across the suite] → each hit is a real mismatch on that dialect
  (or a checker bug against the database's rule); raised per Decision 9.
- [sqlglot's normalisation diverges from a database's column rule] → Decision 4's database-rule override, pinned by the
  Decision 6 matrix with live-probed expectations.
- [A later reconstruction of the window field drops `_exact`] → Decision 2 makes the definition follow whatever the
  field says, so a lost flag yields an unquoted pair, not a mismatch; Decision 7 pins the flag directly.
