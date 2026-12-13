## Context

A stage's column names are produced by several readers that must agree (see proposal.md - Why):

- **The compiler**: `_emit_stage_schema` (`slayer/engine/compile/stages.py`) names each column with
  `naming.flat_name(rk, strip_relation=field_relation, aliases=root.joined_aliases)`. A result key `rk` carries the
  declared alias spelling, so a joined population's leading alias is dropped by exact match: `d.dname` → `dname`.
- **The static namer**: `stage_output_names` / `stage_entry_names` (`slayer/engine/extensions.py`) read a stage's names
  without compiling it, through `_flat_name` → `core.syntax.drop_root_hop(key, root)`. `root` is
  `query.population_name`, which is `None` for a joined population, so nothing is dropped: `d__dname`. Its readers are
  the SLayer SQL lowering (`slayer/lang/lower.py` `staged` / `stage_names` via `resolver.stage_columns` in
  `slayer/engine/slayer_sql.py`), the SQL catalog (`slayer_sql._fields`), storage's qualified references
  (`slayer/storage/qualified_references.py::_population_names`) and legacy reference conversion.
- **The flat-rename wrapper**: `build_flat_rename_wrapper` (`slayer/sql/stage_wrapper.py`) takes the joined aliases as
  an optional `aliases=()`. The stage CTE call site (`slayer/sql/generator.py::_renamed_stage_entry`) passes them. The
  save-time expansion (`slayer/engine/query_engine.py::_expand_query_backed_dataset`) omits them. A third call site,
  the window-aware split producer in `generator.py` (~line 5274), omits them too, but there both its expected names and
  its produced names use `flat_name` without aliases, so they agree.

The parity law `tests/test_law_stage_output_names.py` (static names equal the compiled schema) has no joined-population
case, so the drift went unnoticed.

Principles that apply: system §3.13 (one SQL front end: a CTE lowers to a stage like any other); engine §3.5 (stages
compose only through schemas: static names must equal the schema's); sql §3.3 (one naming authority: the wrapper's
alias rule stays in `naming.flat_name`, now always given the aliases); semantics Axiom 16 (joined relations: an alias is
a hop, which a stage's column name drops). No arc42 or `.c4` edit; no new import edge (engine → sql exists).

## Goals / Non-Goals

**Goals:**
- One naming rule for a stage over a joined population, read the same by every reader.
- The omission that broke the save-time path cannot recur: no wrapper call site can leave out the population.
- The parity law covers joined populations.

**Non-Goals:**
- The derived-table form `(SELECT … JOIN …) cq`: DEV-2504 (open PR #753) reads a join under an alias in place.
- Written vs declared spelling of a stage's output names (`orders.CUSTOMER_ID` → `CUSTOMER_ID` statically,
  `customer_id` compiled): DEV-2635, which builds on DEV-2623's `respell` hook (on the DEV-2463 branch, not on main).
- Pre-2.0 legacy names (`legacy_references._old_flat`): joined populations did not exist before 2.0.

## Decisions

1. **The scope includes the save-time wrapper fix.** Options: fix it here, or file a separate issue. Taken: here. It is
   the same cause: a reader of a joined stage's column names that ignores the aliases. (user)
2. **Fix the static namer, not the SQL lowering.** Option weighed: have the lowering give every stage entry an explicit
   alias, which avoids the namer. That leaves the namer wrong for the catalog, qualified references and saved datasets.
   Taken: the static namer drops a key's first hop when it names one of the population's relation names: the
   population's name for a stored or stage population, every alias of a joined relation (`JoinedRelation.aliases()`,
   nested joins included), none without a population. The match is the existing quote-aware `match_name` rule, so an
   unquoted `e` matches a declared `E`, as the reference itself binds. This covers references, computed dimensions,
   unnamed metrics and time dimensions, which all go through `_flat_name`. (default)
3. **The wrapper's population is required.** `build_flat_rename_wrapper` takes the stage's population (a
   `SlayerDataset` or `None`) as a required keyword with no default, and reads `joined_aliases` from it itself; the
   optional `aliases=` is removed. Every call site states what it names:
   - the stage CTE (`_renamed_stage_entry`) passes `bundle.population`;
   - the save-time expansion passes the root stage's own population (`root_planned.stage_bundle.population`, or the
     equivalent authoritative field the implementation confirms), not a bundle of another stage;
   - the window-aware split producer passes `population=None` explicitly: an internal producer CTE names its columns
     without join aliases on both sides. (default, codex)
4. **`flat_name` keeps its exact alias match.** Codex raised a case-variant alias (`e.dname` under declared `E`). A probe
   on main shows the compiler names it `ename`: its result keys carry the declared spelling. With Decision 2 the
   static namer matches it too, so no change to `flat_name`. Parity cases for a case-variant alias and a quoted alias
   pin it. (codex)
5. **Same-named columns from two aliases.** In a SLayer SQL CTE they are named as a field selected twice over one
   relation (`deptno`, `deptno_1`): once the static names agree, the lowering's existing collision check aliases the
   second entry. In a native stage read by name they stay refused with `NameCollisionError`, as the compiler already
   does. (default)
6. **The derived-table form is left to DEV-2504.** (default)
7. **Spelling variants are left to DEV-2635.** (default)
8. Codex's finding on test coverage for case-variant and quoted aliases is merged into Decision 4. (codex)

## Risks / Trade-offs

- [DEV-2463 later merges DEV-2623's `respell=` parameter into the same static-namer functions] → expect a small
  textual merge conflict; both changes compose (respell the hop, then drop it).
- [A reader computes names from the static namer but compiles through a path that still omits the population] → the
  required wrapper argument makes such a call site fail to type-check; the parity law runs the save-time path.
- [Stored definitions keyed by the old `e__…` / `d__…` names] → none can exist: every stage over a joined population
  failed to read or save before this change.
