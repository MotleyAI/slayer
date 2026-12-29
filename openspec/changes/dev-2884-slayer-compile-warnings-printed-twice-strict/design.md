## Context

See proposal.md › Why. Current state the approach builds on:

- The engine emits each response warning twice by design (`architecture/python.core.arc42.md` principle 6): a Python
  `UserWarning` carrier (`_emit_python_warnings`, `slayer/engine/query_engine.py`) and an entry of
  `SlayerResponse.warnings`. Most carriers hold their payload (`.payload`) and print its `human_message()`;
  `BroadcastGrainWarning` and `AssociatedGrainWarning` (`slayer/core/errors.py`) hold no payload and word it
  differently.
- Every CLI command runs inside `deprecations_on_one_line` (`slayer/core/deprecation.py`, entered in `slayer/cli.py`
  `main`). It renders `FutureWarning`s as `Deprecated: …` and records their texts; `unshown` lets
  `_print_query_warnings` skip what was already shown. Every other warning reaches Python's default `showwarning`.
- `slayer compile` builds a scratch YAML store with one datasource named `_COMPILE_DATASOURCE = "compile"`, copies
  each `--model` into `<scratch>/models/model_<n>.ossie.yaml`, and imports the copies (`_compile_store`).
- The strict path (`slayer/engine/ossie_l3.py`) identifies a datasource (`_identify` → `query_datasource`) and loads
  all its datasets and model-scoped metrics as "the model" (`_model`); `E_NAME_NOT_FOUND` names `data_source`.
- Every stored dataset belongs to exactly one model document; datasets saved on their own belong to the datasource
  model, named after the datasource (`models/stored-format`). Storage exposes `semantic_model_owner`,
  `semantic_model_members` and `semantic_model_document`.
- `require_driver` (`slayer/database/offline.py`) builds the URL through `get_connection_string`, and compile calls it
  only after `_stored_datasource` has read the document back through the store, which resolves `${…}`.
- `MissingDriverError` carries a rendered `hint`; `slayer/sql/dialects/drivers.py` renders
  `pip install 'motley-slayer[<extra>]'` from `DriverFacts.install_extra`.

Principles that apply: system 2 (model truth: the import law; `slayer.core` never imports `slayer.engine`), system 16
(internal names are minted through `slayer/core/minting.py`), system 17 (errors speak the query's language, never a
name SLayer generated), `python.core` 6 (warnings are structured payloads, surfaced twice — unchanged: the engine keeps
both channels, the CLI renders them once).

## Goals / Non-Goals

**Goals:**
- One rule for how any `slayer` command shows a warning SLayer emits as a Python warning, so no command can double
  one against its response lines.
- No user-facing output of `slayer compile` names its scratch datasource or a scratch file.
- Strict mode's "model" is one model document, the same on every surface, so compile and `slayer query --dry-run
  --conformance ossie` agree.

**Non-Goals:**
- The engine's two warning channels, and how the MCP / REST / Python surfaces show warnings.
- The default `slayer` conformance's datasource and model semantics.
- `MissingDriverError`'s hint on any surface but `slayer compile` (the general hint is a separate concern).
- `${…}` in SQL settings such as `time_zone`: refused before resolution, in compile as in a store.
- The datasource model's lifecycle (covered by `models/stored-format`).

## Decisions

### 1. The CLI shows each SLayer warning at the first channel it reaches, once
The one-line block becomes `warnings_on_one_line` (renamed from `deprecations_on_one_line`, staying beside `unshown`
in `slayer/core/deprecation.py`, whose state it shares). Inside it, a warning whose category is defined in SLayer:
- a deprecation (`FutureWarning`) prints `Deprecated: <text>`, as today;
- any other prints `warning: <text>`, where `<text>` is its payload's `human_message()` when it carries one, else
  `str(warning)`;
- each text prints once per block and is recorded, so `unshown` skips it when the response lines print.

`BroadcastGrainWarning` and `AssociatedGrainWarning` gain the payload they carry (set where the engine builds them),
so their line is the response warning's text and `unshown` dedupes them. `unshown` records every text it returns, not
only deprecations', so identical response warnings print once. Both renderings apply only to warning classes SLayer
defines: any other library's warning, a `FutureWarning` included, falls through to Python's `showwarning`.

The CLI printers that print a command's own result warnings in their own forms — `slayer search`'s `[warning] …`,
the mapping-save and concept-refresh `Warning: …` lines — are left as they are (user).

Alternative: drop a response warning's Python copy and print only the response line. Rejected: a command that runs a
query without printing its response warnings would lose the warning entirely (the "no regressions" rule). Showing it
at the first channel and deduping the second is lossless on every command.

### 2. Strict mode identifies one model document
After rows 1–3, the datasource is identified as today. Then, over the references that exist, each named dataset is
mapped to its owning model document (`semantic_model_owner`; a dataset of no named document maps to the datasource
model), and each bare model-scoped metric to the model declaring it. One owner → that model. Several owners →
`E_NAME_NOT_FOUND` naming them in sorted order, before rows 4–18. A reference naming a dataset or metric no model
holds is left for row 4 against the identified model. A datasource-level `NO_DATASOURCE` refusal whose datasets lie
in several datasources becomes, under `ossie`, the same `E_NAME_NOT_FOUND` naming the models involved; an ambiguous
pick (the same names held together in several datasources) keeps the native error.

`_model` then loads only that document's datasets, the relationships between them, and its model-scoped metrics; the
`_Model` carries the model's name, which `E_NAME_NOT_FOUND` prints. A relationship leaving the model gives no step.
The admitted query then runs natively over the same model: the native run reads storage through a read-only view
holding only the model's datasets and model-scoped metrics, passed to it explicitly, never through a context variable.
Another model's relationships therefore give the run no route, as they give the judge no step. The run shares the
engine's connections and result cache, whose key is the rendered SQL.

Alternatives: one datasource per `--model` in compile (rejected: it would change the default conformance, which
compiles across documents, and would need a datasource name from each model name, which Ossie does not constrain);
naming the datasource's semantic models without restricting the query (rejected by the user in favour of Ossie's
one-model rule).

### 3. Compile's scratch datasource is minted and never printed
Its name is `mint("compile", taken=…)` over every model and dataset name the `--model` documents declare. Nothing
compile prints names it: model-level messages come from decision 2; datasource-level ones from decision 5.

### 4. Each `--model` file is imported from its own path
`import_osi` receives the user's path, so a split model resolves its `iri` references in the model file's folder
(the same-folder rule) wherever the command runs, and a refusal names the user's file. The import only reads the
source files. `--model -` documents are still written to scratch files; a refusal of one is reported naming standard
input and its position when the stream holds several. Duplicate document names are still refused before any import,
from the names the documents declare.

### 5. `--connect`: the driver first, then the credentials, and messages name the file
The driver probe builds the connection URL from the document as written — `connection_string` as given, else the
dialect's URL from the field values with `${…}` left literal — and loads the driver from it before the document is
read back through the store. When no URL can be built that way (a `${…}` in the scheme), the probe runs after
resolution, as today. A missing driver is re-raised by compile as a `MissingDriverError` naming the `--datasource`
file, with the hint `uvx --from 'motley-slayer[<extra>]' slayer compile …` when `install_extra` (a new attribute,
set from `DriverFacts`) names a bundling extra; other hints are kept. An unresolved variable is reported as
`--datasource <file>: unresolved environment variable(s): …`, as compile's other `--datasource` errors read.

### 6. Docs: the reviewed page plus an executed notebook beside it
`docs/interfaces/compile.md` stays the page in the nav: the reviewed draft, the approved wordings, and its BigQuery
section replaced by "One query, every database" (the month query's full PostgreSQL SQL, then a Database / Month /
Column name table, as the DEV-2885 blog post shows it). `docs/interfaces/compile_nb.ipynb` beside it runs the page's
examples with real outputs and is linked from the page by its GitHub URL. The notebook opens no network connection: it
calls `slayer compile` directly, not through `uvx`, and its `--connect` example uses a local DuckDB file. Compile's
offline run is pinned by the release gate's no-network compile. `tests/integration/test_notebooks.py` discovers notebooks under `docs/interfaces/` as well as `docs/examples/`:
its ids, special-case paths and failure reports are taken relative to one repo-level notebook root rather than
`docs/examples/`.

### Decisions log
1. Fix 1 is solved once in the CLI's one-line block, for every command; the engine keeps both channels. (default —
   structural; `slayer query --dry-run` doubles too)
2. Fix 1's scope: every SLayer `UserWarning` emitted as a Python warning gets the one-line form, not only response
   warnings (narrowed by entry 28). (user)
3. The block shows a warning at the first channel it reaches and dedupes the other, rather than dropping the Python
   copy. (default — dropping it would lose warnings on commands that print no response; the only option without a
   regression)
4. Strict mode follows Ossie: a query reads one model; a query spanning two models is refused. (user)
5. A model split across files compiles from its main file alone. (user)
6. The strict rule lives in the engine's strict path and applies to store queries too. (user)
7. The default conformance is unchanged: `--model` documents share one datasource and a query may span them. (user)
8. Compile's scratch datasource is minted through `mint` and never printed; messages name what the user passed.
   (user; minting through `mint` is the default under system principle 16)
9. `--connect` messages name the `--datasource` file as given (option A). (user)
10. References held by several models raise `E_NAME_NOT_FOUND` naming them, also across datasources under `ossie`;
    an ambiguous datasource pick keeps the native error. (default — Ossie wide_table_semantics §3.2, §8)
11. Datasets in no named document belong to the datasource model, named after the datasource. (default —
    `models/stored-format`)
12. The driver is probed from the unresolved document; when no URL can be built so, after resolution. (default)
13. `MissingDriverError` carries `install_extra`; compile re-raises with its own `uvx` hint; other surfaces keep
    theirs. (default — the issue's "change only what `slayer compile` prints"; codex)
14. Docs option A, with the approved wordings: (user, approved wording)
    - `--model FILE` row: "An Ossie model. For a model split across files, give its main file. Repeat it for
      several. `-` reads standard input, which may hold several documents split by `---`."
    - "The parts", strict-mode line: "**Strict mode**: `--conformance ossie` accepts only a valid Ossie query, with
      Ossie's error codes. The query reads one model."
    - `docs/interfaces/ossie-layer-3.md`, as its own paragraph after the one starting "Every part is optional": "Every name
      must be in the same [semantic model](../concepts/semantic-models.md)."
15. A `${…}` in a SQL setting such as `time_zone` stays refused, as a store refuses it. (default — not
    compile-specific)
16. Model selection is an explicit algorithm (decision 2) and `_model` loads one document through the per-model
    storage APIs. (codex)
17. The driver probe never calls `get_connection_string` on the resolved document first; tests cover `${…}` in
    `connection_string` and in credential fields. (codex)
18. Tests check that `slayer query` and `datasources test` keep the `pip install` hint. (codex)
19. Narrowing the warning change to compile and `slayer query` only: rejected (codex) — the user chose every
    command, and principle 6 is untouched (the engine still emits both channels). Its coverage point is kept: a
    non-query command shows its SLayer warning as one `warning:` line.
20. Compile reads the user's model files only and writes nothing beside them; `iri` references resolve against the
    model file's folder, never the working directory; two models referencing one dataset document load as
    `slayer import-osi` loads them. (codex)
21. A strict test where a dataset moved from the datasource model into a named model is named under the named
    model; the datasource model's full lifecycle is not re-tested here. (codex, partly)
22. `compile.md` stays the page; an executed notebook `docs/interfaces/compile_nb.ipynb` sits beside it, linked by
    GitHub URL, and the notebook test also discovers `docs/interfaces/`. (user)
23. The page shows dialects as the blog post does: the month query's full PostgreSQL SQL, then one row per database
    with the month truncation and the column name, replacing the draft's BigQuery section. (user, suggested by the
    DEV-2885 session)
24. `unshown` records every text it returns, so identical non-deprecation response warnings print once. (codex)
25. The `Deprecated: …` and `warning: …` renderings apply only to SLayer-defined warning classes; a library's
    `FutureWarning` keeps Python's form. (codex)
26. The notebook test's ids and paths are taken relative to one repo-level notebook root covering `docs/examples/`
    and `docs/interfaces/`. (codex)
27. The two-datasource scenario passes no `data_source`; the native no-single-datasource refusal becomes
    `E_NAME_NOT_FOUND` naming both models under `ossie`. (codex)
28. The `search` (`[warning] …`), mapping-save and concept-refresh (`Warning: …`) printers stay as they are; the
    requirement covers Python warnings and the response lines `query`, `compile`, `memory save` and `search` print.
    (user, option B over routing every printer through one `warning:` printer)
29. No page links a `compile.md#…` anchor, so replacing the BigQuery section breaks no link. (codex — checked, no
    change needed)
30. An admitted strict query runs natively over the model alone, through a model-scoped read-only storage view. (user —
    another model's route made a strict query fail as ambiguous)

## Risks / Trade-offs

- [Strict queries in a store that span two models of one datasource are now refused] → intended (Ossie); the
  proposal marks it **BREAKING** for strict mode, and the docs say a strict query's names are in one model.
- [Existing strict-mode fixtures may mix a named document with datasets stored on their own] → the tests stage runs
  every strict-mode test file against the new rule and asks for approval to align each one that spans models.
- [A native plan under `ossie` could route through another model's datasets after the strict judge passed] → the
  native run reads only the model (decision 2); tests pin a query whose only route leaves the model (`E_NO_PATH`) and
  one where another model adds a second route (it answers through the model's route).
- [Rendering every SLayer `UserWarning` as a line changes stderr for commands beyond `query`] → tests pinning
  Python's form surface at the tests stage and are aligned with approval.
- [The notebook cannot show the `uvx` and Snowflake commands it documents] → the page keeps them as written; the
  notebook runs the same compile with `slayer compile` and a DuckDB `--connect`.
