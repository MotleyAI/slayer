## Why

`slayer compile` prints a warning twice, names its own stand-in datasource `compile` in errors where the user's
model or datasource file belongs, checks credentials before the driver under `--connect`, and hints `pip install`
where it is run with `uvx`. Behind them: the CLI shows a response warning on both of the engine's channels, compile's
stand-in name is hand-picked rather than minted and leaks into messages, and strict mode reads a whole datasource as
"the model" where Ossie gives a query exactly one model.

## What Changes

- Every `slayer` command shows each warning SLayer emits as a Python warning once, as one `warning: <text>` line
  (deprecations keep `Deprecated: …`), and never prints it again beside its response line. Third-party warnings keep
  Python's form; the printers of `search`, mapping saves and concept refresh are unchanged.
- **BREAKING** (strict mode only): under `--conformance ossie`, on every surface, a query reads one model document
  of its datasource — a semantic model, or the datasource model. A query whose references are held by several models
  is refused with `E_NAME_NOT_FOUND` naming them, where today it is answered (one datasource) or refused with a
  population-inference error (several datasources). `E_NAME_NOT_FOUND` names the query's model, not its datasource.
  The default `slayer` conformance is unchanged.
- `slayer compile` mints its stand-in datasource's name and never prints it: model-level messages name the
  `--model` document's model, datasource-level ones the `--datasource` file.
- `slayer compile` imports each `--model` file from its own path, so a model split across files compiles from its
  main file, and a refusal names the user's file (or standard input), never a scratch copy.
- `slayer compile --connect` checks the driver before resolving any `${…}`, and its missing-driver hint is
  `uvx --from 'motley-slayer[<extra>]' slayer compile …`. Other surfaces keep their hints.
- `docs/interfaces/compile.md` is rewritten to the reviewed draft; `docs/interfaces/ossie-layer-3.md` says a strict
  query's names must all be in one semantic model.

## Capabilities

### New Capabilities

(none)

### Modified Capabilities

- `cli/commands`: the CLI prints each warning SLayer emits once, in one line (was: each deprecation once).
- `cli/compile`: models imported from their own path (split models), refusals naming the user's input, the minted
  stand-in datasource, `--connect`'s driver-first check, file-naming messages and `uvx` hint, strict mode reading one
  model.
- `queries/ossie-l3-binding`: the model is one model document of the identified datasource; references spanning
  models raise `E_NAME_NOT_FOUND` naming them.

## Impact

- `slayer/cli.py` (`_compile_store`, `_stored_datasource`, `_print_query_warnings`, `main`),
  `slayer/core/deprecation.py` (the one-line warnings block), `slayer/core/warnings.py` and `slayer/core/errors.py`
  (the response-carrier set, `MissingDriverError.install_extra`), `slayer/engine/query_engine.py`
  (`_emit_python_warnings` reads the shared carrier set), `slayer/engine/ossie_l3.py` (model identification and
  loading), `slayer/database/offline.py` and `slayer/sql/dialects/drivers.py` (the driver probe).
- Stderr of every CLI command that emits a SLayer warning; strict-mode error text and the cross-model refusal on
  every surface.
- Docs: `docs/interfaces/compile.md`, `docs/interfaces/ossie-layer-3.md`, the generated CLI reference if `--model`'s
  help changes.
