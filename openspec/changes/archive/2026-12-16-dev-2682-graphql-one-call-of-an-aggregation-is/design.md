## Context

See proposal.md — Why. Today the text key is written in three places (`translate._segment` for the selection walk,
`translate._aggregate_leaves` for `orderBy`, `_Builder._aggregate` for `where`) and read in three
(`types._function_field`'s output resolver, `_Builder.resolve`, `translate.wording`); `_Builder._calls` rebuilds a
call's identity from parameter-ordered values. A function with no parameters, or one selected without arguments,
has a plain-name segment, and its output field uses graphql-core's default resolver.

The rule "a function with a required field parameter and no field to take is not offered" is decided once, in
`names._caller_parameters`. Its input, a field parameter's choices (`parameter_choices`), is derived three times —
there, in `members._stand_ins` (whose `[0]` relies on it being non-empty) and in `catalog._parameters` (the field
enum's values) — each with its own left-out set; they agree only because those sets coincide in their field entries.

`slayer.graphql` sits in the `surfaces` bucket, which has no arc42 file. The principles that apply are
`architecture/system.arc42.md` §3.2 (model truth — no new cross-node import), §3.6 (Pydantic v2, never dataclasses)
and §3.14 (carriers hold already-valid objects, never re-check). No arc42 or `.c4` edit is needed.

## Goals / Non-Goals

**Goals:**

- One typed representation of a call from the selection walk to the output resolver; no code parses or writes a
  path segment.
- A field parameter's choices derived once and carried, so the offering rule and its consumers cannot disagree.

**Non-Goals:**

- Any behaviour change: `tests/gql/golden/shop_schema.graphql`, every response, every error and warning wording, and
  every existing test stay as they are.
- Response paths (`selection.Path`, `FieldPlan.path`, the outcome lookup) — they stay text.

## Decisions

1. **`Call`** — a frozen Pydantic model in `slayer/graphql/catalog.py`: `function: str`,
   `arguments: tuple[tuple[str, float | str], ...]` in name order. `Call.of(function, arguments=...)` drops a null
   argument and reads a number as a float, as `call_segment` does. Argument values are typed `float | str`:
   GraphQL validation admits only a number or a field-enum name for a parameter, so the key is always hashable.
   `(default)`, value typing `(codex)`
2. **Mixed segments, `SchemaPath = tuple[str | Call, ...]`**, defined in `catalog.py` and used by `Selected`,
   `Translated.columns`, the `orderBy` leaves and resolution; `selection.Path` stays `tuple[str, ...]` for response
   paths. Rejected: a typed object for every segment — existing tests build `Selected(leaves=[("id",)])`, and the
   issue requires the suites to pass unchanged. `(default)`, distinct alias named `(codex)`
3. **Every segment directly below an `aggregate` segment, other than `count`, is a `Call`** — parameterless functions
   and calls without arguments included (empty `arguments`); the segment's type follows its schema position, never
   whether arguments were given. `aggregate` is a reserved member name, so the position is unambiguous. Rejected: a
   `Call` only when arguments are given — it keeps two representations of a call. `(default)`
4. **Resolution reads the `Call`.** `DatasetSpec.aggregation` takes `(count,)` or `(Call, field)` and finds the
   function by `call.function`; `DatasetEntry.resolve` returns it on `Resolved`, which holds `call: Call | None`
   in place of `function` and `arguments`. `_Builder.resolve` only adds the `site`; `wording` names a call by
   `call.function`; `_Builder._calls` is keyed by `(tokens, call)`. `(default)`, `aggregation` lookup `(codex)`
5. **Every output function field resolves by its `Call`.** `_function_field` gives each function field of the
   output type a resolver reading `source.get(Call.of(fn, arguments=...))`, parameters or not; the shaped rows key
   each function object by its `Call`. The response is unchanged: graphql-core names response keys from the
   document, and the shaped rows are only resolver sources. `(default)`, parameterless resolver `(codex)`
6. **Field choices derived once.** `_caller_parameters` computes each field parameter's choices and returns them
   with the parameters; `OfferedFunction` carries them; `members._stand_ins` and `catalog._parameters` read only the
   carried choices. `parameter_choices` then has the one caller. `(default)`, single-caller wording `(codex)`
7. **`skip_specs: true`** — no specified behaviour changes. `(default)`
8. **Rejected (codex): `shape()` must map `Call` back to text keys.** The shaped rows are resolver sources, not the
   response; the function field's resolver reads the `Call` key, and the issue asks the shaped rows to carry it.

## Risks / Trade-offs

- [A plain-name function segment left somewhere] → the translation test across selection, `where` and `orderBy`
  with one function under distinct arguments, plus a parameterless function, fails on any lookup mismatch.
- [Custom resolver on parameterless function fields costs a call per row] → negligible against the query; the
  default resolver also calls per row.
