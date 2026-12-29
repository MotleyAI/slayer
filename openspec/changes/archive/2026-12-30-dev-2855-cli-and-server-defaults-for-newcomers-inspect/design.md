## Context

- `slayer inspect` (`slayer/cli.py`, inspect parser and `_run_inspect`) declares `--type` with `required=True`;
  `InspectService.inspect` (`slayer/inspect/service.py`) takes `entity_type: str` and dispatches to a per-kind
  helper, each doing its own lookup. The entity resolver (`slayer/memories/resolver.py:resolve_entity`) is the one
  reader of entity references; it breaks the datasource/dataset and dataset/field clashes with a warning and raises
  on an ambiguous bare leaf. It knows nothing of semantic models, ontologies or ontology mappings.
- `slayer serve --host` defaults to `0.0.0.0`. "Is this bind loopback" is written twice by hand:
  `slayer/flight/auth.py:_is_loopback` and `slayer/pg_facade/auth.py:_is_loopback` (127.0.0.0/8, `::1`,
  exact `localhost`). `slayer/api/server.py:_transport_security` keeps a separate literal Host-header allowlist.
- Principles: `system.arc42.md` §3 #1/#2 (no new top-level package; `slayer.cli` → `slayer.facade` is licensed by
  the existing `surfaces -> protocols` arrow, `flight`/`pg_facade` → `facade` stays inside the `protocols` bucket,
  so no model or arc42 edit), #6 (Pydantic, never dataclasses), #17 in spirit (a refusal names its fix, `--type`).
  The spec attaches to `cli/commands`, already under the cross-cutting `cli` entry of `architecture/index.yaml`.

## Goals / Non-Goals

**Goals:**
- `slayer inspect` without `--type` for every reference form; fail naming `--type` when unclear or mixed.
- `slayer serve` binds loopback by default and warns on a wider bind; one loopback rule for every SLayer server.
- The team tutorial covers the read-only role SQL, where the repo starts, the skill install, `--host` and `GET /health`.

**Non-Goals:**
- MCP and REST `inspect` keep `entity_type` required.
- `_transport_security`'s Host-header allowlist is unchanged.
- PR #849's README `--schema` lines and its "keep the single quotes" tutorial note (outside this issue).
- No way to silence the bind warning.

## Decisions

1. **Infer every kind**, semantic models, ontologies and ontology mappings included; a reference two kinds find fails.
   Alternative: only the issue's kinds, refusing clashes — same lookups, less coverage. (user)
2. **Inference lives in `InspectService.inspect(entity_type=None)`**, not in a CLI-side guesser. Structural cause: no
   one place maps a reference to its kind. Each kind's lookup is pulled out of its inspect helper into one finder per
   kind, called by both inference and the explicit `--type` path, so case and bare/qualified rules cannot drift.
   (default; finder extraction (codex))
3. **The resolver's reading is one kind, with its precedence and warning** (datasource over a same-named dataset,
   dataset over a same-named field). Alternative: independent lookups refusing every clash — a second way to read a
   reference that disagrees with the resolver. (user) A datasource also reads before its own datasource model (the
   semantic model named after it, listed for standalone datasets); `<ds>.<ds>` names that model. (default)
4. **An ambiguous bare leaf** (two `amount` fields): the resolver raises; the CLI shows its message (qualify the name)
   plus the `--type` hint. (codex)
5. **`memory:` is inferred as `memory` without an existence check**, so a missing memory gets the normal not-found
   error. The deprecated `memory:help.<topic>` of a known topic is `help` (read by `named_help_topic`); of an unknown
   topic it falls through to `memory`, as with `--type memory`. (default)
6. **Batch:** every reference is inferred before anything renders. Told kinds must agree; untold references then fail
   alone within that kind (the existing per-member isolation). No told kind, or several, fails the whole command.
   (codex)
7. **Inference warnings appear once** in the output, merged with the inspect pass's own warnings, not duplicated.
   (codex)
8. **No reference and no type → `dataset`**, set before entity-type validation and collection dispatch. (codex)
9. **Errors:** the service raises a typed `ValueError` subclass carrying the reason; the CLI prints it as one stderr
   line with "pass --type (<kinds>)" and exits 1. (default)
10. **MCP and REST keep `entity_type` required**: the issue targets the CLI, and MCP's description makes the kind an
    assertion. (default)
11. **One `is_loopback(host)` in `slayer/facade/bind.py`**, replacing the flight and pg_facade copies, used by
    `slayer serve`. It accepts `localhost` in any case and an unbracketed or bracketed IPv6 literal; host names are
    never resolved, so they warn. (default; case and brackets (codex))
12. **`_transport_security` keeps its literal allowlist**: it answers which `Host` headers to accept, and moving it to
    127.0.0.0/8 would 421 a `127.0.0.2` bind. rejected (codex): "align the allowlist with the loopback rule".
13. **The warning lives in `slayer serve`'s CLI path**, not in `create_app`: the issue targets `slayer serve`. (default)
14. **Release note via the serve commit message and the PR body**: release notes are drafted from git log and PR
    bodies, and the notes file is never committed. rejected (codex): "add a release-note file". (default)
15. **Serve help gains a `--host 0.0.0.0` example**; the tutorial's server command takes `--host <private-address>`
    and checks `curl http://<private-address>:5143/health`. (codex)
16. **Tutorial SQL grants approved tables by name**; `ALTER DEFAULT PRIVILEGES FOR ROLE <owner> IN SCHEMA …` is an
    opt-in for tables added later, noting `FOR ROLE` names the role that creates them. (default)
17. **Tutorial SQL is tested by running it on pytest-postgresql** (granted table readable, ungranted one not, writes
    refused); no tests pin tutorial wording. (default)
18. **`la-arch-check` confirms the new imports** are licensed by existing arrows, in the enforcement bundle. (codex)

## Risks / Trade-offs

- Operators reaching `slayer serve` from another machine without `--host` lose access on upgrade → release note,
  `--help` text, mcp.md and the tutorial all say to pass `--host`.
- The Docker image prints the bind warning on every start; intended, since it binds every interface.
- Inference costs a few extra storage reads per reference; all local metadata reads.
- Widening the shared rule to `LOCALHOST` / `[::1]` lets Flight SQL and the Postgres facade bind those without a
  token; both are loopback.
