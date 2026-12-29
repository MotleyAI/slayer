## Why

A newcomer run (PR #849) hit three avoidable stops: `slayer inspect visits` exits 2 because `--type` is required
although the reference names its kind; `slayer serve` listens on `0.0.0.0` by default with no sign-in, so anyone who
can reach the machine can query the data; and the team tutorial leaves the read-only role, the repo, the skill
install and the server check to guesswork.

## What Changes

- `slayer inspect` takes `--type` as optional. Without it the kind comes from the reference: a help or `memory:`
  prefix, the entity resolver's reading of the name (its precedence and warnings kept), or a semantic model,
  ontology or ontology mapping it names. A reference whose kind cannot be told, a clash the resolver does not break,
  or a batch of different kinds fails with an error that names `--type`. No reference lists the datasets.
- **BREAKING** `slayer serve` binds `127.0.0.1` by default; a non-loopback `--host` prints one warning line on stderr.
  The Docker image and the example scripts keep `--host 0.0.0.0`.
- One loopback test for every SLayer server's bind check, shared by `slayer serve`, Flight SQL and the Postgres facade.
- Docs: `docs/reference/mcp.md` (opening the server, `GET /health`), `docs/upgrading/2.0.md`, `docs/reference/rest-api.md`,
  the generated `docs/reference/cli.md`, and `docs/examples/connect-team-agents.md` (read-only role SQL, the repo,
  the skill install, `--host`, `GET /health`).

## Capabilities

### New Capabilities

### Modified Capabilities
- `cli/commands`: adds "slayer inspect infers the kind its reference names" and "slayer serve binds loopback by
  default".

## Impact

- `slayer/cli.py`, `slayer/inspect/service.py`, new `slayer/facade/bind.py`, `slayer/flight/auth.py`,
  `slayer/pg_facade/auth.py`.
- MCP and REST `inspect` keep `entity_type` required.
- Operators who reach `slayer serve` from another machine without `--host` must now pass `--host`; the release note
  says so.
