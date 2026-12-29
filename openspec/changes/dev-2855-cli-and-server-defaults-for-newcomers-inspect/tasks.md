## 1. Tests (pr-tests)

- [x] 1.1 `slayer inspect` inference tests (in-process CLI, `tests/_cli_inprocess.py`), one per "slayer inspect
  infers the kind its reference names" scenario; each fails before implementation (exit 2 on missing `--type`)
- [x] 1.2 `slayer serve` bind tests, one per "slayer serve binds loopback by default" scenario: parser default,
  no warning for loopback forms, exactly one stderr line for wider forms, Dockerfile `CMD` keeps `--host 0.0.0.0`
- [x] 1.3 Shared `is_loopback` table test, plus the facade scenario (`LOCALHOST`, `[::1]` without a token) for
  Flight SQL and the Postgres facade; existing `tests/flight/test_auth.py` and `tests/pg_facade/test_auth.py` still pass
- [x] 1.4 Tutorial read-only role SQL test on pytest-postgresql (a unit test, not `integration`): extract the SQL
  block from `docs/examples/connect-team-agents.md`, fill its placeholders, run it; the role reads a granted table,
  is refused an ungranted one, and is refused a write

## 2. Inspect inference

- [x] 2.1 Pull each kind's lookup out of its `InspectService` helper into one finder per kind, used by the explicit
  path; existing inspect tests pass unchanged
- [x] 2.2 `InspectService.inspect(entity_type=None)`: the inference rules of design decisions 3–9 (prefixes,
  resolver reading with its warning once, document kinds, batch, no-reference default before validation, typed error)
- [x] 2.3 CLI: `--type` optional with help saying when it can be left out; `_run_inspect` prints the typed error as
  one stderr line naming `--type`, exit 1; tests 1.1 pass

## 3. Serve bind

- [x] 3.1 `slayer/facade/bind.py:is_loopback` (case-insensitive `localhost`, 127.0.0.0/8, `::1` bracketed or not, no
  DNS); flight and pg_facade import it and drop their copies; tests 1.3 pass
- [x] 3.2 `slayer serve --host` default `127.0.0.1`, help text on opening the server, a `--host 0.0.0.0` epilog
  example, one stderr warning line on a non-loopback bind before serving; tests 1.2 pass

## 4. Docs

- [x] 4.1 Regenerate `docs/reference/cli.md` with `scripts/gen_cli_reference.py`
- [x] 4.2 `docs/reference/mcp.md`: how to open the server (`--host 0.0.0.0` or a private address), `GET /health`
  returns `{"status": "ok"}`, and fix the line calling `0.0.0.0` the default; `docs/upgrading/2.0.md:617` drop
  "the default"; `docs/reference/rest-api.md:161` example shows `--host 0.0.0.0`
- [x] 4.3 `docs/examples/connect-team-agents.md`: read-only role SQL (design decision 16), where the repo starts,
  the skill install (`/plugin marketplace add MotleyAI/slayer`, `/plugin install slayer@slayer`, copying `skills/`
  for other agents), the serve command with `--host <private-address>`, and `curl …/health`; follow the tutorial
  rules in `docs/CLAUDE.md`; test 1.4 passes and `tests/test_docs_guards.py` passes

## 5. Gates

- [x] 5.1 Enforcement bundle: `poetry run la-arch-check` (confirms `cli` → `facade` and `flight`/`pg_facade` →
  `facade` are licensed), likec4 validate, `la-typecheck`; `poetry run ruff check slayer/ tests/`
- [ ] 5.2 The serve commit message and the PR body each carry a release-note paragraph: `slayer serve` now binds
  `127.0.0.1`; pass `--host 0.0.0.0` or a private address to let other machines connect
