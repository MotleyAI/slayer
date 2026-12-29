## Why

The CI unit shards run 23–29 min against a 30-minute step limit and keep hitting it on slow runners. The diagnosis (DEV-2589, 2026-12-27) found no hangs. The unit load grew from 235 to 338 worker-minutes in 12 days, and about 10% of worker CPU goes to the three autouse statement laws re-installing their guards on every test. On top of that, the hang watchdog reports the test that was running when a step was killed as a "hard timeout", which misdirected the earlier analysis.

## What Changes

- The three autouse laws (statement render, emitted reparse, one relation) patch their guards once per session. A guard enforces only while armed. The per-test fixture arms it for the test, and `checked_setup()` arms it for its block when nothing owns it yet. Each test still runs under every law, violations are attributed exactly as today, and builds outside a test or `checked_setup()` stay unguarded.
- By-name copies of guarded targets stay guarded across the session without a full `sys.modules` scan per target per test. Before each test, every known copy site is re-checked, and new or replaced modules are scanned.
- The hang watchdog's reports are printed with a label. A per-test file with a faulthandler dump is a hard timeout; one without a dump names the test in flight when the step stopped. Both `full-tier.yml` and `latest-deps.yml` print through the same helper.
- `tests/shard_durations.json` is refreshed from this branch's own full-tier runs once the cuts are in.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

None. The change is test infrastructure and CI only, with no spec-level behaviour change (`skip_specs: true`).

## Impact

- `tests/conftest.py`, `tests/_emitted_reparse_law.py`, `tests/_statement_render_law.py`, `tests/_one_relation_law.py` and `tests/_checked_setup.py`; `tests/test_checked_setup.py` aligned, with your approval.
- `tests/_hang_watchdog.py`, `.github/workflows/full-tier.yml`, `.github/workflows/latest-deps.yml`, and `nightly.yml`'s path gates if they name the helper.
- `tests/shard_durations.json`.
- Projected: about −35 worker-minutes of unit load, ≈ −2.3 min per shard.
- No production code changes.
