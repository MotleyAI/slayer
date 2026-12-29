## Context

The diagnosis and the measurements are in DEV-2589's comments of 2026-12-27; see proposal.md for the motivation.

**The three laws as they are today.** The laws (`tests/_statement_render_law.py`, `tests/_emitted_reparse_law.py`, `tests/_one_relation_law.py`) are installed by function-scoped autouse fixtures in `tests/conftest.py`. Each `install(mp)` does two things:

- for every target, it `setattr`s a guard;
- it scans all of `sys.modules` for by-name copies of the target (`vars(mod).get(attr) is current`) and patches those too.

**What that costs.**

- The whole-suite profile (worker CPU) puts `_emitted_reparse_law._replace` at 6.1%, `_statement_render_law.install` at 3.5% and `_one_relation_law.install` at 0.7%.
- The laws' checks proper, which are what the laws are for, cost about 4%.

**How the guards behave.**

- The guards raise at the violation: `StatementRenderedDuringComposition`, and `StatementReparsed` (`_emitted_reparse_law.py:115`).
- The emitted-reparse and one-relation laws also record violations, which their fixtures collect at teardown.

**Shared builds.** `tests/_checked_setup.py::checked_setup()` runs module, session and template builds under the laws, and skips the install when guards are already present (`_laws_installed()`). `tests/test_checked_setup.py`'s `lawless` fixture relies on `monkeypatch.undo()` removing them.

**The watchdog.** `tests/_hang_watchdog.py` writes `Hard timeout: <nodeid>` into `hard-timeout-gw*.txt` when each test starts, and truncates the file when the test ends. faulthandler appends a dump only when the test outlives its timeout plus `--hard-timeout-grace`. The "Print hang reports" steps in `full-tier.yml` and `latest-deps.yml` `cat` every file.

## Goals / Non-Goals

**Goals:**

- Each law's patching cost is paid once per session, not once per test.
- Enforcement is identical:
  - the same code runs guarded and unguarded as today;
  - violations are attributed to the same test or `checked_setup()` block;
  - by-name copies stay guarded.

**Non-Goals:**

- Storage performance (DEV-2880).
- The CI step limit (stays at 30 min).
- The shard count.
- Moving tests to the nightly tier.
- Changing what any law checks.

## Decisions

The source of each decision is in brackets: `user` is yours, `default` is an obvious default I took, `codex` came from Codex's review, and `data` is what the measurements showed.

### D1. Patch once, enforce while armed

Each law's guards are patched into the targets once, through a session-scoped `MonkeyPatch` that is undone at session end. Every guard passes straight through to the original unless its law is armed.

- The per-test autouse fixture arms the laws for the test: it clears the violations, arms, yields, disarms, then collects and fails.
- `checked_setup()` arms them for its block when nothing owns them yet, and collects and fails on its own violations. Inside an armed test, it leaves them to the test, as today.
- **Alternative rejected:** live guards for the whole session. The guards raise, so builds that run unguarded today (session and module fixtures outside `checked_setup()`) would start failing, and violations raised during setup would be erased by the next test's clear. (codex)

### D2. By-name copies without a per-test full scan

Each law keeps a registry of copy sites, `(module, attr)` → the original callable.

- Before each test, every known site is re-checked, and re-wrapped if it no longer holds the guard (for example after `importlib.reload` or a direct assignment).
- Modules that are new or replaced since the last check, tracked by module object identity per name, are scanned for copies.
- A GC-triggered import during the scan is tolerated, as `test_install_survives_an_import_during_its_module_scan` requires today. (codex)

### D3. Idempotent guarding

A target already carrying the law's `GUARD_MARK` is not wrapped again. Each guard keeps its original callable, so the by-name repair compares sites against the original and against any obsolete wrapper.

`install(mp)` stays, returning its missing targets, for the laws' own tests and `test_every_target_exists`. (codex)

### D4. `checked_setup` and `lawless` read the armed state

- `_laws_installed()` becomes "armed", meaning a test or block owns the laws; it no longer means "the guards are patched in".
- `tests/test_checked_setup.py`'s `lawless` fixture disarms the laws for its test.
- `_guards()` reports the armed state.
- `test_the_laws_are_installed_inside_only` keeps its assertions: inactive before, active inside, inactive after.

(user approved this test alignment)

### D5. Labelled hang reports

`python -m tests._hang_watchdog print DIR` prints every report with a label. Both workflows' "Print hang reports" steps call it.

| A per-test hard-timeout file holding | is labelled |
|---|---|
| a faulthandler dump (a `Timeout (` line followed by a `Thread 0x…` / `Current thread 0x…` block) | `hard timeout` |
| a `Timeout (` line but no complete thread block | `hard timeout (dump truncated)` |
| only the header | `in flight when the step stopped` |

The controller and worker deadline dumps print as today. (codex, default)

### D6. Rebalance from this branch's runs

`tests/shard_durations.json` is refreshed only after the full tier passes with D1, because D1 changes every module's duration.

- It uses at least two passing full-tier runs of this branch; the jobs are re-run once for a second sample, since runner VMs vary 0.86–1.23×.
- They are merged with `python -m tests._sharding` (user, default).

### Decisions log

1. The diagnosis: the slow-shard cause is load growth; there are no hangs, no imbalance, and Python 3.14 is not slower. (data)
2. CI-time proposals were presented with projected impact. Taken: the laws, then the storage set. The rest (compile corpus to nightly, heavy modules to nightly, 8-core runners, the CLI parser) are recorded on DEV-2589. (user)
3. A load-driven shard count: rejected; no more shards. (user)
4. A CI load budget: rejected. (user)
5. The shards are rebalanced after the cuts. (user)
6. The storage changes S1–S5 go to the follow-up DEV-2880, for their correctness risk. (user)
7. S6, the composite check, also goes to DEV-2880, after its projection was corrected to about −0.1 min per shard. (user)
8. The watchdog label fix is included, as a real reporting bug. (default)
9. The step limit is unchanged at 30 min. (default)
10. `skip_specs: true`: no specified behaviour changes. (default)
11. Patch once, enforce while armed (D1), in place of live session guards. (codex)
12. Copy-site re-check plus a scan of new modules by identity (D2). (codex)
13. Idempotent guarding that keeps by-name repair (D3). (codex)
14. `checked_setup`, `lawless` and `test_checked_setup.py` aligned to the armed state (D4). (user approved the test alignment)
15. Both workflows print through one helper, with content-based classification and a truncated-dump label (D5). (codex)
16. The GC test is extended to the identity cache and re-imports (D2). (codex)

## Risks / Trade-offs

- [A law misses a by-name copy in a module that changes between tests, so a check becomes weaker without anyone noticing] → The site re-check plus the identity scan, and tests for re-import, reload and a mid-session import.
- [Arming leaks across tests, for example a crashed fixture leaves a law armed] → Disarm in `finally`. A test asserts the laws are unarmed outside a test and outside `checked_setup()`.
- [The projection (about −35 worker-min) comes from a local profile] → The PR reports the CI summed unit durations against `main` in the same window, plus the slowest-shard wall time.
- [About −2.3 min per shard is used up by roughly 4 days of the recent growth] → Recorded on DEV-2589 with the remaining proposals; the storage work is DEV-2880.
