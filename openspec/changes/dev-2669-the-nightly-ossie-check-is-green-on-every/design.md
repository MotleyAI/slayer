## Context

See proposal.md (Why). State on 2026-12-16, measured before planning:

- **BigQuery, 2026-12-14 (issue scope 2).** `VARIANCE`, `VAR_POP` and `VAR_SAMP` were compared exactly in `tests/_dev2446_required_manifest.py`, and BigQuery's float sum returned `369.99999999999994` for `370` (job log of run 49239718930). DEV-2547 made the three rows `Approx`; it reached `main` with #681 at 14:43 on 2026-12-14, after that night's run. The nightlies of 2026-12-15 and 2026-12-16 passed on all seven server engines. No code change is needed.
- **Against upstream `main` `225f0d1`** (11 commits past the vendored `772bcd4`), the weekly in-process suites on this branch gave 16 collection errors and 1 failure, all from the wide-table fixture `history` (cases `a29`–`a31`), which `tests/_dev2217_fixtures.py` does not list. With `history` registered by hand (probe, reverted), `a29` passed on SQLite and DuckDB; `a30`/`a31` failed only for want of DEV-2666's `filters` list, which reaches this branch from `main`.
- **Chained comparisons.** `slayer.core.syntax` already refuses all seven of upstream's new `invalid.txt` lines ("chained comparisons are not supported"). `slayer/core/ossie_validity.py`, the port of upstream's `OSSIE_SQL_2026` validator, accepts them; upstream added the rule after the freeze in #1038 (`_chained_comparison` in `validation/validate.py`), while the frozen `core-spec/grammar/README.md` already says comparisons do not chain.
- **Corpus root.** `tests/test_dev2394_validity.py`, `tests/test_dev2217_filter.py` and the other users of `tests._dev2243_fixtures.CORPUS` read the vendored path, not `corpus_root()`, so the weekly run never reads upstream's expression fixtures; the weekly job also names its test files by hand.
- `a09_aliases` on SQL Server (DEV-2677) was fixed on `main` before this change merged it in.
- Upstream has no 0.3.0 tag yet; its only tag is `osi-0.1.1-rc1`.
- The branch is dev-2663's tip; `origin/main` (DEV-2666, DEV-2664, DEV-2667) merges in once dev-2663 lands. The MODIFIED requirement blocks were written over `origin/main`'s corpus text (and dev-2663's identical validity requirement) and must be re-checked against the corpus after that merge.

Principles that bind this change: system §3.8 (one reader and writer of Mode B — Mode B is untouched; the validity check is the port of upstream's Ossie validator, not a Mode-B reader), system §3.11 (fail at save time — the validity check runs at load and save), system §3.4 and sql §3.1 (AST end to end — order keys deduplicated on the AST/value identity, never on text), sql §3.2 (no `if dialect == …`: the dedupe is generic), sql §3.9 (fail closed), core §3.5 (typed errors). No arc42 or `.c4` edit; no import edge changes; every modified spec keeps its attachment.

## Goals / Non-Goals

**Goals:**
- The gate is green in-process and on every server engine at the release tag the provenance names, with no wide-table or query-case gap.
- A new upstream fixture, case or corpus-reading test needs no change to the gate's lists or the workflows.

**Non-Goals:**
- Exact numerics (DEV-2464); Layer 2 stays not claimed.
- A Layer 4 compliance suite (Ossie defines none).
- Any Mode-B grammar change.
- Upstream PRs still open at the freeze (#718 `AT TIME ZONE`, #712, #1004) unless they merge before the pinned tag, in which case the re-vendor surfaces them and they are fixed here.

## Decisions

1. **Pin** — the corpus is pinned at upstream `main` `225f0d1`, the frozen spec, and the pull request opens at that pin; a substantive upstream change merged before the 0.3.0 release gets its own issue. (user)
2. **What the scheduled runs and the drift check compare against** — the scheduled compliance runs read only the vendored corpus: no weekly run against upstream and no fetch of upstream by hand; SLayer tracks the frozen 0.3.0 spec and re-vendors at the next release (0.4.0) once it is published, never upstream `main`. The drift check compares against the newest upstream release tag; its failure is the signal to re-vendor. Alternatives: a weekly run at the newest release tag, with `main` by hand (dropped on 2026-12-16: SLayer no longer chases upstream between releases); keep `main` (red forever once 0.4 work starts). (user)
3. **Layer 2** — the page names 0.3.0 and states Layer 2 not claimed; exact numerics stays open under DEV-2464. Alternatives: pull exact numerics into this issue; drop the condition (unsound: the query README still says exact numerics MUST be equal). (user)
4. **DEV-2677** — landed on `main` separately; this change only checks that `a09_aliases` passes on every engine at the pin. (user)
5. **DuckDB nightly** — the in-process job runs nightly on the vendored corpus, so SQLite and the compile check join the nightly too (approved extension); it runs the gate's in-process suites by name (decision 10). Alternatives: a DuckDB-only job behind a new selector; DuckDB as a fake server matrix entry. (user)
6. **Chained comparisons** — refused everywhere: Mode B already refuses them, and the validity check gains upstream #1038's rule with upstream's message. This differs from DEV-2664's `::` ruling (kept as SLayer's CAST spelling under the default) because `::` has one meaning on every dialect while a chain has none (Postgres refuses `1 = 1 = true`, DuckDB chains it). Alternative: refuse only in the validity check and keep a native meaning. (user)
7. **The release re-pin** — not part of this change: a new issue if upstream merges a substantive change before 0.3.0. The pull request body says `Fixes DEV-2669`. (user)
8. **BigQuery 2026-12-14** — diagnosis only, recorded on the issue; already fixed by DEV-2547's `Approx`. (default)
9. **Fixtures come from the scripts** (structural) — a script's `connect("<name>")` reads `<name>/<name>.sql` and each `modelFile(name, path)` names its model; one validated inventory of (connect name, SQL path, model name, model path) is built from the scripts under the corpus root and is the only source for seeding, the engines, the oracle and the compile check; the hand-kept `DATA` / `FIXTURES` maps are deleted. A named fixture or model that is missing or fails to load fails the gate naming the script. Rejected: adding `history` to the map (the next fixture breaks the gate again). (default; codex)
10. **One corpus root; the nightly names the gate suites** (structural) — every corpus-reading test reads through `corpus_root()`, which is `$SLAYER_OSSIE_CORPUS` when set (kept for dry-running a re-vendor) and always an absolute path; `tests._dev2243_fixtures.CORPUS` (the vendored-only constant) is removed, except for the re-vendor script and the drift check's own tests. A check fails when a module reads a path under `tests/fixtures/ossie_corpus` other than through the root. The nightly in-process job runs the gate's in-process suites by file name (`test_ossie_gate.py`, `test_ossie_gate_compile.py`, `test_dev2394_validity.py`, `test_dev2243_corpus.py`, the wide-table oracle, `test_ossie_query_cases.py`, the L2 suites, `test_dev2446_required_constructs.py`, `test_dev2217_filter.py`), and a check asserts that the workflow's list equals the known gate suites. Rejected: an `ossie_corpus` marker derived from each module's import closure (it served the weekly upstream run; through shared helpers it selected 280 of 1,678 test modules, and checking its selection collected the whole suite, past CI's per-test timeout) (user, 2026-12-16); the whole unit suite nightly (it repeats PR CI) (user, 2026-12-16).
11. **Pre-RC1 upstream changes** are fixed here, not declared gaps (issue scope 1 and 4); a fix that turns out large stops for the user's call. (default)
12. **`origin/main` is merged after dev-2663 lands**, not resolved here: the conflict (`CURRENT_VERSIONS`, `tests/fixtures/format_freeze/store.db`, two stored-upgrade tests) is dev-2663's integration. (default)
13. **Release-tag resolution** — tags read with `git ls-remote --tags` (annotated tags peeled to their commit, no paging); a tag qualifies when its name is `[<prefix>-]X.Y.Z[-incubating][-rcN]`; ordered by `(X, Y, Z, final above rc, N)`; no qualifying tag is a fetch failure (exit 2), not drift. Tests cover `osi-0.1.1-rc1`, an RC superseded by its release, annotated tags and the no-tag case. (codex)
14. **Nightly in-process runtime** — job-level `timeout-minutes`, `-n logical --dist loadscope` (CLAUDE.md: plain `-n` races shared on-disk fixtures), `--timeout=600` per test kept. (codex)
15. **Provenance fields** — `repository`, `commit`, `committed`, and `tag` (present exactly when the commit is the one a release tag names); the drift tool's `--vendor` takes the tag; the page prints the exact tag and commit and the page check asserts both, through the RC1-then-release transition. (codex)

## Risks / Trade-offs

- [Upstream commits more before RC1, and a fix turns out large] → re-vendor each time upstream moves; a large fix stops for the user's call (decision 11).
- [A new gate suite file is left out of the nightly's list] → the list check (decision 10) fails unless the workflow names exactly the known gate suites.
- [The pin is a commit with no tag, so the drift workflow stays red until upstream tags 0.3.0] → expected; the re-vendor at that tag is a new issue.
- [A stored document whose portable SQL chains comparisons becomes unloadable] → **BREAKING** by design; the error names the field and the fix; it is the same rule upstream's validator applies.
- [Server-engine behaviour at the new pin is unknown until CI] → dispatch `ossie-compliance.yml` on the branch after each re-vendor, before opening the pull request.
- [The MODIFIED blocks were written over `origin/main`'s corpus before it merged in] → after the `origin/main` merge, re-check each MODIFIED block against the corpus and carry over any text that landed meanwhile.

## Migration Plan

- Post-merge acceptance, recorded on DEV-2669: three consecutive green scheduled nightlies (DuckDB included), the drift workflow green once upstream tags 0.3.0 and the corpus is re-vendored at the tag.
- When the 0.3.0 release tag appears, the drift workflow fails; re-vendor at it under a new issue.
