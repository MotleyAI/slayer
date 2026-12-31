## Context

`pyproject.toml` builds with poetry-core from `packages = [{include = "slayer"}]`, which takes every non-ignored file
under `slayer/`, so an empty `slayer/py.typed` lands in the wheel and the sdist with no include change.
`publish.yml` / `publish-test.yml` build with `poetry build`; the wheel-gate action then installs the one wheel
(`[all]` and base) and runs `scripts/release_gate.py`, which today checks provenance, README queries (CLI and MCP)
and the base-install compile, but never what the wheel contains.

Structural cause of the bug: no check covers the built artifacts' contents. Both artifact paths gain one: every PR
(a unit test building the distribution) and every upload (a gate check on the wheel that is uploaded).

Principles: `system.arc42.md` §3 principle 1 (every top-level `slayer.*` unit belongs to one node) is untouched —
`py.typed` is not a module. No node principle is affected; no `architecture/` edit. The new capability
`compatibility/typed-package` sits in the `compatibility` group, already mapped in `cross_cutting_specs`.

## Goals / Non-Goals

**Goals:**
- Consumers' type checkers treat `slayer` as typed (no `reportMissingTypeStubs`).
- The marker cannot silently drop out of the wheel, the sdist or the uploaded artifact.

**Non-Goals:**
- The version bump and release: they go through the regular release-branch PR.
- Deleting `typings/slayer/` in the downstream `rentman-mock-data` repo, after the bump.
- A consumer basedpyright leg in the release gate (too slow at publish time).

## Decisions

1. Where the marker is checked. Options: release-gate check only; unit build test only; both; both plus a consumer
   basedpyright leg in the gate. Taken: both — the unit test catches a regression on every PR and covers the sdist,
   the gate guards the artifact actually uploaded; the consumer leg costs tens of seconds per publish. (user)
2. Add the `Typing :: Typed` trove classifier, and pin it in the unit test so marker and classifier cannot drift.
   An extension of the issue. (user)
3. The release itself is not in this change: releases go through their own release-branch PR (as 2.7.0 did, #875).
   (default)
4. The unit test builds with `poetry build -n -o <tmp>`, the exact command the publish workflows run, rather than
   poetry-core's in-process API, which is not installed in the project venv and would need a new dev dependency.
   It fails, never skips, when `poetry` is missing. (default)
5. Spec homes: the gate bullet joins the existing gate requirement in `demo/doc-examples`, where all gate checks
   live; the build-artifact requirement is the new capability `compatibility/typed-package`. (default)
6. The gate's installed-package check runs on the `[all]` install only: the base install is the same wheel, whose
   contents the wheel check covers. (default)
7. One sentence on `docs/getting-started/python.md`, after "Skip the second command…": "SLayer ships its type hints,
   so mypy and pyright check your calls to it." Required by CLAUDE.md for a user-facing change. (default)
8. `tests/test_release_gate.py`'s `_wheel` stand-in also writes `slayer/py.typed`, so the existing passing-gate tests
   keep passing — mechanical alignment. (default)
9. The unit test asserts the marker is empty in both wheel and sdist: the issue asks for an empty marker, and a
   `partial\n` marker would change type-checker semantics. (codex)
10. The gate's installed-package check requires `py.typed` to be a regular file (`is_file`, not existence). (codex)
11. Rejected (codex): tests for a directory or symlink named `py.typed` — no real build produces one; adversarial
    bypass.
12. Rejected (codex): making the unit test independent of `poetry` on PATH — every CI job and the local command run
    under `poetry run`, and any other build route would stop testing the publish command.
13. Rejected (codex): short-circuiting the gate on a `typed` failure before the CLI/MCP legs. The typed check does not
    invalidate the other legs, so its failure is collected alongside theirs and one run reports every problem; the
    planned gate test already runs through the real gate entry point, proving the check is wired in.

## Risks / Trade-offs

- [The unit test spawns `poetry build`, ~2 s] → acceptable for one test; it writes only to `tmp_path`.
- [Consumers now type-check against SLayer's annotations, so strict consumers may see `reportUnknown*` on loosely
  annotated public names] → that is the point of the marker; their checker reported every import before.
