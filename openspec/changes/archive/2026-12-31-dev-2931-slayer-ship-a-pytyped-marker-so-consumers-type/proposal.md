## Why

The `motley-slayer` wheel ships without a PEP 561 `py.typed` marker, so downstream type checkers treat SLayer as
untyped: basedpyright reports `reportMissingTypeStubs` on every `slayer.*` import, although the source is annotated.
Nothing checks what the built artifacts contain, so the marker could also go missing again unnoticed.

## What Changes

- Add an empty `slayer/py.typed`; poetry-core's `packages = [{include = "slayer"}]` puts it in the wheel and sdist.
- Add the `Typing :: Typed` trove classifier to the package metadata.
- A unit test builds the wheel and sdist with `poetry build` and checks both carry the empty marker and the wheel's
  metadata carries the classifier.
- The release gate gains a `typed` check: the built wheel contains `slayer/py.typed` and the installed `slayer`
  package carries it; a failure stops the upload.
- One sentence on the Python getting-started page says SLayer ships its type hints.

## Capabilities

### New Capabilities
- `compatibility/typed-package`: every build of the distribution ships the PEP 561 typing marker and the
  `Typing :: Typed` classifier, so consumers' type checkers read SLayer's annotations.

### Modified Capabilities
- `demo/doc-examples`: the release-gate requirement adds the typing-marker check on the built wheel and its install.

## Impact

- `slayer/py.typed` (new), `pyproject.toml` (classifier).
- `scripts/release_gate.py` (new `typed` check) and `tests/test_release_gate.py`.
- `tests/test_distribution.py` (new).
- `docs/getting-started/python.md`.
- No runtime behaviour, API or dependency change; no `architecture/` edit (`compatibility` is already a
  cross-cutting spec group).
