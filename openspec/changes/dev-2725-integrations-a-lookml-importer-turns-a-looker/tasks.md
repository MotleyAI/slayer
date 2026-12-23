## 1. Before any test is written

- [ ] 1.1 Merge `origin/main` once DEV-2723 is on it, and check on a scratch dataset that a `base` composite and a
      `relation` composite save and read, that a member alias may equal its composite's name, and that `{var}` binds
      in a composite filter with a `query_variables` default; if any differs from `models/composite-datasets`, stop
      and ask. Verified by the probe's output, then delete the probe.
- [ ] 1.2 Probe that a stored dataset metric may hold a re-aggregation (`sum(max(x, partition_by=key))`) and returns
      18 for the looker shop's shipping; if not, stop and ask. Verified by the probe's output, then delete the probe.
- [ ] 1.3 Probe that a stored metric may take `partition_by=[]` over a reference to another saved metric, and that
      `cumsum` and `lag` are accepted in a stored metric; if not, stop and ask. Verified by the probe's output, then
      delete the probe.
- [ ] 1.4 Check against Looker's documentation, citing each page in the test module's fixture README: the tier
      labels of each `style`; the `percent_of_previous` formula; how a `duration` interval rounds; the value of each
      bucket and extraction timeframe; the merge rules of refinements and `extends`; `fields:` and set syntax; the
      filter-expression forms. Where a spec scenario's value differs from Looker's, stop and ask before changing it.
- [ ] 1.5 Probe `lkml` on a lone `;` outside a string and an expression block (its issue 91), under a timeout.
      Verified by the probe's output, recorded as the adapter test of 2.2.
- [ ] 1.6 Choose two or three small open-source LookML projects whose licences permit redistribution (candidates:
      the six under `tests/fixtures/looker_real/` of `Querio-App/unshackle`), and vendor them with their licence
      files under `tests/fixtures/lookml_real/`. Verified by each licence file being present beside its project.

## 2. Tests (written first, all failing)

- [ ] 2.1 `tests/fixtures/lookml/`: the looker shop as a DuckDB fixture and the shop project, plus one small project
      per requirement of `importers/lookml-import`. Verified by the fixtures loading in a collection-only run.
- [ ] 2.2 Adapter and resolution tests: parsing, the lone-`;` guard, constants, include forms, refinement order,
      `extends`, `extension: required`, other projects from a local directory. Verified by each scenario of
      "A LookML project imports from files" and "The project is resolved as Looker resolves it" having a test.
- [ ] 2.3 View tests: sources, dimensions, tiers, time groups and their references, durations, measures, distinct
      measures, result-table measures, measure filters, Liquid. Verified by each scenario of those requirements
      having a test that asserts the query result and the report entries.
- [ ] 2.4 Explore tests: composite naming and members, `from` and `view_name`, a self-join, joins and cardinality,
      the join-tree check, the query-free forms, `fields:` and sets, always-applied filters, cross-view fields,
      native derived tables. Verified as 2.3.
- [ ] 2.5 Name, report and re-import tests, and the CLI test of `slayer import-lookml` (one connection, several
      connections, counts printed). Verified as 2.3.
- [ ] 2.6 `tests/test_lookml_adapted_forms.py`: every adapted form has a report entry marked `adapted` stating its
      difference, and nothing else is emitted that differs from Looker. Verified by the test failing before 3.x.
- [ ] 2.7 The LookML meaning-preservation fixture on DuckDB, holding every form the existing rule lists and every
      adapted form. Verified by the test failing before 3.x.
- [ ] 2.8 The real-project test: each vendored project imports without raising and its report equals the pinned
      one. Verified by the test failing before 3.x; pin the reports once 3.x is done.

## 3. Implementation

- [ ] 3.1 `pyproject.toml`: add `lkml`; `poetry lock`. Verified by `poetry install -E all` succeeding.
- [ ] 3.2 `slayer/ingest_report.py`: the `adapted` marking, in the model, `render_report` and the counts. Verified
      by the report tests of 2.5 and the existing importer tests passing.
- [ ] 3.3 `slayer/lookml/`: the `lkml` adapter (the only importer of `lkml`). Verified by the adapter tests of 2.2.
- [ ] 3.4 The resolved project model and the resolver: constants, includes, refinements, `extends`, the reference
      resolver with its four namespaces. Verified by the resolution tests of 2.2.
- [ ] 3.5 The view converter: sources, dimensions, time groups, measures, filters, Liquid, on the shared helpers of
      `slayer/importers/`. Verified by the tests of 2.3.
- [ ] 3.6 The explore converter: base and join tree, composite kind, exposure, filters, cross-view fields; then
      native derived tables. Verified by the tests of 2.4.
- [ ] 3.7 The name allocator and the writer (views and composites saved together). Verified by the tests of 2.5.
- [ ] 3.8 `slayer/cli.py`: `import-lookml` with `--datasource`, `--connection`, `--project-path`, `--storage`,
      `--report`. Verified by the CLI test of 2.5.
- [ ] 3.9 Pin the real-project reports and read each one: any `dropped` entry for a construct this spec says imports
      is a bug to fix here. Verified by 2.8 passing.

## 4. Architecture and docs

- [ ] 4.1 `architecture/model.c4`: the importers bucket's `packages`, exactly as design decision 9. Verified by
      `poetry run la-arch-check` passing; if it reports a new arrow, stop and ask.
- [ ] 4.2 `architecture/python.importers.arc42.md`: principle 1 and the purpose line, exactly as design decisions 7
      and 8. Verified by `poetry run la-arch-check` passing.
- [ ] 4.3 `docs/lookml/lookml_import.md`: what imports, the adapted forms, what is reported, the CLI reference; a
      `nav` entry in `zensical.toml`; `docs/reference/cli.md`; a line in `docs/index.md` and the README where the
      other importers are listed. Verified by `tests/test_doc_examples.py` passing and the page being in `nav`.
- [ ] 4.4 Run the enforcement bundle and the linters: `poetry run la-arch-check`,
      `npx -y likec4@1.47.0 validate architecture`, `poetry run basedpyright`, `poetry run ruff check slayer/ tests/`.
      Verified by all four passing.
