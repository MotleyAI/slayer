Notes for every group:

- Reproduce the issue with `poetry run python examples/comparisons/slayer/run_slayer.py --id C26-search-finds-column --verbose`; both `C26-search-*` probes pass when group 4 is done.
- `la-arch-check` fails from the moment this change's `specs/help` folder exists until task 1.2 lands, because the model cannot name `slayer.help` before the package exists. Do 1.1 and 1.2 together and first.
- The model edit in 1.2 is approved verbatim in design.md decision 14. Any other relation needs the user's approval of the exact edit.
- Existing tests pin the earlier behaviour (seeding, `memory:help.*`, per-kind fusion, the retired-topic cleanup): among others `tests/test_help_seed.py`, `tests/test_help_inspect_full_body.py`, `tests/test_mcp_surface_budget.py`, `tests/test_ossie_vocabulary_help_topics.py`, `tests/test_read_only_storage_mcp.py`, `tests/test_read_only_storage_no_write.py`, `tests/test_search_unified.py`, `tests/test_search_invariance.py`, `tests/test_time_points_mcp_docs.py`. Aligning each with this plan needs the user's approval, naming the file and what changes.

## 1. Help package and architecture

- [x] 1.1 Create `slayer.help` with the topic model, the catalog (built-in loading with `{{product}}`, composition with overrides and extras, the process default) and the topic files moved from `slayer/memories/help_content/`; verify the catalog scenarios of `help/topics` pass.
- [x] 1.2 Apply the approved edit to `architecture/model.c4`, run `poetry run la-arch-diagrams`, and verify `poetry run la-arch-check` passes.

## 2. Reading help

- [x] 2.1 Add the `help` kind to `inspect` on the service, MCP tool, REST endpoint, CLI and Python client: a topic by `help:<topic>` or bare name, the listing with no reference, batches, the unknown-topic error; verify the "inspect reads and lists help topics" scenarios pass on all four surfaces.
- [x] 2.2 Pass a catalog through the MCP and REST factories and the inspect and search services, per instance, falling back to the process default; verify the two-servers scenario passes.
- [x] 2.3 Make the reference resolver accept `help:<topic>` and count it as live in memory links; verify the "Help topics are entities" scenarios and the `models/model-access` scenario pass.

## 3. Old spellings, entry points and stored rows

- [x] 3.1 Read `memory:help.<topic>` as `help:<topic>` with a `deprecated_input` warning in `inspect`, `search` entities and `save_memory` links, and convert `memory:help.models` / `memory:help.joins` to the new ids; verify the deprecated-spelling scenarios and the `compatibility/ossie-vocabulary` help scenarios pass.
- [x] 3.2 Turn `seed_help_memories`, `with_bundled_help`, `_seed_help` and the other `slayer.memories.help_seed` names into deprecated forms and remove the startup seeding from the MCP server, the REST app and the CLI; verify the seeding scenarios pass and that starting a server leaves a fresh store empty.
- [x] 3.3 Make stored help rows read as deleted through a view in `slayer.memories` applied by every surface, and remove `BundledHelpStorage`; verify the "store seeded by an earlier version" scenario and the `cli/read-only-storage` suite pass.
- [x] 3.4 Delete stored help rows and their embeddings in `slayer storage upgrade`, reporting them under `--dry-run`; verify both upgrade scenarios pass.

## 4. Search ranking

- [x] 4.1 Replace the `en_stem` analyzer with one that lower-cases, drops English stop words and stems, for the `text` and `synonyms` fields and the question; verify the stop-word scenarios of `search/ranking` pass.
- [x] 4.2 Add the fusion method to `SearchService` (constructor argument, `SLAYER_SEARCH_FUSION`, refusal of other values) and implement `unified` in the full-text and embedding retrievers, keeping `per_kind` as today; verify the fusion-method scenarios pass.
- [x] 4.3 Verify the result-cap prefix scenario and the deterministic-tie scenario pass under both methods.
- [x] 4.4 Verify both `C26-search-*` probes pass with `poetry run python examples/comparisons/slayer/run_slayer.py --row C26`.

## 5. Search kinds and help in search

- [x] 5.1 Add `kinds` to the search service, the MCP tool, `POST /search`, `slayer search --kind` and the Python client, with the default, the named-entity warning, the refusals and the pre-2.0 kind names; verify the "search filters by kind" scenarios and the `compatibility/ossie-vocabulary` kind scenario pass.
- [x] 5.2 Put the catalog's topics in the corpus when the kinds include `help` (full-text and embedding channels, hit shape, `datasource` exclusion with its warning); verify the "Help topics are searched on request" scenarios pass.
- [x] 5.3 Make the no-input fallback follow the kinds; verify its two scenarios pass.
- [x] 5.4 Implement the help embeddings cache (XDG location, model and text-hash key, batched embedding of missing vectors, atomic writes, in-memory fallback, no write on a read-only server); verify the five cache scenarios pass.
- [x] 5.5 Deprecate `cypher_filter` (warning on every surface, one-line descriptions, intersection with `kinds`, no help under it); verify the four deprecation scenarios pass, with and without the graph extra.

## 6. Agent-facing text

- [x] 6.1 Rewrite every help reference in the server instructions, tool descriptions, query schema field descriptions (`slayer/core/query.py`), topic bodies and the CLI epilog as `help:<topic>` with `entity_type='help'`; verify the "Every help reference names a catalog topic" scenarios and the budget tests pass.
- [x] 6.2 Update the `search` tool description and the `kinds` parameter description; verify the "search tool describes kinds and help" scenario passes.

## 7. Documentation

- [x] 7.1 Update `docs/concepts/search.md` (kinds, one ranking, stop words, `SLAYER_SEARCH_FUSION`, the `cypher_filter` deprecation, help hits) and verify `poetry run pytest tests/test_doc_examples.py` passes.
- [x] 7.2 Update `docs/concepts/memories.md`, `docs/reference/mcp.md` ("Help topics"), `docs/reference/cli.md`, `docs/reference/rest-api.md`, `docs/reference/python-client.md`, `docs/api_gaps.md` and the getting-started pages that show `cypher_filter` or `memory:help.`; verify no page still shows `memory:help.` outside the deprecation notes.
- [x] 7.3 Document `SLAYER_SEARCH_FUSION` and the cache directory under `docs/configuration/`, and add the upgrade note (new help ids, the catalog argument, `slayer storage upgrade`); verify every new page is linked from the `nav` block of `zensical.toml`.

## 8. Gates

- [x] 8.1 Run `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors against the baseline), `poetry run la-arch-check` and `npx likec4 validate`; verify all pass.
- [x] 8.2 Run `openspec validate dev-2718-search-ranks-the-time-spine-dataset-and-help --strict`; verify it passes.
