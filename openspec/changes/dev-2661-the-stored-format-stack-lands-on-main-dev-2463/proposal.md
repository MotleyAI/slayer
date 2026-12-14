## Why

The stored-format stack (DEV-2463, DEV-2635) cannot land on `main`: five tests fail where the multi-file stored format meets code `main` gained since. Two are real defects: a dataset whose field allows a custom aggregation it declares fails to load, and GraphQL `_meta` lists every storage load error as a dataset named after the failing entity, which the stored format makes the common case.

## What Changes

- GraphQL `_meta` lists each stored load error by its kind: a dataset as a dataset; a semantic model document as each dataset it lists (with `detail` naming the model), or as one `semantic_model` entry when its datasets are unknown; a relationship as a relationship of its holding dataset; a model-scoped metric as a metric. `_MetaSkipped.kind` gains `semantic_model`.
- A stored dataset is validated once, in its loaded form (Ossie core plus every `SLAYER` entry), never in an intermediate form: a field's `allowed_aggregations` may name an aggregation the dataset's `SLAYER` entry declares.
- The GraphQL schema build's stored snapshot answers every storage read it inherits: held reads answer what it holds, others refuse.
- Two tests are aligned with the stored format: a broken dataset document lives in its own model, and the per-bind lookup count starts after the store is built and loaded.

## Capabilities

### New Capabilities

### Modified Capabilities
- `graphql/schema`: "The schema follows the stored models" lists load failures by kind; "`_meta` has a fixed shape" gains the `semantic_model` kind and a `detail` for a dataset its model's failure skips.
- `models/semantic-model-documents`: a stored dataset is validated in its loaded form.

## Impact

- `slayer/graphql/schema.py`, `slayer/graphql/names.py`, `slayer/graphql/types.py`, `slayer/graphql/snapshot.py`.
- `slayer/core/errors.py` (`StoredDocumentLoadError` carries a model's listed datasets and a relationship's holder), `slayer/storage/base.py`, `slayer/storage/semantic_models.py`, `slayer/storage/document_extensions.py`, `slayer/storage/access_filtered.py`.
- Tests: `tests/gql/test_live_schema.py`, `tests/gql/test_schema.py`, `tests/test_aggregation_eligibility.py`, new scenario tests.
- The PR merges into the DEV-2635 branch; PR 762 and PR 681 then land on `main`.
