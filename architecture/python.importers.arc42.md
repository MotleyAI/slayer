# importers — importers

## 1. Purpose & context

The importers bucket turns dbt, Cube, OSI and LookML semantic-layer definitions into SLayer models and reports
what it drops or adapts.

## 2. Building blocks

No view of its own; the bucket appears in the `landscape` view
([system.arc42.md](system.arc42.md) §2).

## 3. Principles

1. **Importers preserve meaning**: an importer emits a construct only when
   SLayer reads it with the source's meaning, up to SLayer's documented NULL
   conventions, or in an **adapted form** reported as adapted: the
   **order-free form** of a calculation over the rendered result (its rows read
   unlimited, in time order), or the **query-free form** of a join that applies
   only when read (joined left where it would restrict rows, its unmatched rows
   reading NULL; joined always where it would add or repeat them); anything
   else is dropped with a report.
   [enforced: test:tests/test_dev2171_importers_preserve_meaning.py]
   [enforced: test:tests/test_lookml_adapted_forms.py]

## 4. Rationale

An import that changes what a construct means yields models that answer wrong
without warning; dropping with a report keeps every imported answer
trustworthy (archived change
`2026-10-30-dev-2171-importers-preserve-meaning-cube-raw-sql-measures-self`).
