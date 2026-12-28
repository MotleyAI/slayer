## Why

SLayer imports dbt, Cube and Ossie models but not Looker's. A team with a LookML project has to rebuild its views,
measures and explores by hand. MetricFlow v2 ships a LookML converter, and Motley's own earlier converter (LookML to
Cube, in `MotleyAI/storyline` until 2026-10-23) has no successor.

## What Changes

- A new command, `slayer import-lookml`, reads a LookML project from disk and writes SLayer datasets. It needs no
  Looker instance and no network.
- Each view imports as a hidden dataset named `<view>_view`: dimensions as fields, measures as metrics.
- Each explore imports as a composite dataset (`models/composite-datasets`, DEV-2723) under the explore's own name:
  joins as members with their cardinality, `fields:` as what members expose, `sql_always_where` as its filters.
- A time `dimension_group` imports as one time field, bucketed at query time.
- Liquid that has an exact SLayer form imports as `{variable}` placeholders; the rest is dropped with a report.
- Two kinds of construct import in an **adapted form**, each reported as adapted: a calculation over the rendered
  result (`percent_of_total`, `running_total`, `percent_of_previous`), and a join Looker applies only when a query
  reads it.
- Everything that does not import is listed in `lookml_import_report.json`. The shared conversion report gains the
  marking `adapted`.
- `architecture/python.importers.arc42.md`: principle 1 names the two adapted forms; the purpose line names LookML.
- `architecture/model.c4`: the importers bucket claims `slayer.lookml`.

## Capabilities

### New Capabilities

- `importers/lookml-import`: importing a LookML project — resolving the project, views as datasets, explores as
  composite datasets, the adapted forms, and the report.

### Modified Capabilities

None.

## Impact

- New package `slayer/lookml/`; new core dependency `lkml` (MIT, pure Python, no dependencies of its own).
- `slayer/ingest_report.py`: the `adapted` marking.
- `slayer/cli.py`: the `import-lookml` command.
- `slayer/importers/`: shared helpers reused; no behaviour change for the other importers.
- Docs: `docs/lookml/lookml_import.md` (linked in `zensical.toml`), `docs/reference/cli.md`.
- Architecture: the two harness edits above.
- Depends on DEV-2723 (composite datasets) being on `main`.
