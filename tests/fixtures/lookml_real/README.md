# Real-world LookML fixtures

Unmodified `.lkml` files of open-source LookML projects, plus each project's `LICENSE`.
Dashboards (`*.dashboard.lookml`), locale files, images and docs are left out, so the
models' `include:` of dashboard files match nothing.

| Directory | Upstream | Commit | Licence | Exercises |
| --- | --- | --- | --- | --- |
| `thelook_event` | https://github.com/looker-open-source/thelookevent | `611d788ef7f96b7659ab78c72898c8ac81e5ab5c` | MIT | Explores with many joins and `from:` aliases, view and explore `extends`, explore and view refinements, SQL and native derived tables, PDTs, `aggregate_table`, measure filters, Liquid parameters and `{% condition %}`, `tier` / `location` / `percent_of_total`. All `.lkml` files. |
| `looker_skills` | https://github.com/looker-open-source/looker-skills | `ce5ad43e76d57affddb8b54e472b6408dad352ca` | Apache-2.0 | Manifest constants (connection and dataset names, Liquid), raw/refined view layering, `access_grant`, LookML tests that refine an explore, two models sharing an explore file. Project root only (`skills/` is left out). |
| `cloud_sql_observability` | https://github.com/looker-open-source/block-intelligence-cloud-sql | `55720e30554c61ba87c6a0990150b499cd4489a4` | Apache-2.0 | `sql_table_name` as a Liquid `_dialect._name` switch, three models on constant-named connections sharing explore files, a `create_process` PDT, two files defining one view, LookML tests. All `.lkml` files. |
