# BI-tool corpora: capture tooling

What Superset and Tableau send over the Postgres wire, captured from the real tools against the jaffle demo,
then curated into the goldens `tests/facade/fixtures/{superset_v6_1,tableau_v2023_1}_corpus.jsonl`
(replayed by `tests/facade/test_bi_corpora.py`). Nothing here is collected by pytest.

| Tool | Version | Driver |
|---|---|---|
| Superset | 6.1.0 (`superset/Dockerfile`: `apache/superset:6.1.0` + `psycopg2-binary`) | psycopg2 over SQLAlchemy 1.4.54 |
| Tableau Server | 2023.1.20, Tableau Server in a Container, 14-day keyless trial | pgjdbc 42.7.4 |

Tableau 2023.1.20 is the last release with a keyless trial (`tsm licenses activate -t` was removed in 2023.3). A
current Tableau needs a licence key: pass it as `-e LICENSE_KEY="$LICENSE_KEY"` from your environment, never commit it.

Run every command from the repo root. Both tools run with `--network host`, so they reach the capturing server at
`127.0.0.1:<port>`.

## 1. Start the capturing server

```bash
poetry run python -m tests.corpora.superset.capture_serve tests/corpora/raw/<capture>.jsonl /tmp/capture-demo /tmp/capture.port
```

Arguments: the JSONL file to append to, the directory the demo is built in, the file the served port is written to.
It serves the jaffle demo (token `capture-token`, any user, database `jaffle_shop`) on `0.0.0.0` and appends one line
per received statement and per error sent: `{"t", "kind": "simple"|"parse"|"error", "sql", ...}`; a `parse` line also
holds the statement `name` and its parameter `oids`, an `error` line its `code` and `message`.

## 2. Drive Superset

```bash
docker build -t slayer-superset-capture tests/corpora/superset
docker run -d --name superset --network host -e SUPERSET_PORT=18088 -e SUPERSET_SECRET_KEY=capture slayer-superset-capture
docker exec superset superset db upgrade
docker exec superset superset fab create-admin --username admin --password admin --firstname a --lastname a --email a@a.a
docker exec superset superset init
poetry run python tests/corpora/superset/drive_superset.py /tmp/capture.port /tmp/superset-datasets.json
poetry run python tests/corpora/superset/drive_superset_charts.py /tmp/superset-datasets.json
```

`drive_superset.py` (port file, datasets JSON out) registers the database, reflects every schema and table and
creates and refreshes one dataset per table; `drive_superset_charts.py` (datasets JSON) runs the chart queries, SQL Lab,
filter values and samples.
Both drivers talk to Superset at `127.0.0.1:18088` as `admin` / `admin`.

## 3. Drive Tableau

Build the image with Tableau's container setup tool and the 2023.1.20 RPM:

- put `tableau/container/rpm-shim` on `PATH` as `rpm` (when the host has no `rpm`; it runs it in a UBI container);
- copy `tableau/container/setup-script`, `tableau/container/pre_init_command` (activates the trial before the stock
  init checks for a licence) and `postgresql-42.7.4.jar` into the tool's `customer-files/`;
- use `tableau/container/reg-info.json` as the tool's `reg-info.json`;
- `./build-image --accepteula -i tableau-server-2023-1-20.x86_64.rpm`.

Run it (`docker run -d --network host -e TABLEAU_USERNAME=admin -e TABLEAU_PASSWORD=<pw> <image>`, about 20 minutes
to start), then generate the workbooks for the served port and publish them:

```bash
PORT=$(cat /tmp/capture.port)
poetry run python tests/corpora/tableau/gen_twb.py $PORT tests/corpora/tableau/twb
poetry run python tests/corpora/tableau/drive.py http://127.0.0.1:8080 admin <pw> $PORT /tmp/tableau-views tests/corpora/tableau/twb/*.twb
poetry run python tests/corpora/tableau/drive_extra.py http://127.0.0.1:8080 admin <pw> $PORT tests/corpora/tableau/twb/ds01_orders.tds wb01_bar
```

`gen_twb.py` (port, out dir, optional source build) writes the workbooks and the live `.tds`; the 200-member filter
reads its customer ids from `tableau/cust200.txt`. `drive.py` (server URL, admin user, password, port, out dir,
workbooks) publishes each workbook and fetches every view's data and image, which makes Tableau query live.
`drive_extra.py` (server URL, admin user, password, port, `.tds`, a published workbook's name) publishes the data
source and updates and refreshes its connections and the workbook's. Tear the container down afterwards (~10 GB, RAM
heavy).

## 4. Curate

The raw captures stay in `tests/corpora/raw/` (`superset_6_1_0_capture.jsonl`, `tableau_2023_1_20_capture.jsonl`).
Remove non-tool traffic first: psql probes, masked re-runs and malformed probe charts.
`poetry run python tests/corpora/tableau/analyze.py <capture.jsonl> [<records to skip>]` lists a capture's distinct
statements by kind and each error with the statement before it.

Each fixture holds one entry per distinct statement text, verbatim, ids `<tool>-NNN` in capture order:

- `protocol`: `simple` for a simple query, `extended` for a Parse (Tableau's), with its `param_oids`.
- `class`: `probe` (version, setting and session probes), `catalog` (`pg_catalog` / `information_schema`), `noop`
  (`BEGIN`, `SET`, …), `write` (temp tables, `SELECT … INTO`, `DROP`), `data`, `empty`.
- `oracle`:
  - `differential`: a data statement reading no measure column; its rows must equal the same text run on the demo
    DuckDB over its tables.
  - `pinned`: a data statement reading a measure, a probe or a catalog statement; rows pinned in `rows`. A data
    statement DuckDB reads otherwise than Postgres is pinned too, with the `reason`. A `noop` / `empty` entry is
    `pinned` with `rows: []` and is checked for its command or empty-query response.
  - `refused-25006`: a `write`; it must be refused read-only.
  - `clock`: a per-connection or current-time value (`pg_backend_pid()`, `CURRENT_DATE`), checked for success and
    Describe types only; `reason` says which.

Then pin the rows of the pinned entries and review the diff:

```bash
poetry run python -m tests.facade._bi_corpus regenerate        # entries without rows
poetry run python -m tests.facade._bi_corpus regenerate --all  # every pinned entry
```
