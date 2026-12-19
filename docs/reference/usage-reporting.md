# Anonymous usage reporting

SLayer sends anonymous usage counts to Motley AI, the maintainer of SLayer. The counts show which commands, tools,
databases and query features people use. They never hold your queries, your data or your names.

Usage reporting runs only in processes started by the `slayer` command, such as `slayer mcp`, `slayer serve` and
`slayer query`. That includes `python -m slayer` and the Docker image, which runs `slayer serve`. When your agent works
through `slayer mcp`, each tool call counts once, by tool name.

Using SLayer as a Python library records and sends nothing. That covers the query engine, the client, and any app or
MCP server you build in your own code.

You can see exactly what the next report holds, and turn reporting off at any time:

```bash
slayer usage-reporting show      # print the next report, without sending it
slayer usage-reporting disable   # turn it off, and delete the local data
```

## What a report looks like

This is part of the `show` output after two `slayer query` runs on the demo:

```json
{
  "period": {"first": "2026-12-17", "last": "2026-12-17"},
  "usage": {"cli:query": {"ok": 2, "errors": {}}},
  "features": {"flags": {"filters": 1}, "aggregations": {"count": 1, "sum": 1}},
  "dialects": {"queries": {"duckdb": 2}},
  "context": {"storage": {"yaml": 2}, "demo": 2},
  "schema": 3,
  "install_id": "9c33a97e-3135-43c8-9319-c088648e38f2",
  "first_query_ok": "2026-12-17",
  "env": {"slayer_version": "2.3.0", "python": "3.13", "os": "linux", "arch": "x86_64", "in_container": false}
}
```

Every value is a version, a word from SLayer's own list, a true or false, a range, a date, a random ID or a count.

## What is never sent

A report never holds:

- SQL, queries, filters or formulas.
- Your data or query results.
- Names of datasets, fields, datasources or memories, or memory text.
- Command or tool arguments.
- Error messages or stack traces.
- File paths, host names or IP addresses.
- Credentials.
- A hash or any other value made from the items above.

A name SLayer does not know is sent as `other`. A user-defined aggregation or transform is sent as `custom`.

## Turn it off

The first rule that matches wins:

| Order | Rule | Result |
|-------|------|--------|
| 1 | `DO_NOT_TRACK` is `1`, `true`, `yes` or `on` | Off. |
| 2 | `SLAYER_USAGE_REPORTING` is `on` or `off` | On or off. |
| 3 | `CI` is set, SLayer is installed in editable mode from a source checkout, or the config directory cannot be written | Off. |
| 4 | You ran `slayer usage-reporting enable` or `disable` | On or off, until you change it. |
| 5 | None of the above | On. |

When reporting is off, SLayer records nothing, writes no file, prints no notice and sends nothing.

## Commands

| Command | What it does |
|---------|--------------|
| `slayer usage-reporting status` | Prints whether reporting is on, the rule that decided it, the install ID and the config file. |
| `slayer usage-reporting show` | Prints the report the next send would contain. It sends nothing. |
| `slayer usage-reporting disable` | Turns reporting off for good. Deletes the install ID, the first-query date and all unsent data. |
| `slayer usage-reporting enable` | Turns reporting on. |

The `slayer usage-reporting` commands are not counted themselves.

## The notice

The first time reporting is on, SLayer prints a one-line notice. It goes to stderr, never stdout, so it never breaks
an MCP client that talks to SLayer over stdio. It is printed again only when the report format gets a new version.

## Report fields

| Field | What it holds |
|-------|---------------|
| `schema` | The report format version. |
| `install_id` | A random UUID made on first use. It is replaced every 11 months. |
| `first_query_ok` | The date of this install ID's first successful query, or `null`. |
| `batch_id` | A random UUID for each send, so the server can drop duplicates. |
| `period` | The first and last date the report covers. Dates only, no times. |
| `env` | SLayer version, Python `major.minor`, OS family, CPU type, whether it runs in a container, installed SLayer extras. |
| `usage` | For each action: the count of successes, and of failures per error kind. See [Actions](#actions). |
| `features` | For each query: counts of the features it uses. See [Query features](#query-features). |
| `dialects` | Queries per database type, and datasources per database type as a [range](#ranges). |
| `context` | For each process: the storage type, the dataset count as a [range](#ranges), and whether the demo was queried. |
| `mcp_clients` | MCP sessions per client, with the client's major version. |
| `mcp_sessions` | MCP sessions, by how many `query` calls succeeded and failed, as [ranges](#ranges). Dry runs do not count. |

### Actions

| Where | Counted by |
|-------|------------|
| CLI | The command, such as `cli:query`. |
| MCP | The tool name, such as `mcp:query`. |
| REST | The route template, such as `rest:/datasets/{name}`. A GraphQL request counts as `/graphql`, or as `/graphql:introspection` when it reads only the schema. |
| Flight SQL | Each query, and each probe: a connection check or catalog read from a client or BI tool. |
| PostgreSQL wire | Each statement, and each probe: a connection check or catalog read from a client or BI tool. |

An error kind is a word from a fixed list, such as `value_error`, `schema_drift` or `http_4xx`.

`first_query_ok` counts a query from MCP, the CLI, REST, GraphQL, Flight SQL or the PostgreSQL wire. Dry runs, probes
and schema-only GraphQL requests do not count.

### Query features

| Group | What is counted |
|-------|-----------------|
| `flags` | Queries with: several stages, query extensions, time dimensions, filters, computed dimensions, a saved query, a set `to_many_handling`, `cast`, `try_cast`, an aggregation `FILTER (WHERE …)`, a list literal. |
| `aggregations` | Each built-in aggregation by name, such as `sum`. User-defined ones count as `custom`. |
| `transforms` | Each built-in transform by name, such as `time_shift`. User-defined ones count as `custom`. |
| `functions` | Each built-in function by name, such as `lower` or `coalesce`. Other functions are not counted. |

### Ranges

| Field | Ranges |
|-------|--------|
| Dataset count | `0`, `1-10`, `11-50`, `51-200`, `200+` |
| Datasources per database type | `0`, `1`, `2-5`, `6+` |
| `query` calls per MCP session | `0`, `1`, `2-5`, `6-20`, `21+` |

Storage is `yaml`, `sqlite` or `other`. MCP clients are Claude Code, Claude Desktop, Cursor, VS Code, Windsurf, Codex,
Zed, Cline, Goose and Continue. Any other client is `other`.

## How and when it is sent

- When a `slayer` command ends, it saves its counts to a local file. It sends nothing then.
- SLayer sends at most one report every 24 hours, with all the counts not sent yet. The first one goes out a day
  after first use at the earliest.
- SLayer sends only while you run it: when a `slayer` command starts, or when a running server counts an action. An
  idle server sends nothing.
- A send does not hold up a command. At exit, SLayer waits for it about one second at most.
- Unsent data stays on disk for a later try, up to about 100 files or 1 MB.
- A failure in usage reporting is ignored. It never changes a command's output or exit code.

A server that is stopped, such as with Ctrl-C or `docker stop`, counts as a successful run.

## Files on your machine

The files live in the platform config directory, not in SLayer's dataset storage:

| Platform | Directory |
|----------|-----------|
| Linux | `$XDG_CONFIG_HOME/slayer`, default `~/.config/slayer` |
| macOS | `~/Library/Application Support/slayer` |
| Windows | `%APPDATA%\slayer` |

| File | What it holds |
|------|---------------|
| `usage-reporting.json` | The on/off setting, the install ID, the first-query date, and when the notice and the last report went out. |
| `usage-reporting-spool/` | Counts not sent yet. |
| Two lock files | They keep the files above intact when several `slayer` commands run at once. |

## Where reports go

Each report goes to PostHog, hosted in the EU, at `https://eu.i.posthog.com/i/v0/e/`. Reports are stored by install
ID, so all of an install's reports can be deleted together.

Your IP address is not in the report. PostHog receives it from the network connection, as any server does. We have
set PostHog to discard it, and each report tells PostHog not to look up a location from it.

`SLAYER_USAGE_REPORTING_ENDPOINT` sends reports to another URL.

## Privacy notice

- **Controller**: Motley AI, the maintainer of SLayer.
- **Purpose**: to learn how SLayer is used, so we can decide what to build next.
- **Processor**: PostHog, hosted in the EU, under a data processing agreement.
- **Retention**: reports are deleted within 12 months. An install ID is used for at most 11 months. After that it is
  deleted, with all its reports.
- **Aggregates**: totals without install IDs are kept but not published. Any future summary hides every figure that
  covers fewer than 10 installs.
- **Your rights**: `slayer usage-reporting status` prints your install ID. Email privacy@motley.ai with it, and its
  reports are deleted, normally within a few days. `slayer usage-reporting disable` stops collection and deletes the
  local ID and unsent data.

## See also

- [CLI reference](cli.md): every `slayer` command.
