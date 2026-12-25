# Connect your team's agents to your data

In this tutorial, you put a semantic layer over your database and share it with your whole team. At the end, every
teammate's agent answers questions with the same definitions, from one server.

You keep the semantic layer in a git repository and change it on your computer. The server reads the main branch and
never changes it.

![You change the models on your computer, the server serves the main branch read-only, and your team's agents query the server.](../images/slayer-team-setup.png)

## 1. Install SLayer and connect your database

To install SLayer, you need [uv](https://docs.astral.sh/uv/getting-started/installation/).

SLayer supports most databases and comes with a driver for each. For example, here's how you install it for Postgres:

```bash
uv tool install 'motley-slayer[postgres]'
```

See the right way to install for your database here: [Database support](../database-support.md).

Create a database user that can only read. For Postgres, run this as an admin:

```sql
CREATE ROLE slayer_ro LOGIN PASSWORD 'choose-one';
GRANT CONNECT ON DATABASE analytics TO slayer_ro;
GRANT USAGE ON SCHEMA public TO slayer_ro;
GRANT SELECT ON public.orders, public.products, public.customers TO slayer_ro;  -- only the approved tables
ALTER ROLE slayer_ro SET default_transaction_read_only = on;
```

Name each table that agents may read, and leave out the tables with personal data. Repeat the `USAGE` and `SELECT`
lines for each schema.

If every table in a schema is safe for agents, you can grant the whole schema, now and later:

```sql
GRANT SELECT ON ALL TABLES IN SCHEMA public TO slayer_ro;
ALTER DEFAULT PRIVILEGES FOR ROLE app_owner IN SCHEMA public GRANT SELECT ON TABLES TO slayer_ro;
```

Default privileges apply only to tables that the named role creates. Replace `app_owner` with the role that creates
your tables, such as the one your migrations run as, and repeat the line for each such role.

Decide where to store the models. We recommend a git repository: an existing one where you keep data configs, or a
new one. Go into it, and set the `SLAYER_STORAGE` environment variable to a folder inside it. Then add the datasource
to SLayer:

```bash
git init analytics-layer && cd analytics-layer   # or cd into an existing repo
export SLAYER_STORAGE="$PWD/slayer_data"
export DB_PASSWORD='your-password'
slayer datasources create 'postgresql://slayer_ro:${DB_PASSWORD}@db.internal/analytics' --name warehouse --ingest
```

Keep the single quotes. SLayer saves `${DB_PASSWORD}` as written and reads the variable when it connects, so the
password never lands in the repo.

Without `--schema`, ingestion reads the default schema (`public` on Postgres). If your tables are in other schemas,
add `--schema sales,crm`, or `--all-schemas`. Ingest related schemas in one run: a foreign key becomes a relationship
only when both of its tables are ingested in the same run.

`--ingest` will auto-create a dataset for each table and a field for each column, so the first version of the semantic layer will basically be a mirror of the database schema. If you'd rather start with no datasets, omit it. With it, the output looks like this:

```text
Created datasource 'warehouse' (postgres).
Created: customers (3 fields)
Created: orders (5 fields)
```

Now run a test query on one of the tables (change `orders` to any table name from your database):

```bash
slayer query '{"population": "orders", "metrics": ["count(orders.*)"]}'
```

## 2. Improve the layer with your agent

Now you need to prepare the data for querying. If you used `--ingest`, the semantic layer is technically already usable. But with real data, in any case, you need to make sure it contains the metrics and relevant context before letting agents query it.

While you can just edit your models directly as code, we suggest you connect your agent to SLayer via MCP. For example, here's Claude Code with a local (stdio) SLayer MCP:

```bash
claude mcp add slayer-dev -- slayer mcp --storage "$SLAYER_STORAGE"
```

Note that if you use a local MCP like this, you should start the agent in a shell where `$DB_PASSWORD` is set.

See the right way to connect your agent in [Getting started (MCP)](../getting-started/mcp.md).

SLayer provides an agent skill for setting up the first version of the semantic layer: [`slayer-bootstrap`](https://github.com/MotleyAI/slayer/blob/main/skills/slayer-bootstrap/SKILL.md). It guides you through your data setup, gathers all the context you have, and drafts the relevant metrics and memories.

To install it in Claude Code, with the `slayer-maintenance` skill, run these two commands inside Claude Code:

```text
/plugin marketplace add MotleyAI/slayer
/plugin install slayer@slayer
```

Then ask: "Set up my semantic layer". Other agents can use the same files: copy the
[skills](https://github.com/MotleyAI/slayer/tree/main/skills) folders into the agent's skills folder, such as
`.claude/skills/` in your repo.

Or you can just ask your agent things like:

> Add a metric `completed_revenue` to orders: the sum of amount for completed orders.

Before the first commit, update your `.gitignore`, so SLayer's local files stay out of the repo:

```text
embeddings.db
.staging/
memories.lock
.write.lock
.journal.json
```

After making changes, commit and push the models.

## 3. Run the MCP server

!!! warning

    The server has no login. Anyone who can reach port 5143 can query your data, so the network has to keep everyone else out.

    - **You have a VPN or a private cloud network:** run the server on a host inside it, and check that port 5143 is not open to the internet.
    - **You don't:** a mesh VPN such as [Tailscale](https://tailscale.com/) is the quickest route. Install it on the server host and on each teammate's machine, then use the host's Tailscale name in the URLs of step 4.

    By default the server listens on `127.0.0.1`, so only its own host reaches it. `--host` opens it to others. If
    the host also has a public address, pass the private one, so the server does not listen on the public interface.

On the server host:

```bash
uv tool install 'motley-slayer[postgres]'  # or whatever driver you need
git clone <your-repo-url> && cd <repo-dir>
export DB_PASSWORD='your-password'
slayer serve --read-only-storage --storage ./slayer_data --host <private-address>
```

`<private-address>` is the host's address on your private network or its Tailscale address. `--host 0.0.0.0` listens
on every interface. Without `--host`, only the server host itself can connect.

Check it from a teammate's machine:

```bash
curl http://<private-address>:5143/health
```

It returns `{"status": "ok"}`. The MCP endpoint is `http://<private-address>:5143/mcp`. To keep the server running,
use systemd or `docker run`.

`--read-only-storage` means editing tools are not available to connecting agents, and in this mode SLayer will never write anything to the models. Agents can only search, inspect and query the semantic layer. They can't save memories on the server either: add those on your side and push them.

When you change the models later, push them and run `git pull` on the server. The running server picks up the changes on the next query, no restart needed.

## 4. Connect other agents

Now all you need for an agent to query your data is to add the MCP server to it. For example, in Claude Code:

```bash
claude mcp add --transport http slayer http://slayer.internal:5143/mcp
```

Claude Desktop, ChatGPT desktop and Cursor each connect in their own way. The steps are in the docs: [Connect each agent to a shared server](../reference/mcp.md#connect-each-agent-to-a-shared-server).

Then your teammates ask their agent a question about the data. The agent searches the models and memories, inspects the datasets it needs, and runs a query.

The same server also doubles as a REST API, so you or your agents can build apps querying the same semantic layer:

!!! note "Illustrative schema"
    `orders` and `customers` stand for your own tables.

```bash
curl -s -X POST http://slayer.internal:5143/query \
  -H 'Content-Type: application/json' \
  -d '{"population": "orders", "metrics": ["orders.completed_revenue"], "dimensions": ["customers.region"]}'
```

A SQL API is also available for connecting BI tools. It runs as a separate server: see [`slayer pg-serve`](../getting-started/sql-interfaces.md).

## What's next

- [Datasets](../concepts/datasets.md) and [Queries](../concepts/queries.md): what you can define, and what agents can ask.
- [Memories](../concepts/memories.md): the context agents find next to your data.
- [`slayer-maintenance`](https://github.com/MotleyAI/slayer/blob/main/skills/slayer-maintenance/SKILL.md): a skill that keeps the layer up to date when your database changes.
