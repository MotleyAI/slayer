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

Once installed, decide where you want to store the models. We recommend a git repository: it may be an existing one where you already store data configs, or a new one. Run every command in this tutorial from the root of that repository. The models go in its `slayer_data` folder.

```bash
git init analytics-layer && cd analytics-layer  # or cd into your existing repository
```

Create a read-only user in the DB, with access to the tables you want to connect to. In Postgres, grant the tables you approve by name:

```sql
CREATE ROLE slayer_ro LOGIN PASSWORD 'your-password';
GRANT CONNECT ON DATABASE analytics TO slayer_ro;
GRANT USAGE ON SCHEMA public TO slayer_ro;
GRANT SELECT ON public.orders, public.customers TO slayer_ro;
-- Optional: also grant the tables <owner> creates in this schema later.
ALTER DEFAULT PRIVILEGES FOR ROLE <owner> IN SCHEMA public GRANT SELECT ON TABLES TO slayer_ro;
```

`<owner>` is the role that creates your tables, such as the one your ETL tool connects as. Leave the last line out to approve each new table yourself.

Then add the datasource to SLayer:

```bash
export SLAYER_STORAGE="$PWD/slayer_data"
export DB_PASSWORD='your-password'
slayer datasources create 'postgresql://slayer_ro:${DB_PASSWORD}@db.internal/analytics' --name warehouse --ingest
```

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

SLayer provides an agent skill for setting up the first version of the semantic layer: [`slayer-bootstrap`](https://github.com/MotleyAI/slayer/blob/main/skills/slayer-bootstrap/SKILL.md). It guides you through your data setup, gathers all the context you have, and drafts the relevant metrics and memories. In Claude Code, install it with these two commands:

```text
/plugin marketplace add MotleyAI/slayer
/plugin install slayer@slayer
```

For other agents, copy the [`skills/`](https://github.com/MotleyAI/slayer/tree/main/skills) folder into the folder your agent reads skills from.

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

On the server host, run the server on the host's private address. Without `--host`, only the host itself can reach it.

```bash
uv tool install 'motley-slayer[postgres]'  # or whatever driver you need
git clone <your-repo-url> && cd <repo-dir>
export DB_PASSWORD='your-password'
slayer serve --read-only-storage --storage ./slayer_data --host <private-address>
```

From a teammate's machine, check that the server answers:

```bash
curl http://<private-address>:5143/health
# {"status":"ok"}
```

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
