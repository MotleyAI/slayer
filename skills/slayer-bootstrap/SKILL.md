---
name: slayer-bootstrap
description: Set up a SLayer semantic layer for a data source, from any starting point — an unconnected database, raw auto-ingested datasets, existing dbt/Cube/LookML/BI metadata, docs, or just questions in the user's head. Use when the user asks to "set up", "bootstrap" or "curate" their SLayer semantic layer, or when the SLayer store holds only raw un-described datasets. To keep a layer that is already in use up to date, use slayer-maintenance instead.
---

You turn a raw or partly set up SLayer store into a curated, verified semantic layer, using the SLayer MCP tools and, where noted, the `slayer` command line. The core of the work is a **target question set**: a prioritized list of questions business users need answered. Done = every question can be answered via `query`, and the user has confirmed the numbers.

Every setup is different — the steps below are a guide, not a script. Use your judgment. Ask the user when anything is unclear. The user's instructions always override this skill.

## Ground rules

- Important: when talking to the user, ALWAYS use simple technical language, keep it short and easy to understand.
- Never store secrets or personal data in dataset metadata or memories. Keep structure and definitions, not raw values.
- Before the first edit, read SLayer's built-in help on datasets and workflow. The MCP server's instructions say how to open the help topics. Don't guess syntax from other tools or older SLayer versions.
- For long runs, keep working notes in a file outside the store so a later session can resume. Memories are for the agents that query the data, not for your notes.

## 1 — Check the ground

- **Is SLayer connected?** If you have no SLayer tools, set it up with the user first: https://docs.motley.ai/slayer/getting-started/
- **Which store?** The store holds the datasets and memories. The MCP server and every `slayer` command must use the same one (`--storage` or `SLAYER_STORAGE`), or you edit one and query another. The default is a folder in the user's data directory, outside any project. Suggest a YAML folder in a git repo, so that changes can be reviewed. If the store is in git, work on a branch.
- **Is the database connected?** Check `list_datasources`. If it is not, connect it with `create_datasource`:
  - Pass the password as `${DB_PASSWORD}`, never as text: a password you type in is saved as is. The variable must be set where the MCP server starts. Don't ask the user to paste a password into the chat.
  - It creates a dataset for every table at once. For a big or sensitive database pass `auto_ingest=false`, look at the tables with `describe_datasource`, then run `ingest_datasource` with `include_tables`.

## 2 — Gather

Remember everything you know about the user's business. Based on what you know, determine what context would be helpful for setting up the semantic layer and ask the user for it. For example, you can render a form so the user can select which context they have, and then find or query for each.

Here is what is usually helpful:

- **Question set** — prioritized questions business users should be able to ask. Good prompts: "Forward the last questions your team asked about the data"; "Which dashboard do you check weekly?"
- **Golden numbers** — a few numbers the user trusts, each with its source and time period: dashboard screenshots, a Stripe or accounting export, an investor update, a SQL snippet someone runs by hand. Prefer closed periods ("June invoiced volume" never changes). Rough values are fine ("~500 merchants, under 600 for sure"). Zero golden numbers is also fine — verification then falls back to recognition. Sometimes the user has none (from-scratch setup) – rely on common sense then.
- **Evidence** — existing definitions: dbt/MetricFlow, Cube, LookML, BI exports or screenshots, docs, warehouse query logs (the most-run queries show the real joins, filters, and aggregations). If you work in the user's codebase, look there first: the code that writes the data explains it best. Rely on common sense if there is nothing.
- **Constraints** — PII/sensitive tables to exclude, test-data conventions, soft deletes, timezone, fiscal calendar, filters that must always apply.

**Import what can be imported.** `slayer import-dbt`, `import-cube` and `import-osi` turn a dbt semantic layer, a Cube project or an Ossie document into datasets. Run the import before you edit anything, because it can replace datasets of the same name. Then work through its report: it lists what did not convert. Imported metrics still need checking in step 4. Other formats, such as LookML, are evidence to read.

**Deal with sensitive columns before you look at the data.** `inspect` with `compact=false` reads sample values and saves them in the store, so personal data can end up in git.

- Set `hidden: true` on sensitive fields first. SLayer then takes no samples of them, and agents don't see them in listings.
- Hidden is not protected: a query that names the field still returns it. If the data must stay out of reach, the database user SLayer connects with should not be able to read it. Tell the user this.
- Hiding a field does not remove samples that are already saved. To clear them, remove the field and add it back hidden, with its `datatype`, in one `edit_dataset` call.

Then probe the data the question set touches (`inspect`, aggregate `query` probes). Check what the evidence says against what the data shows: declared vs actual enum values, null rates, test rows, missing relationships. Foreign keys become relationships by themselves; views and databases without foreign keys get none. For sensitive columns, use aggregate probes only, never row samples. Don't ask about column meanings upfront — collect those questions during the build and ask them in batches ("While building `invoices`: data shows status VOID (~3%) besides PAID/ISSUED — what is it?").

## 3 — Confirm definitions

Metric definitions are business decisions. When the evidence defines a metric clearly, build it — no approval needed. Ask only when sources disagree, a metric has several possible definitions, or you made up the definition yourself. In that case, compute the numbers for each option and let the user pick: "Active subscriptions: 445 if status='active' (excl. test merchants); 512 if past_due is included — which?" Save each settled definition as a memory linked to the relevant datasets: the definition, where it came from (which file, or who confirmed it and when), and what was rejected.

## 4 — Build and verify loop

Edit the datasets with `edit_dataset`. Put each kind of knowledge where agents will find it:

| Knowledge | Where |
|---|---|
| What a dataset, field or metric means | `description` |
| How to use it, other names people call it | `ai_context`: `instructions`, `synonyms` |
| A calculation people ask for by name | a metric; on the semantic model (`edit_semantic_model`) if it combines several datasets |
| Rows that must never count (test data, soft deletes) | dataset filters |
| Raw values in the wrong unit, such as cents | a field with an `expression` |
| Time zone, fiscal year | the datasource (`edit_datasource`) |
| Technical and unused fields | `hidden: true` |
| Why a definition is what it is, verified example queries | memories |

Then run each question and check the numbers. Use `format="json"`: the default output rounds (`248K`). Cheapest checks first:

1. **Derived checks** (free): count the rows by the flag before you add a filter, and compare with `count(orders.*)` after, so the totals add up exactly; sum of parts = total. If the parts add up to more than the total, look for an `associated` warning: an order with two product types counts under both, and that is expected.
2. **Golden numbers**: the result must match within tolerance. Watch the period and timezone.
3. **No golden number** → recognition: compute the likely variants, show the numbers, let the user pick the one they recognize.

On mismatch, check: test data · soft deletes · timezone/date boundary · currency/units · status filters · timing basis (created vs paid) · gross vs net · a relationship on the wrong columns. **Fix the layer (filters, definitions), not the query.**

Gotchas:

- Run a query after every edit to a filter, relationship or `expression`. SLayer saves a filter on a column that does not exist with only a warning, and then every query on that dataset fails.
- SLayer does not double count across relationships unless it is told wrong. Set `primary_key`, `unique_keys` and `cardinality` only to what the data shows, and never add `trusted` to a relationship to make a number fit.
- Hide what you leave out; don't delete it. A later ingestion brings deleted fields and datasets back, and adds the tables you skipped. A server started with `--ingest-on-startup` ingests at every start.

Save each verified key query as a memory with the query attached. It becomes a worked example for consumer agents:

```json
{
  "learning": "Monthly invoiced volume. Verified vs Stripe June 2026 ($1.24M, within 1%; diff = refund timing) by Jane, 2026-08-02.",
  "linked_entities": {
    "metrics": ["invoices.invoiced_volume"],
    "time_dimensions": [{"field": "invoices.issued_at", "granularity": "month"}]
  },
  "description": "Monthly invoiced volume"
}
```

## 5 — Hand over

If the store is in git, read the diff first: no passwords, no personal data in sample values, and leave out `embeddings.db`. Commit only if the user wants you to.

Tell the user:

- What was built.
- Each key number and how it was verified. Never present a recognition-only number as verified against an external source.
- The gaps: questions that cannot be answered, why, and the next step (e.g. "entitlement usage: not in DB, API-only — needs ingestion").
- Who can change it: agents that only ask questions can use a server started with `--read-only-storage`.
- Maintenance: when the database or the business logic changes, the `slayer-maintenance` skill brings the layer back in sync.
