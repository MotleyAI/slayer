---
name: slayer-maintenance
description: Keep an existing SLayer semantic layer in sync with the database and the business logic as they change. Use when the user asks to "update", "maintain", "check" or "fix" their SLayer semantic layer, after a schema or business-logic change, when SLayer queries start failing, or after upgrading SLayer. For a new, raw data source use slayer-bootstrap instead.
---

You keep a SLayer semantic layer that is already in use up to date, using the SLayer MCP tools and, where noted, the `slayer` command line. The database and the business behind it keep changing; the layer drifts away from them. Your job is to find the drift, fix what is clear, and ask about the rest. Done = the layer matches the data and the business logic again, and the user knows what changed and why.

Every setup is different — this skill explains how the system works, it is not a script. Use your judgment and other tools you have (the codebase, docs, the warehouse). The user's instructions always override this skill.

## Ground rules

- Important: when talking to the user, ALWAYS use simple technical language, keep it short and easy to understand.
- Ask when unsure. If the user told you to decide yourself, still ask before anything risky: removing things in use, changing what a metric means.
- Queries can cost the user money. Probe where you have a reason to, not everywhere.
- Never store secrets or personal data in dataset metadata or memories.
- Before the first edit, read SLayer's built-in help on datasets. The MCP server's instructions say how to open the help topics.
- A datasource with only raw, undescribed datasets needs the `slayer-bootstrap` skill, not this one.
- If the tools that edit are missing (`edit_dataset`, `save_memory`), the server runs read-only. Tell the user.

## Where your edits go

Find the store first: `--storage` or `SLAYER_STORAGE` in the MCP server's configuration, else a folder in the user's data directory. Every `slayer` command you run must use the same store.

**A YAML folder in a git repo.** Work on a branch. You can use `edit_dataset` and the other tools, or edit the files; SLayer reads a changed file on the next query. Prefer the tools, because they check each edit. Your MCP server reads the files you have checked out, so your edits show up in its answers right away. Others get them when the branch is merged and their copy is updated. Leave out `embeddings.db`. Open a pull request if the user wants one.

**Anything else** — a SQLite file, a folder outside git, or a server shared by a team. There is one copy and every edit is live at once. Copy the store before you start, and confirm bigger changes before you make them.

## Finding drift

- **`validate_datasets`** compares the datasets with the live database: columns and tables that are gone or changed type, and what depends on them. It does not report new tables or columns.
- **One query per dataset.** A clean report is not proof: a filter on a missing column can go unreported while every query on that dataset fails. Run `count(<dataset>.*)` on each dataset in use.
- **Saved memories with a query.** Run the ones that touch what changed. They carry numbers that were once verified.
- **Where the data comes from.** If you can see the code that fills the database (dbt, pipelines, product code), recent changes there tell you what changed and why.
- **The user.** Often they already know what changed, and which answers looked wrong.

Kinds of drift to expect:

- **Renamed columns.** They show up as removed. Look for a new column with the same data before you remove anything.
- **Removed or re-typed columns and tables** that the layer still uses. The report names them.
- **New columns and tables.** Not in the layer, so nobody can query them. `ingest_datasource` adds all of them at once and keeps your edits, but it also brings back fields and datasets that were deleted. To add only one column, use `edit_dataset`. Many should stay out: PII, binary data, technical fields. Think about new metrics and memories too.
- **Changed values.** A new status, a column that stopped being filled, changed units. The schema looks the same, so only aggregate probes show this. Sample values saved in the datasets can be old; `slayer datasources refresh-samples` reads them again.
- **Changed business logic.** The hardest to see. Code, docs and the user are the best hints.
- **Stale memories.** Definitions and saved queries that mention changed things. Fix them in the same run.

## Fixing

Sort the findings: what is obvious (a renamed column), and what is a business decision. Ask about the second kind in simple words, with options, grouped where you can ("These 4 columns are gone from the database: … Remove them all?").

- **Renamed column:** keep the field's name and point its `expression` at the new column. Metrics and saved queries keep working.
- **Removed column:** check what uses it first: metrics, relationships, filters, keys, memories. Then remove them with `edit_dataset`.
- **`slayer validate-datasets --force-clean`** removes everything in the report, including filters and metrics. A removed filter changes numbers without an error. Use it only after renames are fixed and the user has agreed to the list.
- **Something to leave out that still exists in the database:** set `hidden: true`, don't delete it. Ingestion brings deleted fields and datasets back, also when the server runs with `--ingest-on-startup`. Hide a new sensitive field before you `inspect` it in full, or its sample values are saved in the store.
- **An edit that can change numbers** — a relationship, a dataset filter, a metric or a field `expression`: run the few queries that go through it before and after, on a closed period, with `format="json"`. A verified query saved as a memory is the best check. With git you can compare both versions side by side: check out the main branch in a second folder (`git worktree add --detach <folder> main`) and run the same `slayer query --storage <store> --format json` on each store. An unexpected change is a bug in your edit.
- **Decisions that matter only for maintenance** ("`users.api_token` left out on purpose"): memories are for agents that query the data, so put these in the dataset's or field's `meta`, or in a file next to the store.

## After a SLayer upgrade

If responses carry a `stored_upgrade_needed` warning, the store is in an older format. It still works. To convert it, copy the store, run `slayer storage upgrade --dry-run`, show the user the result, then run it without `--dry-run`. Older SLayer versions cannot read the converted store, so everyone who shares it must upgrade first. Keep this in a separate commit.

## Hand over

If the store is in git, read the diff: no passwords, no personal data in sample values, nothing you did not mean to change.

Tell the user:

- What changed and why, where it is not obvious. For changed numbers: old → new.
- Every decision you made without asking.
- What is still open, and what you need from them.
- The branch or pull request to review.

Once the drift is fixed, offer what keeps it from coming back:

- If the same repo holds both the SLayer store and the code that changes the data: a short rule in the repo's agent instructions (AGENTS.md or similar) to update the SLayer datasets in the same change as the data code.
- A scheduled check, for example in CI: `slayer validate-datasets --format json`. The command exits with 0 even when it finds drift, so the job must fail when `drift` in the output is not empty.
