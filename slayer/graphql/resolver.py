"""Dataset root fields in three steps: each translated on a worker thread, run on the event loop through the runner it
is given, then answered from what the run kept, its rows shaped as the selection nests."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping
from typing import Any

from graphql import GraphQLError, GraphQLResolveInfo
from pydantic import BaseModel, ConfigDict, Field

import slayer.core.probes as probes
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.graphql.catalog import Call, DatasetEntry
from slayer.graphql.errors import field_error
from slayer.graphql.selection import Fragments, Path, RootField
from slayer.graphql.settings import GraphQLSettings
from slayer.graphql.translate import Selected, Translated, in_graphql_terms, selected, shape, translate

QueryRunner = Callable[..., Awaitable[Any]]


class FieldPlan(BaseModel):
    """One dataset root field as translated: its entry, response path and alias, and its query, or why it has none."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    entry: DatasetEntry
    path: Path
    alias: str | None
    limit: int | None
    selection: Selected
    translated: Translated | None = None
    failure: Exception | None = None

    @property
    def at(self) -> str:
        return ".".join(self.path)


def planned_field(
    entry: DatasetEntry, *, path: Path, root: RootField, arguments: Mapping[str, Any], fragments: Fragments,
    variables: Mapping[str, Any],
) -> FieldPlan:
    """The plan of one root field, merged nodes and coerced arguments read; a refused translation is kept."""
    selection = selected(root.nodes, fragments=fragments, variables=variables)
    alias = root.nodes[0].alias
    plan = FieldPlan(entry=entry, path=path, alias=alias.value if alias is not None else None,
                     limit=arguments.get("limit"), selection=selection)
    try:
        plan.translated = translate(
            entry, selection=selection, where=arguments.get("where"), order_by=arguments.get("orderBy"),
            limit=plan.limit, offset=arguments.get("offset"), time_zone=arguments.get("timeZone"),
            variables=arguments.get("variables"))
    except Exception as exc:  # answered as the field's error once the fields run
        plan.failure = exc
    return plan


class FieldOutcome(BaseModel):
    """What one root field's run kept: its rows or its error, and its warnings."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    plan: FieldPlan
    rows: list[dict[str, Any]] = Field(default_factory=list)
    error: GraphQLError | None = None
    warnings: list[Any] = Field(default_factory=list)


class RequestRun(BaseModel):
    """One request's root-field outcomes by response path, as the executor reads them."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    outcomes: dict[Path, FieldOutcome] = Field(default_factory=dict)

    @property
    def warnings(self) -> dict[str, list[Any]]:
        """Each root field's warnings by its response path joined with ``.``."""
        return {o.plan.at: o.warnings for o in self.outcomes.values() if o.warnings}


async def run_fields(
    plans: list[FieldPlan], *, engine: SlayerQueryEngine, settings: GraphQLSettings, run: QueryRunner, share: int,
) -> RequestRun:
    """Every planned root field run, at most ``max_concurrent_fields`` at a time; a field without ``limit`` is capped
    at ``share`` rows."""
    running = asyncio.Semaphore(settings.max_concurrent_fields)

    async def one(plan: FieldPlan) -> FieldOutcome:
        async with running:
            return await _probed(plan, engine=engine, run=run, share=share)

    outcomes = await asyncio.gather(*(one(plan) for plan in plans))
    return RequestRun(outcomes={o.plan.path: o for o in outcomes})


async def _probed(plan: FieldPlan, *, engine: SlayerQueryEngine, run: QueryRunner, share: int) -> FieldOutcome:
    """One root field's query inside its root-field probe."""
    outcome = FieldOutcome(plan=plan)
    names = plan.translated.names if plan.translated is not None else {}
    with probes.scope(name="graphql.root_field",
                      attributes={"graphql.root_field.path": plan.entry.path}) as field_probe:
        if field_probe.active and plan.alias is not None:  # the adapter exports it only with the content capture
            field_probe.set({"graphql.root_field.alias": plan.alias})
        try:
            if plan.translated is None:
                raise plan.failure or RuntimeError("the root field has no query")
            await _run_field(plan.translated, plan=plan, outcome=outcome, engine=engine, run=run, share=share)
        except Exception as exc:
            error = field_error(exc, at=plan.at, terms=lambda text: in_graphql_terms(text, names=names))
            error.__cause__ = exc
            outcome.error = error
            field_probe.set({"error.type": str((error.extensions or {}).get("code", "INTERNAL"))})
    return outcome


async def _run_field(
    translated: Translated, *, plan: FieldPlan, outcome: FieldOutcome, engine: SlayerQueryEngine, run: QueryRunner,
    share: int,
) -> None:
    """One root field's query; without a ``limit`` it runs capped at the field's share of the row budget."""
    done = await run(engine=engine, body=translated.query, variables=translated.variables,
                     data_source=plan.entry.datasource, cap=share if plan.limit is None else None)
    field_probe = probes.current()
    if field_probe.active:
        field_probe.set({"graphql.root_field.query": done.query.model_dump_json(exclude_none=True,
                                                                                exclude_defaults=True)})
    result = done.result
    outcome.warnings = [in_graphql_terms(w.model_dump(mode="json"), names=translated.names) for w in result.warnings]
    outcome.rows = list(result.data or [])


def resolve_field(
    entry: DatasetEntry, *, info: GraphQLResolveInfo, arguments: dict[str, Any],
) -> list[dict[str | Call, Any]]:
    """A dataset root field answered from its kept run: its error raised, or its rows shaped."""
    del entry, arguments  # the kept run already reflects both
    request: RequestRun = info.context
    outcome = request.outcomes[tuple(str(p) for p in info.path.as_list())]
    translated = outcome.plan.translated
    if outcome.error is not None or translated is None:
        raise outcome.error or GraphQLError("Internal error.")
    return shape(outcome.rows, columns=translated.columns, objects=outcome.plan.selection.objects)
