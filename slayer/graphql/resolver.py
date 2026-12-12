"""Running one dataset root field: its query through the runner it is given, its rows shaped as the selection nests."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from typing import Any

from graphql import GraphQLError, GraphQLResolveInfo
from pydantic import BaseModel, ConfigDict, Field

import slayer.core.probes as probes
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.graphql.catalog import DatasetEntry
from slayer.graphql.errors import field_error
from slayer.graphql.settings import GraphQLSettings
from slayer.graphql.translate import in_graphql_terms, selected, shape, translate

QueryRunner = Callable[..., Awaitable[Any]]


class RequestContext(BaseModel):
    """What the root-field resolvers of one request share: the row share of a field without ``limit``, and the
    semaphore that bounds the fields running at a time."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    engine: SlayerQueryEngine
    settings: GraphQLSettings
    run: QueryRunner
    share: int
    running: asyncio.Semaphore
    warnings: dict[str, list[Any]] = Field(default_factory=dict)


def _response_path(info: GraphQLResolveInfo) -> str:
    return ".".join(str(p) for p in info.path.as_list())


async def resolve_field(
    entry: DatasetEntry, *, info: GraphQLResolveInfo, arguments: dict[str, Any],
) -> list[dict[str, Any]]:
    """One dataset root field run as one query inside its root-field probe, its rows shaped as the selection nests."""
    context: RequestContext = info.context
    async with context.running:
        return await _probed(entry, info=info, arguments=arguments)


async def _probed(entry: DatasetEntry, *, info: GraphQLResolveInfo, arguments: dict[str, Any]) -> list[dict[str, Any]]:
    failure: GraphQLError | None = None
    at = _response_path(info)
    names: dict[str, str] = {}
    alias = info.field_nodes[0].alias
    with probes.scope(name="graphql.root_field", attributes={"graphql.root_field.path": entry.path}) as field_probe:
        if field_probe.active and alias is not None:  # the adapter exports it only with the content capture
            field_probe.set({"graphql.root_field.alias": alias.value})
        try:
            return await _run_field(entry, info=info, arguments=arguments, names=names)
        except Exception as exc:
            failure = field_error(exc, at=at, terms=lambda text: in_graphql_terms(text, names=names))
            failure.__cause__ = exc
            field_probe.set({"error.type": str((failure.extensions or {}).get("code", "INTERNAL"))})
    raise failure  # outside the probe, so the root-field span keeps the error code as its error.type


async def _run_field(
    entry: DatasetEntry, *, info: GraphQLResolveInfo, arguments: dict[str, Any], names: dict[str, str],
) -> list[dict[str, Any]]:
    """One root field's query; without a ``limit`` it runs capped at the field's share of the row budget. ``names``
    receives the GraphQL wording of the query's names as soon as the query is built."""
    context: RequestContext = info.context
    limit = arguments.get("limit")
    selection = selected(info)
    translated = translate(
        entry, selection=selection, where=arguments.get("where"), order_by=arguments.get("orderBy"),
        limit=limit, offset=arguments.get("offset"), time_zone=arguments.get("timeZone"),
    )
    names.update(translated.names)
    run = await context.run(engine=context.engine, body=translated.query, variables=translated.variables,
                            data_source=entry.datasource, cap=context.share if limit is None else None)
    field_probe = probes.current()
    if field_probe.active:
        field_probe.set({"graphql.root_field.query": run.query.model_dump_json(exclude_none=True,
                                                                               exclude_defaults=True)})
    result = run.result
    warnings = [in_graphql_terms(w.model_dump(mode="json"), names=names) for w in result.warnings]
    if warnings:
        context.warnings[_response_path(info)] = warnings
    return shape(list(result.data or []), columns=translated.columns, objects=selection.objects)
