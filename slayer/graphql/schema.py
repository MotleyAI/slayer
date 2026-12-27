"""The live GraphQL schema of the stored models: built at startup, rebuilt in the background when they change."""

from __future__ import annotations

import asyncio
import logging
import math
import time
import weakref
from typing import Final

from pydantic import BaseModel, Field, InstanceOf

from slayer.core.composite import as_tables
from slayer.core.errors import StoredDocumentLoadError
from slayer.core.granularity import CustomGranularity
from slayer.core.models import DatasourceConfig, SlayerDataset
from slayer.core.semantic_model import ModelScopedMetric
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.graphql.catalog import BuiltSchema, Resolver, SchemaMeta
from slayer.graphql.members import TypeCache, returned_types
from slayer.graphql.names import MemberRules, SkippedName, graphql_names
from slayer.graphql.snapshot import StoredSnapshot
from slayer.graphql.types import build_schema
from slayer.ontology.rewrite import concept_queries_in
from slayer.ontology.use import StoredUse
from slayer.storage.base import StorageBackend

logger = logging.getLogger(__name__)
#: The reason a stored entity that does not load is skipped with.
_FAILED_TO_LOAD: Final = "failed to load"


class StoredDatasets(BaseModel):
    """What a schema is built from: the stored datasources, datasets, custom granularities, model-scoped metrics,
    datasource priority, ontology names and mappings, the ontology use of each datasource with a concept query, and
    the documents that failed to load."""

    datasources: dict[str, DatasourceConfig] = Field(default_factory=dict)
    datasets: dict[str, list[InstanceOf[SlayerDataset]]] = Field(default_factory=dict)
    granularities: dict[str, list[CustomGranularity]] = Field(default_factory=dict)
    model_scoped: dict[str, list[ModelScopedMetric]] = Field(default_factory=dict)
    priority: list[str] = Field(default_factory=list)
    ontologies: list[str] = Field(default_factory=list)
    mappings: list[tuple[str, str]] = Field(default_factory=list)
    uses: dict[str, StoredUse] = Field(default_factory=dict)
    failed: list[SkippedName] = Field(default_factory=list)

    @property
    def database_types(self) -> dict[str, str | None]:
        return {name: config.type for name, config in self.datasources.items()}


async def load_stored(storage: StorageBackend) -> StoredDatasets:
    """Every stored datasource and dataset; a document that does not load is left out and listed."""
    stored = StoredDatasets()
    errors: list[StoredDocumentLoadError] = []
    for datasource in await storage.list_datasources():
        try:
            config = await storage.get_datasource(datasource)
        except ValueError:
            logger.warning("GraphQL schema: datasource %r failed to load", datasource, exc_info=True)
            stored.failed.append(SkippedName(datasource=datasource, kind="datasource", reason=_FAILED_TO_LOAD))
            continue
        loaded, failed = await storage.load_datasets(data_source=datasource)
        stored.datasets[datasource] = as_tables(loaded)
        errors += failed
        stored.granularities[datasource] = [] if config is None else list(config.granularities)
        stored.model_scoped[datasource] = await storage.list_model_scoped_metrics(datasource)
        if config is not None:
            stored.datasources[datasource] = config
    stored.priority = await storage.get_datasource_priority()
    stored.ontologies = await storage.list_ontologies()
    stored.mappings = await storage.list_ontology_mappings()
    for datasource, datasets in stored.datasets.items():
        if any(concept_queries_in(d.source_queries or []) for d in datasets):
            try:
                stored.uses[datasource] = await storage.ontology_use(datasource)
            except Exception:  # its concept queries then fail to plan, as they fail to run
                logger.warning("GraphQL schema: the ontology use of %r failed to load", datasource, exc_info=True)
    stored.failed.extend(dict.fromkeys(entry for error in errors for entry in _load_skips(error)))
    return stored


def _load_skips(error: StoredDocumentLoadError) -> list[SkippedName]:
    """What a load error leaves out of the schema, by its kind."""
    ds = error.data_source
    if ds is None:
        return []
    if error.kind == "semantic_model":
        if not error.datasets:
            return [SkippedName(datasource=ds, member=error.name, kind="semantic_model", reason=_FAILED_TO_LOAD)]
        return [SkippedName(datasource=ds, dataset=name, kind="dataset", reason=_FAILED_TO_LOAD,
                            detail=f"semantic model {error.name!r}") for name in error.datasets]
    if error.kind == "relationship":
        return [SkippedName(datasource=ds, dataset=error.holder, member=error.name, kind="relationship",
                            reason=_FAILED_TO_LOAD)]
    if error.kind == "metric":
        return [SkippedName(datasource=ds, member=error.name, kind="metric", reason=_FAILED_TO_LOAD)]
    return [SkippedName(datasource=ds, dataset=error.name, kind="dataset", reason=_FAILED_TO_LOAD)]


class _BuildState:
    """What one engine's schema builds keep between builds: the last inputs and schema, and the per-dataset names
    and returned types."""

    def __init__(self) -> None:
        self.inputs: StoredDatasets | None = None
        self.built: BuiltSchema | None = None
        self.resolve: Resolver | None = None
        self.rules = MemberRules()
        self.typed = TypeCache()


_STATES: weakref.WeakKeyDictionary[SlayerQueryEngine, _BuildState] = weakref.WeakKeyDictionary()


def _from_stored(stored: StoredDatasets, *, state: _BuildState, resolve: Resolver) -> BuiltSchema:
    """The schema of ``stored``, built on this thread; the last one when its inputs are the same."""
    if state.built is not None and state.resolve is resolve and state.inputs == stored:
        return state.built
    built = asyncio.run(_built_from(stored, state=state, resolve=resolve))
    state.inputs, state.built, state.resolve = stored, built, resolve
    return built


async def _built_from(stored: StoredDatasets, *, state: _BuildState, resolve: Resolver) -> BuiltSchema:
    engine = SlayerQueryEngine(storage=StoredSnapshot(
        datasources=stored.datasources, datasets=stored.datasets, model_scoped=stored.model_scoped,
        priority=stored.priority, ontologies=stored.ontologies, mappings=stored.mappings, uses=stored.uses))
    try:
        names = graphql_names(stored.datasets, data_source_types=stored.database_types, rules=state.rules)
        returned = await returned_types(engine, datasets_by_datasource=stored.datasets, names=names,
                                        database_types=stored.database_types, kept=state.typed)
        return build_schema(datasets_by_datasource=stored.datasets, names=names, returned=returned,
                            granularities=stored.granularities, failed=stored.failed, resolve=resolve)
    finally:
        state.rules.prune()
        state.typed.prune()
        await engine.aclose()
        engine.close()


async def built_schema(engine: SlayerQueryEngine, *, resolve: Resolver) -> BuiltSchema:
    """The schema of ``engine``'s stored models, each metric typed from the value its query returns. The models are
    read here; the rest runs on a worker thread, and unchanged models give the last schema back."""
    stored = await load_stored(engine.storage)
    state = _STATES.setdefault(engine, _BuildState())
    return await asyncio.to_thread(_from_stored, stored, state=state, resolve=resolve)


class SchemaUnavailable(RuntimeError):
    """No schema has been built, and none can be built now; ``retry_after`` is the seconds to the next attempt."""

    def __init__(self, *, retry_after: int) -> None:
        super().__init__("The GraphQL schema could not be built; the server log has the cause.")
        self.retry_after = retry_after


async def _fingerprint(storage: StorageBackend) -> str | None:
    """The storage's change signal; one that cannot be read is unknown."""
    try:
        return await storage.graph_fingerprint()
    except Exception:  # an unreadable fingerprint is unknown, never a failed request
        logger.debug("GraphQL schema: the storage fingerprint could not be read", exc_info=True)
        return None


class LiveSchema:
    """The schema of the stored models. A build that a changed fingerprint starts runs in the background while the
    last schema serves; a failed or unconfirmed build is tried again when the fingerprint changes or the back-off
    passes."""

    def __init__(self, *, engine: SlayerQueryEngine, resolve: Resolver, backoff: float) -> None:
        self._engine = engine
        self._resolve = resolve
        self._backoff = backoff
        self._built: BuiltSchema | None = None
        self._built_for: str | None = None  # the fingerprint the schema was confirmed for
        self._tried: str | None = None  # the fingerprint the last finished build started from
        self._next_try = 0.0  # when an unknown or unchanged fingerprint may be built again
        self._failing = False
        self._task: asyncio.Task[None] | None = None
        self._logged: set[SkippedName] = set()

    def start(self) -> None:
        """Start the first build, on the running event loop."""
        self._task = asyncio.get_running_loop().create_task(self._build())

    async def stop(self) -> None:
        """Cancel the build that is running, if any."""
        task = self._running()
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def wait_built(self) -> None:
        """Wait for the build that is running, if any."""
        task = self._running()
        if task is not None:
            await asyncio.shield(task)

    async def get(self) -> BuiltSchema:
        """The current schema; raises ``SchemaUnavailable`` when none was ever built and none is built now."""
        fingerprint = await _fingerprint(self._engine.storage)
        if self._built is not None and fingerprint is not None and fingerprint == self._built_for:
            return self._built
        task = self._running()
        if task is None and (fingerprint is not None and fingerprint != self._tried
                             or time.monotonic() >= self._next_try):
            task = self._task = asyncio.get_running_loop().create_task(self._build())
        if self._built is None and task is not None:
            await asyncio.shield(task)
        if self._built is None:
            # Rounded to the millisecond first: a float sum's last bit must not round up a whole second.
            raise SchemaUnavailable(retry_after=max(1, math.ceil(round(self._next_try - time.monotonic(), 3))))
        return self._built

    def _running(self) -> asyncio.Task[None] | None:
        """The build running on this event loop, if any."""
        task = self._task
        if task is None or task.done() or task.get_loop() is not asyncio.get_running_loop():
            return None
        return task

    async def _build(self) -> None:
        storage = self._engine.storage
        before = await _fingerprint(storage)
        try:
            built = await built_schema(self._engine, resolve=self._resolve)
        except Exception:
            if not self._failing:
                kept = "the last schema is kept" if self._built is not None else "no schema is available"
                logger.warning("GraphQL schema: build failed; %s", kept, exc_info=True)
            self._failing = True
            self._tried = before
            self._next_try = time.monotonic() + self._backoff
            return
        after = await _fingerprint(storage)
        self._log_new_skips(built.meta)
        self._failing = False
        self._built = built
        self._built_for = before if before is not None and before == after else None
        self._tried = self._built_for  # readings that differ leave the next request to start a new build
        self._next_try = time.monotonic() + self._backoff

    def _log_new_skips(self, meta: SchemaMeta) -> None:
        """Log each skipped name that the previous build did not skip."""
        skipped = set(filter(lambda s: not s.functions, meta.skipped))  # a field a parameter hides stays in the API
        for skip in sorted(skipped - self._logged, key=_log_order):
            logger.warning("GraphQL schema: %s %r skipped; datasource %r, dataset %r; %s: %s", skip.kind,
                           skip.member or skip.dataset or skip.datasource, skip.datasource, skip.dataset, skip.reason,
                           skip.detail)
        self._logged = skipped


def _log_order(skip: SkippedName) -> tuple[str, str, str, str]:
    return skip.datasource, skip.dataset or "", skip.kind, skip.member or ""
