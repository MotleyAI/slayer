"""Concept queries rewritten before anything else reads them, from the caller's view of the mappings
(``ontologies/concept-queries`` › A concept query is rewritten into an ordinary query)."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from slayer.core.errors import (
    ConceptQueryError, ConceptQueryReason, PopulationErrorReason, PopulationInferenceError,
)
from slayer.core.models import SlayerDataset
from slayer.core.query import SetQuery, SlayerQuery
from slayer.ontology.names import identifier_key
from slayer.ontology.readable import readable
from slayer.ontology.rewrite import concept_queries_in, rewrite_concept_queries
from slayer.storage.base import StorageBackend

Entry = SlayerQuery | SetQuery


async def concept_data_source(entries: Sequence[Any], *, storage: StorageBackend, data_source: str | None) -> str:
    """The datasource ``entries``' concept queries read: ``data_source``, else the one whose mappings read every
    ontology they name."""
    if data_source is not None:
        return data_source
    names = sorted({e.ontology for e in entries if isinstance(e, SlayerQuery) and e.ontology})
    found: list[str] = []
    for ds in sorted({ds for ds, _ in await storage.list_ontology_mappings()}):
        use = await storage.ontology_use(ds)
        if all(readable(use, n) is not None for n in names):
            found.append(ds)
    if len(found) == 1:
        return found[0]
    if found:
        raise PopulationInferenceError(PopulationErrorReason.AMBIGUOUS_DATASOURCE, datasources=found)
    stored = await storage.list_ontologies()
    for name in names:
        if stored_ontology_name(stored, name) is None:
            raise ConceptQueryError(reason=ConceptQueryReason.UNKNOWN_ONTOLOGY, subject=name, candidates=stored)
    raise ConceptQueryError(reason=ConceptQueryReason.NO_MAPPING, subject=names[0],
                            detail="no datasource holds a mapping that reads it")


def stored_ontology_name(stored: Sequence[str], name: str) -> str | None:
    """The stored ontology ``name`` names, as Ossie compares identifiers."""
    return next((n for n in stored if identifier_key(n) == identifier_key(name)), None)


async def rewritten(entries: Sequence[Any], *, storage: StorageBackend,
                    data_source: str | None) -> tuple[list[Any], str | None]:
    """``entries`` with their concept queries rewritten, and the datasource they read (``data_source`` when none
    is a concept query)."""
    if not concept_queries_in(entries):
        return list(entries), data_source
    ds = await concept_data_source(entries, storage=storage, data_source=data_source)
    return rewrite_concept_queries(list(entries), use=await storage.ontology_use(ds)), ds


async def read_dataset(dataset: SlayerDataset, *, storage: StorageBackend) -> SlayerDataset:
    """A stored query-backed ``dataset`` with its concept queries rewritten, as it is read for a query."""
    if not concept_queries_in(dataset.source_queries or []):
        return dataset
    stages, _ = await rewritten(list(dataset.source_queries or []), storage=storage,
                                data_source=dataset.data_source or None)
    return dataset.model_copy(update={"source_queries": stages})
