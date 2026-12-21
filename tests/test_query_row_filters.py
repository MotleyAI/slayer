"""A query's runtime row filters read a dataset under them wherever the query reads it (a concept query's direct read)."""

from __future__ import annotations

import pytest

from slayer.core.query import SlayerQuery
from tests._dataset_keys_fixtures import BACKENDS, awards, by, contacts, keys_engine, seed_nullable_keys

EMAIL = [["email"]]


@pytest.fixture(params=BACKENDS)
def dialect(request: pytest.FixtureRequest) -> str:
    return request.param


def _query(**body: object) -> SlayerQuery:
    return SlayerQuery.model_validate(body)


async def test_row_filters_restrict_the_population(dialect: str) -> None:
    plain = _query(population="contacts", metrics=["count(contacts.*)"])
    async with keys_engine(dialect, datasets=[contacts(unique_keys=EMAIL)], seed=seed_nullable_keys) as engine:
        unfiltered = await engine.execute(plain)
        filtered = await engine.execute(plain.with_row_filters({"contacts": ["email IS NOT NULL"]}))
    assert [list(r.values()) for r in unfiltered.data] == [[4]]
    assert [list(r.values()) for r in filtered.data] == [[2]]


async def test_row_filters_restrict_a_joined_dataset(dialect: str) -> None:
    """Each award keeps its row; only the filtered contacts are reached."""
    body = _query(population="awards", dimensions=["contacts.city"], metrics=[{"metric": "sum(awards.points)",
                                                                                "alias": "p"}])
    datasets = [contacts(unique_keys=EMAIL), awards()]
    async with keys_engine(dialect, datasets=datasets, seed=seed_nullable_keys) as engine:
        resp = await engine.execute(body.with_row_filters({"contacts": ["city <> 'Rome'"]}))
    assert by(resp, "contacts.city", value="p") == {"Paris": 30.0, None: 120.0}


def test_row_filters_survive_a_copy_and_merge() -> None:
    query = _query(population="contacts").with_row_filters({"contacts": ["a IS NOT NULL"]})
    merged = query.model_copy().with_row_filters({"awards": ["b IS NOT NULL"], "none": []})
    assert merged.row_filters == {"contacts": ("a IS NOT NULL",), "awards": ("b IS NOT NULL",)}
