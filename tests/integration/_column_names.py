"""Live column-name scenarios on Oracle and Snowflake (spec: models/field-expressions, models/schema-drift)."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from slayer.core.models import DatasourceConfig, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.live_schema.schema_drift import EditDatasetDelete
from slayer.storage.yaml_storage import YAMLStorage
from tests._engine_helpers import owned_query_engine
from tests.integration._dollar_names import drift, ingest, new_storage

TWIN, LONE, DROP, TARGET, KEYED, ADD = "cn_twin", "cn_lone", "cn_drop", "cn_target", "cn_keyed", "cn_add"

#: Each table's rows; values tell which live column a query read.
_ROWS = {
    TWIN: [(1, 10, 100, 1000, 7, 3), (2, 20, 200, 2000, 8, 4)],
    LONE: [(1, 5), (2, 6)],
    DROP: [(1, 100, 1000), (2, 200, 2000)],
    TARGET: [(1, 5), (2, 6)],
    KEYED: [(1, 2, 1), (2, 1, 2)],
    ADD: [(1, 10), (2, 20)],
}
_COLUMNS = {
    TWIN: 'id INTEGER PRIMARY KEY, A$B INTEGER, FOO INTEGER, "foo" INTEGER, "c$d" INTEGER, "Unit Price" INTEGER',
    LONE: 'id INTEGER PRIMARY KEY, "foo" INTEGER',
    DROP: 'id INTEGER PRIMARY KEY, FOO INTEGER, "foo" INTEGER',
    TARGET: 'id INTEGER PRIMARY KEY, v INTEGER',
    KEYED: f'id INTEGER PRIMARY KEY, FOO INTEGER, "foo" INTEGER NOT NULL UNIQUE REFERENCES {TARGET}(id)',
    ADD: 'id INTEGER PRIMARY KEY, FOO INTEGER',
}

#: Creates and fills the tables, one row per statement.
DDL = [
    *(f"CREATE TABLE {t} ({cols})" for t, cols in _COLUMNS.items()),
    *(f"INSERT INTO {t} VALUES ({', '.join(map(str, row))})" for t, rows in _ROWS.items() for row in rows),
]
DROP_QUOTED_TWIN = f'ALTER TABLE {DROP} DROP COLUMN "foo"'
ADD_QUOTED_TWIN = f'ALTER TABLE {ADD} ADD "foo" INTEGER'
FILL_QUOTED_TWIN = f'UPDATE {ADD} SET "foo" = FOO * 10'


async def _ingested(ds: DatasourceConfig, path: str, *tables: str) -> YAMLStorage:
    """A fresh storage holding only ``tables``: each Snowflake ingest is a slow round trip."""
    storage = await new_storage(ds, path)
    result = await ingest(ds, storage, include_tables=list(tables))
    assert result.errors == [], result.errors
    return storage


async def _dataset(storage: YAMLStorage, name: str) -> SlayerDataset:
    found = await storage.get_dataset(name)
    assert found is not None, name
    return found


def _expressions(dataset: SlayerDataset) -> dict[str, Any]:
    return {f.name: f.expression for f in dataset.fields}


async def _values(storage: YAMLStorage, query: dict[str, Any]) -> list[Any]:
    async with owned_query_engine(storage=storage) as engine:
        rows = (await engine.execute(SlayerQuery.model_validate(query))).data
    return sorted(next(iter(r.values())) for r in rows)


async def _unchanged_by_reingest(ds: DatasourceConfig, storage: YAMLStorage, *names: str) -> None:
    before = [(await _dataset(storage, n)).model_dump() for n in names]
    again = await ingest(ds, storage, include_tables=list(names))
    assert again.errors == []
    assert [a.dataset_name for a in again.additions if a.created or a.has_changes] == []
    assert again.to_delete == []
    assert [(await _dataset(storage, n)).model_dump() for n in names] == before


async def check_dollar_columns(ds: DatasourceConfig, *, path: str) -> None:
    """A folded dollar name reads its folded column in every position; a quoted one reads exactly."""
    storage = await _ingested(ds, path, TWIN)
    exprs = _expressions(await _dataset(storage, TWIN))
    assert (exprs["a$b"], exprs["c$d"]) == (None, '"c$d"')
    assert await _values(storage, {"dimensions": [f'{TWIN}."a$b"']}) == [10, 20]
    assert await _values(storage, {"metrics": [f'sum({TWIN}."a$b")']}) == [30]
    assert await _values(storage, {"metrics": [f"count({TWIN}.*)"], "filters": [f'{TWIN}."a$b" > 15']}) == [1]
    assert await _values(storage, {"dimensions": [f'{TWIN}."c$d"']}) == [7, 8]
    assert await _values(storage, {"metrics": [f'sum({TWIN}."c$d")']}) == [15]
    assert await drift(storage, ds=ds, dataset=TWIN) == []
    await _unchanged_by_reingest(ds, storage, TWIN)


async def check_folded_and_quoted_twin(ds: DatasourceConfig, *, path: str) -> None:
    """``FOO`` and ``"foo"`` ingest as two fields, each reading its own column."""
    storage = await _ingested(ds, path, TWIN)
    exprs = _expressions(await _dataset(storage, TWIN))
    assert (exprs["foo"], exprs["foo_2"]) == (None, '"foo"')
    assert await _values(storage, {"dimensions": [f"{TWIN}.foo"]}) == [100, 200]
    assert await _values(storage, {"dimensions": [f"{TWIN}.foo_2"]}) == [1000, 2000]
    await _unchanged_by_reingest(ds, storage, TWIN)


async def check_lone_quoted_name(ds: DatasourceConfig, *, path: str) -> None:
    """A lone quoted lower-case ``"foo"`` keeps its exact spelling."""
    storage = await _ingested(ds, path, LONE)
    assert _expressions(await _dataset(storage, LONE))["foo"] == '"foo"'
    assert await _values(storage, {"dimensions": [f"{LONE}.foo"]}) == [5, 6]


async def check_unit_price_column(ds: DatasourceConfig, *, path: str) -> None:
    """A column with a space is summed as well as grouped."""
    storage = await _ingested(ds, path, TWIN)
    assert _expressions(await _dataset(storage, TWIN))["Unit Price"] is None
    assert await _values(storage, {"dimensions": [f'{TWIN}."Unit Price"']}) == [3, 4]
    assert await _values(storage, {"metrics": [f'sum({TWIN}."Unit Price")']}) == [7]


async def check_keyed_quoted_twin(ds: DatasourceConfig, *, path: str) -> None:
    """A unique key and a foreign key on the quoted twin ``"foo"`` key its field ``foo_2``, not ``foo``."""
    storage = await _ingested(ds, path, TARGET, KEYED)
    keyed = await _dataset(storage, KEYED)
    assert keyed.unique_keys == [["foo_2"]]
    assert [(r.from_columns, r.to_columns) for r in keyed.relationships] == [(["foo_2"], ["id"])]
    # Row 1 reaches ``TARGET`` row 1 through ``"foo"`` and row 2 through ``FOO``.
    assert await _values(storage, {"population": KEYED, "dimensions": [f"{KEYED}.{TARGET}.v"],
                                   "filters": [f"{KEYED}.id = 1"]}) == [5]
    assert await drift(storage, ds=ds, dataset=KEYED) == []
    await _unchanged_by_reingest(ds, storage, TARGET, KEYED)


async def check_dropped_quoted_twin(ds: DatasourceConfig, *, path: str, run: Callable[[str], None]) -> None:
    """Dropping ``"foo"`` reports only its field ``foo_2`` dropped; ``foo`` keeps reading ``FOO``."""
    storage = await _ingested(ds, path, DROP)
    assert await drift(storage, ds=ds, dataset=DROP) == []
    run(DROP_QUOTED_TWIN)
    entries = await drift(storage, ds=ds, dataset=DROP)
    assert [(type(e).__name__, e.remove.fields if isinstance(e, EditDatasetDelete) else None) for e in entries] == [
        ("EditDatasetDelete", ["foo_2"])]
    await ingest(ds, storage, include_tables=[DROP])
    dataset = await _dataset(storage, DROP)
    assert _expressions(dataset)["foo"] is None
    assert await _values(storage, {"dimensions": [f"{DROP}.foo"]}) == [100, 200]


async def check_added_quoted_twin(ds: DatasourceConfig, *, path: str, run: Callable[[str], None]) -> None:
    """Re-ingest after the table gains ``"foo"`` adds field ``foo_2`` reading it; ``foo`` keeps reading ``FOO``."""
    storage = await _ingested(ds, path, ADD)
    assert _expressions(await _dataset(storage, ADD)) == {"id": None, "foo": None}
    run(ADD_QUOTED_TWIN)
    run(FILL_QUOTED_TWIN)
    result = await ingest(ds, storage, include_tables=[ADD])
    assert result.errors == [], result.errors
    assert _expressions(await _dataset(storage, ADD)) == {"id": None, "foo": None, "foo_2": '"foo"'}
    assert await _values(storage, {"dimensions": [f"{ADD}.foo"]}) == [10, 20]
    assert await _values(storage, {"dimensions": [f"{ADD}.foo_2"]}) == [100, 200]
    await _unchanged_by_reingest(ds, storage, ADD)
