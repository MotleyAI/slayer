"""Tests for query-backed datasets — engine.execute(str), variable precedence,
and error paths.

These tests run against an in-process SQLite datasource (dry_run=False would
need real data; we use ``dry_run=True`` plus assertions on the generated SQL
to keep tests hermetic and fast).
"""
import asyncio
import re
import tempfile

import pytest

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasourceConfig, DatasetRelationship, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.database.client import SlayerSQLClient
from slayer.storage.sqlite_conn import transaction
from slayer.storage.yaml_storage import YAMLStorage
from slayer.storage.base import StorageBackend


def _orders_dataset() -> SlayerDataset:
    return SlayerDataset(
        name="orders",
        source="orders_t",
        data_source="ds",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
            DatasetField(name="status", expression="status", datatype=DataType.STRING),
            DatasetField(name="region", expression="region", datatype=DataType.STRING),
            DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),
        ], primary_key=['id'],
    )


def _ds() -> DatasourceConfig:
    return DatasourceConfig(name="ds", type="sqlite", database=":memory:")


async def _engine_with_orders(*extra_datasets: SlayerDataset) -> tuple[SlayerQueryEngine, tempfile.TemporaryDirectory]:
    """Build a YAMLStorage with `orders` saved + any extras, and an engine.

    Returns (engine, tmpdir_handle). Caller must keep the tmpdir alive.
    """
    tmp = tempfile.TemporaryDirectory()
    storage = YAMLStorage(base_dir=tmp.name)
    await storage.save_datasource(_ds())
    await storage.save_dataset(_orders_dataset())
    for m in extra_datasets:
        await storage.save_dataset(m)
    engine = SlayerQueryEngine(storage=storage)
    return engine, tmp


async def _expand_stage_as_dataset(
    *,
    engine: SlayerQueryEngine,
    stage: SlayerQuery,
    name: str,
    data_source: str = "ds",
) -> SlayerDataset:
    """Expand a single ``SlayerQuery`` stage into its virtual ``sql``-mode
    dataset via the typed query-backed expansion
    (``engine._expand_query_backed_dataset``, the Stage B replacement
    for the legacy join-target renderer).
    """
    model = SlayerDataset(name=name, source_queries=[stage], data_source=data_source)
    return await engine._expand_query_backed_dataset(
        dataset=model,
        runtime_kwarg=None,
    )


class TestExecuteByName:
    async def test_missing_model_raises(self) -> None:
        engine, tmp = await _engine_with_orders()
        try:
            with pytest.raises(ValueError, match="Dataset 'nope' not found"):
                await engine.execute("nope")
        finally:
            tmp.cleanup()

    async def test_table_backed_model_raises_clear_error(self) -> None:
        engine, tmp = await _engine_with_orders()
        try:
            with pytest.raises(ValueError, match="not query-backed"):
                await engine.execute("orders")
        finally:
            tmp.cleanup()

    async def test_query_backed_runs_dry(self) -> None:
        saved = SlayerDataset(
            name="rev_by_region",
            data_source="ds",
            source_queries=[SlayerQuery.model_validate({
                "population": "orders",
                "metrics": [{"metric": "sum(orders.amount)"}],
                "dimensions": ["orders.region"],
            })],
        )
        engine, tmp = await _engine_with_orders(saved)
        try:
            resp = await engine.execute("rev_by_region", dry_run=True)
            assert resp.sql is not None
            assert "amount" in resp.sql.lower()
            assert "region" in resp.sql.lower()
        finally:
            tmp.cleanup()


class TestVariablePrecedence:
    async def test_runtime_kwarg_overrides_stage_variables(self) -> None:
        """``execute(query, variables={...})`` overrides query.variables."""
        engine, tmp = await _engine_with_orders()
        try:
            q = SlayerQuery.model_validate({
                "population": "orders",
                "metrics": [{"metric": "count(orders.*)"}],
                "filters": ["orders.region = '{r}'"],
                "variables": {"r": "US"},
            })
            resp = await engine.execute(q, variables={"r": "EU"}, dry_run=True)
            assert resp.sql is not None
            assert "'EU'" in resp.sql
            assert "'US'" not in resp.sql
        finally:
            tmp.cleanup()

    async def test_runtime_kwarg_overrides_query_variables_when_not_set_on_query(
        self,
    ) -> None:
        engine, tmp = await _engine_with_orders()
        try:
            q = SlayerQuery.model_validate({
                "population": "orders",
                "metrics": [{"metric": "count(orders.*)"}],
                "filters": ["orders.region = '{r}'"],
            })
            resp = await engine.execute(q, variables={"r": "EU"}, dry_run=True)
            assert resp.sql is not None
            assert "'EU'" in resp.sql
        finally:
            tmp.cleanup()

    async def test_unknown_kwarg_silently_ignored(self) -> None:
        """Variables not referenced in any filter are silently dropped."""
        engine, tmp = await _engine_with_orders()
        try:
            q = SlayerQuery.model_validate({
                "population": "orders",
                "metrics": [{"metric": "count(orders.*)"}],
                "filters": ["orders.region = '{r}'"],
                "variables": {"r": "US"},
            })
            resp = await engine.execute(q, variables={"unrelated": 99}, dry_run=True)
            # 'r' kept its original value because the kwarg didn't override it
            # ('unrelated' is unknown and silently ignored).
            assert resp.sql is not None
            assert "'US'" in resp.sql
        finally:
            tmp.cleanup()

    async def test_run_by_name_with_runtime_kwarg(self) -> None:
        """``execute("M", variables=K)`` threads K into stage filter substitution."""
        saved = SlayerDataset(
            name="rev_filtered",
            data_source="ds",
            source_queries=[SlayerQuery.model_validate({
                "population": "orders",
                "metrics": [{"metric": "sum(orders.amount)"}],
                "filters": ["orders.region = '{r}'"],
            })],
        )
        engine, tmp = await _engine_with_orders(saved)
        try:
            resp = await engine.execute("rev_filtered", variables={"r": "US"}, dry_run=True)
            assert resp.sql is not None
            assert "'US'" in resp.sql
        finally:
            tmp.cleanup()

    async def test_run_by_name_uses_query_variables_default(self) -> None:
        """When no kwarg, ``dataset.query_variables`` provides defaults to the stage."""
        saved = SlayerDataset(
            name="rev_filtered",
            data_source="ds",
            source_queries=[SlayerQuery.model_validate({
                "population": "orders",
                "metrics": [{"metric": "sum(orders.amount)"}],
                "filters": ["orders.region = '{r}'"],
            })],
            query_variables={"r": "DEFAULT_R"},
        )
        engine, tmp = await _engine_with_orders(saved)
        try:
            resp = await engine.execute("rev_filtered", dry_run=True)
            assert resp.sql is not None
            assert "'DEFAULT_R'" in resp.sql
        finally:
            tmp.cleanup()

    async def test_run_by_name_kwarg_overrides_query_variables_default(self) -> None:
        saved = SlayerDataset(
            name="rev_filtered",
            data_source="ds",
            source_queries=[SlayerQuery.model_validate({
                "population": "orders",
                "metrics": [{"metric": "sum(orders.amount)"}],
                "filters": ["orders.region = '{r}'"],
            })],
            query_variables={"r": "DEFAULT_R"},
        )
        engine, tmp = await _engine_with_orders(saved)
        try:
            resp = await engine.execute("rev_filtered", variables={"r": "US"}, dry_run=True)
            assert resp.sql is not None
            assert "'US'" in resp.sql
            assert "DEFAULT_R" not in resp.sql
        finally:
            tmp.cleanup()


class TestCreateModelFromQuery:
    async def test_caches_columns(self) -> None:
        engine, tmp = await _engine_with_orders()
        try:
            saved = await engine.create_dataset_from_query(
                query=SlayerQuery.model_validate({
                    "population": "orders",
                    "metrics": [{"metric": "sum(orders.amount)"}],
                    "dimensions": ["orders.region"],
                }),
                name="rev_by_region",
            )
            # Cache is populated
            assert len(saved.fields) >= 2  # region + amount_sum
            col_names = {c.name for c in saved.fields}
            assert "region" in col_names
            assert "amount_sum" in col_names
            # Reload from storage and confirm cache persisted
            from_storage = await engine.storage.get_dataset("rev_by_region")
            assert from_storage is not None
            assert [c.name for c in from_storage.fields] == [c.name for c in saved.fields]
            sql = (await engine.execute("rev_by_region", dry_run=True)).sql
            assert sql is not None
            assert "amount" in sql.lower()
        finally:
            tmp.cleanup()

    async def test_variables_kwarg_populates_query_variables(self) -> None:
        engine, tmp = await _engine_with_orders()
        try:
            saved = await engine.create_dataset_from_query(
                query=SlayerQuery.model_validate({
                    "population": "orders",
                    "metrics": [{"metric": "sum(orders.amount)"}],
                    "filters": ["orders.region = '{r}'"],
                }),
                name="rev_filtered",
                variables={"r": "US"},
            )
            assert saved.query_variables == {"r": "US"}
        finally:
            tmp.cleanup()

    async def test_save_false_returns_populated_model_without_persisting(self) -> None:
        engine, tmp = await _engine_with_orders()
        try:
            built = await engine.create_dataset_from_query(
                query=SlayerQuery.model_validate({
                    "population": "orders",
                    "metrics": [{"metric": "sum(orders.amount)"}],
                    "dimensions": ["orders.region"],
                }),
                name="not_persisted",
                save=False,
            )
            assert built.fields
            # Storage doesn't have it
            from_storage = await engine.storage.get_dataset("not_persisted")
            assert from_storage is None
        finally:
            tmp.cleanup()

    async def test_save_refused_for_undefaulted_var(self) -> None:
        """An undefaulted {var} refuses the save; nothing is persisted."""
        engine, tmp = await _engine_with_orders()
        try:
            query = SlayerQuery.model_validate({
                "population": "orders",
                "metrics": [{"metric": "sum(orders.amount)"}],
                "filters": ["orders.amount > {threshold}"],
            })
            with pytest.raises(ValueError, match="Undefined variable 'threshold'"):
                await engine.create_dataset_from_query(query=query, name="filtered_no_default")
            assert await engine.storage.get_dataset("filtered_no_default") is None
        finally:
            tmp.cleanup()

    async def test_accepts_dict_query(self) -> None:
        engine, tmp = await _engine_with_orders()
        try:
            saved = await engine.create_dataset_from_query(
                query={
                    "population": "orders",
                    "metrics": [{"metric": "sum(orders.amount)"}],
                    "dimensions": ["orders.region"],
                },
                name="from_dict",
            )
            assert saved.source_queries is not None
            assert len(saved.source_queries) == 1
        finally:
            tmp.cleanup()


class TestSaveModelGuards:
    async def test_rejects_user_columns_on_query_backed(self) -> None:
        engine, tmp = await _engine_with_orders()
        try:
            m = SlayerDataset(
                name="bad",
                data_source="ds",
                source_queries=[SlayerQuery(population="orders")],
                fields=[DatasetField(name="x", expression="x", datatype=DataType.STRING)],
            )
            # x reads the output column x; the stage outputs none.
            with pytest.raises(ValueError, match=r"\bx\b"):
                await engine.save_dataset(m)
        finally:
            tmp.cleanup()


def _wrap_save_counter(storage: StorageBackend):
    """Spy on ``storage.save_dataset``. Returns ``(calls, restore)`` where
    ``calls`` is a live list of saved-dataset names and ``restore()`` undoes
    the wrapping. Used to assert that read paths never write to storage.
    """
    calls: list[str] = []
    real = storage.save_dataset

    async def counting(m):
        calls.append(m.name)
        return await real(m)

    storage.save_dataset = counting  # type: ignore[method-assign]

    def restore() -> None:
        storage.save_dataset = real  # type: ignore[method-assign]

    return calls, restore


class TestCacheRefreshOnExecute:
    """Read paths must never write to storage. Cache (`fields`,
    `data_source`) is populated only by
    ``engine.save_dataset`` / ``create_dataset_from_query(save=True)``.
    Lost-update race fix: see issue #74.
    """

    async def test_execute_does_not_populate_cache_for_raw_saved_model(self) -> None:
        """A query-backed dataset written directly to storage (bypassing the
        engine) keeps its empty cache after ``engine.execute`` — read paths
        no longer initialize cache as a side effect.
        """
        empty = SlayerDataset(
            name="rev_by_region",
            data_source="ds",
            source_queries=[SlayerQuery.model_validate({
                "population": "orders",
                "metrics": [{"metric": "sum(orders.amount)"}],
                "dimensions": ["orders.region"],
            })],
        )
        engine, tmp = await _engine_with_orders()
        try:
            await engine.storage.save_dataset(empty)
            stored = await engine.storage.get_dataset("rev_by_region")
            assert stored is not None
            assert stored.fields == []

            await engine.execute("rev_by_region", dry_run=True)
            refreshed = await engine.storage.get_dataset("rev_by_region")
            assert refreshed is not None
            assert refreshed.fields == []
        finally:
            tmp.cleanup()

    async def test_model_extension_over_query_backed_model_adds_columns(self) -> None:
        """A computed dimension over a saved query-backed dataset must NOT be
        written back into the base dataset's persisted cache.
        """
        engine, tmp = await _engine_with_orders()
        try:
            await engine.create_dataset_from_query(
                query=SlayerQuery.model_validate({
                    "population": "orders",
                    "metrics": [{"metric": "sum(orders.amount)"}],
                    "dimensions": ["orders.region"],
                }),
                name="rev_by_region",
            )
            outer = SlayerQuery.model_validate({
                "population": "rev_by_region",
                "dimensions": [
                    "rev_by_region.region",
                    {"field": "iif(rev_by_region.amount_sum > 1000, 1, 0)", "alias": "is_high_rev"},
                ],
                "metrics": [{"metric": "max(rev_by_region.amount_sum)"}],
            })
            resp = await engine.execute(outer, dry_run=True)
            assert resp.sql is not None
            assert "is_high_rev" in resp.sql
            assert "amount_sum" in resp.sql

            # The computed dimension must not bleed into the base dataset's cache.
            base = await engine.storage.get_dataset("rev_by_region")
            assert base is not None
            assert not any(c.name == "is_high_rev" for c in base.fields)
        finally:
            tmp.cleanup()

    async def test_model_extension_over_named_query_stage_adds_columns(self) -> None:
        """A computed dimension over a named-query stage in a runtime list. The
        named-query stage is ephemeral and must never get persisted as a side effect.
        """
        engine, tmp = await _engine_with_orders()
        try:
            queries: list[SlayerQuery | dict] = [
                SlayerQuery.model_validate({
                    "name": "staged",
                    "population": "orders",
                    "metrics": [{"metric": "sum(orders.amount)"}],
                    "dimensions": ["orders.region"],
                }),
                SlayerQuery.model_validate({
                    "population": "staged",
                    "dimensions": ["staged.region", {"field": "staged.amount_sum * 2", "alias": "doubled"}],
                    "metrics": [{"metric": "max(staged.amount_sum)"}],
                }),
            ]
            resp = await engine.execute(queries, dry_run=True)
            assert resp.sql is not None
            assert "doubled" in resp.sql

            # Named-query stage must not have been persisted.
            assert await engine.storage.get_dataset("staged") is None
        finally:
            tmp.cleanup()

    async def test_execute_never_writes_to_storage(self) -> None:
        """Stronger invariant: ``engine.execute`` never calls
        ``storage.save_dataset`` regardless of cache state — populated, empty,
        or stale, with or without runtime/outer variables. Eliminates the
        lost-update race (issue #74) by removing the writer entirely.
        """
        engine, tmp = await _engine_with_orders()
        try:
            await engine.create_dataset_from_query(
                query=SlayerQuery.model_validate({
                    "population": "orders",
                    "metrics": [{"metric": "sum(orders.amount)"}],
                    "dimensions": ["orders.region"],
                }),
                name="rev_by_region",
            )

            # Case 1: cache freshly populated by save above — execute must not write.
            calls, restore = _wrap_save_counter(engine.storage)
            try:
                await engine.execute("rev_by_region", dry_run=True)
                assert calls == [], f"populated-cache execute wrote: {calls}"
            finally:
                restore()

            # Case 2: outer query carries its own variables (formerly took the
            # canonical-second-render branch). Execute must still not write.
            calls, restore = _wrap_save_counter(engine.storage)
            try:
                await engine.execute(SlayerQuery.model_validate({
                    "population": "rev_by_region",
                    "dimensions": ["rev_by_region.region"],
                    "metrics": [{"metric": "max(rev_by_region.amount_sum)"}],
                    "variables": {"unused": "X"},
                }), dry_run=True)
                assert calls == [], f"outer-variables execute wrote: {calls}"
            finally:
                restore()

            # Case 3: empty cache (raw storage save bypassing the engine).
            await engine.storage.save_dataset(SlayerDataset(
                name="raw_qb",
                data_source="ds",
                source_queries=[SlayerQuery.model_validate({
                    "population": "orders",
                    "metrics": [{"metric": "sum(orders.amount)"}],
                    "dimensions": ["orders.region"],
                })],
            ))
            calls, restore = _wrap_save_counter(engine.storage)
            try:
                await engine.execute("raw_qb", dry_run=True)
                assert calls == [], f"empty-cache execute wrote: {calls}"
            finally:
                restore()
        finally:
            tmp.cleanup()


class TestQueryBackedColumnTypes:
    """``engine.get_result_column_types`` must derive its datasource from the
    expanded query-backed dataset, not from the (possibly stale or blank)
    stored ``data_source`` on the unexpanded record.
    """

    async def test_get_result_column_types_uses_resolved_datasource(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        try:
            storage = YAMLStorage(base_dir=tmp.name)
            ds_path = f"{tmp.name}/probe.db"  # file-backed so the table persists across connections
            await storage.save_datasource(DatasourceConfig(name="ds_b", type="sqlite", database=ds_path))
            await storage.save_dataset(SlayerDataset(
                name="t_b", source="orders_t", data_source="ds_b",
                fields=[
                    DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),
                ],
            ))
            engine = SlayerQueryEngine(storage=storage)

            # Pre-create the table so the type probe can run.
            # SlayerSQLClient.execute() expects rowsets, so use the sqlite door for DDL.
            with transaction(ds_path) as conn:
                conn.execute("CREATE TABLE orders_t (amount NUMERIC)")
                conn.execute("INSERT INTO orders_t (amount) VALUES (1)")

            # Register a second, deliberately-stale datasource and pin the
            # query-backed dataset to it. Saving via raw storage skips the
            # cache populator that would otherwise refresh data_source from
            # the resolved virtual dataset, so the on-disk record disagrees
            # with the source query's actual datasource (ds_b).
            await storage.save_datasource(DatasourceConfig(name="ds_stale", type="sqlite", database=":memory:"))
            await storage.save_dataset(SlayerDataset(
                name="qb",
                data_source="ds_stale",  # stale: real source is ds_b
                source_queries=[SlayerQuery.model_validate({
                    "population": "t_b",
                    "metrics": [{"metric": "sum(t_b.amount)"}],
                })],
            ))
            stored = await storage.get_dataset("qb")
            assert stored is not None, (
                "test setup expects stale data_source on the raw-saved dataset"
            )
            assert stored.data_source == "ds_stale", (
                "test setup expects stale data_source on the raw-saved dataset"
            )

            # Should resolve datasource from the expanded dataset (ds_b), open
            # the right SQLite file, and successfully probe — ignoring the
            # stale ds_stale on the stored record.
            types = await engine.get_result_column_types("qb")
            assert types, "expected non-empty column type map"
        finally:
            tmp.cleanup()

    async def test_get_result_column_types_with_required_unbound_variable(self) -> None:
        """A stored query-backed dataset with an undefaulted ``{var}`` probes no types."""
        tmp = tempfile.TemporaryDirectory()
        try:
            storage = YAMLStorage(base_dir=tmp.name)
            ds_path = f"{tmp.name}/probe.db"
            await storage.save_datasource(DatasourceConfig(name="ds", type="sqlite", database=ds_path))
            await storage.save_dataset(SlayerDataset(
                name="t", source="orders_t", data_source="ds",
                fields=[DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT)],
            ))
            with transaction(ds_path) as conn:
                conn.execute("CREATE TABLE orders_t (amount NUMERIC)")
                conn.execute("INSERT INTO orders_t (amount) VALUES (1)")

            # Stored directly: the engine refuses to save an undefaulted variable.
            engine = SlayerQueryEngine(storage=storage)
            await storage.save_dataset(SlayerDataset(
                name="qb_unbound",
                data_source="ds",
                source_queries=[SlayerQuery.model_validate({
                    "population": "t",
                    "metrics": [{"metric": "sum(t.amount)"}],
                    "filters": ["t.amount > {threshold}"],
                })],
            ))
            stored = await storage.get_dataset("qb_unbound")
            assert stored is not None
            with pytest.raises(ValueError, match="Undefined variable 'threshold'"):
                await engine._expand_query_backed_dataset(dataset=stored)
            assert await engine.get_result_column_types("qb_unbound") == {}
        finally:
            tmp.cleanup()


class TestRequestVariableHygiene:
    """Per-request variables (runtime kwargs or outer-query variables) never
    persist: a later plain run renders the saved defaults again.
    """

    async def test_runtime_variables_do_not_persist(
        self,
    ) -> None:
        engine, tmp = await _engine_with_orders()
        try:
            await engine.save_dataset(SlayerDataset(
                name="rev_filtered",
                data_source="ds",
                source_queries=[SlayerQuery.model_validate({
                    "population": "orders",
                    "metrics": [{"metric": "sum(orders.amount)"}],
                    "filters": ["orders.region = '{r}'"],
                })],
                query_variables={"r": "DEFAULT_R"},
            ))
            initial_sql = (await engine.execute("rev_filtered", dry_run=True)).sql
            assert initial_sql is not None
            assert "'DEFAULT_R'" in initial_sql

            request_sql = (await engine.execute("rev_filtered", variables={"r": "REQUEST_VAL"}, dry_run=True)).sql
            assert "'REQUEST_VAL'" in (request_sql or "")

            after = await engine.storage.get_dataset("rev_filtered")
            assert after is not None
            assert after.query_variables == {"r": "DEFAULT_R"}
            assert (await engine.execute("rev_filtered", dry_run=True)).sql == initial_sql
        finally:
            tmp.cleanup()

    async def test_outer_query_variables_do_not_persist(
        self,
    ) -> None:
        """Variables from an enclosing ``SlayerQuery.variables`` must also not persist."""
        engine, tmp = await _engine_with_orders()
        try:
            await engine.save_dataset(SlayerDataset(
                name="rev_filtered",
                data_source="ds",
                source_queries=[SlayerQuery.model_validate({
                    "population": "orders",
                    "metrics": [{"metric": "sum(orders.amount)"}],
                    "dimensions": ["orders.region"],
                    "filters": ["orders.region = '{r}'"],
                })],
                query_variables={"r": "DEFAULT_R"},
            ))
            initial_sql = (await engine.execute("rev_filtered", dry_run=True)).sql
            assert initial_sql
            assert "'DEFAULT_R'" in initial_sql

            # Outer query supplies r via SlayerQuery.variables (NOT runtime kwarg).
            outer = SlayerQuery.model_validate({
                "population": "rev_filtered",
                "dimensions": ["rev_filtered.region"],
                "metrics": [{"metric": "max(rev_filtered.amount_sum)"}],
                "variables": {"r": "OUTER_VAL"},
            })
            await engine.execute(outer, dry_run=True)
            after = await engine.storage.get_dataset("rev_filtered")
            assert after is not None
            assert after.query_variables == {"r": "DEFAULT_R"}
            after_sql = (await engine.execute("rev_filtered", dry_run=True)).sql
            assert "'OUTER_VAL'" not in (after_sql or ""), (
                f"outer query variables must not be persisted, got:\n{after_sql}"
            )
            assert after_sql == initial_sql
        finally:
            tmp.cleanup()

    async def test_data_source_refreshed_when_backing_query_changes(self) -> None:
        """Editing a query-backed dataset so its final stage now resolves through
        a different datasource must update the persisted ``data_source`` even
        when the caller still passes the old one — otherwise
        ``get_result_column_types()`` opens the wrong client.
        """
        tmp = tempfile.TemporaryDirectory()
        try:
            storage = YAMLStorage(base_dir=tmp.name)
            await storage.save_datasource(DatasourceConfig(name="ds_a", type="sqlite", database=":memory:"))
            await storage.save_datasource(DatasourceConfig(name="ds_b", type="sqlite", database=":memory:"))
            await storage.save_dataset(SlayerDataset(
                name="t_a", source="t_a", data_source="ds_a",
                fields=[DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT)],
            ))
            await storage.save_dataset(SlayerDataset(
                name="t_b", source="t_b", data_source="ds_b",
                fields=[DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT)],
            ))
            engine = SlayerQueryEngine(storage=storage)

            await engine.save_dataset(SlayerDataset(
                name="qb",
                data_source="ds_a",
                source_queries=[SlayerQuery.model_validate({
                    "population": "t_a",
                    "metrics": [{"metric": "sum(t_a.amount)"}],
                })],
            ))
            assert (await storage.get_dataset("qb")).data_source == "ds_a"

            # Edit: backing query now resolves through ds_b, but the caller
            # still passes the stale data_source="ds_a". The engine must
            # overwrite from the virtual dataset.
            await engine.save_dataset(SlayerDataset(
                name="qb",
                data_source="ds_a",  # stale!
                source_queries=[SlayerQuery.model_validate({
                    "population": "t_b",
                    "metrics": [{"metric": "sum(t_b.amount)"}],
                })],
            ))
            assert (await storage.get_dataset("qb")).data_source == "ds_b", (
                "data_source must be refreshed from the virtual dataset, not "
                "preserved from the stale caller-supplied value"
            )
        finally:
            tmp.cleanup()


class TestInlineQueryBackedSourceModel:
    """An inline ``SlayerDataset(source_queries=[...])`` as ``population`` is rejected at construction."""

    def test_inline_slayermodel_with_source_queries_rejected(self) -> None:
        inline = SlayerDataset(
            name="inline_qb",
            data_source="ds",
            source_queries=[SlayerQuery.model_validate({
                "population": "orders",
                "metrics": [{"metric": "sum(orders.amount)"}],
                "dimensions": ["orders.region"],
            })],
        )
        with pytest.raises(ValueError, match="(?i)inline"):
            SlayerQuery.model_validate({
                "population": inline,
                "dimensions": ["region"],
                "metrics": [{"metric": "max(amount_sum)"}],
            })

    def test_inline_dict_slayermodel_with_source_queries_rejected(self) -> None:
        with pytest.raises(ValueError, match="(?i)inline"):
            SlayerQuery.model_validate({
                "population": {
                    "name": "inline_qb_dict",
                    "data_source": "ds",
                    "source_queries": [{
                        "population": "orders",
                        "metrics": [{"metric": "sum(orders.amount)"}],
                        "dimensions": ["orders.region"],
                    }],
                },
                "dimensions": ["region"],
                "metrics": [{"metric": "max(amount_sum)"}],
            })


class TestJoinTargetIsQueryBacked:
    """A relationship onto a saved query-backed dataset: its target must be
    expanded through the same resolution path so its rendered SQL is
    available as the join source.
    """

    async def test_join_target_with_variables_uses_runtime_value(self) -> None:
        """Saved query-backed relationship target with `filters=["amount > {threshold}"]`
        must see the enclosing query's runtime ``variables`` — not the cached
        placeholder-fill or dataset defaults.
        """
        engine, tmp = await _engine_with_orders()
        try:
            # Save a query-backed rollup whose stage filter references {threshold}.
            await engine.save_dataset(SlayerDataset(
                name="rev_filtered",
                data_source="ds",
                source_queries=[SlayerQuery.model_validate({
                    "population": "orders",
                    "metrics": [{"metric": "sum(orders.amount)"}],
                    "dimensions": ["orders.region"],
                    "filters": ["orders.amount > {threshold}"],
                })],
                query_variables={"threshold": 0},  # save-time default
            ))
            # Add a relationship from orders → rev_filtered on region.
            orders = await engine.storage.get_dataset("orders")
            assert orders is not None
            orders = orders.model_copy(update={
                "relationships": [DatasetRelationship(
                    to="rev_filtered",
                    from_columns=["region"], to_columns=["region"],
                )],
            })
            await engine.storage.save_dataset(orders)

            # Outer query passes a runtime value for {threshold}; the relationship
            # target's rendered SQL must use 999, not the saved 0.
            outer = SlayerQuery.model_validate({
                "population": "orders",
                "dimensions": ["orders.region", "rev_filtered.amount_sum"],
                "metrics": [{"metric": "count(orders.*)"}],
                "variables": {"threshold": 999},
            })
            resp = await engine.execute(outer, dry_run=True)
            assert resp.sql is not None
            assert "999" in resp.sql, (
                f"relationship target should use runtime threshold=999, got SQL:\n{resp.sql}"
            )
        finally:
            tmp.cleanup()

    async def test_concurrent_expansions_do_not_share_recursion_state(self) -> None:
        """Two concurrent expansions must not see each other's in-flight names.

        This replaces
        ``test_join_target_resolving_set_is_per_context``, which asserted the
        legacy ``_join_target_resolving_var`` ContextVar was per-task rather
        than an engine instance attribute. That guard is deleted with the
        legacy stack — the typed path threads its ``_resolving`` set through
        the call as an explicit PARAMETER, so isolation is structural rather
        than something a ContextVar has to provide.

        The property that actually matters is unchanged and is what this pins:
        two expansions running concurrently on ONE engine each produce their
        own correct SQL. If recursion state were shared, the second would
        either short-circuit on the first's name or deadlock.
        """
        engine, tmp = await _engine_with_orders()
        try:
            alpha, beta = await asyncio.gather(
                _expand_stage_as_dataset(
                    engine=engine,
                    stage=SlayerQuery.model_validate({
                        "population": "orders",
                        "metrics": [{"metric": "sum(orders.amount)"}],
                        "dimensions": ["orders.region"],
                    }),
                    name="alpha",
                ),
                _expand_stage_as_dataset(
                    engine=engine,
                    stage=SlayerQuery.model_validate({
                        "population": "orders",
                        "metrics": [{"metric": "count(orders.*)"}],
                        "dimensions": ["orders.status"],
                    }),
                    name="beta",
                ),
            )
            alpha_sql, beta_sql = alpha.source_query(), beta.source_query()
            assert alpha_sql is not None
            assert beta_sql is not None
            assert "SUM(" in alpha_sql.upper(), alpha_sql
            assert "region" in alpha_sql, alpha_sql
            assert "COUNT(" in beta_sql.upper(), beta_sql
            assert "status" in beta_sql, beta_sql
            # Neither expansion leaked the other's projection into its own.
            assert "status" not in alpha_sql, alpha_sql
            assert "region" not in beta_sql, beta_sql
        finally:
            tmp.cleanup()

    async def test_join_target_is_query_backed_model(self) -> None:
        engine, tmp = await _engine_with_orders()
        try:
            # Create a saved query-backed "rollup" dataset joinable from orders.
            await engine.create_dataset_from_query(
                query=SlayerQuery.model_validate({
                    "population": "orders",
                    "metrics": [{"metric": "sum(orders.amount)"}],
                    "dimensions": ["orders.region"],
                }),
                name="rev_by_region",
            )
            # Add a relationship from orders → rev_by_region on region.
            orders = await engine.storage.get_dataset("orders")
            assert orders is not None
            orders = orders.model_copy(update={
                "relationships": [DatasetRelationship(
                    to="rev_by_region",
                    from_columns=["region"], to_columns=["region"],
                )],
            })
            await engine.storage.save_dataset(orders)

            outer = SlayerQuery.model_validate({
                "population": "orders",
                "dimensions": ["orders.region", "rev_by_region.amount_sum"],
                "metrics": [{"metric": "count(orders.*)"}],
            })
            resp = await engine.execute(outer, dry_run=True)
            assert resp.sql is not None
            # The relationship target should resolve to a sub-query containing the
            # rollup SQL (not raise about missing sql_table).
            assert "amount_sum" in resp.sql.lower()
        finally:
            tmp.cleanup()


class TestRunByNamePlanFlags:
    """``engine.execute(str, ...)`` must honor caller-supplied dry_run / explain
    so REST/MCP/CLI run-by-name doesn't silently execute when plan-only was asked.
    """

    async def test_dry_run_kwarg_returns_sql_without_executing(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Caller passes dry_run=True on a stored stage that has dry_run=False."""
        saved = SlayerDataset(
            name="rev_by_region",
            data_source="ds",
            source_queries=[SlayerQuery.model_validate({
                "population": "orders",
                "metrics": [{"metric": "sum(orders.amount)"}],
                "dimensions": ["orders.region"],
            })],
        )
        engine, tmp = await _engine_with_orders(saved)
        try:
            # Track whether a SQL execute was attempted.
            execute_calls = 0
            real_execute = SlayerSQLClient.execute

            async def counting_execute(self, *a, **kw):
                nonlocal execute_calls
                execute_calls += 1
                return await real_execute(self, *a, **kw)

            monkeypatch.setattr(SlayerSQLClient, "execute", counting_execute)
            resp = await engine.execute("rev_by_region", dry_run=True)
            assert resp.sql is not None
            assert "amount" in resp.sql.lower()
            assert execute_calls == 0, "dry_run=True must not execute SQL"
        finally:
            tmp.cleanup()

    async def test_explain_kwarg_routes_through_client_explain(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Caller passes explain=True; engine should invoke the client's explain
        rather than executing the raw query.
        """
        saved = SlayerDataset(
            name="rev_by_region",
            data_source="ds",
            source_queries=[SlayerQuery.model_validate({
                "population": "orders",
                "metrics": [{"metric": "sum(orders.amount)"}],
                "dimensions": ["orders.region"],
            })],
        )
        engine, tmp = await _engine_with_orders(saved)
        try:
            real_explain = SlayerSQLClient.explain
            calls: list = []

            async def tracking_explain(self, statements, *args, **kwargs):
                calls.append(statements)
                return await real_explain(self, statements, *args, **kwargs)

            monkeypatch.setattr(SlayerSQLClient, "explain", tracking_explain)
            # Don't care about the actual EXPLAIN output (no table created);
            # we just want to confirm the explain path was reached.
            with pytest.raises(Exception):  # noqa: BLE001 — DB error is fine
                await engine.execute("rev_by_region", explain=True)
            assert calls, "explain=True must route through the client's explain"
        finally:
            tmp.cleanup()


class TestSiblingStageJoins:
    """Non-final stages in source_queries can relate to prior named sibling stages.

    The final stage already supported
    ``relationships[].to`` referencing a named sibling (see
    ``test_model_extension_over_named_query_stage_adds_columns`` and the
    "Query lists" docs); this class extends that contract to non-final
    stages, plus pins clear errors for forward and self references.
    """

    @staticmethod
    async def _engine() -> tuple:
        """Storage with orders (id, customer_id, region, amount) +
        customers (id, name)."""
        tmp = tempfile.TemporaryDirectory()
        storage = YAMLStorage(base_dir=tmp.name)
        await storage.save_datasource(_ds())
        await storage.save_dataset(SlayerDataset(
            name="orders",
            source="orders_t",
            data_source="ds",
            fields=[
                DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
                DatasetField(name="customer_id", expression="customer_id", datatype=DataType.FLOAT),
                DatasetField(name="region", expression="region", datatype=DataType.STRING),
                DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),
            ], primary_key=['id'],
        ))
        await storage.save_dataset(SlayerDataset(
            name="customers",
            source="customers_t",
            data_source="ds",
            fields=[
                DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
                DatasetField(name="name", expression="name", datatype=DataType.STRING),
            ], primary_key=['id'],
        ))
        return SlayerQueryEngine(storage=storage), tmp

    @staticmethod
    def _three_stage_dag() -> list:
        """3-stage DAG used by both the lookup-fix smoke test and the
        idempotency test. Stage 1 ``kpis`` aggregates orders per customer;
        stage 2 ``tagged`` (non-final) relates back to customers; stage 3
        re-aggregates ``tagged``.
        """
        return [
            SlayerQuery.model_validate({
                "name": "kpis",
                "population": "orders",
                "metrics": [{"metric": "sum(orders.amount)"}],
                "dimensions": ["orders.customer_id"],
            }),
            SlayerQuery.model_validate({
                "name": "tagged",
                "population": "customers",
                "extensions": [{
                    "dataset": "customers",
                    "relationships": [{"to": "kpis", "from_columns": ["id"], "to_columns": ["customer_id"]}],
                }],
                "dimensions": ["customers.name"],
                "metrics": [{"metric": "sum(kpis.amount_sum)"}],
            }),
            SlayerQuery.model_validate({
                "population": "tagged",
                "dimensions": ["tagged.name"],
            }),
        ]

    async def test_non_final_named_stage_joins_prior_named_sibling(self) -> None:
        """Stage 2 (named ``tagged``) relates to prior named ``kpis``; stage 3 uses ``tagged``."""
        engine, tmp = await self._engine()
        try:
            resp = await engine.execute(self._three_stage_dag(), dry_run=True)
            assert resp.sql is not None
            sql_lower = resp.sql.lower()
            # Both inner stages must show up in the rendered SQL.
            assert "orders_t" in sql_lower, resp.sql
            assert "customers_t" in sql_lower, resp.sql
            assert "amount_sum" in sql_lower, resp.sql
        finally:
            tmp.cleanup()

    async def test_final_stage_joins_two_prior_named_siblings(self) -> None:
        """Issue's "3-stage definition where stage 3 joins stage 1 and stage 2"."""
        engine, tmp = await self._engine()
        try:
            queries = [
                SlayerQuery.model_validate({
                    "name": "kpis",
                    "population": "orders",
                    "metrics": [{"metric": "sum(orders.amount)"}],
                    "dimensions": ["orders.customer_id"],
                }),
                SlayerQuery.model_validate({
                    "name": "counts",
                    "population": "orders",
                    "metrics": [{"metric": "count(orders.*)"}],
                    "dimensions": ["orders.customer_id"],
                }),
                SlayerQuery.model_validate({
                    "population": "customers",
                    "extensions": [{
                        "dataset": "customers",
                        "relationships": [
                            {"to": "kpis",   "from_columns": ["id"], "to_columns": ["customer_id"]},
                            {"to": "counts", "from_columns": ["id"], "to_columns": ["customer_id"]},
                        ],
                    }],
                    "dimensions": ["customers.name"],
                    "metrics": [
                        {"metric": "sum(kpis.amount_sum)"},
                        {"metric": "sum(counts._count)"},
                    ],
                }),
            ]
            resp = await engine.execute(queries, dry_run=True)
            assert resp.sql is not None
            sql_lower = resp.sql.lower()
            assert "amount_sum" in sql_lower, resp.sql
            assert "_count" in sql_lower, resp.sql
            assert "customers_t" in sql_lower, resp.sql
        finally:
            tmp.cleanup()

    async def test_runtime_list_dag_auto_sorted(self) -> None:
        """Caller submits stages in non-topological order — engine auto-sorts.

        Stage ``a`` references stage ``b`` via ``relationships[].to``,
        but ``b`` is defined later in the input list. Pre-auto-sort this
        was rejected as a forward reference; now the engine reorders to
        ``[b, a, final]`` and emits valid SQL. The last entry of the
        input stays last (DAG root).
        """
        engine, tmp = await self._engine()
        try:
            queries = [
                SlayerQuery.model_validate({
                    "name": "a",
                    "population": "customers",
                    "extensions": [{
                        "dataset": "customers",
                        "relationships": [{"to": "b", "from_columns": ["id"], "to_columns": ["customer_id"]}],
                    }],
                    "dimensions": ["customers.name"],
                    "metrics": [{"metric": "sum(b._count)"}],
                }),
                SlayerQuery.model_validate({
                    "name": "b",
                    "population": "orders",
                    "metrics": [{"metric": "count(orders.*)"}],
                    "dimensions": ["orders.customer_id"],
                }),
                SlayerQuery.model_validate({
                    "population": "a",
                    "dimensions": ["a.name"],
                }),
            ]
            # Auto-sort succeeds where strict-order would have rejected
            # this as a forward reference. Both inner stages surface in
            # the emitted SQL.
            resp = await engine.execute(queries, dry_run=True)
            assert resp.sql is not None
            sql_lower = resp.sql.lower()
            assert "orders_t" in sql_lower, resp.sql
            assert "customers_t" in sql_lower, resp.sql
            assert "amount_sum" in sql_lower or "_count" in sql_lower, resp.sql
        finally:
            tmp.cleanup()

    async def test_cycle_in_runtime_list_raises(self) -> None:
        """Mutual reference between two stages must raise with a clear
        cycle error naming the cycle members.
        """
        engine, tmp = await self._engine()
        try:
            queries = [
                SlayerQuery.model_validate({
                    "name": "a",
                    "population": "customers",
                    "extensions": [{
                        "dataset": "customers",
                        "relationships": [{"to": "b", "from_columns": ["id"], "to_columns": ["id"]}],
                    }],
                    "dimensions": ["customers.name"],
                }),
                SlayerQuery.model_validate({
                    "name": "b",
                    "population": "customers",
                    "extensions": [{
                        "dataset": "customers",
                        "relationships": [{"to": "a", "from_columns": ["id"], "to_columns": ["id"]}],
                    }],
                    "dimensions": ["customers.name"],
                }),
                SlayerQuery.model_validate({
                    "population": "a",
                    "dimensions": ["a.name"],
                }),
            ]
            with pytest.raises(ValueError, match=r"[Cc]ycle"):
                await engine.execute(queries, dry_run=True)
        finally:
            tmp.cleanup()

    async def test_unused_utility_stage_is_kept(self) -> None:
        """A named utility stage that nothing references is allowed.

        The engine accepts the extra stage (no error) — it's effectively
        dead code in the emitted SQL since nothing resolves it, but
        validation passes so the caller can keep a library of utility
        sub-queries alongside the primary one.
        """
        engine, tmp = await self._engine()
        try:
            queries = [
                SlayerQuery.model_validate({
                    "name": "utility",
                    "population": "orders",
                    "metrics": [{"metric": "max(orders.amount)"}],
                }),
                SlayerQuery.model_validate({
                    "name": "kpis",
                    "population": "orders",
                    "metrics": [{"metric": "sum(orders.amount)"}],
                    "dimensions": ["orders.customer_id"],
                }),
                SlayerQuery.model_validate({
                    "population": "kpis",
                    "dimensions": ["kpis.customer_id"],
                }),
            ]
            resp = await engine.execute(queries, dry_run=True)
            assert resp.sql is not None
            # The reachable stage (kpis) must surface.
            assert "amount" in resp.sql.lower()
        finally:
            tmp.cleanup()

    async def test_root_referenced_by_sibling_raises(self) -> None:
        """A non-final stage referencing the root must raise — root must
        be the dependency sink, not a CTE that other stages depend on.
        """
        engine, tmp = await self._engine()
        try:
            queries = [
                SlayerQuery.model_validate({
                    "name": "util",
                    "population": "primary",  # references the root by name
                    "dimensions": ["primary.customer_id"],
                }),
                SlayerQuery.model_validate({
                    "name": "primary",
                    "population": "orders",
                    "metrics": [{"metric": "sum(orders.amount)"}],
                    "dimensions": ["orders.customer_id"],
                }),
            ]
            with pytest.raises(ValueError, match=r"DAG root|must not be referenced"):
                await engine.execute(queries, dry_run=True)
        finally:
            tmp.cleanup()

    async def test_empty_query_list_raises_validation_error(self) -> None:
        """Empty list must surface a clean ValueError, not IndexError."""
        engine, tmp = await self._engine()
        try:
            with pytest.raises(ValueError, match=r"non-empty list"):
                await engine.execute([], dry_run=True)
        finally:
            tmp.cleanup()

    async def test_unnamed_non_final_stage_raises(self) -> None:
        """A non-final entry without a ``name`` is unreachable by design
        (siblings reference each other by name) and must raise clearly.
        """
        engine, tmp = await self._engine()
        try:
            queries = [
                SlayerQuery.model_validate({"population": "orders", "metrics": [{"metric": "sum(orders.amount)"}]}),
                SlayerQuery.model_validate({"population": "orders", "metrics": [{"metric": "sum(orders.amount)"}]}),
            ]
            with pytest.raises(ValueError, match=r"must have a 'name'"):
                await engine.execute(queries, dry_run=True)
        finally:
            tmp.cleanup()

    async def test_named_stage_self_ref_raises_clear_error(self) -> None:
        """A stage referencing its own name must raise a clear error."""
        engine, tmp = await self._engine()
        try:
            queries = [
                SlayerQuery.model_validate({
                    "name": "a",
                    "population": "customers",
                    "extensions": [{
                        "dataset": "customers",
                        "relationships": [{"to": "a", "from_columns": ["id"], "to_columns": ["id"]}],
                    }],
                    "dimensions": ["customers.name"],
                }),
                SlayerQuery.model_validate({
                    "population": "a",
                    "dimensions": ["a.name"],
                }),
            ]
            with pytest.raises(ValueError) as excinfo:
                await engine.execute(queries, dry_run=True)
            msg = str(excinfo.value)
            assert "'a'" in msg, msg
            assert re.search(r"self|itself|prior", msg, re.IGNORECASE), msg
        finally:
            tmp.cleanup()

    async def test_non_final_stage_with_sibling_join_renders_stable_sql(self) -> None:
        """Re-running a non-final stage that relates to a prior sibling produces
        the same SQL twice — pinning the engine's recursion guard so the
        sibling-aware codepath is idempotent. This is the regression
        coverage for the ContextVar-based forbidden-refs frame restoring
        cleanly between calls.
        """
        engine, tmp = await self._engine()
        try:
            queries = self._three_stage_dag()
            r1 = await engine.execute(queries, dry_run=True)
            r2 = await engine.execute(queries, dry_run=True)
            assert r1.sql is not None
            assert r1.sql == r2.sql, "SQL must be stable across calls"
        finally:
            tmp.cleanup()


class TestMultiStageMeasureRename:
    """When an inner stage names an aggregated metric via
    ``{"metric": "agg(col)", "alias": "X"}``, the inner stage's emitted column
    must surface as ``X`` — not the canonical ``col_agg``. Outer stages
    referencing ``X`` must resolve cleanly. Stage-shape edits via the save
    path must produce a cache that reflects the new names.
    """

    async def test_inner_stage_aggregated_measure_honors_user_name(self) -> None:
        """Stage 1 metric ``{metric: 'sum(amount)', alias: 'rev'}`` must surface
        as ``rev`` on the virtual dataset, not ``amount_sum``. Stage 2 must be
        able to reference ``rev`` and the cached SQL must reflect the rename.
        """
        saved = SlayerDataset(
            name="renamed_metric",
            data_source="ds",
            source_queries=[
                SlayerQuery.model_validate({
                    "name": "raw",
                    "population": "orders",
                    "dimensions": ["orders.region"],
                    "metrics": [{"metric": "sum(orders.amount)", "alias": "rev"}],
                }),
                SlayerQuery.model_validate({"population": "raw", "metrics": [{"metric": "sum(raw.rev)"}]}),
            ],
        )
        engine, tmp = await _engine_with_orders()
        try:
            # Save-time dry-run pipes through both stages. With the bug the
            # inner stage wraps `amount_sum` (canonical) and stage 2's
            # `sum(rev)` raises during validation.
            await engine.save_dataset(saved)
            loaded = await engine.storage.get_dataset("renamed_metric")
            assert loaded is not None
            col_names = [c.name for c in loaded.fields]
            # Stage 2's outer metric is `sum(rev)` → cache field `rev_sum`.
            assert "rev_sum" in col_names, (
                f"expected 'rev_sum' in cached fields, got: {col_names}"
            )
            sql = (await engine.execute("renamed_metric", dry_run=True)).sql or ""
            # The inner stage names its column ``rev``, quoted or bare.
            assert re.search(r'\bAS\s+"?rev"?(?:\s|$)', sql), (
                f"expected inner-stage 'AS rev' rename in SQL:\n{sql}"
            )
            # The canonical name must not leak into the wrapped subquery's
            # exposed alias (quoted or unquoted).
            assert not re.search(r'\bAS\s+"?amount_sum"?(?:\s|$)', sql), (
                f"canonical 'amount_sum' must not be the surfaced inner alias:\n{sql}"
            )
        finally:
            tmp.cleanup()

    async def test_inner_stage_aggregated_measure_default_when_name_omitted(self) -> None:
        """Regression guard: when ``qfield.name`` is None, the canonical
        ``col_agg`` naming is preserved. Existing call sites rely on this.
        """
        engine, tmp = await _engine_with_orders()
        try:
            stage = SlayerQuery.model_validate({
                "population": "orders",
                "dimensions": ["orders.region"],
                "metrics": [{"metric": "sum(orders.amount)"}],
            })
            virtual = await _expand_stage_as_dataset(engine=engine, stage=stage, name="qb_default")
            col_names = [c.name for c in virtual.fields]
            assert "amount_sum" in col_names, (
                f"unnamed metric must keep canonical 'amount_sum', got: {col_names}"
            )
        finally:
            tmp.cleanup()

    async def test_inner_stage_user_name_collides_with_canonical_is_one_column(self) -> None:
        """When the user picks a ``name`` that happens to equal the canonical
        form, the wrap must emit exactly one field (no duplicate-alias error).
        """
        engine, tmp = await _engine_with_orders()
        try:
            stage = SlayerQuery.model_validate({
                "population": "orders",
                "dimensions": ["orders.region"],
                "metrics": [{"metric": "sum(orders.amount)", "alias": "amount_sum"}],
            })
            virtual = await _expand_stage_as_dataset(engine=engine, stage=stage, name="qb_collide")
            col_names = [c.name for c in virtual.fields]
            assert col_names.count("amount_sum") == 1, (
                f"name=canonical must not duplicate the field, got: {col_names}"
            )
        finally:
            tmp.cleanup()

    async def test_query_backed_expansion_emits_user_alias_unit(self) -> None:
        """Direct unit test on the query-backed expansion: the wrap subquery
        and the virtual dataset's ``fields`` must use the user-supplied
        ``name``.
        """
        engine, tmp = await _engine_with_orders()
        try:
            stage = SlayerQuery.model_validate({
                "population": "orders",
                "dimensions": ["orders.region"],
                "metrics": [{"metric": "sum(orders.amount)", "alias": "rev"}],
            })
            virtual = await _expand_stage_as_dataset(engine=engine, stage=stage, name="qb_alias")
            col_names = [c.name for c in virtual.fields]
            assert "rev" in col_names, (
                f"user-supplied 'name' must surface as a virtual field, got: {col_names}"
            )
            assert "amount_sum" not in col_names, (
                f"canonical 'amount_sum' must be replaced when user supplies "
                f"'name', got: {col_names}"
            )
            assert re.search(r'\bAS\s+"?rev"?(?:\s|$)', virtual.source_query() or ""), (
                f"wrapped SQL must rename to user alias 'rev':\n{virtual.source_query()}"
            )
        finally:
            tmp.cleanup()
